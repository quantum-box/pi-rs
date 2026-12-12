use super::{
    Api, Configured, Cost, Entry, LlamaCachePolicy, LlamaRouterAction, LlamaRouterModelStatus,
    RESPONSE_LIMIT, llama_cpp, operation_endpoints,
};
use crate::model_auth::{Credential, Keys, valid_key};

use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use pi_rs::{Error, Result};
use reqwest::{Client, RequestBuilder, Response, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

const TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Deserialize)]
struct Models {
    data: Vec<Model>,
}

#[derive(Deserialize)]
struct Model {
    id: String,
    status: Status,
    source: Option<String>,
    architecture: Option<Architecture>,
    meta: Option<Meta>,
    context_length: Option<Value>,
}

#[derive(Deserialize)]
struct Status {
    value: String,
    #[serde(default)]
    failed: bool,
    exit_code: Option<i32>,
    #[serde(default)]
    args: Vec<String>,
}

#[derive(Deserialize)]
struct Architecture {
    #[serde(default)]
    output_modalities: Vec<String>,
    #[serde(default)]
    input_modalities: Vec<String>,
}

#[derive(Deserialize)]
struct Meta {
    n_ctx: Option<u32>,
    n_ctx_train: Option<u32>,
}

impl Model {
    fn is_loaded(&self) -> bool {
        matches!(self.status.value.as_str(), "loaded" | "sleeping")
    }

    fn selectable(&self, autoload: bool) -> bool {
        self.is_loaded() || (autoload && self.status.value == "unloaded" && !self.status.failed)
    }

    fn runtime_context_window(&self) -> Option<u32> {
        let positive = |value: Option<u32>| value.filter(|value| *value > 0);
        let meta = self.meta.as_ref();
        positive(meta.and_then(|meta| meta.n_ctx)).or_else(|| {
            self.status.args.windows(2).find_map(|args| {
                if matches!(args[0].as_str(), "--ctx-size" | "-c" | "-ctx") {
                    positive(args[1].parse().ok())
                } else {
                    None
                }
            })
        })
    }

    fn classifier(self, cached: Option<&Classifier>, presentation: Presentation) -> Classifier {
        let runtime_context_window = self
            .runtime_context_window()
            .or_else(|| cached.and_then(|model| model.runtime_context_window))
            .filter(|window| *window > 0);
        let context_window = runtime_context_window
            .or_else(|| {
                self.meta
                    .as_ref()
                    .and_then(|meta| meta.n_ctx_train)
                    .filter(|window| *window > 0)
                    .or_else(|| {
                        self.context_length
                            .as_ref()
                            .and_then(Value::as_u64)
                            .and_then(|window| u32::try_from(window).ok())
                            .filter(|window| *window > 0)
                    })
            })
            .or_else(|| {
                cached
                    .map(|model| model.context_window)
                    .filter(|window| *window > 0)
            })
            .unwrap_or(128_000);
        let supports = |modalities: &[String], name| modalities.iter().any(|kind| kind == name);
        let decisions = self
            .architecture
            .as_ref()
            .is_some_and(|arch| supports(&arch.output_modalities, "decisions"));
        let text_output = self
            .architecture
            .as_ref()
            .is_some_and(|arch| supports(&arch.output_modalities, "text"));
        let image_input = self
            .architecture
            .as_ref()
            .is_some_and(|arch| supports(&arch.input_modalities, "image"));
        Classifier {
            id: self.id,
            context_window,
            runtime_context_window,
            decisions,
            text_output,
            image_input,
            presentation,
        }
    }
}

#[derive(Default, Deserialize, Serialize)]
struct Presentation<L = String> {
    rank: Option<u8>,
    label: Option<L>,
}

impl<L> Presentation<L> {
    fn named(rank: u8, label: L) -> Self {
        Self {
            rank: Some(rank),
            label: Some(label),
        }
    }
}

impl Presentation<Arc<str>> {
    fn related_preset(rank: u8, label: &Arc<str>, budget: &mut usize) -> Self {
        let Some(remaining) = budget.checked_sub(label.len()) else {
            return Self::named(rank, "hf cache".into());
        };
        *budget = remaining;
        Self::named(rank, Arc::clone(label))
    }
}

struct PresetRepo {
    label: Arc<str>,
    repo: String,
}

impl PresetRepo {
    fn contains(&self, id: &str) -> bool {
        if self.repo.contains(':') {
            id == self.repo
        } else {
            id.strip_prefix(&self.repo)
                .is_some_and(|tail| tail.starts_with(':'))
        }
    }
}

fn classify_sources(models: &[Model]) -> Vec<Presentation<Arc<str>>> {
    let preset_repos = |flag, prefix| {
        models
            .iter()
            .filter(|model| model.source.as_deref() == Some("preset"))
            .flat_map(|model| {
                let mut label = None;
                model
                    .status
                    .args
                    .windows(2)
                    .filter(move |args| args[0] == flag)
                    .map(move |args| PresetRepo {
                        label: Arc::clone(label.get_or_insert_with(|| {
                            format!("{prefix} {}", model.id).into()
                        })),
                        repo: args[1].to_lowercase(),
                    })
            })
            .collect::<Vec<_>>()
    };
    let repos = preset_repos("--hf-repo", "hf cache · same repo as");
    let drafts = preset_repos("--hf-repo-draft", "hf cache · draft for");
    // A single preset can describe many cache rows. Keep the derived
    // presentation strings within the same byte budget as the catalog.
    let mut label_budget = RESPONSE_LIMIT;
    models
        .iter()
        .map(|model| match model.source.as_deref() {
            Some("preset") => Presentation::named(0, "preset".into()),
            Some("models_dir") => Presentation::named(0, "models-dir".into()),
            Some("cache") => {
                let id = model.id.to_lowercase();
                if let Some(repo) = repos.iter().find(|repo| repo.contains(&id)) {
                    Presentation::related_preset(2, &repo.label, &mut label_budget)
                } else if let Some(draft) = drafts.iter().find(|draft| draft.contains(&id)) {
                    Presentation::related_preset(3, &draft.label, &mut label_budget)
                } else {
                    Presentation::named(1, "hf cache".into())
                }
            }
            _ => Presentation {
                rank: Some(0),
                label: None,
            },
        })
        .collect()
}

#[derive(Deserialize, Serialize)]
struct Classifier {
    id: String,
    context_window: u32,
    runtime_context_window: Option<u32>,
    decisions: bool,
    #[serde(default)]
    text_output: bool,
    #[serde(default)]
    image_input: bool,
    #[serde(default)]
    presentation: Presentation,
}

impl Classifier {
    fn entry(self, root: &Url) -> Option<Entry> {
        let api = if self.decisions {
            Api::SystemOne
        } else {
            Api::LlamaCppClassifier
        };
        let (base, endpoint) = classifier_endpoints(root, api)?;
        Some(Entry {
            provider: "llama.cpp".into(),
            model: Configured {
                id: self.id,
                name: None,
                rank: self.presentation.rank.map(f64::from),
                label: self.presentation.label,
                api: Some(api),
                base_url: None,
                input: None,
                output: None,
                input_limits: None,
                context_window: Some(self.context_window),
                cost: Cost::default(),
                headers: Default::default(),
                compat: Default::default(),
            },
            api,
            base,
            endpoint,
            api_key: None,
            cloudflare_default: false,
            llama_root: Some(root.clone()),
        })
    }
}

pub(super) fn classifier_endpoints(root: &Url, api: Api) -> Option<(Url, Url)> {
    match api {
        Api::SystemOne => {
            let base = llama_cpp::endpoint(root, "v1");
            operation_endpoints(base.as_str(), api, false).ok()
        }
        Api::LlamaCppClassifier => Some((root.clone(), llama_cpp::endpoint(root, api.route()))),
        _ => None,
    }
}

fn server_root(server: &str) -> Option<Url> {
    operation_endpoints(server.trim(), Api::LlamaCppClassifier, false)
        .ok()
        .map(|(root, _)| root)
}

pub(super) fn configured_server(
    keys: &Keys,
    env: impl Fn(&str) -> Option<String>,
) -> Option<(Url, Option<Credential>)> {
    let environment_url = env("LLAMA_BASE_URL").filter(|url| !url.trim().is_empty());
    let environment_root = environment_url.as_deref().and_then(server_root);
    let environment_key = || {
        env("LLAMA_API_KEY")
            .filter(|key| !key.is_empty())
            .map(|key| {
                if valid_key(&key) {
                    Credential::Literal(key)
                } else {
                    Credential::Invalid
                }
            })
    };
    if let Some((server, bound_endpoint, key)) = keys.llama_server() {
        let root = server_root(server)?;
        if let Some(bound_endpoint) = bound_endpoint
            && server_root(bound_endpoint).as_ref() != Some(&root)
        {
            return None;
        }
        let key = key.cloned().or_else(|| {
            if environment_url.is_none() || environment_root.as_ref() == Some(&root) {
                environment_key()
            } else {
                None
            }
        });
        return Some((root, key));
    }
    Some((environment_root?, environment_key()))
}

pub(super) struct RouterModels<'a> {
    client: &'a Client,
    endpoint: Url,
    key: Option<&'a str>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LoadStatus {
    Loaded,
    Unloaded,
    Pending,
}

impl<'a> RouterModels<'a> {
    pub(super) fn new(client: &'a Client, root: &Url, key: Option<&'a str>) -> Self {
        Self {
            client,
            endpoint: llama_cpp::endpoint(root, "models"),
            key,
        }
    }

    async fn list(&self, timeout: Duration) -> Result<Models> {
        let request = router_request(self.client.get(self.endpoint.clone()), self.key)?;
        read_json(request.timeout(timeout)).await
    }

    pub(super) async fn status(&self) -> Result<Vec<LlamaRouterModelStatus>> {
        let models = self.list(TIMEOUT).await?;
        let sources = classify_sources(&models.data);
        let mut rows: Vec<_> = models.data.into_iter().zip(sources).collect();
        sort_models(&mut rows);
        Ok(rows
            .into_iter()
            .map(|(model, source)| {
                let action = if model.is_loaded() {
                    Some(LlamaRouterAction::Unload)
                } else if model.status.value == "unloaded" {
                    Some(LlamaRouterAction::Load)
                } else {
                    None
                };
                LlamaRouterModelStatus {
                    id: model.id,
                    status: if model.status.failed {
                        format!("{} (failed)", model.status.value)
                    } else {
                        model.status.value
                    },
                    source: source.label,
                    action,
                }
            })
            .collect())
    }

    pub(super) async fn change_and_wait(
        &self,
        action: LlamaRouterAction,
        id: &str,
        timeout: Duration,
    ) -> Result<()> {
        use LlamaRouterAction::{Load, Unload};

        let route = match action {
            Load => "load",
            Unload => "unload",
        };
        let request_timeout = timeout.min(Duration::from_secs(15));
        let request = self.client.post(llama_cpp::endpoint(&self.endpoint, route));
        let request = router_request(request, self.key)?
            .timeout(request_timeout)
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&json!({ "model": id }))?);
        let (events, observed) = tokio::sync::watch::channel(LoadStatus::Pending);

        let wait = async {
            checked_response(request).await?;
            loop {
                let models = self.list(request_timeout).await?;
                let target = models.data.iter().find(|model| model.id == id);
                match action {
                    Unload => {
                        if target.is_none_or(|model| model.status.value == "unloaded") {
                            return Ok(());
                        }
                    }
                    Load => {
                        let event = *observed.borrow();
                        if target.is_some_and(|model| model.status.value == "loaded")
                            || (target.is_none() && event == LoadStatus::Loaded)
                        {
                            return Ok(());
                        }
                        if target.is_some_and(|model| model.status.failed)
                            || event == LoadStatus::Unloaded
                        {
                            let message =
                                target.and_then(|model| model.status.exit_code).map_or_else(
                                    || "llama.cpp model failed to load".into(),
                                    |code| format!("llama.cpp model exited with code {code}"),
                                );
                            return Err(Error::Model(message));
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(if action == Load {
                    250
                } else {
                    100
                }))
                .await;
            }
        };
        tokio::time::timeout(timeout, async {
            tokio::pin!(wait);
            tokio::select! {
                biased;
                _ = self.watch_load(id, &events), if action == Load => wait.await,
                result = &mut wait => result,
            }
        })
        .await
        .map_err(|_| {
            Error::Model(
                "llama.cpp router operation timed out. The router may still finish the request."
                    .into(),
            )
        })?
    }

    async fn watch_load(
        &self,
        id: &str,
        observed: &tokio::sync::watch::Sender<LoadStatus>,
    ) -> Result<()> {
        let endpoint = llama_cpp::endpoint(&self.endpoint, "sse");
        let response =
            checked_response(router_request(self.client.get(endpoint), self.key)?).await?;
        let mut bytes = 0usize;
        let mut events = response
            .bytes_stream()
            .take_while(|chunk| {
                bytes += chunk.as_ref().map_or(0, |bytes| bytes.len());
                std::future::ready(bytes <= RESPONSE_LIMIT)
            })
            .eventsource();
        while let Some(Ok(event)) = events.next().await {
            let Ok(payload) = serde_json::from_str::<Value>(&event.data) else {
                continue;
            };
            if payload["model"].as_str() != Some(id)
                || !matches!(
                    payload["event"].as_str(),
                    Some("model_status" | "status_change")
                )
            {
                continue;
            }
            if let Some(status) = payload["data"]["status"].as_str() {
                observed.send_replace(match status {
                    "loaded" => LoadStatus::Loaded,
                    "unloaded" => LoadStatus::Unloaded,
                    _ => LoadStatus::Pending,
                });
            }
        }
        Ok(())
    }
}

pub(super) async fn catalogue(
    client: Option<&Client>,
    root: &Url,
    key: Option<&str>,
    cache: PathBuf,
) -> Vec<Entry> {
    router_models(client, root, key, cache, LlamaCachePolicy::ReadWrite)
        .await
        .into_iter()
        .filter_map(|model| model.entry(root))
        .collect()
}

pub(super) async fn chat_catalogue(
    client: Option<&Client>,
    root: &Url,
    key: Option<&str>,
    cache: PathBuf,
    cache_policy: LlamaCachePolicy,
) -> Vec<super::LlamaChatModel> {
    router_models(client, root, key, cache, cache_policy)
        .await
        .into_iter()
        .filter(|model| !model.decisions || model.text_output)
        .map(|model| super::LlamaChatModel {
            id: model.id,
            context_window: model.context_window,
            images: model.image_input,
            rank: model.presentation.rank,
            label: model.presentation.label,
        })
        .collect()
}

async fn router_models(
    client: Option<&Client>,
    root: &Url,
    key: Option<&str>,
    cache: PathBuf,
    cache_policy: LlamaCachePolicy,
) -> Vec<Classifier> {
    if key.is_some_and(|key| !valid_key(key)) {
        return Vec::new();
    }
    let mut fingerprint = Sha256::new();
    fingerprint.update(b"pi-rs llama classifier catalog v1\0");
    fingerprint.update(root.as_str());
    fingerprint.update([0]);
    fingerprint.update(key.unwrap_or_default());
    let scope = format!("{:x}", fingerprint.finalize());
    let stored = cached(&cache, &scope).await.unwrap_or_default();
    let refreshed = match client {
        Some(client) => discover(client, root, key, &stored).await,
        None => None,
    };
    let classifiers = match refreshed {
        Some(classifiers) => {
            if matches!(cache_policy, LlamaCachePolicy::ReadWrite) {
                let value = json!({ "scope": scope, "models": classifiers });
                let _ =
                    tokio::task::spawn_blocking(move || crate::config::write_json(&cache, &value))
                        .await;
            }
            classifiers
        }
        None => stored,
    };
    let mut seen = BTreeSet::new();
    classifiers
        .into_iter()
        .filter(|model| !model.id.trim().is_empty() && model.id.len() <= 256)
        .filter(|model| model.context_window > 0)
        .filter(|model| seen.insert(model.id.clone()))
        .collect()
}

async fn cached(cache: &std::path::Path, scope: &str) -> Option<Vec<Classifier>> {
    #[derive(Deserialize)]
    struct Snapshot {
        scope: String,
        models: Vec<Classifier>,
    }
    let file = tokio::fs::File::open(cache).await.ok()?;
    let mut bytes = Vec::new();
    file.take((RESPONSE_LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    if bytes.len() > RESPONSE_LIMIT {
        return None;
    }
    let snapshot = serde_json::from_slice::<Snapshot>(&bytes).ok()?;
    (snapshot.scope == scope).then_some(snapshot.models)
}

async fn discover(
    client: &Client,
    root: &Url,
    key: Option<&str>,
    stored: &[Classifier],
) -> Option<Vec<Classifier>> {
    let models = get_json::<Models>(client, root, "models", key).await.ok()?;
    let autoload = if models
        .data
        .iter()
        .any(|model| model.status.value == "unloaded")
    {
        get_json::<Value>(client, root, "props", key)
            .await
            .ok()
            .is_some_and(|props| props["models_autoload"] == true)
    } else {
        false
    };
    let cached_models: BTreeMap<_, _> = stored
        .iter()
        .map(|model| (model.id.as_str(), model))
        .collect();
    let sources = classify_sources(&models.data);
    let mut selectable: Vec<_> = models
        .data
        .into_iter()
        .zip(sources)
        .filter(|(model, _)| model.selectable(autoload))
        .collect();
    sort_models(&mut selectable);
    Some(
        selectable
            .into_iter()
            .map(|(model, presentation)| {
                let cached = cached_models.get(model.id.as_str()).copied();
                model.classifier(
                    cached,
                    Presentation {
                        rank: presentation.rank,
                        label: presentation.label.as_deref().map(str::to_owned),
                    },
                )
            })
            .collect(),
    )
}

fn sort_models<L>(models: &mut [(Model, Presentation<L>)]) {
    let locale = crate::locale::select(|name| std::env::var(name).ok());
    let collator = crate::locale::collator(&locale).ok();
    models.sort_by(|(left, left_source), (right, right_source)| {
        right
            .is_loaded()
            .cmp(&left.is_loaded())
            .then_with(|| left_source.rank.cmp(&right_source.rank))
            .then_with(|| {
                collator.as_ref().map_or_else(
                    || left.id.cmp(&right.id),
                    |collator| collator.compare(&left.id, &right.id),
                )
            })
    });
}

async fn get_json<T: serde::de::DeserializeOwned>(
    client: &Client,
    root: &Url,
    route: &str,
    key: Option<&str>,
) -> Result<T> {
    let request = router_request(client.get(llama_cpp::endpoint(root, route)), key)?;
    read_json(request.timeout(TIMEOUT)).await
}

fn router_request(request: RequestBuilder, key: Option<&str>) -> Result<RequestBuilder> {
    match key {
        Some(key) if !valid_key(key) => Err(Error::Config("Invalid llama.cpp credential".into())),
        Some(key) => Ok(request.bearer_auth(key)),
        None => Ok(request),
    }
}

fn request_error(error: reqwest::Error) -> Error {
    if error.is_timeout() {
        Error::Model("llama.cpp router request timed out".into())
    } else {
        Error::Model("Could not read the llama.cpp router response".into())
    }
}

async fn checked_response(request: RequestBuilder) -> Result<Response> {
    let response = request.send().await.map_err(request_error)?;
    if !response.status().is_success() {
        return Err(Error::Model(format!(
            "llama.cpp router returned HTTP {}",
            response.status().as_u16()
        )));
    }
    Ok(response)
}

async fn read_json<T: serde::de::DeserializeOwned>(request: RequestBuilder) -> Result<T> {
    let mut response = checked_response(request).await?;
    let oversized = || Error::Model("llama.cpp router response exceeded the size limit".into());
    if response
        .content_length()
        .is_some_and(|size| size > RESPONSE_LIMIT as u64)
    {
        return Err(oversized());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(request_error)? {
        if body.len() + chunk.len() > RESPONSE_LIMIT {
            return Err(oversized());
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body)
        .map_err(|_| Error::Model("Server did not return a llama.cpp router catalog".into()))
}

#[cfg(test)]
mod tests {
    #[test]
    fn repeated_preset_labels_use_the_source_label_budget() {
        let label: Arc<str> = "hf cache · same repo as example".into();
        let mut budget = label.len();

        let first = super::Presentation::related_preset(2, &label, &mut budget);
        assert_eq!(first.label.as_deref(), Some(label.as_ref()));
        assert_eq!(budget, 0);

        let later = super::Presentation::related_preset(2, &label, &mut budget);
        assert_eq!(later.label.as_deref(), Some("hf cache"));
        assert_eq!(later.rank, Some(2));
    }

    use super::*;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[test]
    fn related_cache_rows_share_preset_source_labels() {
        let preset = "large-preset".repeat(2_048);
        let models: Models = serde_json::from_value(json!({"data": [
            {"id":preset,"source":"preset","status":{"value":"unloaded","args":[
                "--hf-repo","org/one","--hf-repo","org/two","--hf-repo-draft","org/draft",
            ]}},
            {"id":"org/one:q4","source":"cache","status":{"value":"unloaded"}},
            {"id":"org/two:q8","source":"cache","status":{"value":"unloaded"}},
            {"id":"org/draft:q4","source":"cache","status":{"value":"unloaded"}},
            {"id":"org/draft:q8","source":"cache","status":{"value":"unloaded"}},
        ]}))
        .unwrap();
        let sources = classify_sources(&models.data);

        for (first, second, prefix) in [
            (1, 2, "hf cache · same repo as"),
            (3, 4, "hf cache · draft for"),
        ] {
            let first = sources[first].label.as_ref().unwrap();
            let second = sources[second].label.as_ref().unwrap();
            assert_eq!(first.as_ref(), format!("{prefix} {preset}"));
            assert!(Arc::ptr_eq(first, second));
        }
    }

    #[test]
    fn saved_router_credential_overrides_environment_without_crossing_endpoints() {
        let env = |name: &str| match name {
            "LLAMA_BASE_URL" => Some("https://env.example/v1".into()),
            "LLAMA_API_KEY" => Some("env-key".into()),
            _ => None,
        };
        let login = |key: Option<&str>, endpoint: Option<&str>| {
            let mut entry = json!({"type":"api_key","env":{"LLAMA_BASE_URL":"https://saved.example/prefix/v1/"}});
            if let Some(key) = key {
                entry["key"] = json!(key);
            }
            if let Some(endpoint) = endpoint {
                entry["endpoint"] = json!(endpoint);
            }
            Keys::parse(&json!({"llama.cpp":entry}))
        };
        let keys = login(Some("saved-key"), Some("https://saved.example/prefix"));
        let (root, key) = configured_server(&keys, env).unwrap();
        assert_eq!(root.as_str(), "https://saved.example/prefix");
        assert!(matches!(key, Some(Credential::Literal(key)) if key == "saved-key"));

        let keys = login(None, None);
        let (root, key) = configured_server(&keys, env).unwrap();
        assert_eq!(root.as_str(), "https://saved.example/prefix");
        assert!(key.is_none());

        let mismatched = login(Some("saved-key"), Some("https://other.example/prefix"));
        assert!(configured_server(&mismatched, env).is_none());

        let (root, key) = configured_server(&Keys::default(), env).unwrap();
        assert_eq!(root.as_str(), "https://env.example/");
        assert!(matches!(key, Some(Credential::Literal(key)) if key == "env-key"));
    }

    #[tokio::test]
    async fn router_change_times_out_while_successful_polls_remain_nonterminal() {
        use clap::Parser;
        use std::io::ErrorKind::{ConnectionAborted, ConnectionReset};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let root = Url::parse(&format!("http://{address}/prefix")).unwrap();
        let (done, mut finished) = tokio::sync::oneshot::channel();
        let fixture = tokio::spawn(async move {
            let mut requests = 0;
            loop {
                let (stream, _) = tokio::select! {
                    _ = &mut finished => return requests,
                    connection = listener.accept() => connection.unwrap(),
                };
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                // The deadline can drop a later poll between connect and its first byte.
                // Keep serving the refresh without counting that socket as a request.
                match stream.read_line(&mut line).await {
                    Ok(0) if requests >= 2 => continue,
                    Err(error)
                        if requests >= 2
                            && line.is_empty()
                            && matches!(error.kind(), ConnectionAborted | ConnectionReset) =>
                    {
                        continue;
                    }
                    result => assert_ne!(result.unwrap(), 0),
                }
                let (route, response) = if requests == 0 {
                    ("POST /prefix/models/unload HTTP/1.1", r#"{"success":true}"#)
                } else {
                    (
                        "GET /prefix/models HTTP/1.1",
                        r#"{"data":[{"id":"fixture-model","status":{"value":"loaded"}}]}"#,
                    )
                };
                assert_eq!(line.trim_end(), route);
                let mut length = 0;
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = value.trim().parse().unwrap();
                    }
                }
                if requests == 0 {
                    let mut body = vec![0; length];
                    stream.read_exact(&mut body).await.unwrap();
                    assert_eq!(
                        serde_json::from_slice::<Value>(&body).unwrap(),
                        json!({"model":"fixture-model"})
                    );
                }
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                            response.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                requests += 1;
                if requests == 2 {
                    // Exercise a poll cancelled after connect, before its GET reaches the router.
                    drop(tokio::net::TcpStream::connect(address).await.unwrap());
                }
            }
        });

        let args = crate::Cli::parse_from(["pi", "--model-timeout-secs", "1"]);
        let router = super::super::LlamaRouter {
            root,
            credential: None,
        };
        let catalog = tokio::time::timeout(
            Duration::from_secs(4),
            router.catalog(&args, Some((LlamaRouterAction::Unload, "fixture-model"))),
        )
        .await
        .expect("configured operation timeout did not stop polling")
        .unwrap();
        done.send(()).unwrap();
        assert!(fixture.await.unwrap() >= 3, "expected a poll and a refresh");
        let feedback = catalog.feedback.unwrap().unwrap_err().to_string();
        assert!(feedback.contains("router operation timed out"), "{feedback}");
        assert!(feedback.contains("may still finish"), "{feedback}");
        assert_eq!(catalog.rows[0].id, "fixture-model");
        assert_eq!(catalog.rows[0].status, "loaded");
    }

    #[tokio::test]
    async fn selects_router_models_and_restores_the_matching_cached_catalog() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let models = json!({"data":[
            {"id":"chat","status":{"value":"loaded","args":["-c","4096"]},"meta":{"n_ctx":8192}},
            {"id":"decision","status":{"value":"sleeping"},"architecture":{"output_modalities":["decisions"]}},
            {"id":"preset","source":"preset","status":{"value":"unloaded","args":["--ctx-size","2048"]}},
            {"id":"failed","source":"preset","status":{"value":"unloaded","failed":true}},
            {"id":"draft/repo:q4","source":"cache","status":{"value":"unloaded"}},
            {"id":"base/repo:other","source":"cache","status":{"value":"unloaded"}},
            {"id":"downloaded","source":"cache","status":{"value":"unloaded"}},
            {"id":"local","source":"models_dir","status":{"value":"unloaded"}},
            {"id":"base/repo:q8","source":"cache","status":{"value":"unloaded"}},
            {"id":"not-loaded","source":"preset","status":{"value":"unloaded","failed":true,
                       "args":["--hf-repo","BASE/REPO:q8","--hf-repo-draft","Draft/Repo"]}},
            {"id":"loading","status":{"value":"loading"}},
        ]});
        let fixture = tokio::spawn(async move {
            for (route, status, response) in [
                ("/prefix/models", "200 OK", models.clone()),
                ("/prefix/props", "200 OK", json!({"models_autoload":true})),
                ("/prefix/models", "503 Unavailable", json!({})),
                ("/prefix/models", "200 OK", models),
                ("/prefix/props", "503 Unavailable", json!({})),
                (
                    "/prefix/models",
                    "200 OK",
                    json!({"data":[
                        {"id":"chat","status":{"value":"sleeping"},"meta":{"n_ctx_train":4096}},
                        {"id":"decision","status":{"value":"sleeping"},
                            "architecture":{"output_modalities":["decisions"]},
                            "meta":{"n_ctx_train":16384}},
                    ]}),
                ),
                ("/prefix/models", "200 OK", json!({"data":[]})),
            ] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                assert_eq!(line, format!("GET {route} HTTP/1.1\r\n"));
                let mut authorized = false;
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    authorized |= line
                        .trim()
                        .eq_ignore_ascii_case("authorization: Bearer fixture");
                }
                assert!(authorized);
                let response = response.to_string();
                stream
                    .write_all(format!(
                        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                        response.len()
                    ).as_bytes())
                    .await
                    .unwrap();
            }
        });
        let client = Client::builder().no_proxy().build().unwrap();
        let home = tempfile::tempdir().unwrap();
        let cache = home.path().join("llama-classifiers.json");
        let root = server_root(&format!("http://{address}/prefix/v1/")).unwrap();
        let entries = catalogue(Some(&client), &root, Some("fixture"), cache.clone()).await;
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.model.id.as_str())
                .collect::<Vec<_>>(),
            [
                "chat",
                "decision",
                "local",
                "preset",
                "base/repo:other",
                "downloaded",
                "base/repo:q8",
                "draft/repo:q4"
            ]
        );
        assert_eq!(entries[0].endpoint.path(), "/prefix/completion");
        assert_eq!(entries[0].model.context_window, Some(8192));
        assert_eq!(entries[1].endpoint.path(), "/prefix/v1/systemone");
        assert!(matches!(entries[1].api, Api::SystemOne));
        assert!(entries[1].allows_keyless(&Keys::default()));
        assert_eq!(entries[3].model.context_window, Some(2048));
        let expected = entries.iter().map(Entry::descriptor).collect::<Vec<_>>();
        assert_eq!(expected[0]["rank"], 0.0);
        assert!(expected[0].get("label").is_none());
        assert_eq!(expected[2]["label"], "models-dir");
        assert_eq!(expected[3]["label"], "preset");
        assert_eq!(expected[4]["label"], "hf cache");
        assert_eq!(expected[5]["rank"], 1.0);
        assert_eq!(expected[6]["rank"], 2.0);
        assert_eq!(expected[6]["label"], "hf cache · same repo as not-loaded");
        assert_eq!(expected[7]["rank"], 3.0);
        assert_eq!(expected[7]["label"], "hf cache · draft for not-loaded");
        for connection in [None, Some(&client)] {
            let restored = catalogue(connection, &root, Some("fixture"), cache.clone()).await;
            assert_eq!(
                restored.iter().map(Entry::descriptor).collect::<Vec<_>>(),
                expected
            );
            assert_eq!(restored[1].endpoint, entries[1].endpoint);
        }
        let saved = tokio::fs::read_to_string(&cache).await.unwrap();
        assert!(!saved.contains("fixture"));
        assert!(!saved.contains(root.as_str()));
        assert!(
            catalogue(None, &root, Some("other"), cache.clone())
                .await
                .is_empty()
        );
        let different_root = server_root(&format!("http://{address}/other/v1/")).unwrap();
        assert!(
            catalogue(None, &different_root, Some("fixture"), cache.clone())
                .await
                .is_empty()
        );
        for connection in [Some(&client), None] {
            let restored = catalogue(connection, &root, Some("fixture"), cache.clone()).await;
            assert_eq!(
                restored
                    .iter()
                    .map(|entry| entry.model.id.as_str())
                    .collect::<Vec<_>>(),
                ["chat", "decision"]
            );
        }
        let updated = catalogue(Some(&client), &root, Some("fixture"), cache.clone()).await;
        assert_eq!(updated.len(), 2);
        assert_eq!(updated[0].model.id, "chat");
        assert_eq!(updated[0].model.context_window, Some(8192));
        assert_eq!(updated[1].model.context_window, Some(16384));
        assert!(
            catalogue(Some(&client), &root, Some("fixture"), cache.clone())
                .await
                .is_empty()
        );
        assert!(
            catalogue(None, &root, Some("fixture"), cache)
                .await
                .is_empty()
        );
        fixture.await.unwrap();
    }
}
