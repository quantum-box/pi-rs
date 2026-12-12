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

enum PriorQuantization {
    Incomplete,
    Existing,
}

type PreviousQuantizations = BTreeMap<String, PriorQuantization>;

impl Models {
    fn previous_quantizations(&self, id: &str) -> PreviousQuantizations {
        let mut previous = PreviousQuantizations::new();
        for model in &self.data {
            let Some(tag) = model.quantization_for(id) else {
                continue;
            };
            let tag = tag.to_ascii_uppercase();
            let cached = model.source.as_deref() == Some("cache");
            if cached && model.status.value == "incomplete" {
                previous.entry(tag).or_insert(PriorQuantization::Incomplete);
            } else if !id.contains(':')
                || (cached && !model.status.failed && model.download_complete())
            {
                // A bare request does not identify the tag. An already active
                // sibling could finish independently of this request.
                previous.insert(tag, PriorQuantization::Existing);
            }
        }
        previous
    }

    fn has_new_completed_quantization(&self, id: &str, previous: &PreviousQuantizations) -> bool {
        let mut candidates = self.data.iter().filter(|model| {
            let Some(tag) = model.quantization_for(id) else {
                return false;
            };
            model.source.as_deref() == Some("cache")
                && match previous.get(&tag.to_ascii_uppercase()) {
                    None => true,
                    Some(PriorQuantization::Incomplete) => model.status.value != "incomplete",
                    Some(PriorQuantization::Existing) => false,
                }
        });
        candidates
            .next()
            .is_some_and(|model| !model.status.failed && model.download_complete())
            && candidates.next().is_none()
    }
}

#[derive(Deserialize)]
struct Model {
    id: String,
    status: Status,
    progress: Option<Value>,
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

    fn download_complete(&self) -> bool {
        matches!(
            self.status.value.as_str(),
            "unloaded" | "loaded" | "sleeping"
        )
    }

    fn quantization_for(&self, id: &str) -> Option<&str> {
        let (repo, tag) = self.id.split_once(':')?;
        if tag.is_empty() {
            return None;
        }
        // llama.cpp uppercases the quantization when it lists a cached GGUF.
        match id.split_once(':') {
            Some((repository, quantization))
                if repo == repository && tag.eq_ignore_ascii_case(quantization) =>
            {
                Some(tag)
            }
            None if repo == id => Some(tag),
            _ => None,
        }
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
                        label: Arc::clone(
                            label.get_or_insert_with(|| format!("{prefix} {}", model.id).into()),
                        ),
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

    async fn list(&self, timeout: Duration, reload: bool) -> Result<Models> {
        let mut endpoint = self.endpoint.clone();
        if reload {
            endpoint.query_pairs_mut().append_pair("reload", "1");
        }
        let request = router_request(self.client.get(endpoint), self.key)?;
        read_json(request.timeout(timeout)).await
    }

    pub(super) async fn status(&self, reload: bool) -> Result<Vec<LlamaRouterModelStatus>> {
        let models = self.list(TIMEOUT, reload).await?;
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
        let (events, observed) = tokio::sync::watch::channel(LoadStatus::Pending);
        let watcher = self.watch_model(id, |payload| {
            if matches!(
                payload["event"].as_str(),
                Some("model_status" | "status_change")
            ) && let Some(status) = payload["data"]["status"].as_str()
            {
                events.send_replace(match status {
                    "loaded" => LoadStatus::Loaded,
                    "unloaded" => LoadStatus::Unloaded,
                    _ => LoadStatus::Pending,
                });
            }
        });

        let wait = async {
            self.post(
                llama_cpp::endpoint(&self.endpoint, route),
                id,
                request_timeout,
            )
            .await?;
            loop {
                let models = self.list(request_timeout, false).await?;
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
                _ = watcher, if action == Load => wait.await,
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

    async fn post(&self, endpoint: Url, id: &str, timeout: Duration) -> Result<()> {
        let request = router_request(self.client.post(endpoint), self.key)?
            .timeout(timeout)
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&json!({ "model": id }))?);
        checked_response(request).await?;
        Ok(())
    }

    pub(super) async fn download_and_wait(
        &self,
        id: &str,
        timeout: Duration,
        mut stop: tokio::sync::oneshot::Receiver<()>,
        progress: &tokio::sync::watch::Sender<String>,
    ) -> Result<DownloadOutcome> {
        // The start response does not include the resolved quantization. A
        // cached sibling present before POST is not evidence of completion.
        let previous = self.list(timeout, false).await?.previous_quantizations(id);
        let (events, observed) = tokio::sync::watch::channel(DownloadEvents::default());
        let watcher = self.watch_model(id, |payload| {
            let terminal = match payload["event"].as_str() {
                Some("download_finished") => DownloadEvent::Finished,
                Some("download_failed") if payload["data"]["stopped"].as_bool() == Some(true) => {
                    DownloadEvent::Stopped
                }
                Some("download_failed") => DownloadEvent::Failed,
                Some("download_progress") => {
                    events.send_modify(|event| event.started = true);
                    download_progress(&payload["data"], progress);
                    return;
                }
                _ => return,
            };
            events.send_modify(|event| event.terminal = Some(terminal));
        });

        let wait = async {
            self.post(self.endpoint.clone(), id, timeout).await?;
            let polling = async {
                let mut polls = 0;
                let mut saw_downloading = false;
                loop {
                    let models = self.list(timeout, false).await?;
                    polls += 1;
                    let target = models.data.iter().find(|model| model.id == id);
                    let event = *observed.borrow();
                    let downloading =
                        target.is_some_and(|model| model.status.value == "downloading");
                    if let Some(outcome) = event.outcome(target)?
                        && (outcome != DownloadOutcome::Downloaded || !downloading)
                    {
                        return Ok(outcome);
                    }
                    if let Some(model) = target {
                        let observed_download = event.started || saw_downloading || polls >= 2;
                        match model.status.value.as_str() {
                            "downloading" => {
                                saw_downloading = true;
                                if let Some(value) = &model.progress {
                                    download_progress(value, progress);
                                }
                            }
                            "incomplete" if observed_download => {
                                return Ok(DownloadOutcome::Incomplete);
                            }
                            _ if observed_download && model.download_complete() => {
                                return Ok(DownloadOutcome::Downloaded);
                            }
                            _ => {}
                        }
                    } else if models.has_new_completed_quantization(id, &previous) {
                        return Ok(DownloadOutcome::Downloaded);
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            };
            tokio::pin!(polling);
            tokio::select! {
                biased;
                result = &mut polling => result,
                result = &mut stop => {
                    if result.is_err() {
                        return polling.await;
                    }
                    tokio::time::timeout(timeout, self.pause_download(id, timeout, &observed, &previous))
                        .await
                        .map_err(|_| Error::Model("Timed out stopping the llama.cpp download".into()))?
                }
            }
        };
        tokio::pin!(wait);
        tokio::select! {
            biased;
            _ = watcher => wait.await,
            result = &mut wait => result,
        }
    }

    async fn pause_download(
        &self,
        id: &str,
        timeout: Duration,
        events: &tokio::sync::watch::Receiver<DownloadEvents>,
        previous: &PreviousQuantizations,
    ) -> Result<DownloadOutcome> {
        let models = self.list(timeout, false).await?;
        let target = models.data.iter().find(|model| model.id == id);
        if let Some(outcome) = events.borrow().outcome(target)? {
            return Ok(outcome);
        }
        match target.map(|model| model.status.value.as_str()) {
            Some("downloading") => {}
            Some("incomplete") => return Ok(DownloadOutcome::Incomplete),
            _ if target.is_some_and(Model::download_complete)
                || (target.is_none() && models.has_new_completed_quantization(id, previous)) =>
            {
                return Ok(DownloadOutcome::Downloaded);
            }
            _ => {
                return Err(Error::Model(
                    "No active download for the exact model ID".into(),
                ));
            }
        }
        // The unload endpoint can resolve aliases. Send this POST only for an
        // exact catalog ID that a fresh read still reports as downloading.
        self.post(llama_cpp::endpoint(&self.endpoint, "unload"), id, timeout)
            .await?;
        loop {
            let models = self.list(timeout, false).await?;
            let target = models.data.iter().find(|model| model.id == id);
            if let Some(outcome) = events.borrow().outcome(target)? {
                return Ok(outcome);
            }
            if let Some(model) = target {
                if model.status.value == "incomplete" {
                    return Ok(DownloadOutcome::Stopped);
                }
                if model.download_complete() {
                    return Ok(DownloadOutcome::Downloaded);
                }
            } else if models.has_new_completed_quantization(id, previous) {
                return Ok(DownloadOutcome::Downloaded);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn watch_model(&self, id: &str, mut on_event: impl FnMut(&Value)) -> Result<()> {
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
            if payload["model"].as_str() == Some(id) {
                on_event(&payload);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum DownloadEvent {
    Finished,
    Failed,
    Stopped,
}

#[derive(Clone, Copy, Default)]
struct DownloadEvents {
    started: bool,
    terminal: Option<DownloadEvent>,
}

impl DownloadEvents {
    fn outcome(self, target: Option<&Model>) -> Result<Option<DownloadOutcome>> {
        if matches!(self.terminal, Some(DownloadEvent::Stopped)) {
            return Ok(Some(DownloadOutcome::Stopped));
        }
        if matches!(self.terminal, Some(DownloadEvent::Failed))
            || target.is_some_and(|model| model.status.failed)
        {
            return Err(Error::Model("llama.cpp download failed".into()));
        }
        Ok(matches!(self.terminal, Some(DownloadEvent::Finished))
            .then_some(DownloadOutcome::Downloaded))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum DownloadOutcome {
    Downloaded,
    Stopped,
    Incomplete,
}

fn download_progress(data: &Value, progress: &tokio::sync::watch::Sender<String>) {
    let files = data["progress"].as_object().or_else(|| data.as_object());
    let Some(files) = files else {
        return;
    };
    let (done, total) = files
        .values()
        .filter_map(|file| Some((file["done"].as_u64()?, file["total"].as_u64()?)))
        .fold((0_u64, 0_u64), |(done, total), (next_done, next_total)| {
            (
                done.saturating_add(next_done),
                total.saturating_add(next_total),
            )
        });
    if total > 0 {
        let percent = (100 * u128::from(done.min(total))) / u128::from(total);
        let update = format!("{percent}% · {done} / {total} bytes");
        progress.send_if_modified(|current| {
            if *current == update {
                return false;
            }
            *current = update;
            true
        });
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

    async fn download_request(
        listener: &tokio::net::TcpListener,
    ) -> (BufReader<tokio::net::TcpStream>, String, Option<Value>) {
        let (socket, _) = tokio::time::timeout(TIMEOUT, listener.accept())
            .await
            .expect("expected a router request")
            .unwrap();
        let mut stream = BufReader::new(socket);
        let mut request = String::new();
        stream.read_line(&mut request).await.unwrap();
        let mut line = String::new();
        let mut length = 0;
        let mut authorized = false;
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            authorized |= line
                .trim_end()
                .eq_ignore_ascii_case("authorization: Bearer fixture");
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        assert!(authorized);
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let body = (!body.is_empty()).then(|| serde_json::from_slice(&body).unwrap());
        (stream, request.trim_end().to_owned(), body)
    }

    async fn download_reply(
        mut stream: BufReader<tokio::net::TcpStream>,
        status: &str,
        body: &Value,
    ) {
        let body = body.to_string();
        stream
            .write_all(
                format!(
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len(),
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pauses_only_an_exact_downloading_id_and_accepts_incomplete_after_the_stop() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root =
            Url::parse(&format!("http://{}/router", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move {
            let get = "GET /router/models HTTP/1.1";
            let alias = json!({
                "id":"org/other", "aliases":["org/selected"], "status":{"value":"loaded"}
            });
            let row = |status| json!({"id":"org/selected","status":{"value":status}});
            let sibling = |quantization, status| {
                json!({
                    "id": format!("org/selected:{quantization}"),
                    "source":"cache",
                    "status":{"value":status}
                })
            };
            for (expected, expected_body, response) in [
                (get, None, json!({"data":[alias]})),
                (
                    get,
                    None,
                    json!({"data":[sibling("Q4_K_M", "downloading")]}),
                ),
                (get, None, json!({"data":[sibling("Q8_0", "unloaded")]})),
                (get, None, json!({"data":[sibling("Q4_K_M", "unloaded")]})),
                (get, None, json!({"data":[row("loaded")]})),
                (get, None, json!({"data":[row("incomplete")]})),
                (get, None, json!({"data":[row("downloading")]})),
                (
                    "POST /router/models/unload HTTP/1.1",
                    Some(json!({"model":"org/selected"})),
                    json!({}),
                ),
                (get, None, json!({"data":[row("incomplete")]})),
                (
                    get,
                    None,
                    json!({"data":[sibling("Q4_K_M", "downloading")]}),
                ),
                (get, None, json!({"data":[sibling("Q4_K_M", "unloaded")]})),
                (get, None, json!({"data":[sibling("Q4_K_M", "unloaded")]})),
            ] {
                let (stream, request, body) = download_request(&listener).await;
                assert_eq!((request.as_str(), body), (expected, expected_body));
                download_reply(stream, "200 OK", &response).await;
            }
        });
        let client = Client::builder().no_proxy().build().unwrap();
        let router = RouterModels::new(&client, &root, Some("fixture"));
        let (_events, observed) = tokio::sync::watch::channel(DownloadEvents::default());

        let previous = PreviousQuantizations::from([("Q8_0".into(), PriorQuantization::Existing)]);
        for _ in 0..3 {
            let result = router
                .pause_download("org/selected", TIMEOUT, &observed, &previous)
                .await;
            assert!(
                matches!(result, Err(Error::Model(message)) if message.contains("exact model ID"))
            );
        }
        for expected in [
            DownloadOutcome::Downloaded,
            DownloadOutcome::Downloaded,
            DownloadOutcome::Incomplete,
            DownloadOutcome::Stopped,
        ] {
            let result = router
                .pause_download("org/selected", TIMEOUT, &observed, &previous)
                .await
                .unwrap();
            assert_eq!(result, expected);
        }
        let explicit = "org/selected:q4_k_m";
        for before in [
            PreviousQuantizations::new(),
            PreviousQuantizations::from([("Q4_K_M".into(), PriorQuantization::Existing)]),
        ] {
            let result = router
                .pause_download(explicit, TIMEOUT, &observed, &before)
                .await;
            assert!(
                matches!(result, Err(Error::Model(message)) if message.contains("exact model ID"))
            );
        }
        assert_eq!(
            router
                .pause_download(explicit, TIMEOUT, &observed, &PreviousQuantizations::new())
                .await
                .unwrap(),
            DownloadOutcome::Downloaded
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn incomplete_download_without_sse_never_completes() {
        check_incomplete_download("org/selected", json!({"data":[]})).await;
    }

    #[tokio::test]
    async fn unchanged_uppercase_cache_without_sse_never_confirms_a_new_download() {
        let initial = json!({"data":[
            {"id":"org/selected:Q4_K_M","source":"cache","status":{"value":"unloaded"}}
        ]});
        check_incomplete_download("org/selected:q4_k_m", initial).await;
    }

    async fn check_incomplete_download(id: &'static str, initial: Value) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root =
            Url::parse(&format!("http://{}/router", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move {
            let (stream, request, body) = download_request(&listener).await;
            assert_eq!(
                (request.as_str(), body),
                ("GET /router/models HTTP/1.1", None)
            );
            download_reply(stream, "200 OK", &initial).await;
            let mut watch = download_request(&listener).await;
            let mut start = download_request(&listener).await;
            if watch.1.starts_with("POST ") {
                std::mem::swap(&mut watch, &mut start);
            }
            assert_eq!(
                (watch.1.as_str(), watch.2),
                ("GET /router/models/sse HTTP/1.1", None)
            );
            assert_eq!(
                (start.1.as_str(), start.2),
                ("POST /router/models HTTP/1.1", Some(json!({"model":id})))
            );
            download_reply(watch.0, "404 Not Found", &json!({})).await;
            download_reply(start.0, "200 OK", &json!({})).await;
            let incomplete = json!({"data":[
                {"id":id,"status":{"value":"incomplete"}},
                {"id":"org/other","status":{"value":"loaded"}}
            ]});
            let snapshots = if id.contains(':') {
                vec![&initial, &initial, &incomplete]
            } else {
                vec![&incomplete, &incomplete]
            };
            for snapshot in snapshots {
                let (stream, request, body) = download_request(&listener).await;
                assert_eq!(
                    (request.as_str(), body),
                    ("GET /router/models HTTP/1.1", None)
                );
                download_reply(stream, "200 OK", snapshot).await;
            }
        });
        let client = Client::builder().no_proxy().build().unwrap();
        let router = RouterModels::new(&client, &root, Some("fixture"));
        let (_stop, stopped) = tokio::sync::oneshot::channel();
        let (progress, _updates) = tokio::sync::watch::channel(String::new());
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            router.download_and_wait(id, TIMEOUT, stopped, &progress),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result, DownloadOutcome::Incomplete);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn polling_confirms_a_new_cached_quantization_after_sse_disconnects() {
        check_polled_download("org/selected", false).await;
    }

    #[tokio::test]
    async fn polling_confirms_a_resumed_bare_repository_after_sse_disconnects() {
        check_polled_download("org/selected", true).await;
    }

    #[tokio::test]
    async fn polling_matches_the_cached_uppercase_tag_after_sse_disconnects() {
        check_polled_download("org/selected:q4_k_m", false).await;
    }

    async fn check_polled_download(id: &'static str, resume: bool) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root =
            Url::parse(&format!("http://{}/router", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move {
            let sibling = json!({
                "id":"org/selected:Q8_0","source":"cache","status":{"value":"unloaded"}
            });
            let mut initial = json!({"data":[sibling.clone()]});
            if resume {
                initial["data"].as_array_mut().unwrap().push(json!({
                    "id":"org/selected:Q4_K_M","source":"cache","status":{"value":"incomplete"}
                }));
            }
            let (stream, request, body) = download_request(&listener).await;
            assert_eq!(
                (request.as_str(), body),
                ("GET /router/models HTTP/1.1", None)
            );
            download_reply(stream, "200 OK", &initial).await;

            let mut watch = download_request(&listener).await;
            let mut start = download_request(&listener).await;
            if watch.1.starts_with("POST ") {
                std::mem::swap(&mut watch, &mut start);
            }
            assert_eq!(
                (watch.1.as_str(), watch.2),
                ("GET /router/models/sse HTTP/1.1", None)
            );
            assert_eq!(
                (start.1.as_str(), start.2),
                ("POST /router/models HTTP/1.1", Some(json!({"model":id})))
            );
            // Deliver progress and close before sending a terminal event.
            let event = format!(
                "data: {}\n\n",
                json!({"model":id,"event":"download_progress","data":{}}),
            );
            watch.0.get_mut().write_all(format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{event}",
                event.len(),
            ).as_bytes()).await.unwrap();
            drop(watch.0);
            download_reply(start.0, "200 OK", &json!({"success":true})).await;

            for snapshot in [
                initial,
                json!({"data":[sibling.clone(), {
                    "id":"org/selected:Q4_K_M","source":"cache","status":{"value":"unloaded"}
                }, {
                    "id":id,"source":"cache","status":{"value":"downloading"},
                    "progress":{"weights-1":{"done":10,"total":30},"weights-2":{"done":26,"total":70}}
                }]}),
                json!({"data":[sibling, {
                    "id":"org/selected:Q4_K_M","source":"cache","status":{"value":"unloaded"}
                }]}),
            ] {
                let (stream, request, body) = download_request(&listener).await;
                assert_eq!(
                    (request.as_str(), body),
                    ("GET /router/models HTTP/1.1", None)
                );
                download_reply(stream, "200 OK", &snapshot).await;
            }
        });
        let client = Client::builder().no_proxy().build().unwrap();
        let router = RouterModels::new(&client, &root, Some("fixture"));
        let (_stop, stopped) = tokio::sync::oneshot::channel();
        let (progress, updates) = tokio::sync::watch::channel("Starting download…".into());
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            router.download_and_wait(id, TIMEOUT, stopped, &progress),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(outcome, DownloadOutcome::Downloaded);
        assert_eq!(updates.borrow().as_str(), "36% · 36 / 100 bytes");
        server.await.unwrap();
    }

    #[test]
    fn only_completed_cache_rows_can_match_quantization_casing() {
        let id = "org/selected:q4_k_m";
        let cached = "org/selected:Q4_K_M";
        let row = |id, source, status, failed| json!({"id":id,"source":source,"status":{"value":status,"failed":failed}});
        let complete = row(cached, "cache", "unloaded", false);
        for data in [
            vec![row("Org/selected:Q4_K_M", "cache", "unloaded", false)],
            vec![row("org/selected:Q8_0", "cache", "unloaded", false)],
            vec![row(cached, "preset", "unloaded", false)],
            vec![row(cached, "cache", "unloaded", true)],
            vec![row(cached, "cache", "downloading", false)],
            vec![row(cached, "cache", "incomplete", false)],
            vec![
                complete.clone(),
                row("org/selected:Q4_k_m", "cache", "loaded", false),
            ],
        ] {
            let models: Models = serde_json::from_value(json!({"data":data})).unwrap();
            assert!(!models.has_new_completed_quantization(id, &PreviousQuantizations::new()));
        }
        let models: Models = serde_json::from_value(json!({"data":[complete]})).unwrap();
        assert!(
            models.has_new_completed_quantization(
                "org/selected:Q4_k_M",
                &PreviousQuantizations::new()
            )
        );
        for (initial, expected) in [
            (complete, false),
            (row("org/selected:Q4_k_M", "cache", "loaded", false), false),
            (row(cached, "cache", "incomplete", false), true),
            (row(cached, "cache", "downloading", false), true),
            (row("org/selected:Q8_0", "cache", "unloaded", false), true),
        ] {
            let before: Models = serde_json::from_value(json!({"data":[initial]})).unwrap();
            assert_eq!(
                models.has_new_completed_quantization(id, &before.previous_quantizations(id)),
                expected
            );
        }
    }

    #[test]
    fn canonical_completion_requires_a_unique_new_completed_cache_row() {
        let row = |id, source, status, failed| json!({"id":id,"source":source,"status":{"value":status,"failed":failed}});
        let previous = PreviousQuantizations::from([("Q8_0".into(), PriorQuantization::Existing)]);
        let existing = row("org/selected:Q8_0", "cache", "unloaded", false);
        let completed = row("org/selected:Q4_K_M", "cache", "unloaded", false);
        for (data, expected) in [
            (vec![existing.clone()], false),
            (
                vec![row("org/selected-other:Q4", "cache", "unloaded", false)],
                false,
            ),
            (
                vec![row("org/selected:", "cache", "unloaded", false)],
                false,
            ),
            (
                vec![row("org/selected:Q4", "preset", "unloaded", false)],
                false,
            ),
            (
                vec![row("org/selected:Q4", "cache", "unloaded", true)],
                false,
            ),
            (
                vec![row("org/selected:Q4", "cache", "incomplete", false)],
                false,
            ),
            (
                vec![
                    completed.clone(),
                    row("org/selected:Q5", "cache", "unloaded", false),
                ],
                false,
            ),
            (
                vec![
                    completed.clone(),
                    row("org/selected:Q5", "cache", "downloading", false),
                ],
                false,
            ),
            (vec![completed, existing], true),
        ] {
            let models: Models = serde_json::from_value(json!({"data":data})).unwrap();
            assert_eq!(
                models.has_new_completed_quantization("org/selected", &previous),
                expected
            );
        }
    }

    #[test]
    fn bare_download_counts_a_resumed_tag_but_ignores_unchanged_partial_siblings() {
        let id = "org/selected";
        let row = |tag, status| {
            json!({
                "id":format!("{id}:{tag}"),"source":"cache","status":{"value":status}
            })
        };
        let partial = row("Q4_K_M", "incomplete");
        let before: Models = serde_json::from_value(json!({"data":[
            partial, row("Q8_0", "downloading"), row("q6_k", "unloaded")
        ]}))
        .unwrap();
        let previous = before.previous_quantizations(id);
        let completed = row("Q4_K_M", "unloaded");
        let fresh = row("Q5_K_M", "loaded");
        for (data, expected) in [
            (vec![partial.clone()], false),
            (vec![row("Q8_0", "unloaded")], false),
            (vec![row("Q6_K", "unloaded")], false),
            (vec![row("Q4_K_M", "downloading")], false),
            (vec![completed.clone()], true),
            (vec![partial, fresh.clone()], true),
            (vec![completed, fresh], false),
        ] {
            let models: Models = serde_json::from_value(json!({"data":data})).unwrap();
            assert_eq!(
                models.has_new_completed_quantization(id, &previous),
                expected
            );
        }
    }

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
        assert!(
            feedback.contains("router operation timed out"),
            "{feedback}"
        );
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
