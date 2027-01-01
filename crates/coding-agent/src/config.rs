//! User and trusted-project settings with non-destructive updates.
use pi_rs::{Error, Result};
use serde_json::{Map, Value};
use std::io::Write;
use std::path::{Path, PathBuf};

#[cfg(unix)]
mod settings_path;

pub(super) const DEFAULT_CODE_BLOCK_INDENT: &str = "  ";

pub fn agent_dir() -> PathBuf {
    // Unit tests must not read the developer's own `~/.pi-rs` settings.
    #[cfg(test)]
    if std::env::var_os("PI_RS_HOME").is_none()
        && std::env::var_os("PI_CODING_AGENT_DIR").is_none()
    {
        return std::env::temp_dir().join(format!("pi-rs-test-{}", std::process::id()));
    }
    pi_rs_coding_agent::agent_dir()
}

type WorkerHistory =
    std::sync::Arc<std::sync::Mutex<Option<(PathBuf, bool, Vec<(PathBuf, Value)>)>>>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum NoticeKind {
    CacheMisses,
    CacheWarming,
    CompactionCosts,
    ReasoningDrops,
}

impl NoticeKind {
    const ALL: [Self; 4] = [
        Self::CacheMisses,
        Self::CacheWarming,
        Self::CompactionCosts,
        Self::ReasoningDrops,
    ];

    pub fn key(self) -> &'static str {
        match self {
            Self::CacheMisses => "cacheMisses",
            Self::CacheWarming => "cacheWarming",
            Self::CompactionCosts => "compactionCosts",
            Self::ReasoningDrops => "reasoningDrops",
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct NoticeSettings([bool; NoticeKind::ALL.len()]);

impl NoticeSettings {
    pub fn shows(self, kind: NoticeKind) -> bool {
        self.0[kind as usize]
    }
}

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct Settings {
    value: Value,
    resource_layers: Vec<(PathBuf, Value)>,
    diagnostics: Vec<String>,
    #[serde(skip)]
    worker_history: WorkerHistory,
    // Live controls override merged settings only for this running session.
    live_auto_retry: Option<bool>,
    live_auto_compaction: Option<bool>,
}
impl Settings {
    pub fn live_controls(&self) -> (Option<bool>, Option<bool>) {
        (self.live_auto_compaction, self.live_auto_retry)
    }
    pub fn set_user_values(&mut self, values: &[(String, Value)]) -> Result<()> {
        self.set_user_values_at(&agent_dir().join("settings.json"), values)
    }
    fn set_user_values_at(&mut self, path: &Path, values: &[(String, Value)]) -> Result<()> {
        update_user_settings(path, |settings| {
            for (key, value) in values {
                settings.insert(key.clone(), value.clone());
            }
            Ok(())
        })?;
        if !self.value.is_object() {
            self.value = Value::Object(Map::new());
        }
        for (key, value) in values {
            self.value
                .as_object_mut()
                .expect("settings object")
                .insert(key.clone(), value.clone());
            if let Some((_, layer)) = self.resource_layers.first_mut() {
                layer
                    .as_object_mut()
                    .expect("settings layer")
                    .insert(key.clone(), value.clone());
            }
        }
        self.refresh_effective();
        self.update_remembered_user(path, |settings| {
            for (key, value) in values {
                settings.insert(key.clone(), value.clone());
            }
        });
        Ok(())
    }
    fn refresh_effective(&mut self) {
        let mut layers = self.resource_layers.iter();
        if let Some((_, user)) = layers.next() {
            let mut value = user.clone();
            for (_, project) in layers {
                merge(&mut value, project.clone());
            }
            self.value = value;
        }
    }
    pub fn load(workspace: &Path, trusted: bool) -> Result<Self> {
        let user_path = agent_dir().join("settings.json");
        Self::load_from_paths(workspace, trusted, &user_path)
    }
    pub(super) fn load_scoped(
        workspace: &Path,
        trusted: bool,
        identity: Option<&super::project_trust::WorkspaceIdentity>,
    ) -> Result<Self> {
        if !trusted || identity.is_none() {
            return Self::load(workspace, trusted);
        }
        let directory = identity
            .map(|identity| identity.settings_directory(workspace))
            .transpose()?;
        Self::load_from_paths_with_directory(
            workspace,
            trusted,
            &agent_dir().join("settings.json"),
            None,
            identity
                .zip(directory.as_deref())
                .map(|(identity, directory)| (identity.path(), directory)),
        )
    }
    pub(super) fn reload_latest(
        &self,
        workspace: &Path,
        trusted: bool,
        identity: Option<&super::project_trust::WorkspaceIdentity>,
    ) -> Result<Self> {
        let fallback = self.worker_fallback(workspace, trusted);
        let settings = self.reload_with_fallback(
            workspace,
            trusted,
            fallback.as_ref().unwrap_or(self),
            identity,
        )?;
        self.remember_worker_snapshot(workspace, trusted, &settings);
        Ok(settings)
    }
    pub(super) fn reload_with_fallback(
        &self,
        workspace: &Path,
        trusted: bool,
        fallback: &Self,
        identity: Option<&super::project_trust::WorkspaceIdentity>,
    ) -> Result<Self> {
        let user_path = agent_dir().join("settings.json");
        let directory = identity
            .filter(|_| trusted)
            .map(|identity| identity.settings_directory(workspace))
            .transpose()?;
        let mut settings = Self::load_from_paths_with_directory(
            workspace,
            trusted,
            &user_path,
            Some(fallback),
            identity
                .zip(directory.as_deref())
                .map(|(identity, directory)| (identity.path(), directory)),
        )?;
        settings.worker_history = self.worker_history.clone();
        settings.live_auto_retry = self.live_auto_retry;
        settings.live_auto_compaction = self.live_auto_compaction;
        Ok(settings)
    }
    pub(super) fn fork_worker_history(&mut self) {
        let snapshot = self
            .worker_history
            .lock()
            .ok()
            .and_then(|history| history.clone());
        self.worker_history = std::sync::Arc::new(std::sync::Mutex::new(snapshot));
    }
    pub(super) fn worker_fallback(&self, workspace: &Path, trusted: bool) -> Option<Self> {
        let history = self.worker_history.lock().ok()?;
        let (old_workspace, old_trusted, layers) = history.as_ref()?;
        let same = old_workspace == workspace
            || matches!((old_workspace.canonicalize(), workspace.canonicalize()), (Ok(a), Ok(b)) if a == b);
        let mut fallback = self.clone();
        fallback.resource_layers = if same && *old_trusted == trusted {
            layers.clone()
        } else {
            let mut available: Vec<_> = layers.first().cloned().into_iter().collect();
            let project = workspace.join(".pi");
            if trusted && let Some(layer) = self.resource_layers.iter().skip(1).find(|(base, _)| {
                base == &project || matches!((base.canonicalize(), project.canonicalize()), (Ok(a), Ok(b)) if a == b)
            }) {
                available.push(layer.clone());
            }
            available
        };
        fallback.refresh_effective();
        Some(fallback)
    }
    fn update_remembered_user(&self, path: &Path, update: impl FnOnce(&mut Map<String, Value>)) {
        let Some(base) = path.parent() else {
            return;
        };
        let Ok(mut history) = self.worker_history.lock() else {
            return;
        };
        let Some((_, _, layers)) = history.as_mut() else {
            return;
        };
        let Some((old_base, value)) = layers.first_mut() else {
            return;
        };
        if old_base != base
            && !matches!((old_base.canonicalize(), base.canonicalize()), (Ok(a), Ok(b)) if a == b)
        {
            return;
        }
        if let Some(object) = value.as_object_mut() {
            update(object);
        }
    }
    pub(super) fn remember_worker_snapshot(
        &self,
        workspace: &Path,
        trusted: bool,
        snapshot: &Self,
    ) {
        if let Ok(mut history) = self.worker_history.lock() {
            *history = Some((
                workspace.to_owned(),
                trusted,
                snapshot.resource_layers.clone(),
            ));
        }
    }
    pub fn diagnostics(&self) -> &[String] {
        &self.diagnostics
    }
    pub(super) fn apply_queue_reload(&mut self, reloaded: &Self) {
        self.apply_worker_settings(reloaded, &["steeringMode", "followUpMode"]);
    }
    pub(super) fn apply_worker_settings(&mut self, reloaded: &Self, keys: &[&str]) {
        for (base, layer) in &mut self.resource_layers {
            let Some((_, incoming)) = reloaded
                .resource_layers
                .iter()
                .find(|(path, _)| path == base)
            else {
                continue;
            };
            let Some(object) = layer.as_object_mut() else {
                continue;
            };
            for &key in keys {
                if let Some(value) = incoming.get(key) {
                    object.insert(key.into(), value.clone());
                } else {
                    object.remove(key);
                }
            }
        }
        if let Ok(mut history) = self.worker_history.lock()
            && let Some((_, _, layers)) = history.as_mut()
        {
            for (base, layer) in layers {
                let Some((_, incoming)) = reloaded.resource_layers.iter().find(|(path, _)| {
                    path == base || matches!((path.canonicalize(), base.canonicalize()), (Ok(a), Ok(b)) if a == b)
                }) else { continue; };
                let Some(object) = layer.as_object_mut() else {
                    continue;
                };
                for &key in keys {
                    if let Some(value) = incoming.get(key) {
                        object.insert(key.into(), value.clone());
                    } else {
                        object.remove(key);
                    }
                }
            }
        }
        self.diagnostics = reloaded.diagnostics.clone();
        self.refresh_effective();
    }
    pub(super) fn validate_worker_snapshot(
        &mut self,
        workspace: &Path,
        trusted: bool,
    ) -> Result<()> {
        let equal = |a: &Path, b: &Path| {
            a == b || matches!((a.canonicalize(), b.canonicalize()), (Ok(a), Ok(b)) if a == b)
        };
        let user = agent_dir();
        if self.resource_layers.is_empty()
            || self.resource_layers.len() > if trusted { 2 } else { 1 }
            || !equal(&self.resource_layers[0].0, &user)
            || self
                .resource_layers
                .get(1)
                .is_some_and(|(base, _)| !equal(base, &workspace.join(".pi")))
        {
            return Err(Error::Config("invalid worker settings scope".into()));
        }
        for (base, value) in &self.resource_layers {
            validate_settings(value, &base.join("settings.json"))?;
        }
        self.refresh_effective();
        Ok(())
    }
    pub(super) fn stored_layer(&self, base: &Path) -> Option<&Value> {
        self.resource_layers
            .iter()
            .find(|(path, _)| path == base || matches!((path.canonicalize(), base.canonicalize()), (Ok(a), Ok(b)) if a == b))
            .map(|(_, value)| value)
    }
    pub(super) fn load_from_paths(
        workspace: &Path,
        trusted: bool,
        user_path: &Path,
    ) -> Result<Self> {
        Self::load_from_paths_with_previous(workspace, trusted, user_path, None)
    }
    fn load_from_paths_with_previous(
        workspace: &Path,
        trusted: bool,
        user_path: &Path,
        previous: Option<&Self>,
    ) -> Result<Self> {
        Self::load_from_paths_with_directory(workspace, trusted, user_path, previous, None)
    }

    fn load_from_paths_with_directory(
        workspace: &Path,
        trusted: bool,
        user_path: &Path,
        previous: Option<&Self>,
        directory: Option<(&Path, &std::fs::File)>,
    ) -> Result<Self> {
        let mut diagnostics = Vec::new();
        let old_layer = |base: &Path| {
            previous.and_then(|settings| {
                settings
                    .resource_layers
                    .iter()
                    .find(|(path, _)| path == base || matches!((path.canonicalize(), base.canonicalize()), (Ok(a), Ok(b)) if a == b))
                    .map(|(_, value)| value)
            })
        };
        let user_base = user_path.parent().unwrap_or(Path::new("."));
        let mut value = read_settings_layer(user_path, old_layer(user_base), &mut diagnostics);
        migrate_legacy_settings(&mut value);
        validate_settings(&value, user_path)?;
        let mut resource_layers = vec![(
            user_path.parent().unwrap_or(Path::new(".")).to_owned(),
            value.clone(),
        )];
        if trusted {
            let workspace = directory.map_or(workspace, |(anchor_path, _)| anchor_path);
            let project_path = workspace.join(".pi/settings.json");
            let previous_project = old_layer(&workspace.join(".pi"));
            let mut project = if let Some((anchor_path, directory)) = directory {
                read_settings_layer_result(
                    &project_path,
                    parse_json_object(
                        &project_path,
                        read_project_settings(anchor_path, directory),
                        true,
                        true,
                    ),
                    previous_project,
                    &mut diagnostics,
                )
            } else {
                read_settings_layer(&project_path, previous_project, &mut diagnostics)
            };
            migrate_legacy_settings(&mut project);
            let user_only = project.as_object_mut().expect("object");
            user_only.remove("defaultProjectTrust");
            user_only.remove("projectTrustExtensions");
            user_only.remove("cacheWarming");
            validate_settings(&project, &project_path)?;
            resource_layers.push((workspace.join(".pi"), project.clone()));
            merge(&mut value, project);
        }
        Ok(Self {
            value,
            resource_layers,
            diagnostics,
            worker_history: previous
                .map(|settings| settings.worker_history.clone())
                .unwrap_or_default(),
            live_auto_retry: previous.and_then(|settings| settings.live_auto_retry),
            live_auto_compaction: previous.and_then(|settings| settings.live_auto_compaction),
        })
    }
    pub fn string(&self, key: &str) -> Option<&str> {
        self.value.get(key)?.as_str()
    }
    pub fn cache_warming_mode(&self) -> &'static str {
        match self.string("cacheWarming") {
            Some("off") => "off",
            Some("streaming") => "streaming",
            _ => "idle",
        }
    }
    pub fn thinking_for_model(
        &self,
        provider: &str,
        model: &str,
        saved_model: Option<&str>,
    ) -> Option<&str> {
        let per_model = |id: &str| {
            let levels = self.value.get("modelThinkingLevels")?;
            levels
                .get(format!("{provider}/{id}"))
                .and_then(Value::as_str)
                .or_else(|| levels.get(id).and_then(Value::as_str))
        };
        per_model(model)
            .or_else(|| saved_model.and_then(per_model))
            .or_else(|| self.string("defaultThinkingLevel"))
    }
    pub fn thinking_without_qualified_override(&self, model: &str) -> Option<&str> {
        self.value
            .get("modelThinkingLevels")
            .and_then(|levels| levels.get(model))
            .and_then(Value::as_str)
            .or_else(|| self.string("defaultThinkingLevel"))
    }
    pub fn boolean(&self, key: &str) -> Option<bool> {
        self.value.get(key)?.as_bool()
    }
    pub fn http_idle_timeout_ms(&self) -> u64 {
        self.value
            .get("httpIdleTimeoutMs")
            .and_then(parse_timeout_setting)
            .unwrap_or(300_000)
    }
    pub fn http_idle_timeout(&self) -> Option<std::time::Duration> {
        let value = self.http_idle_timeout_ms();
        (value > 0).then(|| std::time::Duration::from_millis(value))
    }
    pub fn websocket_connect_timeout(&self) -> Option<std::time::Duration> {
        let millis = self
            .value
            .get("websocketConnectTimeoutMs")
            .and_then(parse_timeout_setting)
            .unwrap_or(15_000);
        (millis > 0).then(|| std::time::Duration::from_millis(millis))
    }
    pub fn strings(&self, key: &str) -> Vec<String> {
        self.value
            .get(key)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    }
    pub fn resource_layers(&self, key: &str) -> Result<Vec<(PathBuf, Vec<String>)>> {
        let layers = if self.resource_layers.is_empty() {
            vec![(agent_dir(), self.value.clone())]
        } else {
            self.resource_layers.clone()
        };
        layers
            .into_iter()
            .map(|(base, value)| {
                let entries = value
                    .get(key)
                    .map(|value| {
                        serde_json::from_value::<Vec<String>>(value.clone()).map_err(|error| {
                            Error::Config(format!(
                                "{}: invalid {key}: {error}",
                                base.join("settings.json").display()
                            ))
                        })
                    })
                    .transpose()?
                    .unwrap_or_default();
                Ok((base, entries))
            })
            .collect()
    }
    pub(super) fn codex_transport(&self) -> pi_rs::openai::CodexTransport {
        self.string("transport")
            .and_then(pi_rs::openai::CodexTransport::named)
            .unwrap_or_default()
    }
    pub fn value(&self) -> &Value {
        &self.value
    }
    pub fn retry_settings(&self) -> pi_rs::RetrySettings {
        let value = &self.value["retry"];
        let defaults = pi_rs::RetrySettings::pi_defaults();
        let number = |key: &str, default| {
            value[key]
                .as_u64()
                .or_else(|| value[key].as_f64().map(|v| v as u64))
                .unwrap_or(default)
        };
        pi_rs::RetrySettings {
            enabled: self
                .live_auto_retry
                .unwrap_or_else(|| value["enabled"].as_bool().unwrap_or(defaults.enabled)),
            max_retries: number("maxRetries", u64::from(defaults.max_retries))
                .min(u64::from(u32::MAX)) as u32,
            base_delay_ms: number("baseDelayMs", defaults.base_delay_ms),
            max_agent_delay_ms: number("maxAgentDelayMs", defaults.max_agent_delay_ms),
        }
    }
    pub fn provider_retry(&self) -> pi_rs::ProviderRetry {
        let value = &self.value["retry"]["provider"];
        let defaults = pi_rs::ProviderRetry::default();
        let number = |key: &str| {
            value[key]
                .as_u64()
                .or_else(|| value[key].as_f64().map(|value| value as u64))
        };
        pi_rs::ProviderRetry {
            max_retries: number("maxRetries")
                .unwrap_or_default()
                .min(u64::from(u32::MAX)) as u32,
            max_retry_delay_ms: number("maxRetryDelayMs").unwrap_or(defaults.max_retry_delay_ms),
            timeout: number("timeoutMs").map(std::time::Duration::from_millis),
        }
    }
    /// Suppress retries for a request-only settings copy.
    pub fn disable_provider_retries(&mut self) {
        if let Some(provider) = self
            .value
            .get_mut("retry")
            .and_then(|retry| retry.get_mut("provider"))
            .and_then(Value::as_object_mut)
        {
            provider.insert("maxRetries".into(), Value::from(0));
        }
    }

    pub fn set_auto_retry_enabled(&mut self, enabled: bool) -> Result<()> {
        self.set_user_member("retry", "enabled", Value::Bool(enabled))?;
        self.live_auto_retry = Some(enabled);
        Ok(())
    }
    pub fn auto_compaction_enabled(&self) -> bool {
        self.live_auto_compaction.unwrap_or_else(|| {
            self.value["compaction"]["enabled"]
                .as_bool()
                .unwrap_or(true)
        })
    }
    pub fn compaction_tokens(&self, provider: &str, model: &str) -> pi_rs::CompactionTokens {
        let compaction = &self.value["compaction"];
        let overrides = &compaction["modelOverrides"][format!("{provider}/{model}")];
        let token_value = |name: &str| {
            overrides
                .get(name)
                .or_else(|| compaction.get(name))
                .and_then(|value| {
                    // JSON Schema accepts 42.0 as an integer and bounds it before this conversion.
                    value
                        .as_u64()
                        .or_else(|| value.as_f64().map(|number| number as u64))
                })
        };
        let defaults = pi_rs::CompactionTokens::pi_defaults();
        pi_rs::CompactionTokens {
            reserve_tokens: token_value("reserveTokens").or(defaults.reserve_tokens),
            keep_recent_tokens: token_value("keepRecentTokens").or(defaults.keep_recent_tokens),
        }
    }
    pub fn set_auto_compaction_enabled(&mut self, enabled: bool) -> Result<()> {
        self.set_user_member("compaction", "enabled", Value::Bool(enabled))?;
        self.live_auto_compaction = Some(enabled);
        Ok(())
    }
    pub fn autocomplete_max_visible(&self) -> usize {
        self.value["autocompleteMaxVisible"]
            .as_f64()
            .map_or(5, |count| count as usize)
    }
    pub fn enable_skill_commands(&self) -> bool {
        self.boolean("enableSkillCommands").unwrap_or(true)
    }
    pub fn terminal_hyperlinks(&self) -> Option<bool> {
        self.value["terminal"]["hyperlinks"].as_bool()
    }
    pub fn terminal_true_color(&self) -> Option<bool> {
        // Like Pi, other JSON values leave capability detection in charge.
        self.value["terminal"]["trueColor"].as_bool()
    }
    pub fn terminal_progress(&self) -> bool {
        self.value["terminal"]["showTerminalProgress"]
            .as_bool()
            .unwrap_or(false)
    }
    pub fn resize_model_images(&self) -> bool {
        self.value["images"]["autoResize"].as_bool().unwrap_or(true)
    }
    pub fn block_model_images(&self) -> bool {
        self.value["images"]["blockImages"]
            .as_bool()
            .unwrap_or(false)
    }
    pub fn show_terminal_images(&self) -> bool {
        self.value["terminal"]["showImages"]
            .as_bool()
            .unwrap_or(true)
    }
    pub fn terminal_image_override(&self) -> crate::ui::images::ProtocolOverride {
        use crate::ui::images::{Protocol, ProtocolOverride};

        match &self.value["terminal"]["images"] {
            Value::Bool(false) => ProtocolOverride::Disabled,
            Value::String(value) if value == "kitty" => ProtocolOverride::Forced(Protocol::Kitty),
            Value::String(value) if value == "iterm2" => ProtocolOverride::Forced(Protocol::Iterm2),
            _ => ProtocolOverride::Auto,
        }
    }
    pub fn terminal_image_width(&self) -> usize {
        self.value["terminal"]["imageWidthCells"]
            .as_f64()
            .map_or(60, |width| width.min(f64::from(u16::MAX)) as usize)
    }
    pub fn code_block_indent(&self) -> &str {
        self.value["markdown"]["codeBlockIndent"]
            .as_str()
            .unwrap_or(DEFAULT_CODE_BLOCK_INDENT)
    }

    pub fn mermaid_mode(&self) -> &str {
        self.value["markdown"]["mermaid"]
            .as_str()
            .unwrap_or("streaming")
    }

    pub fn show_link_urls(&self) -> bool {
        self.value["markdown"]["showLinkUrls"] == true
    }

    pub fn clear_terminal_on_shrink(&self) -> bool {
        self.value["terminal"]["clearOnShrink"] == true
    }

    pub fn show_hardware_cursor(&self) -> bool {
        self.boolean("showHardwareCursor").unwrap_or_else(|| {
            std::env::var_os("PI_HARDWARE_CURSOR").is_some_and(|value| value == "1")
        })
    }

    pub fn editor_padding(&self) -> usize {
        // JSON Schema treats integer-equivalent numbers such as 2.0 as integers.
        self.value["editorPaddingX"]
            .as_f64()
            .map_or(0, |padding| padding.clamp(0.0, 3.0) as usize)
    }

    /// Lines of fallback tool output shown while collapsed. Defaults to 5
    /// (upstream pi's shell preview); upstream caps other built-in tools
    /// at 10-20 lines, so pi-rs keeps the fallback deliberately smaller.
    pub fn collapsed_lines(&self) -> usize {
        self.value["collapsedLines"]
            .as_f64()
            .map_or(5, |value| value.clamp(0.0, 100.0) as usize)
    }

    pub fn output_padding(&self) -> usize {
        usize::from(self.value["outputPad"].as_f64() != Some(0.0))
    }

    pub fn warn_anthropic_extra_usage(&self) -> bool {
        self.value["warnings"]["anthropicExtraUsage"] != false
    }

    pub fn notices(&self) -> NoticeSettings {
        let mut notices = NoticeSettings::default();
        for kind in NoticeKind::ALL {
            notices.0[kind as usize] = self.value["notices"][kind.key()].as_bool().unwrap_or(false);
        }
        notices
    }

    pub fn set_user_member(&mut self, key: &str, member: &str, value: Value) -> Result<()> {
        self.set_user_member_at(&agent_dir().join("settings.json"), key, member, value)
    }
    fn set_user_member_at(
        &mut self,
        path: &Path,
        key: &str,
        member: &str,
        value: Value,
    ) -> Result<()> {
        let update = |settings: &mut Map<String, Value>| -> Result<()> {
            settings
                .entry(key)
                .or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
                .ok_or_else(|| Error::Config(format!("{key} must be an object")))?
                .insert(member.into(), value.clone());
            Ok(())
        };
        update_user_settings(path, update)?;
        if !self.value.is_object() {
            self.value = Value::Object(Map::new());
        }
        update(self.value.as_object_mut().expect("settings object"))?;
        if let Some((_, layer)) = self.resource_layers.first_mut() {
            update(layer.as_object_mut().expect("settings layer"))?;
        }
        self.refresh_effective();
        self.update_remembered_user(path, |settings| {
            let object = settings
                .entry(key)
                .or_insert_with(|| Value::Object(Map::new()));
            if !object.is_object() {
                *object = Value::Object(Map::new());
            }
            object
                .as_object_mut()
                .expect("object")
                .insert(member.into(), value);
        });
        Ok(())
    }

    pub fn remove_user_member(&mut self, key: &str, member: &str) -> Result<()> {
        self.remove_user_member_at(&agent_dir().join("settings.json"), key, member)
    }
    fn remove_user_member_at(&mut self, path: &Path, key: &str, member: &str) -> Result<()> {
        update_user_settings(path, |settings| {
            if let Some(object) = settings.get_mut(key).and_then(Value::as_object_mut) {
                object.remove(member);
                if object.is_empty() {
                    settings.remove(key);
                }
            }
            Ok(())
        })?;
        if let Some((_, user)) = self.resource_layers.first_mut()
            && let Some(settings) = user.as_object_mut()
            && let Some(object) = settings.get_mut(key).and_then(Value::as_object_mut)
        {
            object.remove(member);
            if object.is_empty() {
                settings.remove(key);
            }
        }
        let inherited = self
            .resource_layers
            .iter()
            .skip(1)
            .rev()
            .find_map(|(_, layer)| layer.get(key)?.get(member).cloned());
        if let Some(object) = self.value.get_mut(key).and_then(Value::as_object_mut) {
            if let Some(value) = inherited {
                object.insert(member.into(), value);
            } else {
                object.remove(member);
            }
        }
        if self
            .value
            .get(key)
            .and_then(Value::as_object)
            .is_some_and(Map::is_empty)
            && let Some(settings) = self.value.as_object_mut()
        {
            settings.remove(key);
        }
        self.update_remembered_user(path, |settings| {
            if let Some(object) = settings.get_mut(key).and_then(Value::as_object_mut) {
                object.remove(member);
                if object.is_empty() {
                    settings.remove(key);
                }
            }
        });
        Ok(())
    }
    pub fn set_user(&mut self, key: &str, value: Value) -> Result<()> {
        self.set_user_at(&agent_dir().join("settings.json"), key, value)
    }
    pub(super) fn set_user_at(&mut self, path: &Path, key: &str, value: Value) -> Result<()> {
        self.write_user_at(path, key, Some(value))
    }

    pub(super) fn remove_user_at(&mut self, path: &Path, key: &str) -> Result<()> {
        self.write_user_at(path, key, None)
    }

    fn write_user_at(&mut self, path: &Path, key: &str, value: Option<Value>) -> Result<()> {
        let update = |settings: &mut Map<String, Value>| {
            if let Some(value) = &value {
                settings.insert(key.into(), value.clone());
            } else {
                settings.remove(key);
            }
        };
        update_user_settings(path, |settings| {
            update(settings);
            Ok(())
        })?;
        if !self.value.is_object() {
            self.value = Value::Object(Map::new());
        }
        update(self.value.as_object_mut().expect("settings object"));
        if let Some((_, layer)) = self.resource_layers.first_mut() {
            update(layer.as_object_mut().expect("settings layer"));
        }
        self.refresh_effective();
        self.update_remembered_user(path, update);
        Ok(())
    }
}

pub(super) fn try_save_radius_intro() -> Result<bool> {
    update_user_settings_with_lock(&agent_dir().join("settings.json"), false, |settings| {
        settings.insert("radiusIntroShown".into(), true.into());
        Ok(())
    })
}

fn update_user_settings(
    path: &Path,
    update: impl FnOnce(&mut Map<String, Value>) -> Result<()>,
) -> Result<()> {
    update_user_settings_with_lock(path, true, update).map(|_| ())
}

fn update_user_settings_with_lock(
    path: &Path,
    block_on_lock: bool,
    update: impl FnOnce(&mut Map<String, Value>) -> Result<()>,
) -> Result<bool> {
    update_object_using_lock(path, None, block_on_lock, |settings| {
        migrate_legacy_notices(settings);
        update(settings)?;
        validate_settings(&Value::Object(settings.clone()), path)
    })
}

// A broken settings file must not hide the other layer. Writes still read the
// original file under lock and fail rather than replacing malformed contents.
fn read_settings_layer(
    path: &Path,
    previous: Option<&Value>,
    diagnostics: &mut Vec<String>,
) -> Value {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_owned());
    let absolute = absolute
        .parent()
        .and_then(|parent| parent.canonicalize().ok())
        .and_then(|parent| absolute.file_name().map(|name| parent.join(name)))
        .unwrap_or(absolute);
    read_settings_layer_result(
        &absolute,
        read_json_object(&absolute, true, true),
        previous,
        diagnostics,
    )
}

fn read_project_settings(workspace: &Path, directory: &std::fs::File) -> std::io::Result<Vec<u8>> {
    #[cfg(unix)]
    {
        settings_path::read(workspace, directory)
    }
    #[cfg(not(unix))]
    {
        let _ = (workspace, directory);
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

fn read_settings_layer_result(
    path: &Path,
    result: std::result::Result<Value, JsonObjectError>,
    previous: Option<&Value>,
    diagnostics: &mut Vec<String>,
) -> Value {
    match result {
        Ok(value) => value,
        Err(error) => {
            let reason = match error {
                JsonObjectError::Read(error) => error.to_string(),
                JsonObjectError::Parse(reason) => reason,
                JsonObjectError::NotAnObject => "Settings must contain a JSON object".into(),
            };
            diagnostics.push(format!(
                "Warning: Invalid settings file {}: {reason}",
                path.display()
            ));
            previous
                .cloned()
                .unwrap_or_else(|| Value::Object(Map::new()))
        }
    }
}

fn parse_timeout_setting(value: &Value) -> Option<u64> {
    let number = match value {
        Value::Number(number) => number.as_f64()?,
        Value::String(value) => {
            let value = value.trim_matches(|ch: char| matches!(ch, '\u{0009}'..='\u{000d}' | '\u{0020}' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}'));
            if value.eq_ignore_ascii_case("disabled") {
                return Some(0);
            }
            if value.is_empty() {
                return None;
            }
            let digits = value
                .strip_prefix("0x")
                .or_else(|| value.strip_prefix("0X"))
                .map(|digits| (digits, 16))
                .or_else(|| {
                    value
                        .strip_prefix("0b")
                        .or_else(|| value.strip_prefix("0B"))
                        .map(|digits| (digits, 2))
                })
                .or_else(|| {
                    value
                        .strip_prefix("0o")
                        .or_else(|| value.strip_prefix("0O"))
                        .map(|digits| (digits, 8))
                });
            if let Some((digits, radix)) = digits {
                if digits.is_empty() {
                    return None;
                }
                digits.chars().try_fold(0.0, |number, digit| {
                    Some(number * f64::from(radix) + f64::from(digit.to_digit(radix)?))
                })?
            } else {
                value.parse::<f64>().ok()?
            }
        }
        _ => return None,
    };
    (number.is_finite() && number >= 0.0).then(|| number.min(2_147_483_647.0) as u64)
}

/// Validate implemented settings while retaining extension-owned and future keys.
pub fn validate_settings(value: &Value, path: &Path) -> Result<()> {
    static SCHEMA: std::sync::LazyLock<jsonschema::Validator> = std::sync::LazyLock::new(|| {
        let schema: Value = serde_json::from_str(include_str!("../assets/settings.schema.json"))
            .expect("bundled settings schema");
        // Building checks the schema against its draft's meta-schema, and that
        // validator stays resident: tens of MB for 2020-12. The bundled
        // schema means the same under draft 7, whose meta-schema is small.
        jsonschema::options()
            .with_draft(jsonschema::Draft::Draft7)
            .build(&schema)
            .expect("valid settings schema")
    });
    let mut normalized = value.clone();
    migrate_legacy_settings(&mut normalized);
    let mut errors: Vec<_> = SCHEMA
        .iter_errors(&normalized)
        .map(|error| {
            let mut field = error.instance_path.to_string();
            if let jsonschema::error::ValidationErrorKind::Required { property } = &error.kind
                && let Some(property) = property.as_str()
            {
                field.push('/');
                field.push_str(&property.replace('~', "~0").replace('/', "~1"));
            }
            (field, error.masked().to_string())
        })
        .collect();
    for (key, field, message) in [
        (
            "httpIdleTimeoutMs",
            "/httpIdleTimeoutMs",
            "invalid HTTP idle timeout",
        ),
        (
            "websocketConnectTimeoutMs",
            "/websocketConnectTimeoutMs",
            "invalid WebSocket connect timeout",
        ),
    ] {
        if let Some(timeout) = normalized.get(key)
            && parse_timeout_setting(timeout).is_none()
            && !errors.iter().any(|(existing, _)| existing == field)
        {
            errors.push((field.into(), message.into()));
        }
    }
    if !errors.is_empty() {
        errors.sort();
        return Err(Error::Config(
            errors
                .into_iter()
                .map(|(field, error)| {
                    let location = format!("{}{field}", path.display());
                    let mut escaped = String::with_capacity(location.len());
                    for character in location.chars() {
                        if character.is_control() {
                            escaped.extend(character.escape_default());
                        } else {
                            escaped.push(character);
                        }
                    }
                    format!("{escaped}: {error}")
                })
                .collect::<Vec<_>>()
                .join("\n"),
        ));
    }
    Ok(())
}

// Pi migrates each settings layer before merging it, without requiring the
// user to rewrite their existing settings file.
fn migrate_legacy_settings(value: &mut Value) {
    let Some(settings) = value.as_object_mut() else {
        return;
    };
    if !settings.contains_key("steeringMode")
        && let Some(mode) = settings.remove("queueMode")
    {
        settings.insert("steeringMode".into(), mode);
    }
    if !settings.contains_key("transport")
        && let Some(enabled) = settings.get("websockets").and_then(Value::as_bool)
    {
        let transport = if enabled { "websocket" } else { "sse" };
        settings.insert("transport".into(), Value::String(transport.into()));
        settings.remove("websockets");
    }
    migrate_legacy_notices(settings);
    if let Some(retry) = settings.get_mut("retry").and_then(Value::as_object_mut)
        && let Some(delay) = retry.remove("maxDelayMs").filter(Value::is_number)
    {
        let provider = retry.entry("provider").or_insert(Value::Null);
        if provider.is_null() {
            *provider = Value::Object(Map::new());
        }
        if let Some(provider) = provider.as_object_mut()
            && provider.get("maxRetryDelayMs").is_none_or(Value::is_null)
        {
            provider.insert("maxRetryDelayMs".into(), delay);
        }
    }
    if let Some(legacy) = settings.get("skills").and_then(Value::as_object).cloned() {
        if !settings.contains_key("enableSkillCommands")
            && let Some(enabled) = legacy.get("enableSkillCommands")
        {
            settings.insert("enableSkillCommands".into(), enabled.clone());
        }
        match legacy.get("customDirectories").and_then(Value::as_array) {
            Some(paths) if !paths.is_empty() => {
                settings.insert("skills".into(), Value::Array(paths.clone()));
            }
            _ => {
                settings.remove("skills");
            }
        }
    }
}

fn migrate_legacy_notices(settings: &mut Map<String, Value>) {
    let Some(shown) = settings
        .get("showCacheMissNotices")
        .and_then(Value::as_bool)
    else {
        return;
    };
    let Some(notices) = settings
        .entry("notices")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
    else {
        // Leave malformed explicit settings to the native schema validator.
        return;
    };
    for kind in NoticeKind::ALL {
        notices.entry(kind.key()).or_insert(Value::Bool(shown));
    }
    settings.remove("showCacheMissNotices");
}

pub fn project_trust(workspace: &Path, explicit: Option<bool>) -> Result<Option<bool>> {
    resolve_project_trust(workspace, explicit, &agent_dir(), |_| [], |_| {})
}

pub(super) struct ProjectTrustVote {
    pub trusted: bool,
    pub remember: bool,
}

// The host must authorize the source of each vote before invoking it. Keep
// this iterator lazy so skipped callbacks cannot start executable processes.
pub(super) fn resolve_project_trust<I>(
    workspace: &Path,
    explicit: Option<bool>,
    agent: &Path,
    preflight: impl FnOnce(&Path) -> I,
    warn: impl FnMut(String),
) -> Result<Option<bool>>
where
    I: IntoIterator<Item = std::result::Result<Option<ProjectTrustVote>, String>>,
{
    resolve_project_trust_guarded(workspace, explicit, agent, None, preflight, warn, || Ok(()))
}

pub(super) fn resolve_project_trust_guarded<I>(
    workspace: &Path,
    explicit: Option<bool>,
    agent: &Path,
    identity: Option<&super::project_trust::WorkspaceIdentity>,
    preflight: impl FnOnce(&Path) -> I,
    mut warn: impl FnMut(String),
    check: impl Fn() -> Result<()>,
) -> Result<Option<bool>>
where
    I: IntoIterator<Item = std::result::Result<Option<ProjectTrustVote>, String>>,
{
    check()?;
    if explicit.is_some() {
        return Ok(explicit);
    }
    let workspace = workspace.canonicalize()?;
    if let Some(decision) = project_trust_before_preflight(&workspace, agent)? {
        return Ok(Some(decision.trusted()));
    }
    for vote in preflight(&workspace) {
        check()?;
        if let Some(decision) = existing_project_trust(&workspace, agent)? {
            return Ok(Some(decision.trusted()));
        }
        match vote {
            Ok(Some(vote)) => {
                if !vote.remember {
                    check()?;
                    return Ok(Some(vote.trusted));
                }
                return match record_canonical_trust(
                    agent,
                    &workspace,
                    vote.trusted,
                    true,
                    identity,
                    &check,
                ) {
                    Ok(decision) => Ok(Some(decision)),
                    Err(TrustWriteError::MalformedNativeStore(error)) => {
                        check()?;
                        warn(format!(
                            "Cannot remember native project trust vote: {error}"
                        ));
                        Ok(None)
                    }
                    Err(TrustWriteError::Other(error)) => Err(error),
                };
            }
            Ok(None) => {}
            Err(error) => warn(error),
        }
    }
    check()?;
    Ok(None)
}

const NATIVE_TRUST_FILE: &str = "native-project-trust.json";

pub(super) enum ResolvedProjectTrust {
    Host(bool),
    Native(bool),
    NoProjectResources,
}

impl ResolvedProjectTrust {
    pub(super) fn trusted(self) -> bool {
        match self {
            Self::Host(trusted) | Self::Native(trusted) => trusted,
            Self::NoProjectResources => true,
        }
    }
}

pub(super) fn project_trust_before_preflight(
    workspace: &Path,
    agent: &Path,
) -> Result<Option<ResolvedProjectTrust>> {
    Ok(existing_project_trust(workspace, agent)?.or_else(|| {
        (!has_trust_requiring_project_resources(workspace, agent))
            .then_some(ResolvedProjectTrust::NoProjectResources)
    }))
}

fn stored_project_trust(
    workspace: &Path,
    decisions: &Value,
    native_votes: Option<&Value>,
) -> Option<ResolvedProjectTrust> {
    workspace.ancestors().find_map(|directory| {
        let key = directory.to_string_lossy();
        if let Some(value) = legacy_project_trust(directory, decisions) {
            return Some(ResolvedProjectTrust::Host(value));
        }
        let vote: SavedVote =
            serde_json::from_value(native_votes?.get(key.as_ref())?.clone()).ok()?;
        vote.workspace.verify(directory).ok()?;
        Some(ResolvedProjectTrust::Native(vote.trusted))
    })
}

fn legacy_project_trust(directory: &Path, decisions: &Value) -> Option<bool> {
    decisions
        .get(directory.to_string_lossy().as_ref())
        .and_then(Value::as_bool)
}

#[derive(serde::Deserialize, serde::Serialize)]
struct SavedVote {
    trusted: bool,
    workspace: super::project_trust::WorkspaceIdentity,
}

fn existing_project_trust(workspace: &Path, agent: &Path) -> Result<Option<ResolvedProjectTrust>> {
    let decisions = read_object(&agent.join("trust.json"))?;
    if let Some(decision) = legacy_project_trust(workspace, &decisions) {
        return Ok(Some(ResolvedProjectTrust::Host(decision)));
    }
    // An unavailable native store supplies no votes. Legacy ancestor
    // decisions and host policy still resolve trust normally.
    let native_votes = read_object(&agent.join(NATIVE_TRUST_FILE)).ok();
    Ok(
        stored_project_trust(workspace, &decisions, native_votes.as_ref())
            .or_else(|| default_project_trust(agent).map(ResolvedProjectTrust::Host)),
    )
}

fn default_project_trust(agent: &Path) -> Option<bool> {
    // Settings::load reports a broken file. The trust gate must still choose
    // the conservative default instead of failing before that diagnostic.
    let settings =
        read_object(&agent.join("settings.json")).unwrap_or_else(|_| Value::Object(Map::new()));
    match settings["defaultProjectTrust"].as_str() {
        Some("always") => Some(true),
        Some("never") => Some(false),
        _ => None,
    }
}

// Match Pi's trust gate for ancestor .agents/skills, while keeping the
// user's global ~/.agents/skills available without project approval.
fn has_trust_requiring_project_resources(workspace: &Path, agent: &Path) -> bool {
    if [
        "settings.json",
        "mcp.json",
        "extensions",
        "skills",
        "prompts",
        "themes",
        "SYSTEM.md",
        "APPEND_SYSTEM.md",
    ]
    .iter()
    .any(|name| workspace.join(".pi").join(name).exists())
    {
        return true;
    }
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .map(|path| path.canonicalize().unwrap_or(path));
    let mut build_config = false;
    for directory in workspace.ancestors() {
        let is_home = home.as_deref().is_some_and(|home| {
            #[cfg(windows)]
            {
                directory
                    .to_string_lossy()
                    .eq_ignore_ascii_case(&home.to_string_lossy())
            }
            #[cfg(not(windows))]
            {
                directory == home
            }
        });
        if is_home {
            continue;
        }
        if directory.join(".agents/skills").exists() {
            return true;
        }
        build_config |= [
            ".cargo/config",
            ".cargo/config.toml",
            "rust-toolchain",
            "rust-toolchain.toml",
        ]
        .iter()
        .any(|path| directory.join(path).try_exists().unwrap_or(true));
    }
    // Even without .pi, Cargo and rustup can apply project configuration for
    // user packages. Keep Pi's ordinary no-resource path for other users.
    build_config
        && read_object(&agent.join("settings.json")).map_or(true, |settings| {
            settings["packages"]
                .as_array()
                .is_some_and(|packages| !packages.is_empty())
        })
}

pub(super) fn save_trust_guarded(
    workspace: &Path,
    decision: bool,
    check: impl Fn() -> Result<()>,
) -> Result<()> {
    check()?;
    record_canonical_trust(
        &agent_dir(),
        &workspace.canonicalize()?,
        decision,
        false,
        None,
        &check,
    )
    .map(drop)
    .map_err(Error::from)
}

#[cfg(test)]
fn save_canonical_trust(agent: &Path, workspace: &Path, decision: bool) -> Result<()> {
    record_canonical_trust(agent, workspace, decision, false, None, &|| Ok(()))
        .map(drop)
        .map_err(Error::from)
}

#[derive(Debug)]
enum TrustWriteError {
    MalformedNativeStore(Error),
    Other(Error),
}

impl From<Error> for TrustWriteError {
    fn from(error: Error) -> Self {
        Self::Other(error)
    }
}

impl From<TrustWriteError> for Error {
    fn from(error: TrustWriteError) -> Self {
        match error {
            TrustWriteError::MalformedNativeStore(error) | TrustWriteError::Other(error) => error,
        }
    }
}

fn record_canonical_trust(
    agent: &Path,
    workspace: &Path,
    decision: bool,
    preserve_saved: bool,
    identity: Option<&super::project_trust::WorkspaceIdentity>,
    check: &impl Fn() -> Result<()>,
) -> std::result::Result<bool, TrustWriteError> {
    check()?;
    let path = agent.join("trust.json");
    std::fs::create_dir_all(agent).map_err(Error::from)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.with_extension("lock"))
        .map_err(Error::from)?;
    loop {
        check()?;
        match lock.try_lock() {
            Ok(()) => break,
            Err(std::fs::TryLockError::WouldBlock) => {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(Error::from(error).into()),
        }
    }
    check()?;
    let mut decisions = read_object(&path)?;
    if preserve_saved && let Some(saved) = legacy_project_trust(workspace, &decisions) {
        return Ok(saved);
    }
    let native_path = agent.join(NATIVE_TRUST_FILE);
    let native_votes = if preserve_saved || identity.is_some() {
        read_object(&native_path)
    } else {
        Ok(Value::Null)
    };
    if preserve_saved
        && let Some(saved) = stored_project_trust(workspace, &decisions, native_votes.as_ref().ok())
            .map(ResolvedProjectTrust::trusted)
            .or_else(|| default_project_trust(agent))
    {
        return Ok(saved);
    }
    // The read fallback must never turn an unavailable store into a writable one.
    let mut native_votes = native_votes.map_err(|error| match error {
        Error::Config(_) if identity.is_some() => TrustWriteError::MalformedNativeStore(error),
        error => TrustWriteError::Other(error),
    })?;
    let key = workspace.to_string_lossy().into_owned();
    if let Some(identity) = identity {
        identity.verify(workspace)?;
        native_votes.as_object_mut().expect("object").insert(
            key,
            serde_json::to_value(SavedVote {
                trusted: decision,
                workspace: identity.clone(),
            })
            .map_err(Error::from)?,
        );
        write_json_guarded(&native_path, &native_votes, check)?;
    } else {
        decisions
            .as_object_mut()
            .expect("object")
            .insert(key, Value::Bool(decision));
        write_json_guarded(&path, &decisions, check)?;
    }
    Ok(decision)
}

pub fn update_object(
    path: &Path,
    update: impl FnOnce(&mut Map<String, Value>) -> Result<()>,
) -> Result<()> {
    let shared = if path.file_name().is_some_and(|name| name == "auth.json") {
        Some(super::auth_lock::acquire(path)?)
    } else {
        None
    };
    update_object_locked(path, shared.as_ref(), update)
}

pub(super) fn update_object_locked(
    path: &Path,
    shared: Option<&super::auth_lock::Guard>,
    update: impl FnOnce(&mut Map<String, Value>) -> Result<()>,
) -> Result<()> {
    update_object_using_lock(path, shared, true, update).map(|_| ())
}

fn update_object_using_lock(
    path: &Path,
    shared: Option<&super::auth_lock::Guard>,
    block_on_lock: bool,
    update: impl FnOnce(&mut Map<String, Value>) -> Result<()>,
) -> Result<bool> {
    let auth_path = path;
    let path = match shared {
        Some(guard) => guard.auth_path_for(path)?,
        None => path,
    };
    let parent = path.parent().unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let lock_path = if shared.is_some() && path.file_name().is_none_or(|name| name != "auth.json") {
        let mut path = path.as_os_str().to_os_string();
        path.push(".pi-rs-write.lock");
        std::path::PathBuf::from(path)
    } else {
        path.with_extension("lock")
    };
    let lock = open_json_writer_lock(&lock_path)?;
    if block_on_lock {
        lock.lock()?;
    } else {
        match lock.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
    }
    let catalog = shared
        .and_then(|_| super::openrouter_catalog::AuthCatalog::load(auth_path))
        .filter(super::openrouter_catalog::AuthCatalog::matches_auth_file);
    let mut value = match shared {
        Some(guard) => read_auth_object_locked(guard)?,
        None => read_object_unlocked(path)?,
    };
    let catalog = catalog.and_then(|catalog| {
        if !catalog.matches_auth_file() {
            return None;
        }
        let login = super::model_auth::Keys::parse(&value).openrouter_revision()?;
        Some((catalog, login))
    });
    update(value.as_object_mut().expect("object"))?;
    if let Some(guard) = shared {
        guard.check()?;
    }
    write_json_with_guard(path, &value, shared)?;
    if let (Some((catalog, login)), Some(guard)) = (catalog, shared) {
        // The credential write is complete. A cache I/O error only loses the snapshot.
        let _ = catalog.preserve(guard, login);
    }
    Ok(true)
}

pub(super) fn lock_json_writer(lock_path: &Path) -> Result<std::fs::File> {
    let lock = open_json_writer_lock(lock_path)?;
    lock.lock()?;
    Ok(lock)
}

fn open_json_writer_lock(lock_path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path)
}

pub(super) async fn update_auth_object(
    path: &Path,
    update: impl FnOnce(&mut Map<String, Value>) -> Result<()>,
) -> Result<()> {
    let guard = super::auth_lock::acquire_async(path).await?;
    update_object_locked(path, Some(&guard), update)
}

pub fn read_object(path: &Path) -> Result<Value> {
    if path.file_name().is_none_or(|name| name != "auth.json") {
        return read_object_unlocked(path);
    }
    match super::auth_lock::acquire(path) {
        Ok(guard) => read_auth_object_locked(&guard),
        Err(error) => read_readonly_auth(path, error),
    }
}

pub(super) async fn read_auth_object(path: &Path) -> Result<Value> {
    match super::auth_lock::acquire_async(path).await {
        Ok(guard) => read_auth_object_locked(&guard),
        Err(error) => read_readonly_auth(path, error),
    }
}

pub(super) fn read_auth_object_locked(guard: &super::auth_lock::Guard) -> Result<Value> {
    let value = read_object_with_format(guard.auth_path()?, false, false)?;
    guard.check()?;
    Ok(value)
}

fn same_auth_metadata(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    if a.len() != b.len() || a.modified().ok() != b.modified().ok() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        a.dev() == b.dev()
            && a.ino() == b.ino()
            && a.ctime() == b.ctime()
            && a.ctime_nsec() == b.ctime_nsec()
    }
    #[cfg(not(unix))]
    {
        a.created().ok() == b.created().ok()
    }
}

// If lock creation is denied, use checked snapshots. Any observed lock or
// concurrent change fails closed; do not infer access from Unix mode bits.
pub(super) fn read_readonly_auth(path: &Path, error: Error) -> Result<Value> {
    let denied = matches!(&error, Error::Io(e) if e.kind() == std::io::ErrorKind::PermissionDenied || e.raw_os_error() == Some(libc::EROFS));
    if !denied {
        return Err(error);
    }
    let requested = path;
    let path = super::auth_lock::resolved_auth_path(requested)?;
    let lock = super::auth_lock::lock_path(&path);
    let unlocked = || match std::fs::symlink_metadata(&lock) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(Error::Config(
            "auth.json is locked; cannot read a read-only store safely".into(),
        )),
        Err(e) => Err(Error::Io(e)),
    };
    let snapshot = || -> Result<Option<(Vec<u8>, std::fs::Metadata)>> {
        match std::fs::File::open(&path) {
            Ok(mut file) => {
                use std::io::Read;
                let before = file.metadata()?;
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                let after = file.metadata()?;
                if !same_auth_metadata(&before, &after) {
                    return Err(Error::Config("auth.json changed while reading".into()));
                }
                Ok(Some((bytes, after)))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    };
    unlocked()?;
    let first = snapshot()?;
    unlocked()?;
    let second = snapshot()?;
    unlocked()?;
    let same = match (&first, &second) {
        (None, None) => true,
        (Some((a, ma)), Some((b, mb))) => a == b && same_auth_metadata(ma, mb),
        _ => false,
    };
    if !same {
        return Err(Error::Config("auth.json changed while reading".into()));
    }
    // A writer could finish and remove its lock after the second read; compare
    // the path again after the final lock check before accepting the snapshot.
    let current = match std::fs::metadata(&path) {
        Ok(value) => Some(value),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    if super::auth_lock::resolved_auth_path(requested)? != path
        || !match (&second, current.as_ref()) {
            (None, None) => true,
            (Some((_, before)), Some(after)) => same_auth_metadata(before, after),
            _ => false,
        }
    {
        return Err(Error::Config("auth.json changed while reading".into()));
    }
    match second {
        None => Ok(Value::Object(Map::new())),
        Some((bytes, _)) => {
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|e| Error::Config(format!("{}: {e}", path.display())))?;
            if !value.is_object() {
                return Err(Error::Config(format!(
                    "{} must contain an object",
                    path.display()
                )));
            }
            Ok(value)
        }
    }
}

enum JsonObjectError {
    Read(std::io::Error),
    Parse(String),
    NotAnObject,
}

pub(super) fn read_object_unlocked(path: &Path) -> Result<Value> {
    let name = path.file_name();
    let settings = name.is_some_and(|name| name == "settings.json");
    read_object_with_format(
        path,
        settings,
        settings
            || name.is_some_and(|name| {
                name == "mcp.json" || name == "models.json" || name == "keybindings.json"
            }),
    )
}

fn read_object_with_format(path: &Path, empty_is_object: bool, allow_bom: bool) -> Result<Value> {
    object_result(path, read_json_object(path, empty_is_object, allow_bom))
}

pub(super) fn read_project_mcp(args: &super::Cli) -> Result<Value> {
    let path = args.project_directory().join(".pi/mcp.json");
    #[cfg(unix)]
    if let Some(identity) = &args.project_workspace {
        let anchor = identity.settings_directory(&args.workspace)?;
        let bytes = settings_path::read_project_file(identity.path(), &anchor, "mcp.json");
        args.verify_project_workspace()?;
        return object_result(&path, parse_json_object(&path, bytes, false, true));
    }
    read_object(&path)
}

fn object_result(path: &Path, result: std::result::Result<Value, JsonObjectError>) -> Result<Value> {
    result.map_err(|error| match error {
        JsonObjectError::Read(error) => error.into(),
        JsonObjectError::Parse(reason) => Error::Config(format!("{}: {reason}", path.display())),
        JsonObjectError::NotAnObject => {
            Error::Config(format!("{} must contain an object", path.display()))
        }
    })
}

fn read_json_object(
    path: &Path,
    empty_is_object: bool,
    allow_bom: bool,
) -> std::result::Result<Value, JsonObjectError> {
    parse_json_object(path, std::fs::read(path), empty_is_object, allow_bom)
}

fn parse_json_object(
    path: &Path,
    bytes: std::io::Result<Vec<u8>>,
    empty_is_object: bool,
    allow_bom: bool,
) -> std::result::Result<Value, JsonObjectError> {
    match bytes {
        Ok(bytes) => {
            // Pi treats an empty settings file as an empty settings scope.
            if bytes.is_empty() && empty_is_object {
                return Ok(Value::Object(Map::new()));
            }
            // Pi accepts a UTF-8 BOM in these configuration files.
            let input = if allow_bom {
                bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(&bytes)
            } else {
                &bytes
            };
            let normalized;
            let input = if path.file_name().is_some_and(|name| name == "models.json") {
                normalized = super::models_json::normalize(input);
                normalized.as_slice()
            } else {
                input
            };
            let value: Value = serde_json::from_slice(input).map_err(|error| {
                let reason = if path.file_name().is_some_and(|name| name == "settings.json")
                    && let Ok(text) = std::str::from_utf8(input)
                {
                    pi_rs::json_syntax_diagnostic(text, &error)
                } else {
                    error.to_string()
                };
                JsonObjectError::Parse(reason)
            })?;
            if !value.is_object() {
                return Err(JsonObjectError::NotAnObject);
            }
            Ok(value)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Value::Object(Map::new())),
        Err(error) => Err(JsonObjectError::Read(error)),
    }
}

#[cfg(test)]
static JSON_WRITE_FAULT: std::sync::Mutex<Vec<(std::path::PathBuf, bool, &'static str)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(super) fn fail_json_write_for_test(path: &Path, pending: bool, stage: &'static str) {
    JSON_WRITE_FAULT.lock().unwrap().push((
        super::auth_lock::resolved_auth_path(path).unwrap(),
        pending,
        stage,
    ));
}

#[cfg(test)]
fn injected_json_write_failure(path: &Path, value: &Value, stage: &'static str) -> Result<()> {
    let mut fault = JSON_WRITE_FAULT.lock().unwrap();
    let pending = value["radius"][super::radius_auth::REFRESH_PENDING].is_object();
    if let Some(index) = fault
        .iter()
        .position(|(target, phase, point)| target == path && *phase == pending && *point == stage)
    {
        fault.remove(index);
        return Err(Error::Io(std::io::Error::other(
            "injected JSON write failure",
        )));
    }
    Ok(())
}

pub fn write_json(path: &Path, value: &Value) -> Result<()> {
    write_json_inner(path, value, None, &|| Ok(()))
}

fn write_json_guarded(path: &Path, value: &Value, check: &impl Fn() -> Result<()>) -> Result<()> {
    write_json_inner(path, value, None, check)
}

fn write_json_with_guard(
    path: &Path,
    value: &Value,
    guard: Option<&super::auth_lock::Guard>,
) -> Result<()> {
    write_json_inner(path, value, guard, &|| Ok(()))
}

fn write_json_inner(
    path: &Path,
    value: &Value,
    guard: Option<&super::auth_lock::Guard>,
    check: &impl Fn() -> Result<()>,
) -> Result<()> {
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    writeln!(file)?;
    #[cfg(test)]
    injected_json_write_failure(path, value, "file-sync")?;
    file.as_file().sync_all()?;
    #[cfg(test)]
    injected_json_write_failure(path, value, "rename")?;
    check()?;
    #[cfg(windows)]
    if let Some(guard) = guard {
        persist_locked_auth(file, path, guard)?;
    } else {
        file.persist(path).map_err(|error| Error::Io(error.error))?;
    }
    #[cfg(not(windows))]
    {
        let _ = guard;
        file.persist(path).map_err(|error| Error::Io(error.error))?;
    }
    #[cfg(all(test, unix))]
    injected_json_write_failure(path, value, "directory-sync")?;
    #[cfg(unix)]
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

#[cfg(all(test, windows))]
std::thread_local! {
    static AUTH_REPLACE_BLOCKING_READER: std::cell::RefCell<Option<(PathBuf, std::fs::File)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(windows)]
fn persist_locked_auth(
    mut file: tempfile::NamedTempFile,
    path: &Path,
    guard: &super::auth_lock::Guard,
) -> Result<()> {
    use std::time::{Duration, Instant};
    use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION};

    // A reader may hold the destination open while resolving the auth lock
    // path. Retry replacement with the same synced file under the same lock.
    let deadline = Instant::now() + Duration::from_millis(250);
    loop {
        guard.check()?;
        match file.persist(path) {
            Ok(_) => return Ok(()),
            Err(error)
                if matches!(
                    error.error.raw_os_error().map(|code| code as u32),
                    Some(ERROR_ACCESS_DENIED | ERROR_SHARING_VIOLATION)
                ) && Instant::now() < deadline =>
            {
                #[cfg(test)]
                AUTH_REPLACE_BLOCKING_READER.with(|reader| {
                    let mut reader = reader.borrow_mut();
                    if reader.as_ref().is_some_and(|(target, _)| target == path) {
                        drop(reader.take());
                    }
                });
                file = error.file;
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => return Err(Error::Io(error.error)),
        }
    }
}

fn merge(base: &mut Value, overlay: Value) {
    if let (Value::Object(base), Value::Object(overlay)) = (base, overlay) {
        for (key, value) in overlay {
            if let Some(prior) = base.get_mut(&key) {
                if key == "defaultTools"
                    && let (Some(base_tools), Some(project_tools)) =
                        (prior.as_array_mut(), value.as_array())
                    && project_tools.iter().all(|entry| {
                        entry
                            .as_str()
                            .is_some_and(|entry| entry.starts_with(['+', '-']))
                    })
                {
                    base_tools.extend(project_tools.iter().cloned());
                    continue;
                }
                if prior.is_object() && value.is_object() {
                    merge(prior, value);
                    continue;
                }
                if matches!(
                    key.as_str(),
                    "extensions" | "skills" | "prompts" | "themes" | "packages"
                ) && prior.is_array()
                    && value.is_array()
                {
                    let list = prior.as_array_mut().expect("array");
                    for entry in value.as_array().expect("array") {
                        if !list.contains(entry) {
                            list.push(entry.clone());
                        }
                    }
                    continue;
                }
            }
            base.insert(key, value);
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(windows)]
    #[test]
    fn auth_update_retries_atomic_replacement_while_a_reader_has_the_file_open() {
        use super::{AUTH_REPLACE_BLOCKING_READER, Error, read_object, update_object, write_json};
        use serde_json::{Value, json};
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_READ, FILE_SHARE_WRITE};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("auth.json");
        write_json(&path, &json!({"old": true})).unwrap();
        let reader = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .open(&path)
            .unwrap();
        assert!(matches!(
            write_json(&path, &json!({"new": true})),
            Err(Error::Io(error)) if matches!(error.raw_os_error(), Some(5 | 32))
        ));

        // Keep the reader open through serialization and sync. Only a real
        // sharing error from the locked persist attempt releases it.
        let resolved = super::super::auth_lock::resolved_auth_path(&path).unwrap();
        AUTH_REPLACE_BLOCKING_READER.with(|slot| {
            assert!(slot.replace(Some((resolved, reader))).is_none());
        });
        let result = update_object(&path, |data| {
            data.insert("new".into(), Value::Bool(true));
            Ok(())
        });
        let remaining_reader = AUTH_REPLACE_BLOCKING_READER.with(|slot| slot.take());
        result.unwrap();
        assert!(remaining_reader.is_none(), "locked persist never retried");
        assert_eq!(
            read_object(&path).unwrap(),
            json!({"old": true, "new": true})
        );
    }

    #[test]
    fn cache_warming_uses_pi_default_and_user_setting() {
        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("user.json");
        let project = root.path().join(".pi");
        std::fs::create_dir(&project).unwrap();
        std::fs::write(project.join("settings.json"), r#"{"cacheWarming":"off"}"#).unwrap();
        for (settings, expected) in [
            ("{}", "idle"),
            (r#"{"cacheWarming":"streaming"}"#, "streaming"),
            (r#"{"cacheWarming":"idle"}"#, "idle"),
            (r#"{"cacheWarming":"off"}"#, "off"),
        ] {
            std::fs::write(&user, settings).unwrap();
            let settings = super::Settings::load_from_paths(root.path(), true, &user).unwrap();
            assert_eq!(settings.cache_warming_mode(), expected);
        }
        std::fs::write(&user, r#"{"cacheWarming":"unknown"}"#).unwrap();
        assert!(super::Settings::load_from_paths(root.path(), true, &user).is_err());
    }

    #[test]
    fn true_color_setting_only_accepts_booleans_in_effective_settings() {
        let directory = tempfile::tempdir().unwrap();
        let user = directory.path().join("settings.json");
        let workspace = directory.path().join("project");
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        let project = workspace.join(".pi/settings.json");
        std::fs::write(&user, br#"{"terminal":{"trueColor":true}}"#).unwrap();
        std::fs::write(&project, br#"{"terminal":{"trueColor":false}}"#).unwrap();
        let load = |trusted| super::Settings::load_from_paths(&workspace, trusted, &user).unwrap();
        assert_eq!(load(false).terminal_true_color(), Some(true));
        assert_eq!(load(true).terminal_true_color(), Some(false));
        std::fs::write(project, br#"{"terminal":{"trueColor":"auto"}}"#).unwrap();
        assert_eq!(load(true).terminal_true_color(), None);
    }

    #[test]
    fn terminal_image_setting_uses_the_effective_layer_and_exact_pi_values() {
        use crate::ui::images::{Protocol, ProtocolOverride};
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let user = directory.path().join("settings.json");
        let workspace = directory.path().join("project");
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        let project = workspace.join(".pi/settings.json");
        std::fs::write(
            &user,
            br#"{"terminal":{"images":"kitty","showImages":false}}"#,
        )
        .unwrap();
        let load = |trusted| super::Settings::load_from_paths(&workspace, trusted, &user).unwrap();
        for (value, expected) in [
            (json!("iterm2"), ProtocolOverride::Forced(Protocol::Iterm2)),
            (json!(false), ProtocolOverride::Disabled),
            (json!(true), ProtocolOverride::Auto),
            (json!("KITTY"), ProtocolOverride::Auto),
            (json!("auto"), ProtocolOverride::Auto),
            (json!("other"), ProtocolOverride::Auto),
            (json!(null), ProtocolOverride::Auto),
        ] {
            let layer = json!({"terminal": {"images": value}});
            std::fs::write(&project, layer.to_string()).unwrap();
            let untrusted = load(false);
            assert_eq!(
                untrusted.terminal_image_override(),
                ProtocolOverride::Forced(Protocol::Kitty)
            );
            let trusted = load(true);
            assert_eq!(trusted.terminal_image_override(), expected, "{layer}");
            assert!(!trusted.show_terminal_images());
        }
        assert_eq!(
            super::Settings::default().terminal_image_override(),
            ProtocolOverride::Auto
        );
    }

    #[test]
    fn legacy_notices_migrate_per_layer_and_explicit_fields_win() {
        use super::{NoticeKind, Settings};
        use serde_json::json;

        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("settings.json");
        let workspace = root.path().join("project");
        let project = workspace.join(".pi/settings.json");
        std::fs::create_dir_all(project.parent().unwrap()).unwrap();
        let original_user = r#"{"showCacheMissNotices":true,"notices":{"cacheMisses":true,"cacheWarming":false,"extensionFlag":true},"customSetting":7}"#;
        let original_project = r#"{"showCacheMissNotices":false,"notices":{"cacheWarming":true}}"#;
        std::fs::write(&user, original_user).unwrap();
        std::fs::write(&project, original_project).unwrap();

        let read_notices =
            |settings: &Settings| NoticeKind::ALL.map(|kind| settings.notices().shows(kind));
        assert_eq!(read_notices(&Settings::default()), [false; 4]);
        let user_only = Settings::load_from_paths(&workspace, false, &user).unwrap();
        assert_eq!(read_notices(&user_only), [true, false, true, true]);
        let mut settings = Settings::load_from_paths(&workspace, true, &user).unwrap();
        assert_eq!(read_notices(&settings), [false, true, false, false]);
        assert!(settings.value().get("showCacheMissNotices").is_none());
        assert_eq!(settings.cache_warming_mode(), "idle");
        assert_eq!(std::fs::read_to_string(&user).unwrap(), original_user);
        assert_eq!(std::fs::read_to_string(&project).unwrap(), original_project);

        settings
            .set_user_member_at(&user, "notices", "reasoningDrops", json!(false))
            .unwrap();
        assert_eq!(
            super::read_object(&user).unwrap(),
            json!({
                "notices": {
                    "cacheMisses": true,
                    "cacheWarming": false,
                    "compactionCosts": true,
                    "reasoningDrops": false,
                    "extensionFlag": true
                },
                "customSetting": 7
            })
        );
        assert_eq!(read_notices(&settings), [false, true, false, false]);
        assert_eq!(std::fs::read_to_string(&project).unwrap(), original_project);
    }

    #[test]
    fn saving_one_notice_does_not_materialize_defaults_or_project_values() {
        use super::{NoticeKind, Settings};
        use serde_json::json;

        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("settings.json");
        let workspace = root.path().join("project");
        let project = workspace.join(".pi/settings.json");
        std::fs::create_dir_all(project.parent().unwrap()).unwrap();
        std::fs::write(
            &project,
            r#"{"notices":{"cacheMisses":true,"reasoningDrops":false}}"#,
        )
        .unwrap();
        let mut settings = Settings::load_from_paths(&workspace, true, &user).unwrap();
        settings
            .set_user_member_at(&user, "notices", "reasoningDrops", json!(true))
            .unwrap();

        assert_eq!(
            super::read_object(&user).unwrap(),
            json!({"notices":{"reasoningDrops":true}})
        );
        let notices = settings.notices();
        assert!(notices.shows(NoticeKind::CacheMisses));
        assert!(!notices.shows(NoticeKind::ReasoningDrops));
        assert!(
            Settings::load_from_paths(&workspace, false, &user)
                .unwrap()
                .notices()
                .shows(NoticeKind::ReasoningDrops)
        );
    }

    #[test]
    fn terminal_capability_settings_preserve_non_boolean_values() {
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("settings.json");
        for value in [
            json!(true),
            json!(false),
            json!("auto"),
            json!(null),
            json!(1),
            json!(["legacy"]),
            json!({"legacy": true}),
        ] {
            let terminal = json!({"hyperlinks": value, "trueColor": value});
            std::fs::write(&path, json!({"terminal": terminal}).to_string()).unwrap();
            let mut settings = Settings::load_from_paths(directory.path(), false, &path).unwrap();
            assert_eq!(settings.terminal_hyperlinks(), value.as_bool());
            assert_eq!(settings.terminal_true_color(), value.as_bool());
            assert_eq!(settings.value()["terminal"], terminal);

            settings
                .set_user_member_at(&path, "terminal", "showImages", json!(false))
                .unwrap();
            let saved: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(saved["terminal"]["hyperlinks"], value);
            assert_eq!(saved["terminal"]["trueColor"], value);
        }
    }

    #[test]
    fn bundled_settings_schema_means_the_same_under_draft_7() {
        // Keywords that 2020-12 added or changed, which draft 7 would read
        // differently or ignore.
        fn check(value: &serde_json::Value) {
            match value {
                serde_json::Value::Object(object) => {
                    for (key, value) in object {
                        let changed = matches!(
                            key.as_str(),
                            "$ref" | "$defs" | "$dynamicRef" | "prefixItems" | "additionalItems"
                                | "dependentRequired" | "dependentSchemas" | "dependencies"
                                | "minContains" | "maxContains" | "unevaluatedItems"
                                | "unevaluatedProperties"
                        ) || key == "items" && value.is_array();
                        assert!(
                            !changed,
                            "{key} differs between drafts"
                        );
                        check(value);
                    }
                }
                serde_json::Value::Array(values) => values.iter().for_each(check),
                _ => {}
            }
        }
        let schema: serde_json::Value =
            serde_json::from_str(include_str!("../assets/settings.schema.json")).unwrap();
        jsonschema::draft202012::meta::validate(&schema).unwrap();
        check(&schema);
    }

    #[test]
    fn notice_settings_schema_reports_invalid_members_without_overwriting_them() {
        use serde_json::json;

        for kind in super::NoticeKind::ALL {
            let value = json!({"showCacheMissNotices":true,"notices":{(kind.key()):"invalid"}});
            let error = super::validate_settings(&value, std::path::Path::new("settings.json"))
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("settings.json/notices/{}", kind.key()))
            );
        }
        let value = json!({"showCacheMissNotices":true,"notices":[]});
        let error =
            super::validate_settings(&value, std::path::Path::new("settings.json")).unwrap_err();
        assert!(error.to_string().contains("settings.json/notices"));
    }

    #[test]
    fn legacy_settings_migrate_per_layer_without_rewriting_files() {
        use clap::Parser;
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let global = root.path().join("global/settings.json");
        let workspace = root.path().join("project");
        std::fs::create_dir_all(global.parent().unwrap()).unwrap();
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        let global_value = json!({"queueMode":"all", "skills":{"enableSkillCommands":false,"customDirectories":["global-skills"]}});
        let project_value = json!({"queueMode":"one-at-a-time", "skills":{"enableSkillCommands":true,"customDirectories":["project-skills"]}});
        std::fs::write(&global, global_value.to_string()).unwrap();
        std::fs::write(
            workspace.join(".pi/settings.json"),
            project_value.to_string(),
        )
        .unwrap();
        for (base, name) in [
            (global.parent().unwrap(), "global-skills"),
            (workspace.join(".pi").as_path(), "project-skills"),
        ] {
            let path = base.join(name).join(name);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(
                path.join("SKILL.md"),
                format!("---\nname: {name}\ndescription: fixture\n---\nInstructions\n"),
            )
            .unwrap();
        }

        let trusted = super::Settings::load_from_paths(&workspace, true, &global).unwrap();
        assert_eq!(trusted.string("steeringMode"), Some("one-at-a-time"));
        assert_eq!(trusted.boolean("enableSkillCommands"), Some(true));
        let layers = trusted.resource_layers("skills").unwrap();
        assert_eq!(
            layers[0],
            (
                global.parent().unwrap().to_owned(),
                vec!["global-skills".into()]
            )
        );
        assert_eq!(
            layers[1],
            (workspace.join(".pi"), vec!["project-skills".into()])
        );
        let mut args = super::super::Cli::try_parse_from([
            "pi",
            "--offline",
            "--no-extensions",
            "--no-prompt-templates",
            "--no-themes",
        ])
        .unwrap();
        args.workspace = workspace.clone();
        args.trusted = true;
        args.settings = trusted;
        assert_eq!(
            super::super::backend::configured_queue_mode(&args, "steeringMode").unwrap(),
            pi_rs::QueueMode::OneAtATime
        );
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(resources.skills.contains_key("global-skills"));
        assert!(resources.skills.contains_key("project-skills"));

        let untrusted = super::Settings::load_from_paths(&workspace, false, &global).unwrap();
        assert_eq!(untrusted.string("steeringMode"), Some("all"));
        assert_eq!(untrusted.boolean("enableSkillCommands"), Some(false));
        assert_eq!(untrusted.resource_layers("skills").unwrap().len(), 1);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&std::fs::read(&global).unwrap()).unwrap(),
            global_value
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(
                &std::fs::read(workspace.join(".pi/settings.json")).unwrap()
            )
            .unwrap(),
            project_value
        );
        let mut untrusted = untrusted;
        untrusted
            .set_user_values_at(&global, &[("hideThinkingBlock".into(), json!(true))])
            .unwrap();
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&global).unwrap()).unwrap();
        assert_eq!(saved["skills"], global_value["skills"]);
        assert_eq!(saved["queueMode"], "all");
        assert_eq!(saved["hideThinkingBlock"], true);
    }

    #[test]
    fn legacy_websocket_settings_migrate_per_layer_without_rewriting() {
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("workspace");
        let project = workspace.join(".pi/settings.json");
        std::fs::create_dir_all(project.parent().unwrap()).unwrap();
        let global = directory.path().join("settings.json");

        for (user, local, trusted, untrusted) in [
            (
                json!({"websockets":true}),
                json!({"websockets":false}),
                "sse",
                "websocket",
            ),
            (
                json!({"websockets":false}),
                json!({"transport":"websocket-cached","websockets":true}),
                "websocket-cached",
                "sse",
            ),
            (
                json!({"transport":"auto","websockets":false}),
                json!({"websockets":"true"}),
                "auto",
                "auto",
            ),
        ] {
            let user = user.to_string();
            let local = local.to_string();
            std::fs::write(&global, &user).unwrap();
            std::fs::write(&project, &local).unwrap();
            for (trust, expected) in [(true, trusted), (false, untrusted)] {
                let settings =
                    super::Settings::load_from_paths(&workspace, trust, &global).unwrap();
                assert_eq!(settings.string("transport"), Some(expected));
            }
            assert_eq!(std::fs::read_to_string(&global).unwrap(), user);
            assert_eq!(std::fs::read_to_string(&project).unwrap(), local);
        }
    }

    #[test]
    fn legacy_settings_respect_modern_fields_and_empty_skill_paths() {
        use serde_json::json;
        let mut value = json!({"queueMode":"all","steeringMode":"one-at-a-time", "enableSkillCommands":true, "skills":{"enableSkillCommands":false,"customDirectories":[]}});
        super::migrate_legacy_settings(&mut value);
        assert_eq!(value["steeringMode"], "one-at-a-time");
        assert_eq!(value["enableSkillCommands"], true);
        assert!(value.get("skills").is_none());
        super::validate_settings(&value, std::path::Path::new("settings.json")).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn project_trust_settings_reload_uses_the_verified_directory_during_a_path_swap() {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("workspace");
        let original = root.path().join("original");
        let replacement = root.path().join("replacement");
        let user = root.path().join("settings.json");
        std::fs::write(&user, r#"{"followUpMode":"all"}"#).unwrap();
        for (path, mode) in [(&workspace, "one-at-a-time"), (&replacement, "all")] {
            std::fs::create_dir_all(path.join(".pi")).unwrap();
            std::fs::write(
                path.join("project-settings.json"),
                format!("\u{feff}{{\"steeringMode\":\"{mode}\"}}"),
            )
            .unwrap();
            std::os::unix::fs::symlink("../project-settings.json", path.join(".pi/settings.json"))
                .unwrap();
        }

        let identity = crate::project_trust::WorkspaceIdentity::capture(&workspace).unwrap();
        let directory = identity.settings_directory(&workspace).unwrap();
        let previous = super::Settings::load_from_paths(&workspace, true, &user).unwrap();
        std::fs::rename(&workspace, &original).unwrap();
        std::fs::rename(&replacement, &workspace).unwrap();

        let unguarded = super::Settings::load_from_paths_with_previous(
            &workspace,
            true,
            &user,
            Some(&previous),
        )
        .unwrap();
        let scoped = super::Settings::load_from_paths_with_directory(
            &workspace,
            true,
            &user,
            Some(&previous),
            Some((identity.path(), &directory)),
        )
        .unwrap();

        std::fs::rename(&workspace, &replacement).unwrap();
        std::fs::rename(&original, &workspace).unwrap();
        identity.verify(&workspace).unwrap();
        assert_eq!(unguarded.string("steeringMode"), Some("all"));
        assert_eq!(scoped.string("steeringMode"), Some("one-at-a-time"));
        assert_eq!(scoped.string("followUpMode"), Some("all"));
        assert_eq!(scoped.resource_layers[1].0, identity.path().join(".pi"));
        assert!(scoped.diagnostics().is_empty());
    }

    #[test]
    fn project_trust_guarded_write_checks_before_replacement() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("trust.json");
        std::fs::write(&path, b"{\"prior\":true}").unwrap();
        let rejected = super::write_json_guarded(&path, &serde_json::json!({"new": true}), &|| {
            Err(super::Error::Cancelled)
        });
        assert!(matches!(rejected, Err(super::Error::Cancelled)));
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"prior\":true}");
        super::write_json_guarded(&path, &serde_json::json!({"new": true}), &|| Ok(())).unwrap();
        assert_eq!(super::read_object_unlocked(&path).unwrap()["new"], true);
    }

    #[test]
    fn project_trust_preflight_runs_only_for_pending_host_decisions() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        std::fs::create_dir(&agent).unwrap();
        let parent = root.path().join("repo");
        let workspace = parent.join("subdir");
        std::fs::create_dir_all(&workspace).unwrap();
        let resolve = |workspace: &std::path::Path, explicit| {
            let called = std::cell::Cell::new(false);
            let result = super::resolve_project_trust(
                workspace,
                explicit,
                &agent,
                |_| {
                    called.set(true);
                    []
                },
                |_| unreachable!(),
            )
            .unwrap();
            assert!(!called.get(), "preflight ran for a resolved host decision");
            result
        };
        assert_eq!(resolve(&workspace, None), Some(true));
        std::fs::create_dir(workspace.join(".pi")).unwrap();
        std::fs::write(
            workspace.join(".pi/settings.json"),
            r#"{"defaultProjectTrust":"always"}"#,
        )
        .unwrap();
        for (default, expected) in [("always", true), ("never", false)] {
            std::fs::write(
                agent.join("settings.json"),
                serde_json::json!({"defaultProjectTrust": default}).to_string(),
            )
            .unwrap();
            assert_eq!(resolve(&workspace, None), Some(expected));
        }
        let parent = parent.canonicalize().unwrap();
        super::save_canonical_trust(&agent, &parent, false).unwrap();
        assert_eq!(resolve(&workspace, None), Some(false));
        assert_eq!(resolve(&workspace, Some(true)), Some(true));
        super::save_canonical_trust(&agent, &parent, true).unwrap();
        assert_eq!(resolve(&workspace, None), Some(true));
        assert_eq!(resolve(&workspace, Some(false)), Some(false));
        std::fs::write(agent.join("trust.json"), "{").unwrap();
        assert_eq!(
            resolve(&workspace.join("missing"), Some(false)),
            Some(false)
        );
    }

    #[test]
    fn project_trust_exact_and_inherited_legacy_decisions_survive_invalid_native_store() {
        use serde_json::json;

        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("project");
        std::fs::create_dir(&agent).unwrap();
        std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let child = workspace.join("child");
        std::fs::create_dir(&child).unwrap();
        let native_path = agent.join(super::NATIVE_TRUST_FILE);
        let resolve = |workspace: &std::path::Path| {
            super::resolve_project_trust(
                workspace,
                None,
                &agent,
                |_| -> [std::result::Result<Option<super::ProjectTrustVote>, String>; 0] {
                    panic!("preflight must not run")
                },
                |_| unreachable!(),
            )
        };

        for contents in [b"{".as_slice(), b"[]"] {
            std::fs::write(&native_path, contents).unwrap();
            for decision in [true, false] {
                std::fs::write(
                    agent.join("trust.json"),
                    json!({(workspace.to_str().unwrap()): decision}).to_string(),
                )
                .unwrap();
                for target in [&workspace, &child] {
                    assert_eq!(resolve(target).unwrap(), Some(decision));
                    // The locked publish path must also preserve a newly saved decision.
                    assert_eq!(
                        super::record_canonical_trust(
                            &agent,
                            target,
                            !decision,
                            true,
                            None,
                            &|| Ok(()),
                        )
                        .unwrap(),
                        decision
                    );
                }
                assert_eq!(std::fs::read(&native_path).unwrap(), contents);
            }
        }
    }

    #[test]
    fn project_trust_malformed_native_store_uses_host_policy_without_repairing_stores() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("workspace");
        std::fs::create_dir(&agent).unwrap();
        std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let legacy_path = agent.join("trust.json");
        let native_path = agent.join(super::NATIVE_TRUST_FILE);
        let settings_path = agent.join("settings.json");
        let resolve =
            || super::resolve_project_trust(&workspace, None, &agent, |_| [], |_| unreachable!());
        std::fs::write(&native_path, b"{").unwrap();
        for (policy, decision) in [
            ("ask", None),
            ("always", Some(true)),
            ("never", Some(false)),
        ] {
            std::fs::write(
                &settings_path,
                serde_json::json!({"defaultProjectTrust":policy}).to_string(),
            )
            .unwrap();
            assert_eq!(resolve().unwrap(), decision);
        }
        std::fs::remove_file(settings_path).unwrap();
        #[cfg(unix)]
        {
            let identity = crate::project_trust::WorkspaceIdentity::capture(&workspace).unwrap();
            assert!(matches!(
                super::record_canonical_trust(
                    &agent,
                    &workspace,
                    true,
                    true,
                    Some(&identity),
                    &|| Ok(()),
                ),
                Err(super::TrustWriteError::MalformedNativeStore(_))
            ));
        }
        assert!(!legacy_path.exists());
        assert_eq!(std::fs::read(&native_path).unwrap(), b"{");

        super::save_canonical_trust(&agent, &workspace, false).unwrap();
        assert_eq!(resolve().unwrap(), Some(false));
        assert_eq!(std::fs::read(&native_path).unwrap(), b"{");
        std::fs::write(&legacy_path, b"[]").unwrap();
        assert!(resolve().is_err());
        assert!(super::save_canonical_trust(&agent, &workspace, true).is_err());
        assert_eq!(std::fs::read(&legacy_path).unwrap(), b"[]");
        assert_eq!(std::fs::read(&native_path).unwrap(), b"{");
    }

    #[cfg(unix)]
    #[test]
    fn project_trust_unreadable_native_store_uses_host_policy_and_reports_save_errors() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let native_path = agent.join(super::NATIVE_TRUST_FILE);
        let legacy_path = agent.join("trust.json");
        let settings_path = agent.join("settings.json");
        let parent = root.path().join("parent");
        let workspace = parent.join("workspace");
        std::fs::create_dir_all(&native_path).unwrap();
        std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let parent = workspace.parent().unwrap();
        let identity = crate::project_trust::WorkspaceIdentity::capture(&workspace).unwrap();
        assert!(matches!(
            super::read_object(&native_path),
            Err(super::Error::Io(_))
        ));

        let resolve =
            || super::resolve_project_trust(&workspace, None, &agent, |_| [], |_| unreachable!());
        let remember_vote = || {
            super::record_canonical_trust(
                &agent,
                &workspace,
                true,
                true,
                Some(&identity),
                &|| Ok(()),
            )
        };
        std::fs::write(&settings_path, r#"{"defaultProjectTrust":"always"}"#).unwrap();
        std::fs::write(
            &legacy_path,
            serde_json::json!({(parent.to_str().unwrap()): false}).to_string(),
        )
        .unwrap();
        assert_eq!(resolve().unwrap(), Some(false));
        assert!(!remember_vote().unwrap());
        std::fs::remove_file(&legacy_path).unwrap();
        assert_eq!(resolve().unwrap(), Some(true));
        std::fs::write(&settings_path, r#"{"defaultProjectTrust":"never"}"#).unwrap();
        assert_eq!(resolve().unwrap(), Some(false));
        assert!(!remember_vote().unwrap());
        std::fs::remove_file(&settings_path).unwrap();
        assert_eq!(resolve().unwrap(), None);

        let result = super::resolve_project_trust_guarded(
            &workspace,
            None,
            &agent,
            Some(&identity),
            |_| {
                [Ok(Some(super::ProjectTrustVote {
                    trusted: true,
                    remember: true,
                }))]
            },
            |_| panic!("a native save I/O failure must propagate"),
            || Ok(()),
        );
        assert!(matches!(result, Err(super::Error::Io(_))));
        assert!(native_path.is_dir());
        assert!(!legacy_path.exists());

        super::save_canonical_trust(&agent, &workspace, false).unwrap();
        assert_eq!(resolve().unwrap(), Some(false));
        std::fs::remove_file(&legacy_path).unwrap();
        std::fs::create_dir(&legacy_path).unwrap();
        assert!(matches!(resolve(), Err(super::Error::Io(_))));
        assert!(matches!(
            super::save_canonical_trust(&agent, &workspace, true),
            Err(super::Error::Io(_))
        ));
    }

    #[test]
    fn project_trust_preflight_resolves_in_order_and_remembers_only_decisive_votes() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("project");
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        std::fs::write(
            workspace.join(".pi/settings.json"),
            r#"{"defaultProjectTrust":"always"}"#,
        )
        .unwrap();
        let canonical = workspace.canonicalize().unwrap();
        for (decision, remember) in [(None, false), (Some(true), false), (Some(false), true)] {
            let mut calls = Vec::new();
            let mut warnings = Vec::new();
            let result = super::resolve_project_trust(
                &workspace,
                None,
                &agent,
                |cwd| {
                    assert_eq!(cwd, canonical);
                    let calls = &mut calls;
                    ["failed", "undecided", "policy", "last"]
                        .into_iter()
                        .map(move |id| {
                            calls.push(id);
                            match id {
                                "failed" => Err("failed: fixture runtime error".into()),
                                "policy" => Ok(decision
                                    .map(|trusted| super::ProjectTrustVote { trusted, remember })),
                                _ => Ok(None),
                            }
                        })
                },
                |warning| warnings.push(warning),
            )
            .unwrap();
            assert_eq!(result, decision);
            assert_eq!(warnings, ["failed: fixture runtime error"]);
            if decision.is_some() {
                assert_eq!(calls, ["failed", "undecided", "policy"]);
            } else {
                assert_eq!(calls, ["failed", "undecided", "policy", "last"]);
            }
            assert_eq!(agent.join("trust.json").exists(), remember);
        }
        let saved = super::read_object(&agent.join("trust.json")).unwrap();
        assert_eq!(saved[canonical.to_string_lossy().as_ref()], false);
        assert_eq!(
            super::resolve_project_trust(&workspace, None, &agent, |_| [], |_| unreachable!())
                .unwrap(),
            Some(false)
        );
    }

    #[cfg(unix)]
    #[test]
    fn project_trust_preflight_propagates_native_write_failure() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("workspace");
        std::fs::create_dir(&agent).unwrap();
        std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
        let agent = agent.canonicalize().unwrap();
        let identity = crate::project_trust::WorkspaceIdentity::capture(&workspace).unwrap();
        let native_path = agent.join(super::NATIVE_TRUST_FILE);
        std::fs::write(&native_path, b"{}").unwrap();
        super::fail_json_write_for_test(&native_path, false, "rename");

        let result = super::resolve_project_trust_guarded(
            &workspace,
            None,
            &agent,
            Some(&identity),
            |_| {
                [Ok(Some(super::ProjectTrustVote {
                    trusted: true,
                    remember: true,
                }))]
            },
            |_| panic!("a native write I/O failure must propagate"),
            || Ok(()),
        );
        assert!(matches!(result, Err(super::Error::Io(error))
            if error.to_string() == "injected JSON write failure"));
        assert_eq!(std::fs::read(&native_path).unwrap(), b"{}");
        assert!(!agent.join("trust.json").exists());
    }

    #[test]
    fn project_trust_checks_cargo_config_for_configured_packages() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let project = root.path().join("project");
        let workspace = project.join("child");
        std::fs::create_dir(&agent).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        let resolve = || super::project_trust_before_preflight(&workspace, &agent).unwrap();
        let cargo = "[env]\nPI_TEST='user-package'\n";
        let rustup = "[toolchain]\nchannel='1.89.0'\n";
        for (path, contents) in [
            (project.join(".cargo/config"), cargo),
            (workspace.join(".cargo/config.toml"), cargo),
            (project.join("rust-toolchain"), "1.89.0\n"),
            (workspace.join("rust-toolchain.toml"), rustup),
        ] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, contents).unwrap();
            let settings = agent.join("settings.json");
            std::fs::write(&settings, r#"{"packages":[]}"#).unwrap();
            assert!(matches!(
                resolve(),
                Some(super::ResolvedProjectTrust::NoProjectResources)
            ));
            std::fs::write(&settings, r#"{"packages":["../user-package"]}"#).unwrap();
            assert!(resolve().is_none());
            std::fs::remove_file(&path).unwrap();
            assert!(matches!(
                resolve(),
                Some(super::ResolvedProjectTrust::NoProjectResources)
            ));
        }
    }

    #[test]
    fn project_trust_preflight_preserves_a_denial_saved_while_the_vote_runs() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("project");
        std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
        for remember in [false, true] {
            let decision = super::resolve_project_trust(
                &workspace,
                None,
                &agent,
                |canonical| {
                    super::save_canonical_trust(&agent, canonical, false).unwrap();
                    [Ok(Some(super::ProjectTrustVote {
                        trusted: true,
                        remember,
                    }))]
                },
                |_| unreachable!(),
            )
            .unwrap();
            assert_eq!(decision, Some(false));
            std::fs::remove_file(agent.join("trust.json")).unwrap();
        }
    }

    #[test]
    fn project_trust_cancellation_discards_a_completed_vote() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("workspace");
        std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
        let cancelled = pi_rs::CancellationToken::new();
        let result = super::resolve_project_trust_guarded(
            &workspace,
            None,
            &agent,
            None,
            |_| {
                cancelled.cancel();
                [Ok(Some(super::ProjectTrustVote {
                    trusted: true,
                    remember: true,
                }))]
            },
            |_| unreachable!(),
            || {
                if cancelled.is_cancelled() {
                    Err(pi_rs::Error::Cancelled)
                } else {
                    Ok(())
                }
            },
        );
        assert!(matches!(result, Err(pi_rs::Error::Cancelled)));
        assert!(!agent.join("trust.json").exists());
        assert!(!agent.join(super::NATIVE_TRUST_FILE).exists());
    }

    #[cfg(unix)]
    #[test]
    fn project_trust_does_not_save_a_vote_for_a_replaced_workspace() {
        let root = tempfile::tempdir().unwrap();
        let agent = root.path().join("agent");
        let workspace = root.path().join("workspace");
        std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
        let identity = crate::project_trust::WorkspaceIdentity::capture(&workspace).unwrap();
        let worker: crate::project_trust::WorkspaceIdentity =
            serde_json::from_value(serde_json::to_value(&identity).unwrap()).unwrap();
        worker.verify(&workspace).unwrap();
        let result = super::resolve_project_trust_guarded(
            identity.path(),
            None,
            &agent,
            Some(&identity),
            |_| {
                std::fs::rename(&workspace, root.path().join("previous")).unwrap();
                std::fs::create_dir(&workspace).unwrap();
                [Ok(Some(super::ProjectTrustVote {
                    trusted: true,
                    remember: true,
                }))]
            },
            |_| unreachable!(),
            || identity.verify(&workspace),
        );
        assert!(result.is_err());
        assert!(worker.verify(&workspace).is_err());
        assert!(!agent.join("trust.json").exists());
        assert!(!agent.join(super::NATIVE_TRUST_FILE).exists());

        let current = crate::project_trust::WorkspaceIdentity::capture(&workspace).unwrap();
        assert!(
            super::record_canonical_trust(
                &agent,
                current.path(),
                true,
                true,
                Some(&current),
                &|| current.verify(&workspace)
            )
            .unwrap()
        );
        assert_eq!(
            super::existing_project_trust(current.path(), &agent)
                .unwrap()
                .map(super::ResolvedProjectTrust::trusted),
            Some(true)
        );
        super::save_canonical_trust(&agent, current.path().parent().unwrap(), false).unwrap();
        let child = current.path().join("child");
        std::fs::create_dir(&child).unwrap();
        assert_eq!(
            super::existing_project_trust(&child, &agent)
                .unwrap()
                .map(super::ResolvedProjectTrust::trusted),
            Some(true)
        );
        super::save_canonical_trust(&agent, current.path(), false).unwrap();
        assert_eq!(
            super::existing_project_trust(&child, &agent)
                .unwrap()
                .map(super::ResolvedProjectTrust::trusted),
            Some(false)
        );
        std::fs::remove_file(agent.join("trust.json")).unwrap();
        std::fs::rename(&workspace, root.path().join("remembered")).unwrap();
        std::fs::create_dir(&workspace).unwrap();
        assert_eq!(
            super::existing_project_trust(current.path(), &agent)
                .unwrap()
                .map(super::ResolvedProjectTrust::trusted),
            None
        );
    }

    #[test]
    fn ancestor_agents_skills_require_project_trust_without_blocking_user_skills() {
        const CHILD: &str = "PI_RS_TEST_AGENTS_TRUST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let directory = tempfile::tempdir().unwrap();
            let home = directory.path().join("home");
            std::fs::create_dir_all(&home).unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "config::tests::ancestor_agents_skills_require_project_trust_without_blocking_user_skills", "--nocapture"])
                .env("HOME", &home).env("USERPROFILE", &home)
                .env("PI_RS_HOME", directory.path().join("agent"))
                .env(CHILD, "1").output().unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        use clap::Parser;
        let home = std::path::PathBuf::from(std::env::var_os("HOME").unwrap());
        let repo = home.join("projects/repo");
        let workspace = repo.join("subdir");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        let global = home.join(".agents/skills/global-example/SKILL.md");
        std::fs::create_dir_all(global.parent().unwrap()).unwrap();
        std::fs::write(
            &global,
            "---\nname: global-example\ndescription: global\n---\nGlobal",
        )
        .unwrap();
        // The home directory's user skills never cause a project trust prompt.
        assert_eq!(super::project_trust(&workspace, None).unwrap(), Some(true));
        let above_repo = home.join("projects/.agents/skills/outside-example/SKILL.md");
        std::fs::create_dir_all(above_repo.parent().unwrap()).unwrap();
        std::fs::write(
            &above_repo,
            "---\nname: outside-example\ndescription: outside\n---\nOutside",
        )
        .unwrap();
        // Pi's trust scan continues above the repository, even though skill
        // discovery stops at the repository boundary.
        assert_eq!(super::project_trust(&workspace, None).unwrap(), None);
        let mut args = super::super::Cli::parse_from([
            "pi",
            "--no-mcp",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = workspace.clone();
        args.trusted = true;
        args.settings = super::Settings::load(&workspace, true).unwrap();
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(resources.skills.contains_key("global-example"));
        assert!(!resources.skills.contains_key("outside-example"));
        std::fs::remove_dir(repo.join(".git")).unwrap();
        assert_eq!(super::project_trust(&workspace, None).unwrap(), None);
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(resources.skills.contains_key("outside-example"));
        // Worktrees use a .git file rather than a directory.
        std::fs::write(repo.join(".git"), "gitdir: elsewhere").unwrap();
        assert_eq!(super::project_trust(&workspace, None).unwrap(), None);
        std::fs::remove_dir_all(home.join("projects/.agents")).unwrap();
        assert_eq!(super::project_trust(&workspace, None).unwrap(), Some(true));
        let inside = workspace.join(".agents/skills");
        std::fs::create_dir_all(&inside).unwrap();
        assert_eq!(super::project_trust(&workspace, None).unwrap(), None);
        std::fs::remove_dir_all(workspace.join(".agents")).unwrap();
        let project = repo.join(".agents/skills/project-example/SKILL.md");
        std::fs::create_dir_all(project.parent().unwrap()).unwrap();
        std::fs::write(
            &project,
            "---\nname: project-example\ndescription: project\n---\nProject",
        )
        .unwrap();
        assert_eq!(super::project_trust(&workspace, None).unwrap(), None);
        assert_eq!(
            super::project_trust(&workspace, Some(false)).unwrap(),
            Some(false)
        );
        assert_eq!(
            super::project_trust(&workspace, Some(true)).unwrap(),
            Some(true)
        );
        args.trusted = false;
        args.settings = super::Settings::load(&workspace, false).unwrap();
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(resources.skills.contains_key("global-example"));
        assert!(!resources.skills.contains_key("project-example"));
        args.trusted = true;
        args.settings = super::Settings::load(&workspace, true).unwrap();
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(resources.skills.contains_key("global-example"));
        assert!(resources.skills.contains_key("project-example"));
        assert!(!resources.skills.contains_key("outside-example"));
        super::save_trust_guarded(&repo, false, || Ok(())).unwrap();
        assert_eq!(super::project_trust(&workspace, None).unwrap(), Some(false));
        super::save_trust_guarded(&repo, true, || Ok(())).unwrap();
        assert_eq!(super::project_trust(&workspace, None).unwrap(), Some(true));
        std::fs::remove_file(super::agent_dir().join("trust.json")).unwrap();
        for (value, expected) in [("always", true), ("never", false)] {
            std::fs::write(
                super::agent_dir().join("settings.json"),
                serde_json::json!({"defaultProjectTrust": value}).to_string(),
            )
            .unwrap();
            assert_eq!(
                super::project_trust(&workspace, None).unwrap(),
                Some(expected)
            );
        }
    }
    #[test]
    fn bom_handling_is_limited_to_supported_configuration_files() {
        let directory = tempfile::tempdir().unwrap();
        let mcp = directory.path().join("mcp.json");
        let settings = directory.path().join("settings.json");
        let other = directory.path().join("other.json");
        let models = directory.path().join("models.json");
        for path in [&mcp, &settings, &models, &other] {
            std::fs::write(path, "\u{feff}{\"keep\":true}").unwrap();
        }
        assert_eq!(super::read_object(&mcp).unwrap()["keep"], true);
        assert_eq!(super::read_object(&settings).unwrap()["keep"], true);
        assert_eq!(super::read_object(&models).unwrap()["keep"], true);
        assert!(super::read_object(&other).is_err());
    }

    #[test]
    fn bom_settings_load_validate_and_update_both_layers() {
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("global/settings.json");
        let workspace = root.path().join("project");
        let project = workspace.join(".pi/settings.json");
        std::fs::create_dir_all(user.parent().unwrap()).unwrap();
        std::fs::create_dir_all(project.parent().unwrap()).unwrap();
        std::fs::write(
            &user,
            "\u{feff}{\"theme\":\"global\",\"extension\":{\"keep\":true}}",
        )
        .unwrap();
        std::fs::write(&project, "\u{feff}{\"theme\":\"project\"}").unwrap();
        let mut settings = super::Settings::load_from_paths(&workspace, true, &user).unwrap();
        assert_eq!(settings.string("theme"), Some("project"));
        assert_eq!(
            super::Settings::load_from_paths(&workspace, false, &user)
                .unwrap()
                .string("theme"),
            Some("global")
        );
        settings
            .set_user_values_at(&user, &[("hideThinkingBlock".into(), json!(true))])
            .unwrap();
        let saved = super::read_object(&user).unwrap();
        assert_eq!(saved["extension"]["keep"], true);
        assert_eq!(saved["hideThinkingBlock"], true);
        assert_eq!(settings.string("theme"), Some("project"));

        std::fs::write(&project, "\u{feff}{\"hideThinkingBlock\":\"invalid\"}").unwrap();
        let error = match super::Settings::load_from_paths(&workspace, true, &user) {
            Ok(_) => panic!("invalid project setting was accepted"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("settings.json/hideThinkingBlock"), "{error}");
        assert!(super::Settings::load_from_paths(&workspace, false, &user).is_ok());
        std::fs::write(&user, "\u{feff}{ broken").unwrap();
        assert!(super::Settings::load_from_paths(&workspace, false, &user).is_ok());
        assert!(
            settings
                .set_user_values_at(&user, &[("theme".into(), json!("dark"))])
                .is_err()
        );
        assert_eq!(std::fs::read_to_string(&user).unwrap(), "\u{feff}{ broken");
    }

    #[test]
    fn broken_settings_leave_the_other_scope_usable_and_do_not_rewrite_files() {
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("agent/settings.json");
        let workspace = root.path().join("project");
        let project = workspace.join(".pi/settings.json");
        std::fs::create_dir_all(user.parent().unwrap()).unwrap();
        std::fs::create_dir_all(project.parent().unwrap()).unwrap();
        std::fs::write(&user, r#"{"theme":"global"}"#).unwrap();
        std::fs::write(&project, "{").unwrap();
        let settings = super::Settings::load_from_paths(&workspace, true, &user).unwrap();
        assert_eq!(settings.string("theme"), Some("global"));
        assert_eq!(std::fs::read_to_string(&project).unwrap(), "{");

        std::fs::write(&user, "{").unwrap();
        std::fs::write(&project, r#"{"theme":"project"}"#).unwrap();
        let mut settings = super::Settings::load_from_paths(&workspace, true, &user).unwrap();
        assert_eq!(settings.string("theme"), Some("project"));
        assert!(
            settings
                .set_user_values_at(&user, &[("theme".into(), json!("dark"))])
                .is_err()
        );
        assert_eq!(std::fs::read_to_string(&user).unwrap(), "{");
        let untrusted = super::Settings::load_from_paths(&workspace, false, &user).unwrap();
        assert_eq!(untrusted.string("theme"), None);
        std::fs::write(&user, "").unwrap();
        let empty = super::Settings::load_from_paths(&workspace, false, &user).unwrap();
        assert!(empty.diagnostics().is_empty());
    }

    #[test]
    fn reload_preserves_only_broken_layers_and_recovers_after_repair() {
        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("agent/settings.json");
        let workspace = root.path().join("project");
        let project = workspace.join(".pi/settings.json");
        std::fs::create_dir_all(user.parent().unwrap()).unwrap();
        std::fs::create_dir_all(project.parent().unwrap()).unwrap();
        std::fs::write(&user, r#"{"theme":"global","quietStartup":false}"#).unwrap();
        std::fs::write(
            &project,
            r#"{"theme":"project","retry":{"enabled":true},"compaction":{"enabled":true}}"#,
        )
        .unwrap();
        let mut initial = super::Settings::load_from_paths(&workspace, true, &user).unwrap();
        initial.live_auto_retry = Some(false);
        initial.live_auto_compaction = Some(false);
        std::fs::write(&user, r#"{"theme":"new-global","quietStartup":true}"#).unwrap();
        std::fs::write(&project, "{").unwrap();
        let reloaded =
            super::Settings::load_from_paths_with_previous(&workspace, true, &user, Some(&initial))
                .unwrap();
        assert_eq!(reloaded.string("theme"), Some("project"));
        assert_eq!(reloaded.boolean("quietStartup"), Some(true));
        assert!(!reloaded.retry_settings().enabled);
        assert!(!reloaded.auto_compaction_enabled());
        assert_eq!(reloaded.diagnostics().len(), 1);
        std::fs::write(&user, "{").unwrap();
        std::fs::write(&project, r#"{"theme":"new-project"}"#).unwrap();
        let reloaded = super::Settings::load_from_paths_with_previous(
            &workspace,
            true,
            &user,
            Some(&reloaded),
        )
        .unwrap();
        assert_eq!(reloaded.string("theme"), Some("new-project"));
        assert_eq!(reloaded.boolean("quietStartup"), Some(true));
        assert!(!reloaded.retry_settings().enabled);
        assert!(!reloaded.auto_compaction_enabled());
        assert_eq!(reloaded.diagnostics().len(), 1);
        std::fs::write(&user, r#"{"quietStartup":false}"#).unwrap();
        let repaired = super::Settings::load_from_paths_with_previous(
            &workspace,
            true,
            &user,
            Some(&reloaded),
        )
        .unwrap();
        assert_eq!(repaired.boolean("quietStartup"), Some(false));
        assert!(repaired.diagnostics().is_empty());
        let untrusted = super::Settings::load_from_paths_with_previous(
            &workspace,
            false,
            &user,
            Some(&repaired),
        )
        .unwrap();
        assert_eq!(untrusted.string("theme"), None);
    }

    #[test]
    fn worker_snapshot_rejects_untrusted_or_mismatched_project_layers() {
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let project = root.path().join("project");
        let snapshot = json!({"value":{},"resource_layers":[[super::agent_dir(),{}],[project.join(".pi"),{"theme":"project"}]],"diagnostics":[],"live_auto_retry":null,"live_auto_compaction":null});
        let mut settings: super::Settings = serde_json::from_value(snapshot.clone()).unwrap();
        assert!(settings.validate_worker_snapshot(&project, false).is_err());
        assert!(
            settings
                .validate_worker_snapshot(root.path(), true)
                .is_err()
        );
        settings.validate_worker_snapshot(&project, true).unwrap();
        assert_eq!(settings.string("theme"), Some("project"));
    }

    #[test]
    fn queue_reload_updates_only_queue_values_and_keeps_model_snapshot() {
        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("agent/settings.json");
        let workspace = root.path().join("project");
        std::fs::create_dir_all(user.parent().unwrap()).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(
            &user,
            r#"{"defaultModel":"old","steeringMode":"one-at-a-time"}"#,
        )
        .unwrap();
        let mut settings = super::Settings::load_from_paths(&workspace, false, &user).unwrap();
        settings.remember_worker_snapshot(&workspace, false, &settings);
        std::fs::write(&user, r#"{"defaultModel":"new","steeringMode":"all"}"#).unwrap();
        let reloaded = super::Settings::load_from_paths_with_previous(
            &workspace,
            false,
            &user,
            Some(&settings),
        )
        .unwrap();
        let mut staged = settings.clone();
        staged.fork_worker_history();
        staged.apply_queue_reload(&reloaded);
        assert_eq!(
            settings
                .worker_fallback(&workspace, false)
                .unwrap()
                .string("steeringMode"),
            Some("one-at-a-time")
        );
        settings.apply_queue_reload(&reloaded);
        let history = settings.worker_fallback(&workspace, false).unwrap();
        assert_eq!(history.string("defaultModel"), Some("old"));
        assert_eq!(history.string("steeringMode"), Some("all"));
        assert_eq!(settings.string("defaultModel"), Some("old"));
        assert_eq!(settings.string("steeringMode"), Some("all"));
        std::fs::write(&user, "{").unwrap();
        let reloaded = super::Settings::load_from_paths_with_previous(
            &workspace,
            false,
            &user,
            Some(&settings),
        )
        .unwrap();
        settings.apply_queue_reload(&reloaded);
        assert_eq!(settings.string("defaultModel"), Some("old"));
        assert_eq!(settings.string("steeringMode"), Some("all"));
        assert_eq!(settings.diagnostics().len(), 1);
    }
    #[tokio::test]
    async fn auth_read_waits_asynchronously_until_lock_is_released() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        std::fs::write(&path, r#"{"provider":{"type":"api_key","key":"fixture"}}"#).unwrap();
        let guard = super::super::auth_lock::acquire(&path).unwrap();
        let reader_path = path.clone();
        let reader = tokio::spawn(async move { super::read_auth_object(&reader_path).await });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!reader.is_finished());
        drop(guard);
        assert_eq!(reader.await.unwrap().unwrap()["provider"]["key"], "fixture");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn auth_alias_uses_the_target_lock_and_preserves_the_link() {
        use std::os::unix::fs::symlink;
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("credentials");
        let alias = directory.path().join("auth.json");
        let pi_lock = directory.path().join("credentials.lock");
        symlink("credentials", &alias).unwrap();
        assert_eq!(
            super::read_auth_object(&alias).await.unwrap(),
            serde_json::json!({})
        );

        super::update_auth_object(&alias, |data| {
            data.insert("existing".into(), serde_json::json!(true));
            Ok(())
        })
        .await
        .unwrap();
        std::fs::create_dir(&pi_lock).unwrap();
        let denied = pi_rs::Error::Io(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert!(super::read_readonly_auth(&alias, denied).is_err());
        let update = |data: &mut serde_json::Map<String, serde_json::Value>| {
            data.insert("new".into(), serde_json::json!(true));
            Ok(())
        };
        assert!(
            tokio::time::timeout(
                Duration::from_millis(25),
                super::update_auth_object(&alias, update)
            )
            .await
            .is_err()
        );
        assert!(!directory.path().join("auth.json.lock").exists());
        std::fs::remove_dir(&pi_lock).unwrap();

        super::update_auth_object(&alias, update).await.unwrap();
        assert!(std::fs::symlink_metadata(&alias).unwrap().is_symlink());
        let value = serde_json::json!({"existing":true,"new":true});
        assert_eq!(super::read_auth_object(&path).await.unwrap(), value);
        assert_eq!(super::read_object(&alias).unwrap(), value);
    }

    #[cfg(unix)]
    #[test]
    fn denied_lock_allows_checked_snapshot_with_owner_writable_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = dir.path().join("auth.json");
        std::fs::write(&path, r#"{"provider":{"type":"api_key","key":"fixture"}}"#).unwrap();
        let denied = pi_rs::Error::Io(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert_eq!(
            super::read_readonly_auth(&path, denied).unwrap()["provider"]["key"],
            "fixture"
        );
    }
    #[cfg(unix)]
    #[test]
    fn readonly_auth_snapshot_rejects_active_pi_lock() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.json");
        std::fs::write(&path, r#"{"provider":{"type":"api_key","key":"fixture"}}"#).unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        let denied =
            || pi_rs::Error::Io(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert_eq!(
            super::read_readonly_auth(&path, denied()).unwrap()["provider"]["key"],
            "fixture"
        );
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::create_dir(dir.path().join("auth.json.lock")).unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).unwrap();
        assert!(super::read_readonly_auth(&path, denied()).is_err());
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    #[test]
    fn global_updates_preserve_project_precedence_in_memory_and_on_disk() {
        use super::*;
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let user = json!({"theme":"dark", "compaction":{"enabled":true,"reserveTokens":100}, "defaultModel":"old"});
        let project = json!({"theme":"project", "compaction":{"enabled":false}, "defaultModel":"project-model"});
        write_json(&path, &user).unwrap();
        let mut effective = user.clone();
        merge(&mut effective, project.clone());
        let mut settings = Settings {
            value: effective,
            resource_layers: vec![
                (dir.path().to_owned(), user),
                (dir.path().join("project"), project),
            ],
            ..Settings::default()
        };

        settings
            .set_user_at(&path, "theme", json!("light"))
            .unwrap();
        assert_eq!(settings.string("theme"), Some("project"));
        settings
            .set_user_member_at(&path, "compaction", "enabled", json!(true))
            .unwrap();
        assert!(!settings.auto_compaction_enabled());
        settings
            .set_user_member_at(&path, "compaction", "reserveTokens", json!(200))
            .unwrap();
        settings
            .set_user_values_at(
                &path,
                &[
                    ("defaultModel".into(), json!("new")),
                    ("defaultProvider".into(), json!("ollama")),
                ],
            )
            .unwrap();

        assert_eq!(settings.string("theme"), Some("project"));
        assert!(!settings.auto_compaction_enabled());
        assert_eq!(settings.value()["compaction"]["reserveTokens"], 200);
        assert_eq!(settings.string("defaultModel"), Some("project-model"));
        assert_eq!(settings.string("defaultProvider"), Some("ollama"));
        let saved = read_object(&path).unwrap();
        assert_eq!(saved["theme"], "light");
        assert_eq!(
            saved["compaction"],
            json!({"enabled":true,"reserveTokens":200})
        );
        assert_eq!(saved["defaultModel"], "new");
        let mut reloaded = saved;
        merge(&mut reloaded, settings.resource_layers[1].1.clone());
        assert_eq!(settings.value(), &reloaded);
    }

    #[test]
    fn default_tools_project_modifiers_extend_user_selection() {
        use super::*;
        use serde_json::json;
        let mut settings = json!({"defaultTools": ["read", "bash", "+codemode"]});
        merge(
            &mut settings,
            json!({"defaultTools": ["-codemode", "+grep"]}),
        );
        assert_eq!(
            settings["defaultTools"],
            json!(["read", "bash", "+codemode", "-codemode", "+grep"])
        );
        use clap::Parser;
        let mut args = super::super::Cli::try_parse_from(["pi"]).unwrap();
        args.settings = Settings {
            value: settings.clone(),
            resource_layers: vec![],
            ..Settings::default()
        };
        let selection = super::super::tool_selection::Selection::new(&args).unwrap();
        assert!(selection.includes("read"));
        assert!(selection.includes("bash"));
        assert!(selection.includes("grep"));
        assert!(!selection.includes("codemode"));
        assert!(!selection.includes("write"));
        merge(&mut settings, json!({"defaultTools": ["write"]}));
        assert_eq!(settings["defaultTools"], json!(["write"]));
        merge(&mut settings, json!({"defaultTools": []}));
        assert_eq!(settings["defaultTools"], json!(["write"]));
    }
    #[test]
    fn settings_validation_reports_all_invalid_fields_without_rewriting_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let original = r#"{"hideThinkingBlock":"yes","httpIdleTimeoutMs":"later","externalEditor":false,"retry":{"enabled":"yes"},"extension":{"unknown":true}}"#;
        std::fs::write(&path, original).unwrap();

        let error = super::Settings::load_from_paths(dir.path(), false, &path)
            .err()
            .unwrap()
            .to_string();
        for field in [
            "/externalEditor",
            "/hideThinkingBlock",
            "/httpIdleTimeoutMs",
            "/retry/enabled",
        ] {
            assert!(
                error.contains(&format!("{}{field}:", path.display())),
                "{error}"
            );
        }
        assert!(!error.contains("/extension"), "{error}");
        assert_eq!(std::fs::read_to_string(path).unwrap(), original);
    }

    #[test]
    fn settings_edit_preserves_legacy_pi_telemetry_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let original = json!({
            "enableInstallTelemetry": true,
            "enableAnalytics": false,
            "trackingId": "legacy-fixture"
        });
        std::fs::write(&path, original.to_string()).unwrap();

        let mut settings = Settings::load_from_paths(dir.path(), false, &path).unwrap();
        settings
            .set_user_at(&path, "hideThinkingBlock", json!(true))
            .unwrap();

        let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let mut expected = original;
        expected["hideThinkingBlock"] = json!(true);
        assert_eq!(saved, expected);
    }

    #[test]
    fn settings_validation_reports_nested_package_errors_without_values() {
        let path = Path::new("settings.json");
        let invalid = json!({
            "hideThinkingBlock": "secret-setting-value",
            "packages": [
                {
                    "source": "https://user:secret-url-password@example.com/package",
                    "autoload": "secret-autoload-value",
                    "skills": [123],
                    "extensionMetadata": "secret-extra-value"
                },
                {"themes": false},
                {"source": false, "autoload": 123},
                null
            ]
        });
        let error = validate_settings(&invalid, path).unwrap_err().to_string();
        for field in [
            "/hideThinkingBlock",
            "/packages/0/autoload",
            "/packages/0/skills/0",
            "/packages/1/source",
            "/packages/1/themes",
            "/packages/2/autoload",
            "/packages/2/source",
            "/packages/3",
        ] {
            assert!(error.contains(&format!("settings.json{field}:")), "{error}");
        }
        assert_eq!(error.lines().count(), 8, "{error}");
        assert!(!error.contains("secret-"), "{error}");
        validate_settings(
            &json!({"packages": ["npm:example", {"source": "npm:example", "autoload": false}]}),
            path,
        )
        .unwrap();
    }

    #[test]
    fn settings_validation_escapes_controls_in_file_and_field_names() {
        let error = validate_settings(
            &json!({"modelThinkingLevels": {"モデル\n\u{1b}/~": false}}),
            Path::new("settings\n.json"),
        )
        .unwrap_err()
        .to_string();
        assert_eq!(error.lines().count(), 1, "{error}");
        assert!(
            error.contains(r"settings\n.json/modelThinkingLevels/モデル\n\u{1b}~1~0:"),
            "{error}"
        );
    }

    #[test]
    fn websocket_connect_timeout_has_its_own_default_and_supports_disabling() {
        use std::time::Duration;
        let mut settings = Settings::default();
        assert_eq!(
            settings.websocket_connect_timeout(),
            Some(Duration::from_secs(15))
        );
        settings.value = json!({"websocketConnectTimeoutMs":"25.9","httpIdleTimeoutMs":"disabled"});
        validate_settings(settings.value(), Path::new("settings.json")).unwrap();
        assert_eq!(
            settings.websocket_connect_timeout(),
            Some(Duration::from_millis(25))
        );
        assert!(settings.http_idle_timeout().is_none());
        for timeout in [json!(0), json!("disabled")] {
            settings.value = json!({"websocketConnectTimeoutMs":timeout});
            validate_settings(settings.value(), Path::new("settings.json")).unwrap();
            assert!(settings.websocket_connect_timeout().is_none());
        }
        let error = validate_settings(
            &json!({"websocketConnectTimeoutMs":"later"}),
            Path::new("settings.json"),
        )
        .unwrap_err();
        assert!(error.to_string().contains("/websocketConnectTimeoutMs"));
    }

    #[test]
    fn http_idle_timeout_has_pi_defaults_and_supports_disabling() {
        let mut settings = super::Settings::default();
        assert_eq!(settings.http_idle_timeout_ms(), 300_000);
        settings.value = serde_json::json!({"httpIdleTimeoutMs": 42.9});
        assert_eq!(settings.http_idle_timeout_ms(), 42);
        settings.value = serde_json::json!({"httpIdleTimeoutMs": "disabled"});
        assert!(settings.http_idle_timeout().is_none());
        settings.value = serde_json::json!({"httpIdleTimeoutMs": 0});
        assert!(settings.http_idle_timeout().is_none());
        for (input, expected) in [
            (" Disabled ", 0),
            ("\u{feff} 60000.9 ", 60000),
            ("0x10", 16),
            ("0b101", 5),
            ("0o10", 8),
            ("1e3", 1000),
        ] {
            settings.value = serde_json::json!({"httpIdleTimeoutMs": input});
            super::validate_settings(&settings.value, std::path::Path::new("settings.json"))
                .unwrap();
            assert_eq!(settings.http_idle_timeout_ms(), expected, "{input:?}");
        }
        for input in ["", " ", "-1", "NaN", "Infinity", "0x", "10ms"] {
            assert!(
                super::validate_settings(
                    &serde_json::json!({"httpIdleTimeoutMs":input}),
                    std::path::Path::new("settings.json")
                )
                .is_err(),
                "{input:?}"
            );
        }
        assert!(
            super::validate_settings(
                &serde_json::json!({"httpIdleTimeoutMs": -1}),
                std::path::Path::new("settings.json")
            )
            .is_err()
        );
    }
    use super::*;
    use serde_json::json;
    #[test]
    fn resources_keep_scope_paths_filters_and_project_precedence() {
        use super::super::resource_paths::{self, Kind};
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let user = directory.path().join("agent");
        let workspace = directory.path().join("work");
        let project = workspace.join(".pi");
        for base in [&user, &project] {
            std::fs::create_dir_all(base.join("templates")).unwrap();
            std::fs::create_dir_all(base.join("prompts")).unwrap();
            std::fs::write(base.join("templates/item.md"), "template").unwrap();
            std::fs::write(base.join("templates/skip.md"), "excluded").unwrap();
            std::fs::write(base.join("prompts/common.md"), "auto").unwrap();
        }
        let mut args = super::super::Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = workspace.clone();
        args.trusted = true;
        args.settings = Settings {
            value: json!({}),
            resource_layers: vec![
                (
                    user.clone(),
                    json!({"prompts":["templates", "!**/skip.md"], "extensions":["-builtin:mcp"]}),
                ),
                (
                    project.clone(),
                    json!({"prompts":["templates", "!**/skip.md"], "extensions":["+builtin:mcp"]}),
                ),
            ],
            ..Settings::default()
        };
        let mut warnings = Vec::new();
        let paths = resource_paths::resolve(&args, Kind::Prompt, &[], &[], &mut warnings).unwrap();
        assert_eq!(
            paths[0],
            project.join("templates/item.md").canonicalize().unwrap()
        );
        assert!(paths.contains(&user.join("templates/item.md").canonicalize().unwrap()));
        assert!(paths.iter().all(|path| !path.ends_with("skip.md")));
        #[cfg(unix)]
        {
            let alias = directory.path().join("work-alias");
            std::os::unix::fs::symlink(&workspace, &alias).unwrap();
            args.workspace = alias;
            let aliased =
                resource_paths::resolve(&args, Kind::Prompt, &[], &[], &mut warnings).unwrap();
            assert!(aliased.iter().all(|path| !path.ends_with("skip.md")));
            args.workspace = workspace.clone();
        }
        assert!(resource_paths::builtin_enabled(&args, "builtin:mcp").unwrap());
        args.no_extensions = true;
        assert!(!resource_paths::builtin_enabled(&args, "builtin:mcp").unwrap());
        args.extensions.push("builtin:mcp".into());
        assert!(resource_paths::builtin_enabled(&args, "builtin:mcp").unwrap());
        args.no_prompt_templates = true;
        let explicit = user.join("templates/skip.md");
        assert_eq!(
            resource_paths::resolve(
                &args,
                Kind::Prompt,
                &[],
                &[resource_paths::ExplicitPath::Resolved(explicit.clone())],
                &mut warnings
            )
            .unwrap(),
            vec![explicit]
        );
        assert!(warnings.is_empty());
        args.settings.resource_layers[0].1["prompts"] = json!("invalid array");
        let error = args
            .settings
            .resource_layers("prompts")
            .unwrap_err()
            .to_string();
        assert!(error.contains("settings.json") && error.contains("prompts"));
    }

    #[test]
    fn configured_theme_exclusions_resolve_parent_components_lexically() {
        use super::super::resource_paths::{self, Kind};
        use clap::Parser;

        let workspace = tempfile::tempdir().unwrap();
        let project = workspace.path().join(".pi");
        for directory in ["sub", "[legacy]"] {
            std::fs::create_dir_all(project.join("custom").join(directory)).unwrap();
        }
        std::fs::write(project.join("custom/[file]"), "ordinary file").unwrap();
        let target = project.join("custom/z.json");
        std::fs::write(&target, "{}").unwrap();
        let target = target.canonicalize().unwrap();

        let mut args = super::super::Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = workspace.path().to_path_buf();
        args.trusted = true;
        args.settings = Settings {
            resource_layers: vec![(project, json!({}))],
            ..Settings::default()
        };
        let mut warnings = Vec::new();
        for entry in [
            "custom/sub/../z.json",
            "custom/[legacy]/../z.json",
            "custom/[file]/../z.json",
            "custom/[legacy]/../z*.json",
            "custom/[legacy]/../[z].json",
            "custom/[legacy]/../{z,y}.json",
            "custom/missing/../z*.json",
        ] {
            args.settings.resource_layers[0].1 = json!({"themes": [entry]});
            let enabled =
                resource_paths::resolve(&args, Kind::Theme, &[], &[], &mut warnings).unwrap();
            assert_eq!(enabled.as_slice(), std::slice::from_ref(&target), "{entry}");

            args.settings.resource_layers[0].1 = json!({"themes": [entry, "-custom/z.json"]});
            let disabled =
                resource_paths::resolve(&args, Kind::Theme, &[], &[], &mut warnings).unwrap();
            assert!(disabled.is_empty(), "{entry}: {disabled:?}");
        }
        assert!(warnings.is_empty(), "{warnings:?}");

        for entry in [
            "custom/missing-*/../z.json",
            "custom/[missing]/../z.json",
            "custom/[file]/../z*.json",
            "custom/[file]/../?.json",
            "custom/[file]/../[z].json",
            "custom/[file]/../{z,y}.json",
        ] {
            args.settings.resource_layers[0].1 = json!({"themes": [entry]});
            let unmatched =
                resource_paths::resolve(&args, Kind::Theme, &[], &[], &mut warnings).unwrap();
            assert!(unmatched.is_empty(), "{entry}: {unmatched:?}");
        }

        // The surviving last component can itself be a literal filename.
        let literal = args.settings.resource_layers[0].0.join("custom/[z].json");
        std::fs::write(&literal, "{}").unwrap();
        args.settings.resource_layers[0].1 = json!({"themes":["custom/[file]/../[z].json"]});
        let enabled = resource_paths::resolve(&args, Kind::Theme, &[], &[], &mut warnings).unwrap();
        assert_eq!(enabled, vec![literal.canonicalize().unwrap()]);
    }

    #[cfg(unix)]
    #[test]
    fn configured_theme_exclusions_use_alias_spelling() {
        use super::super::resource_paths::{self, Kind};
        use clap::Parser;
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let user = directory.path().join("agent");
        let workspace = directory.path().join("work");
        let project = workspace.join(".pi");
        for base in [&user, &project] {
            std::fs::create_dir_all(base.join("themes")).unwrap();
        }
        let target = project.join("themes/z.json");
        std::fs::write(&target, "{}").unwrap();
        symlink("z.json", project.join("themes/a.json")).unwrap();
        let outside = directory.path().join("outside");
        std::fs::create_dir_all(outside.join("nested")).unwrap();
        std::fs::write(outside.join("a.json"), "{}").unwrap();
        for directory in ["sub", "[legacy]"] {
            symlink(
                outside.join("nested"),
                project.join("themes").join(directory),
            )
            .unwrap();
        }
        symlink(&target, user.join("themes/user-alias.json")).unwrap();
        let package_alias = directory.path().join("package-alias.json");
        symlink(&target, &package_alias).unwrap();
        let packaged = std::slice::from_ref(&package_alias);
        let target = target.canonicalize().unwrap();

        let mut args = super::super::Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = workspace;
        args.trusted = true;
        args.settings = Settings {
            resource_layers: vec![(user, json!({})), (project, json!({}))],
            ..Settings::default()
        };
        let mut warnings = Vec::new();
        for entry in [
            "themes/a.json",
            "themes/a*.json",
            "themes/sub/../a.json",
            "themes/[legacy]/../a.json",
        ] {
            args.settings.resource_layers[1].1 = json!({"themes": [entry, "-themes/z.json"]});
            let enabled =
                resource_paths::resolve(&args, Kind::Theme, packaged, &[], &mut warnings).unwrap();
            assert_eq!(enabled.as_slice(), std::slice::from_ref(&target), "{entry}");

            args.settings.resource_layers[1].1 = json!({"themes": [entry, "-themes/a.json"]});
            let disabled =
                resource_paths::resolve(&args, Kind::Theme, packaged, &[], &mut warnings).unwrap();
            assert!(disabled.is_empty(), "{entry}: {disabled:?}");
        }
        assert!(warnings.is_empty(), "{warnings:?}");
    }

    #[test]
    fn automatic_prompts_are_visible_top_level_files_respecting_local_ignores() {
        use super::super::resource_paths::{self, Kind};
        use clap::Parser;
        let dir = tempfile::tempdir().unwrap();
        let user = dir.path().join("agent");
        let workspace = dir.path().join("work");
        let project = workspace.join(".pi");
        for base in [&user, &project] {
            let prompts = base.join("prompts");
            std::fs::create_dir_all(prompts.join("nested")).unwrap();
            for name in ["visible.md", ".hidden.md", "ignored.md", "nested/child.md"] {
                std::fs::write(prompts.join(name), "prompt").unwrap();
            }
            std::fs::write(prompts.join(".fdignore"), "ignored.md\n").unwrap();
        }
        let mut args = super::super::Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = workspace;
        args.trusted = true;
        args.settings = Settings {
            value: json!({}),
            resource_layers: vec![(user.clone(), json!({})), (project.clone(), json!({}))],
            ..Settings::default()
        };
        let mut warnings = Vec::new();
        let paths = resource_paths::resolve(&args, Kind::Prompt, &[], &[], &mut warnings).unwrap();
        assert_eq!(
            paths,
            vec![
                project.join("prompts/visible.md").canonicalize().unwrap(),
                user.join("prompts/visible.md").canonicalize().unwrap()
            ]
        );
        // Explicit files remain loadable even when automatic discovery skips them.
        let explicit = project.join("prompts/nested/child.md");
        let paths = resource_paths::resolve(
            &args,
            Kind::Prompt,
            &[],
            &[resource_paths::ExplicitPath::Resolved(explicit.clone())],
            &mut warnings,
        )
        .unwrap();
        assert!(paths.contains(&explicit));
        assert!(warnings.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn configured_and_packaged_prompts_deduplicate_before_suffix_filtering() {
        use super::super::resource_paths::{self, Kind};
        use clap::Parser;
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("work");
        let project = workspace.join(".pi");
        std::fs::create_dir_all(&project).unwrap();
        let txt = project.join("content.txt");
        let md = project.join("alias.md");
        std::fs::write(&txt, "fixture").unwrap();
        symlink("content.txt", &md).unwrap();
        let mut args = super::super::Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;
        args.trusted = true;
        args.settings = Settings {
            value: json!({}),
            resource_layers: vec![(
                project.clone(),
                json!({"prompts": ["content.txt", "alias.md"]}),
            )],
            ..Settings::default()
        };
        assert!(
            super::super::resources::Resources::load(&args)
                .unwrap()
                .prompts
                .is_empty()
        );
        args.settings.resource_layers[0].1 = json!({"prompts": ["alias.md", "content.txt"]});
        assert_eq!(
            super::super::resources::Resources::load(&args)
                .unwrap()
                .prompts["alias"]
                .body,
            "fixture"
        );
        args.settings.resource_layers[0].1 = json!({});
        for (paths, expected) in [
            (vec![txt.clone(), md.clone()], txt.clone()),
            (vec![md.clone(), txt.clone()], md.clone()),
        ] {
            let mut warnings = Vec::new();
            let resolved =
                resource_paths::resolve(&args, Kind::Prompt, &paths, &[], &mut warnings).unwrap();
            assert_eq!(resolved, vec![expected]);
        }
    }

    #[cfg(unix)]
    #[test]
    fn prompt_symlink_names_and_overrides_use_discovered_paths() {
        use clap::Parser;
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("work");
        let project = workspace.join(".pi");
        std::fs::create_dir_all(project.join("prompts")).unwrap();
        std::fs::write(dir.path().join("template.md"), "Review $1").unwrap();
        let link = project.join("prompts/review.md");
        symlink(dir.path().join("template.md"), &link).unwrap();
        let mut args = super::super::Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;
        args.trusted = true;
        args.settings = Settings {
            value: json!({}),
            resource_layers: vec![
                (dir.path().join("agent"), json!({})),
                (project.clone(), json!({})),
            ],
            ..Settings::default()
        };
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert_eq!(
            resources.prompts["review"].path,
            project.canonicalize().unwrap().join("prompts/review.md")
        );
        assert_eq!(
            resources.expand("/review code").as_deref(),
            Some("Review code")
        );
        assert!(!resources.prompts.contains_key("template"));
        let mut warnings = Vec::new();
        let paths = super::super::resource_paths::resolve(
            &args,
            super::super::resource_paths::Kind::Prompt,
            &[],
            &[
                super::super::resource_paths::ExplicitPath::Resolved(link.clone()),
                super::super::resource_paths::ExplicitPath::Resolved(dir.path().join("template.md")),
            ],
            &mut warnings,
        )
        .unwrap();
        assert_eq!(
            paths,
            vec![project.canonicalize().unwrap().join("prompts/review.md")]
        );
        args.settings.resource_layers[1].1 = json!({"prompts": ["-prompts/review.md"]});
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(!resources.prompts.contains_key("review"));
    }

    #[cfg(unix)]
    #[test]
    fn configured_prompt_directories_apply_recursive_ignore_and_preserve_symlinks() {
        use super::super::resource_paths::{self, Kind};
        use clap::Parser;
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("work/.pi");
        let root = project.join("custom");
        std::fs::create_dir_all(root.join("nested")).unwrap();
        std::fs::create_dir_all(root.join("target")).unwrap();
        std::fs::create_dir_all(root.join("node_modules")).unwrap();
        for file in [
            "visible.md",
            ".hidden.md",
            "ignored.md",
            "nested/child.md",
            "nested/skip.md",
            "target/build.md",
            "node_modules/skip.md",
        ] {
            std::fs::write(root.join(file), "prompt").unwrap();
        }
        std::fs::write(root.join(".gitignore"), "ignored.md\n").unwrap();
        std::fs::write(root.join("nested/.fdignore"), "skip.md\n").unwrap();
        symlink(dir.path().join("target.md"), root.join("alias.md")).unwrap();
        std::fs::write(dir.path().join("target.md"), "target").unwrap();
        let mut args = super::super::Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = dir.path().join("work");
        args.trusted = true;
        args.settings = Settings {
            value: json!({}),
            resource_layers: vec![
                (dir.path().join("agent"), json!({})),
                (
                    project,
                    json!({"prompts": ["custom", "-custom/visible.md"]}),
                ),
            ],
            ..Settings::default()
        };
        let mut warnings = Vec::new();
        let paths = resource_paths::resolve(&args, Kind::Prompt, &[], &[], &mut warnings).unwrap();
        let root = root.canonicalize().unwrap();
        assert_eq!(
            paths,
            vec![
                root.join("alias.md"),
                root.join("nested/child.md"),
                root.join("target/build.md")
            ]
        );
        assert!(warnings.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn prompt_directory_aliases_and_configured_alias_deduplication() {
        use clap::Parser;
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("work");
        let project = workspace.join(".pi");
        let custom = project.join("custom");
        std::fs::create_dir_all(&custom).unwrap();
        let target = dir.path().join("template.md");
        std::fs::write(&target, "Shared $1").unwrap();
        symlink(&target, custom.join("audit.md")).unwrap();
        symlink(&target, custom.join("review.md")).unwrap();
        let mut args =
            super::super::Cli::try_parse_from(["pi", "--no-skills", "--no-prompt-templates"])
                .unwrap();
        args.workspace = workspace;
        args.trusted = true;
        args.prompt_template.push(custom.clone());
        args.settings = Settings {
            value: json!({}),
            resource_layers: vec![
                (dir.path().join("agent"), json!({})),
                (project, json!({"prompts": ["custom", "-custom/audit.md"]})),
            ],
            ..Settings::default()
        };
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert_eq!(
            resources.expand("/audit one").as_deref(),
            Some("Shared one")
        );
        assert_eq!(
            resources.expand("/review two").as_deref(),
            Some("Shared two")
        );
        args.prompt_template = vec![custom.join("audit.md"), custom.join("review.md")];
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(resources.prompts.contains_key("audit"));
        assert!(!resources.prompts.contains_key("review"));
        args.prompt_template.clear();
        args.no_prompt_templates = false;
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(!resources.prompts.contains_key("audit"));
        assert!(!resources.prompts.contains_key("review"));
        args.settings.resource_layers[1].1 = json!({"prompts": ["custom"]});
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(resources.prompts.contains_key("audit"));
        assert!(!resources.prompts.contains_key("review"));
    }

    #[cfg(unix)]
    #[test]
    fn automatic_prompt_aliases_deduplicate_before_disabled_filtering() {
        use clap::Parser;
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("work/.pi");
        let prompts = project.join("prompts");
        std::fs::create_dir_all(&prompts).unwrap();
        let target = dir.path().join("template.md");
        std::fs::write(&target, "Shared").unwrap();
        symlink(&target, prompts.join("audit.md")).unwrap();
        symlink(&target, prompts.join("review.md")).unwrap();
        let mut args = super::super::Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = dir.path().join("work");
        args.trusted = true;
        args.settings = Settings {
            value: json!({}),
            resource_layers: vec![(dir.path().join("agent"), json!({})), (project, json!({}))],
            ..Settings::default()
        };
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(resources.prompts.contains_key("audit"));
        assert!(!resources.prompts.contains_key("review"));
        args.settings.resource_layers[1].1 = json!({"prompts": ["-prompts/audit.md"]});
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert!(!resources.prompts.contains_key("audit"));
        assert!(!resources.prompts.contains_key("review"));
    }

    #[cfg(unix)]
    #[test]
    fn discovered_prompts_precede_explicit_prompt_files() {
        use clap::Parser;
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("work");
        let project = workspace.join(".pi");
        let prompts = project.join("prompts");
        let extra = workspace.join("extra");
        std::fs::create_dir_all(&prompts).unwrap();
        std::fs::create_dir_all(&extra).unwrap();
        std::fs::write(prompts.join("review.md"), "discovered $1").unwrap();
        std::fs::write(extra.join("review.md"), "explicit $1").unwrap();
        symlink(prompts.join("review.md"), extra.join("audit.md")).unwrap();
        let mut args = super::super::Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;
        args.trusted = true;
        args.settings = Settings {
            value: json!({}),
            resource_layers: vec![(dir.path().join("agent"), json!({})), (project, json!({}))],
            ..Settings::default()
        };
        args.prompt_template = vec![extra.join("review.md"), extra.join("audit.md")];
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert_eq!(
            resources.expand("/review code").as_deref(),
            Some("discovered code")
        );
        assert!(!resources.prompts.contains_key("audit"));
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("Duplicate prompt review"))
        );
        args.no_prompt_templates = true;
        let resources = super::super::resources::Resources::load(&args).unwrap();
        assert_eq!(
            resources.expand("/review code").as_deref(),
            Some("explicit code")
        );
        assert_eq!(
            resources.expand("/audit code").as_deref(),
            Some("discovered code")
        );
    }

    #[test]
    fn project_settings_merge_nested_objects_and_resource_lists() {
        let mut base = json!({"theme":"dark","compaction":{"enabled":true,"reserveTokens":100},"skills":["first"]});
        merge(
            &mut base,
            json!({"theme":"light","compaction":{"reserveTokens":200},"skills":["first","second"]}),
        );
        assert_eq!(base["theme"], "light");
        assert_eq!(
            base["compaction"],
            json!({"enabled":true,"reserveTokens":200})
        );
        assert_eq!(base["skills"], json!(["first", "second"]));
    }
    #[test]
    fn compaction_tokens_resolve_each_model_override_independently() {
        let settings = Settings {
            value: json!({"compaction":{"reserveTokens":200,"keepRecentTokens":300,"modelOverrides":{
                "ollama/first":{"reserveTokens":50},"ollama/second":{"keepRecentTokens":0}
            }}}),
            ..Settings::default()
        };
        assert_eq!(
            settings.compaction_tokens("ollama", "first"),
            pi_rs::CompactionTokens {
                reserve_tokens: Some(50),
                keep_recent_tokens: Some(300)
            }
        );
        assert_eq!(
            settings.compaction_tokens("ollama", "second"),
            pi_rs::CompactionTokens {
                reserve_tokens: Some(200),
                keep_recent_tokens: Some(0)
            }
        );
        assert_eq!(
            settings.compaction_tokens("ollama", "other"),
            pi_rs::CompactionTokens {
                reserve_tokens: Some(200),
                keep_recent_tokens: Some(300)
            }
        );
        assert_eq!(
            Settings::default().compaction_tokens("ollama", "first"),
            pi_rs::CompactionTokens::pi_defaults()
        );
        validate_settings(settings.value(), Path::new("settings.json")).unwrap();
    }

    #[test]
    fn missing_compaction_token_fields_use_pi_defaults_without_overwriting_zero() {
        let settings = Settings {
            value: json!({"compaction":{"reserveTokens":0,"modelOverrides":{"ollama/test":{"keepRecentTokens":0}}}}),
            ..Settings::default()
        };
        assert_eq!(
            settings.compaction_tokens("ollama", "test"),
            pi_rs::CompactionTokens {
                reserve_tokens: Some(0),
                keep_recent_tokens: Some(0)
            }
        );
        assert_eq!(
            settings.compaction_tokens("ollama", "other"),
            pi_rs::CompactionTokens {
                reserve_tokens: Some(0),
                keep_recent_tokens: Some(20_000)
            }
        );
        let only_keep = Settings {
            value: json!({"compaction":{"keepRecentTokens":17}}),
            ..Settings::default()
        };
        assert_eq!(
            only_keep.compaction_tokens("ollama", "test"),
            pi_rs::CompactionTokens {
                reserve_tokens: Some(16_384),
                keep_recent_tokens: Some(17)
            }
        );
    }

    #[test]
    fn compaction_tokens_accept_integral_json_numbers() {
        let settings = Settings {
            value: json!({"compaction":{"reserveTokens":0.0,"keepRecentTokens":42.0}}),
            ..Settings::default()
        };
        validate_settings(settings.value(), Path::new("settings.json")).unwrap();
        assert_eq!(
            settings.compaction_tokens("ollama", "test"),
            pi_rs::CompactionTokens {
                reserve_tokens: Some(0),
                keep_recent_tokens: Some(42)
            }
        );
    }

    #[test]
    fn retry_settings_preserve_defaults_and_accept_zero_delay() {
        let defaults = Settings::default().retry_settings();
        assert!(defaults.enabled);
        assert_eq!(defaults.max_retries, 3);
        assert_eq!(defaults.base_delay_ms, 2000);
        assert_eq!(defaults.max_agent_delay_ms, 60000);
        let settings = Settings {
            value: json!({"retry":{"enabled":false,"maxRetries":0,"baseDelayMs":0.0,"maxAgentDelayMs":42.0,"provider":{"custom":true}}}),
            ..Settings::default()
        };
        validate_settings(settings.value(), Path::new("settings.json")).unwrap();
        let retry = settings.retry_settings();
        assert!(!retry.enabled);
        assert_eq!(retry.max_retries, 0);
        assert_eq!(retry.base_delay_ms, 0);
        assert_eq!(retry.max_agent_delay_ms, 42);
    }

    #[test]
    fn disabling_provider_retries_preserves_unrecognized_settings() {
        for value in [
            json!({}),
            json!({"retry":false}),
            json!({"retry":{"provider":"invalid"}}),
        ] {
            let mut settings = Settings {
                value: value.clone(),
                ..Settings::default()
            };
            settings.disable_provider_retries();
            assert_eq!(settings.value(), &value);
            assert_eq!(settings.provider_retry(), pi_rs::ProviderRetry::default());
        }
    }

    #[test]
    fn provider_retry_settings_migrate_legacy_delay_and_prefer_nested_value() {
        assert_eq!(
            Settings::default().provider_retry(),
            pi_rs::ProviderRetry::default()
        );
        for (provider, expected_delay) in [
            (json!({"maxRetries":2.0,"timeoutMs":500}), 3000),
            (
                json!({"maxRetries":2.0,"timeoutMs":500,"maxRetryDelayMs":0}),
                0,
            ),
        ] {
            let mut value = json!({"retry":{"maxDelayMs":3000,"provider":provider}});
            migrate_legacy_settings(&mut value);
            assert!(value["retry"].get("maxDelayMs").is_none());
            validate_settings(&value, Path::new("settings.json")).unwrap();
            let settings = Settings {
                value,
                ..Settings::default()
            };
            assert_eq!(
                settings.provider_retry(),
                pi_rs::ProviderRetry {
                    max_retries: 2,
                    max_retry_delay_ms: expected_delay,
                    timeout: Some(std::time::Duration::from_millis(500)),
                }
            );
        }
    }

    #[test]
    fn model_thinking_defaults_prefer_the_provider_key_then_global_default() {
        let settings = Settings {
            value: json!({"defaultThinkingLevel":"low", "modelThinkingLevels":{"ollama/a":"high", "a":"medium", "b":"max"}}),
            ..Settings::default()
        };
        assert_eq!(settings.thinking_for_model("ollama", "a", None), Some("high"));
        assert_eq!(settings.thinking_for_model("ollama", "b", None), Some("max"));
        assert_eq!(settings.thinking_for_model("ollama", "c", None), Some("low"));
        assert_eq!(
            settings.thinking_for_model("ollama", "c", Some("a")),
            Some("high")
        );
        assert_eq!(
            settings.thinking_for_model("ollama", "b", Some("a")),
            Some("max")
        );
        validate_settings(settings.value(), Path::new("settings.json")).unwrap();
    }

    #[test]
    fn markdown_code_block_indent_accepts_empty_and_custom_prefixes() {
        let path = Path::new("settings.json");
        assert_eq!(Settings::default().code_block_indent(), "  ");
        for indent in ["", "· "] {
            let settings = Settings {
                value: json!({"markdown":{"codeBlockIndent":indent}}),
                ..Settings::default()
            };
            validate_settings(settings.value(), path).unwrap();
            assert_eq!(settings.code_block_indent(), indent);
        }
        let invalid = json!({"markdown":{"codeBlockIndent":2}});
        assert!(
            validate_settings(&invalid, path)
                .unwrap_err()
                .to_string()
                .contains("/markdown/codeBlockIndent")
        );
    }

    #[test]
    fn markdown_show_link_urls_defaults_off_and_requires_a_boolean() {
        let path = Path::new("settings.json");
        assert!(!Settings::default().show_link_urls());
        for show in [false, true] {
            let settings = Settings {
                value: json!({"markdown":{"showLinkUrls":show}}),
                ..Settings::default()
            };
            validate_settings(settings.value(), path).unwrap();
            assert_eq!(settings.show_link_urls(), show);
        }
        let invalid = json!({"markdown":{"showLinkUrls":"true"}});
        assert!(
            validate_settings(&invalid, path)
                .unwrap_err()
                .to_string()
                .contains("/markdown/showLinkUrls")
        );
    }

    #[test]
    fn settings_validation_identifies_bad_values_and_keeps_extension_keys() {
        let path = Path::new("settings.json");
        validate_settings(&json!({"codemode":{"mode":"only","inlineBudget":0},"myExtension":{"option":true},"defaultThinkingLevel":null}), path).unwrap();
        for invalid in [
            json!({"codemode":{"mode":"invalid"}}),
            json!({"codemode":{"inlineBudget":-1}}),
            json!({"hideThinkingBlock":"false"}),
            json!({"compaction": false}),
            json!({"retry":{"enabled":"false"}}),
            json!({"retry":{"maxRetries":-1}}),
            json!({"retry":{"baseDelayMs":1.5}}),
            json!({"retry":{"maxAgentDelayMs":9007199254740992_u64}}),
            json!({"compaction":{"reserveTokens":-1}}),
            json!({"compaction":{"keepRecentTokens":1.5}}),
            json!({"compaction":{"reserveTokens":9007199254740992_u64}}),
            json!({"compaction":{"modelOverrides":{"ollama/test":false}}}),
            json!({"compaction":{"modelOverrides":{"ollama/test":{"reserveTokens":"3"}}}}),
            json!({"compaction": {"enabled": "false"}}),
            json!({"packages":[{"extensions":[]}]}),
            json!({"modelThinkingLevels":{"model":"unknown"}}),
            json!({"skills":[false]}),
        ] {
            let error = validate_settings(&invalid, path).unwrap_err().to_string();
            assert!(error.contains("settings.json/"), "{error}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn project_settings_diagnostic_is_stable_across_workspace_aliases() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("project");
        let alias = root.path().join("alias");
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        symlink(&workspace, &alias).unwrap();
        std::fs::write(workspace.join(".pi/settings.json"), "{").unwrap();
        let user = root.path().join("settings.json");
        let first = Settings::load_from_paths(&alias, true, &user).unwrap();
        let second =
            Settings::load_from_paths_with_previous(&workspace, true, &user, Some(&first)).unwrap();
        assert_eq!(first.diagnostics(), second.diagnostics());
        assert!(second.stored_layer(&alias.join(".pi")).is_some());
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_settings_keep_settings_specific_parsing() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("other.json");
        let user = root.path().join("settings.json");
        symlink(&target, &user).unwrap();
        for content in ["\u{feff}{\"theme\":\"light\"}", ""] {
            std::fs::write(&target, content).unwrap();
            let settings = Settings::load_from_paths(root.path(), false, &user).unwrap();
            assert!(
                settings.diagnostics().is_empty(),
                "{:?}",
                settings.diagnostics()
            );
        }
    }

    #[test]
    fn saved_user_settings_update_worker_history_without_losing_other_values() {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("workspace");
        let user = root.path().join("settings.json");
        std::fs::write(&user, r#"{"theme":"dark","retry":{"enabled":true}}"#).unwrap();
        let mut settings = Settings::load_from_paths(&workspace, false, &user).unwrap();
        let mut snapshot = settings.clone();
        snapshot.resource_layers[0].1["extensionValue"] = json!("newer");
        settings.remember_worker_snapshot(&workspace, false, &snapshot);
        settings
            .set_user_at(&user, "theme", json!("light"))
            .unwrap();
        settings
            .set_user_member_at(&user, "retry", "enabled", json!(false))
            .unwrap();
        settings
            .set_user_values_at(&user, &[("hideThinkingBlock".into(), json!(true))])
            .unwrap();
        let fallback = settings
            .worker_fallback(&root.path().join("other"), false)
            .unwrap();
        assert_eq!(fallback.value()["theme"], "light");
        assert_eq!(fallback.value()["retry"]["enabled"], false);
        assert_eq!(fallback.value()["hideThinkingBlock"], true);
        assert_eq!(fallback.value()["extensionValue"], "newer");
        settings
            .remove_user_member_at(&user, "retry", "enabled")
            .unwrap();
        assert!(
            settings
                .worker_fallback(&workspace, false)
                .unwrap()
                .value()
                .get("retry")
                .is_none()
        );
    }

    #[test]
    fn worker_snapshot_survives_reload_but_respects_workspace_and_trust() {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("workspace");
        let other = root.path().join("other");
        let initial = Settings::default();
        let snapshot = Settings {
            resource_layers: vec![
                (root.path().to_owned(), json!({"skills":["new"]})),
                (workspace.join(".pi"), json!({"privateProject":"secret"})),
            ],
            ..Settings::default()
        };
        initial.remember_worker_snapshot(&workspace, true, &snapshot);
        let reloaded = Settings::load_from_paths_with_previous(
            &workspace,
            true,
            &root.path().join("settings.json"),
            Some(&initial),
        )
        .unwrap();
        assert_eq!(
            reloaded.worker_fallback(&workspace, true).unwrap().value()["skills"][0],
            "new"
        );
        assert_eq!(
            reloaded.worker_fallback(&workspace, true).unwrap().value()["privateProject"],
            "secret"
        );
        for fallback in [
            reloaded.worker_fallback(&workspace, false),
            reloaded.worker_fallback(&other, true),
        ] {
            let fallback = fallback.unwrap();
            assert_eq!(fallback.value()["skills"][0], "new");
            assert_eq!(fallback.resource_layers.len(), 1);
            assert!(fallback.value().get("privateProject").is_none());
        }
        let mut target = reloaded.clone();
        target.resource_layers = vec![
            (root.path().to_owned(), json!({"skills":["frontend"]})),
            (other.join(".pi"), json!({"targetProject":"target"})),
        ];
        let target_fallback = target.worker_fallback(&other, true).unwrap();
        assert_eq!(target_fallback.value()["skills"][0], "new");
        assert_eq!(target_fallback.value()["targetProject"], "target");
        assert!(target_fallback.value().get("privateProject").is_none());
        let mut staged = reloaded.clone();
        staged.fork_worker_history();
        let newer = Settings {
            resource_layers: vec![(root.path().to_owned(), json!({"skills":["staged"]}))],
            ..Settings::default()
        };
        staged.remember_worker_snapshot(&workspace, true, &newer);
        assert_eq!(
            staged.worker_fallback(&workspace, true).unwrap().value()["skills"][0],
            "staged"
        );
        assert_eq!(
            reloaded.worker_fallback(&workspace, true).unwrap().value()["skills"][0],
            "new"
        );
    }

    #[test]
    fn atomic_setting_write_roundtrips_without_temporary_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config/settings.json");
        write_json(&path, &json!({"custom":{"keep":true}})).unwrap();
        assert_eq!(read_object(&path).unwrap()["custom"]["keep"], true);
        assert_eq!(
            std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
            1
        );
    }
}
