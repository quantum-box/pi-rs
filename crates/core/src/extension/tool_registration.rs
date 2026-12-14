use super::{ExtensionResult, RegisteredTool, Registry, Tool, ToolHost};
use crate::{Error, Result, ToolSpec};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

type ToolMap = BTreeMap<String, Arc<RegisteredTool>>;
pub(super) type ToolSelection = dyn Fn(&ToolSpec) -> Option<bool> + Send + Sync;

/// Callbacks publish immediately to the live registry. Static edits use a
/// separate copy of the store so a host can still build independent profiles.
#[derive(Default)]
pub(super) struct RegisteredTools {
    tools: RwLock<Arc<ToolMap>>,
    revision: AtomicU64,
}

impl Clone for RegisteredTools {
    fn clone(&self) -> Self {
        let tools = self.tools.read().expect("tool registry");
        Self {
            tools: RwLock::new(tools.clone()),
            revision: AtomicU64::new(self.revision()),
        }
    }
}

impl From<ToolMap> for RegisteredTools {
    fn from(tools: ToolMap) -> Self {
        Self {
            tools: RwLock::new(Arc::new(tools)),
            revision: AtomicU64::new(0),
        }
    }
}

impl RegisteredTools {
    pub(super) fn revision(&self) -> u64 {
        self.revision.load(Ordering::Relaxed)
    }

    pub(super) fn snapshot(&self) -> Arc<ToolMap> {
        self.tools.read().expect("tool registry").clone()
    }

    pub(super) fn edit<T>(&self, edit: impl FnOnce(&mut ToolMap) -> T) -> T {
        edit(Arc::make_mut(
            &mut self.tools.write().expect("tool registry"),
        ))
    }
}

impl RegisteredTool {
    pub(crate) fn new(owner: &str, tool: Arc<dyn Tool>, dynamic: bool) -> Result<Self> {
        let spec = tool.spec();
        let name = &spec.name;
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(Error::Config(format!(
                "invalid or duplicate tool name {name:?}"
            )));
        }
        if spec
            .parameters
            .get("type")
            .and_then(serde_json::Value::as_str)
            != Some("object")
        {
            return Err(Error::Config(format!(
                "tool {name} requires an object schema"
            )));
        }
        let validator = jsonschema::validator_for(&spec.parameters)
            .map_err(|_| Error::Config(format!("invalid JSON Schema for {name}")))?;
        Ok(Self {
            owner: owner.to_owned(),
            constrained_sampling: tool.constrained_sampling(),
            tool,
            spec,
            dynamic,
            static_registration: None,
            validator,
        })
    }
}

impl Registry {
    pub(crate) fn tool_snapshot(&self) -> Arc<ToolMap> {
        self.tools.snapshot()
    }

    pub(crate) fn tool(&self, name: &str) -> Option<Arc<RegisteredTool>> {
        self.tool_snapshot().get(name).cloned()
    }

    pub(super) fn remove_owned_tools(&mut self, owner: &str) {
        Arc::make_mut(&mut self.tools).edit(|tools| tools.retain(|_, tool| tool.owner != owner));
    }

    pub(super) fn prune_active_tools(&mut self) {
        let tools = self.tool_snapshot();
        if let Some(active) = &mut self.active {
            active.retain(|name| tools.contains_key(name));
        }
    }

    pub(crate) fn isolate_tool_runtime(&mut self) {
        Arc::make_mut(&mut self.tools);
    }

    /// Reset session-local tool registrations before reusing the configured
    /// extensions for a different session. Restore any shadowed static tools.
    pub fn clear_dynamic_tools(&mut self) {
        // Restricted profiles already contain a fixed set of attested tools.
        // Their original implementations may have other execution effects.
        if self.disable_dynamic_tools {
            return;
        }
        let tools = Arc::make_mut(&mut self.tools);
        let prior = tools.snapshot();
        if prior.values().any(|tool| tool.dynamic) {
            tools.edit(|entries| {
                entries.retain(|_, tool| !tool.dynamic || tool.static_registration.is_some());
                for tool in entries.values_mut() {
                    if let Some(original) = &tool.static_registration {
                        *tool = original.clone();
                    }
                }
                tools.revision.fetch_add(1, Ordering::Relaxed);
            });
        }
        self.prune_active_tools();
    }

    /// Whether runtime registration has changed the tools since the last
    /// host-composed system prompt. Used by hosts that list tools there.
    pub fn dynamic_tools_changed_since_prompt(&self) -> bool {
        self.tools.revision() != self.prompt_tool_revision
    }

    /// Apply the host's tool selection to future runtime registrations.
    /// Return `None` to reject registration, `Some(false)` to allow nested
    /// calls only, or `Some(true)` to also advertise the tool to models.
    /// Calling `set_active_tools` restores explicit model selection.
    pub fn set_dynamic_tool_selection(
        &mut self,
        select: impl Fn(&ToolSpec) -> Option<bool> + Send + Sync + 'static,
    ) {
        self.dynamic_tool_selection = Some(Arc::new(select));
        self.dynamic_tool_advertisement = true;
    }
}

struct Registration {
    tools: Weak<RegisteredTools>,
    owner: String,
    selection: Option<Arc<ToolSelection>>,
    excluded: Arc<BTreeSet<String>>,
    open: Mutex<bool>,
}

pub(crate) struct RegistrationScope(Arc<Registration>);

impl RegistrationScope {
    pub(crate) fn new(registry: &Registry, owner: &str) -> Option<Self> {
        (!registry.disable_dynamic_tools).then(|| {
            Self(Arc::new(Registration {
                tools: Arc::downgrade(&registry.tools),
                owner: owner.into(),
                selection: registry.dynamic_tool_selection.clone(),
                excluded: registry.filtered_tool_names.clone(),
                open: Mutex::new(true),
            }))
        })
    }

    pub(crate) fn host(&self, inner: Option<Arc<dyn ToolHost>>) -> Arc<dyn ToolHost> {
        Arc::new(RegistrationHost {
            registration: self.0.clone(),
            inner,
        })
    }
}

impl Drop for RegistrationScope {
    fn drop(&mut self) {
        *self.0.open.lock().expect("tool registration scope") = false;
    }
}

struct RegistrationHost {
    registration: Arc<Registration>,
    inner: Option<Arc<dyn ToolHost>>,
}

#[async_trait::async_trait]
impl ToolHost for RegistrationHost {
    fn supports_tool_registration(&self) -> bool {
        *self
            .registration
            .open
            .lock()
            .expect("tool registration scope")
    }

    fn register_tool(&self, tool: Arc<dyn Tool>) -> ExtensionResult<()> {
        let registration = &self.registration;
        if !self.supports_tool_registration() {
            return Err("tool registration callback has finished".into());
        }
        let tool = RegisteredTool::new(&registration.owner, tool, true)
            .map_err(|error| error.to_string())?;
        if registration.excluded.contains(&tool.spec.name)
            || registration
                .selection
                .as_ref()
                .is_some_and(|select| select(&tool.spec).is_none())
        {
            return Err(format!("tool {:?} is excluded by the host", tool.spec.name));
        }
        let open = registration.open.lock().expect("tool registration scope");
        if !*open {
            return Err("tool registration callback has finished".into());
        }
        let tools = registration
            .tools
            .upgrade()
            .ok_or("tool registry has closed")?;
        let mut pending = Some(tool);
        let (previous, result) = tools.edit(|entries| {
            let tool = pending.as_mut().expect("pending tool registration");
            let name = tool.spec.name.clone();
            if let Some(previous) = entries.get(&name) {
                if previous.owner != tool.owner {
                    return (
                        None,
                        Err(format!("invalid or duplicate tool name {name:?}")),
                    );
                }
                tool.static_registration = if previous.dynamic {
                    previous.static_registration.clone()
                } else {
                    Some(previous.clone())
                };
            }
            let previous = entries.insert(
                name,
                Arc::new(pending.take().expect("pending tool registration")),
            );
            tools.revision.fetch_add(1, Ordering::Relaxed);
            (previous, Ok(()))
        });
        drop(open);
        drop(previous);
        result
    }

    fn tools(&self) -> Vec<ToolSpec> {
        if !self.supports_tool_registration() {
            return Vec::new();
        }
        self.registration
            .tools
            .upgrade()
            .map_or_else(Vec::new, |tools| {
                tools
                    .snapshot()
                    .values()
                    .map(|tool| tool.spec.clone())
                    .collect()
            })
    }

    async fn call(&self, _: &str, _: serde_json::Value) -> crate::Outcome {
        crate::Outcome::Skipped("nested tool calls are unavailable in this callback".into())
    }

    async fn classify(
        &self,
        request: &crate::ClassifierRequest,
        cancellation: &crate::CancellationToken,
    ) -> crate::ClassifierResult {
        match &self.inner {
            Some(inner) => inner.classify(request, cancellation).await,
            None => crate::classification::classify(None, request, cancellation, None).await,
        }
    }

    fn has_ui(&self) -> bool {
        self.inner.as_ref().is_some_and(|inner| inner.has_ui())
    }

    async fn ui(&self, request: crate::UiRequest) -> ExtensionResult<crate::UiResponse> {
        self.inner
            .as_ref()
            .ok_or("interactive extension UI is unavailable")?
            .ui(request)
            .await
    }

    fn supports_custom_messages(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.supports_custom_messages())
    }

    async fn send_message(
        &self,
        message: crate::CustomMessage,
        delivery: crate::CustomMessageDelivery,
    ) -> ExtensionResult<()> {
        self.inner
            .as_ref()
            .ok_or("custom message delivery is unavailable")?
            .send_message(message, delivery)
            .await
    }

    fn supports_usage_records(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.supports_usage_records())
    }

    async fn append_usage(&self, record: crate::UsageRecord) -> ExtensionResult<()> {
        self.inner
            .as_ref()
            .ok_or("usage recording is unavailable")?
            .append_usage(record)
            .await
    }

    fn supports_custom_entries(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.supports_custom_entries())
    }

    fn supports_custom_entry_read(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.supports_custom_entry_read())
    }

    fn close_custom_entry_scope(&self) {
        if let Some(inner) = &self.inner {
            inner.close_custom_entry_scope();
        }
    }

    async fn append_entry(&self, entry: crate::CustomEntry) -> ExtensionResult<()> {
        self.inner
            .as_ref()
            .ok_or("custom entry persistence is unavailable")?
            .append_entry(entry)
            .await
    }

    async fn custom_entries(
        &self,
        custom_type: Option<&str>,
    ) -> ExtensionResult<Vec<crate::CustomEntryRecord>> {
        self.inner
            .as_ref()
            .ok_or("custom entry reading is unavailable")?
            .custom_entries(custom_type)
            .await
    }
}
