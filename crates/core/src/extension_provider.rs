//! Custom model providers registered by native extensions (upstream `pi.registerProvider()`).
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;

use crate::{ChatPrice, Error, Model, ModelRequest, ModelStream, Result};

/// Metadata for a selectable model offered by an [`ExtensionProvider`].
#[derive(Clone)]
pub struct ExtensionProviderModel {
    pub id: String,
    pub name: String,
    pub context_window: u32,
    pub max_tokens: u32,
    pub reasoning: bool,
    pub thinking_levels: Vec<String>,
    pub supports_images: bool,
    pub cost: Option<ChatPrice>,
}

/// Real-time progress or provider-executed tool notice emitted during streaming.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExtensionStreamNotice {
    /// Update the active model progress stage (e.g. `"thinking"`, `"generating"`).
    Progress(&'static str),
    /// A provider-internal or harness-managed tool step started executing.
    ExternalToolStart {
        id: String,
        tool_name: String,
        summary: String,
        arguments: serde_json::Value,
    },
    /// A provider-internal or harness-managed tool step completed.
    ExternalToolEnd {
        id: String,
        tool_name: String,
        output: String,
        is_error: bool,
        duration_ms: Option<u64>,
    },
}

/// Callback supplied by an observing host (such as the interactive TUI or JSON stream).
pub type ExtensionStreamObserver = Arc<dyn Fn(ExtensionStreamNotice) + Send + Sync>;

/// Connection parameters passed by the host when creating an [`ExtensionModel`].
#[derive(Clone, Default)]
pub struct ExtensionProviderConnectOptions {
    pub workspace: PathBuf,
    pub trusted: bool,
    pub thinking: Option<String>,
    pub observer: Option<ExtensionStreamObserver>,
}

/// Model client instantiated by an [`ExtensionProvider`].
#[async_trait]
pub trait ExtensionModel: Model {
    /// Stream a response with optional summary flag and session affinity key.
    async fn stream_session(
        &self,
        request: ModelRequest,
        _summary: bool,
        _session_key: Option<&str>,
    ) -> Result<ModelStream> {
        self.stream(request).await
    }
}

/// A custom model provider registered by an [`crate::Extension`].
pub trait ExtensionProvider: Send + Sync {
    /// Stable lowercase provider identifier (e.g. `"acme"`).
    fn id(&self) -> &str;

    /// Human-readable display name shown in `/model` and diagnostics.
    fn name(&self) -> &str;

    /// Default model ID selected when `--provider <id>` is given without `--model`.
    fn default_model(&self) -> Option<&str> {
        None
    }

    /// Optional sign-in guidance returned when the user runs `/login <id>` or `pi auth login <id>`.
    fn login_hint(&self) -> Option<String> {
        None
    }

    /// Whether this provider is currently available in the active environment.
    fn is_available(&self) -> bool {
        true
    }

    /// Models exposed by this provider.
    fn models(&self) -> Vec<ExtensionProviderModel>;

    /// Connect a model client for the requested workspace, trust, thinking level, and observer.
    fn connect(&self, options: ExtensionProviderConnectOptions) -> Result<Arc<dyn ExtensionModel>>;
}

#[derive(Clone, Default)]
pub(crate) struct ExtensionProviders {
    entries: BTreeMap<String, (String, Arc<dyn ExtensionProvider>)>,
}

impl ExtensionProviders {
    pub(crate) fn register(
        &mut self,
        owner: &str,
        provider: Arc<dyn ExtensionProvider>,
    ) -> Result<()> {
        let raw_id = provider.id().trim();
        if raw_id.is_empty()
            || !raw_id
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
        {
            return Err(Error::Config(format!(
                "invalid extension provider id {raw_id:?} registered by {owner:?}"
            )));
        }
        let key = raw_id.to_ascii_lowercase();
        if let Some((existing_owner, _)) = self.entries.get(&key)
            && existing_owner != owner
        {
            return Err(Error::Config(format!(
                "duplicate extension provider {raw_id:?} registered by {owner:?} and {existing_owner:?}"
            )));
        }
        self.entries.insert(key, (owner.to_owned(), provider));
        Ok(())
    }

    pub(crate) fn remove(&mut self, owner: &str) {
        self.entries
            .retain(|_, (registered_owner, _)| registered_owner != owner);
    }

    pub(crate) fn get(&self, id: &str) -> Option<&Arc<dyn ExtensionProvider>> {
        self.entries
            .get(&id.trim().to_ascii_lowercase())
            .map(|(_, provider)| provider)
    }

    pub(crate) fn list(&self) -> impl Iterator<Item = &Arc<dyn ExtensionProvider>> {
        self.entries.values().map(|(_, provider)| provider)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Extension, ModelEvent, Registry};
    use futures_util::stream;

    struct DummyModel;

    #[async_trait]
    impl Model for DummyModel {
        async fn stream(&self, _request: ModelRequest) -> Result<ModelStream> {
            Ok(Box::pin(stream::iter(vec![Ok(ModelEvent::Complete {
                calls: Vec::new(),
                usage: None,
            })])))
        }
    }

    #[async_trait]
    impl ExtensionModel for DummyModel {}

    struct DummyProvider(&'static str);

    impl ExtensionProvider for DummyProvider {
        fn id(&self) -> &str {
            self.0
        }

        fn name(&self) -> &str {
            "Dummy Provider"
        }

        fn models(&self) -> Vec<ExtensionProviderModel> {
            vec![ExtensionProviderModel {
                id: "dummy-1".into(),
                name: "Dummy 1".into(),
                context_window: 8192,
                max_tokens: 1024,
                reasoning: false,
                thinking_levels: Vec::new(),
                supports_images: false,
                cost: None,
            }]
        }

        fn connect(
            &self,
            _options: ExtensionProviderConnectOptions,
        ) -> Result<Arc<dyn ExtensionModel>> {
            Ok(Arc::new(DummyModel))
        }
    }

    struct ProviderExt {
        id: &'static str,
        provider_id: &'static str,
    }

    impl Extension for ProviderExt {
        fn id(&self) -> &str {
            self.id
        }

        fn providers(&self) -> Vec<Arc<dyn ExtensionProvider>> {
            vec![Arc::new(DummyProvider(self.provider_id))]
        }
    }

    #[test]
    fn registry_registers_replaces_unregisters_and_rejects_duplicate_providers() {
        let mut registry = Registry::default();
        registry
            .register(Arc::new(ProviderExt {
                id: "ext-a",
                provider_id: "acme",
            }))
            .unwrap();
        assert_eq!(registry.extension_provider("ACME").unwrap().id(), "acme");
        assert_eq!(registry.extension_providers().count(), 1);

        let err = registry
            .register(Arc::new(ProviderExt {
                id: "ext-b",
                provider_id: "acme",
            }))
            .unwrap_err();
        assert!(err.to_string().contains("duplicate extension provider"));

        registry.unregister("ext-a");
        assert!(registry.extension_provider("acme").is_none());
        assert_eq!(registry.extension_providers().count(), 0);
    }
}
