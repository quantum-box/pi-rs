//! Local coding tools. Hosted callers opt into their own execution profile.
use base64::Engine;
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use pi_rs::{
    Error, Extension, Outcome, Result, StrictToolPolicy, Tool, ToolConstraint, ToolContext,
    ToolExecution, ToolHost, ToolReply, ToolSpec,
};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use unicode_normalization::UnicodeNormalization;

pub use crate::shell_config::{ShellConfig, ShellContext, ShellSpawnContext, ShellSpawnHook};
use crate::tool_output::js_number;

const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_ORIGINAL_IMAGE_BYTES: usize = 6 * 1024 * 1024;
const MAX_OUTPUT_BYTES: usize = 50 * 1024;

/// Capability set for reading host-side transcripts produced by paired shell tools.
/// Share this only between tools belonging to the same host/session.
#[derive(Clone, Default)]
pub struct ShellOutputStore(Arc<std::sync::Mutex<std::collections::HashSet<PathBuf>>>);

/// Tracks the selected model's image settings for tools kept across switches.
#[derive(Clone, Default)]
pub struct ReadImageModel(Arc<std::sync::Mutex<ReadImageSettings>>);

#[derive(Clone, Default)]
struct ReadImageSettings {
    profile: Option<crate::image_profile::ImageResizeProfile>,
    unsupported_model: Option<Arc<str>>,
}

impl ReadImageModel {
    pub fn set(&self, id: &str, supports_images: Option<bool>) {
        self.set_profile(id, supports_images, None);
    }

    pub fn set_profile(
        &self,
        id: &str,
        supports_images: Option<bool>,
        profile: Option<crate::image_profile::ImageResizeProfile>,
    ) {
        *self.0.lock().expect("read image model") = ReadImageSettings {
            profile,
            unsupported_model: (supports_images == Some(false)).then(|| Arc::from(id)),
        };
    }

    fn snapshot(&self) -> ReadImageSettings {
        self.0.lock().expect("read image model").clone()
    }
}

/// The prompt-visible name and contents of an explicit CLI file attachment.
pub struct CliAttachment {
    pub name: PathBuf,
    pub content: AttachmentContent,
}

pub enum AttachmentContent {
    Text(String),
    Image {
        note: String,
        images: Vec<pi_rs::ImageContent>,
    },
}

/// Internal worker result. Its serialized execution fields retain the public
/// shell result shape, with an optional presentation detail for a failed spill.
#[doc(hidden)]
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UserShellExecution {
    #[serde(flatten)]
    pub execution: pi_rs::BashExecution,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full_output_error: Option<String>,
}

impl UserShellExecution {
    #[doc(hidden)]
    pub fn new(execution: pi_rs::BashExecution, error: Option<&str>) -> Self {
        let full_output_error = execution.output_save_error(error).map(str::to_owned);
        Self {
            execution,
            full_output_error,
        }
    }
}

type EditDiffObserver = fn(uuid::Uuid, &str, &str, Option<&str>);

pub struct CodingTools {
    root: PathBuf,
    unrestricted: bool,
    shell: ShellConfig,
    auto_resize_images: bool,
    image_profile: Option<crate::image_profile::ImageResizeProfile>,
    unsupported_image_model: Option<UnsupportedImageModel>,
    read_operations: Option<Arc<dyn ReadOperations>>,
    write_operations: Option<Arc<dyn WriteOperations>>,
    bash_operations: Option<Arc<dyn BashOperations>>,
    edit_operations: Option<Arc<dyn EditOperations>>,
    edit_options: EditToolOptions,
    edit_diff_observer: Option<EditDiffObserver>,
    shell_outputs: ShellOutputStore,
    remote_home: Option<PathBuf>,
}

impl CodingTools {
    pub fn new(root: &Path) -> Result<Self> {
        let root = root.canonicalize()?;
        if !root.is_dir() {
            return Err(Error::Config("workspace root must be a directory".into()));
        }
        Ok(Self {
            root,
            unrestricted: false,
            shell: ShellConfig::default(),
            auto_resize_images: true,
            image_profile: None,
            unsupported_image_model: None,
            read_operations: None,
            write_operations: None,
            bash_operations: None,
            edit_operations: None,
            edit_options: EditToolOptions::default(),
            edit_diff_observer: None,
            shell_outputs: ShellOutputStore::default(),
            remote_home: None,
        })
    }
    /// Local Pi profile, with paths resolved from the workspace and access to user resources.
    pub fn local(root: &Path) -> Result<Self> {
        let mut tools = Self::new(root)?;
        tools.unrestricted = true;
        Ok(tools)
    }

    /// The canonical workspace used for local path resolution.
    pub fn workspace_root(&self) -> &Path {
        &self.root
    }

    /// Replace model-facing read operations in the unrestricted local Pi profile.
    /// A remote backend controls its own access policy; scoped profiles cannot use it
    /// because local canonicalization cannot establish remote symlink boundaries.
    pub fn with_read_operations(mut self, operations: Arc<dyn ReadOperations>) -> Result<Self> {
        if !self.unrestricted {
            return Err(Error::Config(
                "custom read operations require the unrestricted profile".into(),
            ));
        }
        self.read_operations = Some(operations);
        Ok(self)
    }

    pub(crate) fn has_custom_read_operations(&self) -> bool {
        self.read_operations.is_some()
    }

    pub(crate) fn has_custom_write_operations(&self) -> bool {
        self.write_operations.is_some()
    }

    pub(crate) fn has_custom_edit_operations(&self) -> bool {
        self.edit_operations.is_some()
    }

    pub(crate) fn has_custom_bash_operations(&self) -> bool {
        self.bash_operations.is_some()
    }

    pub(crate) fn shell_and_file_operations_share_remote_backend(&self) -> bool {
        match (&self.read_operations, &self.bash_operations) {
            (Some(read), Some(shell)) => {
                self.file_operations_share_backend()
                    && !shell.is_local()
                    && Arc::as_ptr(read) as *const () == Arc::as_ptr(shell) as *const ()
            }
            _ => false,
        }
    }

    pub(crate) fn file_operations_share_backend(&self) -> bool {
        match (
            &self.read_operations,
            &self.write_operations,
            &self.edit_operations,
        ) {
            (Some(read), Some(write), Some(edit)) => {
                let read = Arc::as_ptr(read) as *const ();
                let write = Arc::as_ptr(write) as *const ();
                let edit = Arc::as_ptr(edit) as *const ();
                read == write && write == edit
            }
            _ => false,
        }
    }

    /// Inject model-facing writes in the unrestricted profile. The backend is
    /// responsible for its own remote access policy.
    pub fn with_write_operations(mut self, operations: Arc<dyn WriteOperations>) -> Result<Self> {
        if !self.unrestricted {
            return Err(Error::Config(
                "custom write operations require the unrestricted profile".into(),
            ));
        }
        self.write_operations = Some(operations);
        Ok(self)
    }

    /// Inject model edits in the unrestricted profile; the backend enforces its access policy.
    pub fn with_edit_operations(mut self, operations: Arc<dyn EditOperations>) -> Result<Self> {
        if !self.unrestricted {
            return Err(Error::Config(
                "custom edit operations require the unrestricted profile".into(),
            ));
        }
        self.edit_operations = Some(operations);
        Ok(self)
    }

    /// Configure `~` for injected file operations in the backend namespace.
    /// Local tools continue to use the host home directory.
    pub fn with_remote_home(mut self, home: Option<PathBuf>) -> Result<Self> {
        validate_remote_home(home.as_deref())?;
        self.remote_home = home;
        Ok(self)
    }

    /// Observe the numbered diff and any equivalent patch digests before result hooks.
    #[doc(hidden)]
    pub fn with_edit_diff_observer(mut self, observer: EditDiffObserver) -> Self {
        self.edit_diff_observer = Some(observer);
        self
    }

    /// Configure injected edits, including the opt-in non-atomic compatibility fallback.
    pub fn with_edit_options(mut self, options: EditToolOptions) -> Self {
        self.edit_options = options;
        self
    }

    /// Inject model shell operations in the unrestricted profile. The backend
    /// must enforce its own access policy and stop work when cancelled.
    pub fn with_bash_operations(mut self, operations: Arc<dyn BashOperations>) -> Result<Self> {
        if !self.unrestricted {
            return Err(Error::Config(
                "custom shell operations require the unrestricted profile".into(),
            ));
        }
        self.bash_operations = Some(operations);
        Ok(self)
    }

    pub fn with_shell_config(mut self, shell: ShellConfig) -> Self {
        self.shell = shell;
        self
    }

    pub fn with_image_resize(mut self, enabled: bool) -> Self {
        self.auto_resize_images = enabled;
        self
    }

    pub fn with_image_profile(
        mut self,
        profile: Option<crate::image_profile::ImageResizeProfile>,
    ) -> Self {
        self.image_profile = profile;
        self
    }

    pub fn with_model_image_support(mut self, supports_images: Option<bool>) -> Self {
        self.unsupported_image_model =
            (supports_images == Some(false)).then_some(UnsupportedImageModel::Legacy);
        self
    }

    /// Record the selected text-only model in image result details so the
    /// saved tool text can be reused after a model switch.
    pub fn with_read_image_model(mut self, model: ReadImageModel) -> Self {
        self.unsupported_image_model = Some(UnsupportedImageModel::Current(model));
        self
    }

    /// Execute an explicit user shell command without making a model request.
    pub async fn execute_shell(
        &self,
        command: &str,
        timeout: Option<Duration>,
        cancellation: &pi_rs::CancellationToken,
        progress: &mut (dyn FnMut(&str) + Send),
    ) -> Result<pi_rs::BashExecution> {
        self.execute_shell_with_output_error(command, timeout, cancellation, progress)
            .await
            .map(|result| result.execution)
    }

    #[doc(hidden)]
    pub async fn execute_shell_with_output_error(
        &self,
        command: &str,
        timeout: Option<Duration>,
        cancellation: &pi_rs::CancellationToken,
        progress: &mut (dyn FnMut(&str) + Send),
    ) -> Result<UserShellExecution> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if !self.unrestricted && command.len() > 1024 * 1024 {
            return Err(Error::Config("shell command exceeds 1048576 bytes".into()));
        }
        let tool = CodingTool {
            root: self.root.clone(),
            unrestricted: self.unrestricted,
            shell: self.shell.clone(),
            kind: if cfg!(windows) && !self.shell.uses_custom_bash() {
                Kind::PowerShell
            } else {
                Kind::Bash
            },
        };
        let mut arguments = json!({"command":command});
        if let Some(timeout) = timeout {
            arguments["timeout"] = json!(timeout.as_secs_f64());
        }
        let result = tool
            .shell_stream(&arguments, cancellation, progress, true, None)
            .await?;
        let full_output_error = result.output.file_error.as_deref();
        let output = if result.timed_out {
            format!(
                "{}\nCommand timed out after {} seconds",
                result.output.display_without_notice,
                timeout.expect("elapsed timeout").as_secs_f64()
            )
        } else {
            result.output.display_without_notice
        };
        Ok(UserShellExecution::new(
            pi_rs::BashExecution {
                command: command.into(),
                output,
                exit_code: result.status.code(),
                cancelled: result.cancelled,
                truncated: result.output.details.is_some(),
                full_output_path: result
                    .output
                    .path
                    .map(|path| path.to_string_lossy().into_owned()),
                exclude_from_context: false,
            },
            full_output_error,
        ))
    }

    /// Run extension-supplied shell operations through the usual user output limits.
    pub async fn execute_shell_operations(
        &self,
        event: &pi_rs::UserBashEvent,
        extension: &dyn pi_rs::Extension,
        state: Option<&pi_rs::ExtensionState>,
        timeout: Option<Duration>,
        cancellation: &pi_rs::CancellationToken,
        progress: &mut (dyn FnMut(&str) + Send),
    ) -> Result<pi_rs::BashExecution> {
        self.execute_shell_operations_inner(
            event,
            extension,
            state,
            timeout,
            cancellation,
            progress,
            None,
        )
        .await
        .map(|result| result.execution)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn execute_shell_operations_with_host(
        &self,
        event: &pi_rs::UserBashEvent,
        extension: &dyn pi_rs::Extension,
        state: Option<&pi_rs::ExtensionState>,
        timeout: Option<Duration>,
        cancellation: &pi_rs::CancellationToken,
        progress: &mut (dyn FnMut(&str) + Send),
        host: Arc<dyn pi_rs::ToolHost>,
    ) -> Result<pi_rs::BashExecution> {
        self.execute_shell_operations_with_output_error(
            event,
            extension,
            state,
            timeout,
            cancellation,
            progress,
            host,
        )
        .await
        .map(|result| result.execution)
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_shell_operations_with_output_error(
        &self,
        event: &pi_rs::UserBashEvent,
        extension: &dyn pi_rs::Extension,
        state: Option<&pi_rs::ExtensionState>,
        timeout: Option<Duration>,
        cancellation: &pi_rs::CancellationToken,
        progress: &mut (dyn FnMut(&str) + Send),
        host: Arc<dyn pi_rs::ToolHost>,
    ) -> Result<UserShellExecution> {
        self.execute_shell_operations_inner(
            event,
            extension,
            state,
            timeout,
            cancellation,
            progress,
            Some(host),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_shell_operations_inner(
        &self,
        event: &pi_rs::UserBashEvent,
        extension: &dyn pi_rs::Extension,
        state: Option<&pi_rs::ExtensionState>,
        timeout: Option<Duration>,
        cancellation: &pi_rs::CancellationToken,
        progress: &mut (dyn FnMut(&str) + Send),
        host: Option<Arc<dyn pi_rs::ToolHost>>,
    ) -> Result<UserShellExecution> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if !self.unrestricted && event.command.len() > 1024 * 1024 {
            return Err(Error::Config("shell command exceeds 1048576 bytes".into()));
        }
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<Vec<u8>>(16);
        let operation_cancel = cancellation.child_token();
        let mut output = crate::shell_output::Accumulator::for_user_shell();
        let mut text = ShellStream::default();
        let mut filter = UserShellFilter::default();
        let mut cancelled = false;
        let mut timed_out = false;
        let mut operation_event = event.clone();
        operation_event.command = self.shell.command_with_prefix(&event.command);
        let exit_code = {
            let operation = async {
                match host {
                    Some(host) => {
                        extension
                            .execute_user_bash_with_host(
                                &operation_event,
                                state,
                                timeout,
                                operation_cancel.clone(),
                                sender,
                                host,
                            )
                            .await
                    }
                    None => {
                        extension
                            .execute_user_bash(
                                &operation_event,
                                state,
                                timeout,
                                operation_cancel.clone(),
                                sender,
                            )
                            .await
                    }
                }
            };
            tokio::pin!(operation);
            let deadline = async {
                match timeout {
                    Some(timeout) => tokio::time::sleep(timeout).await,
                    None => std::future::pending().await,
                }
            };
            tokio::pin!(deadline);
            let mut open = true;
            loop {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => { cancelled = true; operation_cancel.cancel(); break None; }
                    _ = &mut deadline => { cancelled = true; timed_out = true; operation_cancel.cancel(); break None; }
                    chunk = receiver.recv(), if open => match chunk {
                        Some(chunk) => append_user_shell_chunk(&mut output, &mut text, &mut filter, &chunk, progress),
                        None => open = false,
                    },
                    result = &mut operation => {
                        while let Ok(chunk) = receiver.try_recv() {
                            append_user_shell_chunk(&mut output, &mut text, &mut filter, &chunk, progress);
                        }
                        break result.map_err(|message| Error::Extension { id: extension.id().into(), message })?;
                    }
                }
            }
        };
        while let Ok(chunk) = receiver.try_recv() {
            append_user_shell_chunk(&mut output, &mut text, &mut filter, &chunk, progress);
        }
        let mut remaining = String::new();
        text.finish(&mut |text| remaining.push_str(&filter.filter(text)));
        remaining.push_str(&filter.finish());
        if !remaining.is_empty() {
            progress(&remaining);
            output.append(remaining.as_bytes());
        }
        let result = output.finish();
        let full_output_error = result.file_error.as_deref();
        let output = if timed_out {
            format!(
                "{}\nCommand timed out after {} seconds",
                result.display_without_notice,
                timeout.expect("elapsed timeout").as_secs_f64()
            )
        } else {
            result.display_without_notice
        };
        Ok(UserShellExecution::new(
            pi_rs::BashExecution {
                command: event.command.clone(),
                output,
                exit_code,
                cancelled,
                truncated: result.details.is_some(),
                full_output_path: result.path.map(|path| path.to_string_lossy().into_owned()),
                exclude_from_context: event.exclude_from_context,
            },
            full_output_error,
        ))
    }

    /// Resolve a reader path, including Pi's filename fallbacks and this profile's scope.
    pub fn resolve_read_path(&self, path: &Path) -> Result<PathBuf> {
        self.attachment_reader().path(
            path.to_str()
                .ok_or_else(|| Error::Config("attachment path must be UTF-8".into()))?,
        )
    }

    /// Read a user-selected attachment using the same image limits as the read tool.
    pub fn read_attachment(&self, path: &Path) -> Result<(String, Vec<pi_rs::ImageContent>)> {
        self.read_attachment_inner(path, false)
    }

    /// Read CLI text attachments using Pi's replacement decoding and input bound.
    pub fn read_attachment_lossy(&self, path: &Path) -> Result<(String, Vec<pi_rs::ImageContent>)> {
        self.read_attachment_inner(path, true)
    }

    /// Read an explicit CLI attachment and retain its lexical filename for the prompt.
    /// Relative names are resolved from the CLI workspace before following links.
    pub fn read_cli_attachment(
        &self,
        workspace: &Path,
        value: &str,
    ) -> Result<Option<CliAttachment>> {
        let tool = self.attachment_reader();
        let name = tool.input_path(&std::path::absolute(workspace)?, value)?;
        let path = tool.canonical_path(&name)?;
        let metadata = path.metadata()?;
        if metadata.is_file() && metadata.len() == 0 {
            return Ok(None);
        }
        let mut content = tool.read_attachment_at(&path, true)?;
        if let AttachmentContent::Image { note, .. } = &mut content {
            // The first line is the read tool's MIME summary. Prompt tags contain only hints.
            *note = note
                .split_once('\n')
                .map_or("", |(_, hints)| hints)
                .to_owned();
        }
        Ok(Some(CliAttachment { name, content }))
    }

    fn read_attachment_inner(
        &self,
        path: &Path,
        lossy: bool,
    ) -> Result<(String, Vec<pi_rs::ImageContent>)> {
        let tool = self.attachment_reader();
        let name = path
            .to_str()
            .ok_or_else(|| Error::Config("attachment path must be UTF-8".into()))?;
        let path = tool.path(name)?;
        match tool.read_attachment_at(&path, lossy)? {
            AttachmentContent::Text(text) => Ok((text, Vec::new())),
            AttachmentContent::Image { note, images } => Ok((note, images)),
        }
    }

    fn attachment_reader(&self) -> CodingTool {
        CodingTool {
            root: self.root.clone(),
            unrestricted: self.unrestricted,
            shell: self.shell.clone(),
            kind: Kind::Read {
                auto_resize: self.auto_resize_images,
                profile: self.image_profile,
                unsupported_image_model: None,
            },
        }
    }
}

impl CodingTool {
    fn read_attachment_at(&self, path: &Path, lossy: bool) -> Result<AttachmentContent> {
        let image = if lossy && !crate::cli_attachment_sniff::is_image_file(path)? {
            Ok(None)
        } else if lossy {
            self.read_image_inner(path, false)
        } else {
            self.read_image(path)
        };
        finish_attachment(image, || {
            if !lossy {
                return self.text(path);
            }
            use std::io::Read as _;
            let metadata = path.metadata()?;
            if !metadata.is_file() || (!self.unrestricted && metadata.len() > MAX_FILE_BYTES) {
                return Err(Error::Config(
                    "expected a regular text file up to 4 MiB".into(),
                ));
            }
            let mut bytes = Vec::new();
            std::fs::File::open(path)?
                .take(8 * 1024 * 1024 + 1)
                .read_to_end(&mut bytes)?;
            if bytes.len() > 8 * 1024 * 1024 {
                return Err(Error::Config(
                    "attachments exceed the 8 MiB input limit".into(),
                ));
            }
            Ok(String::from_utf8_lossy(&bytes).into_owned())
        })
    }
}

fn finish_attachment(
    image: Result<Option<Value>>,
    read_text: impl FnOnce() -> Result<String>,
) -> Result<AttachmentContent> {
    if let Some(image) = image? {
        let blocks = image["content"].as_array().expect("image content");
        let images = blocks
            .iter()
            .filter(|block| block["type"] == "image")
            .cloned()
            .map(serde_json::from_value)
            .collect::<std::result::Result<_, _>>()?;
        let note = blocks
            .iter()
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        Ok(AttachmentContent::Image { note, images })
    } else {
        Ok(AttachmentContent::Text(read_text()?))
    }
}

fn append_user_shell_chunk(
    output: &mut crate::shell_output::Accumulator,
    decoder: &mut ShellStream,
    filter: &mut UserShellFilter,
    chunk: &[u8],
    progress: &mut (dyn FnMut(&str) + Send),
) {
    output.record_raw_bytes(chunk.len());
    let mut clean = String::new();
    decoder.push(chunk, &mut |text| clean.push_str(&filter.filter(text)));
    if !clean.is_empty() {
        progress(&clean);
        output.append(clean.as_bytes());
    }
}

pub const LOCAL_CODING_TOOLS_ID: &str = "local-coding-tools";

impl Extension for CodingTools {
    fn id(&self) -> &str {
        LOCAL_CODING_TOOLS_ID
    }

    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        let mut kinds = vec![
            Kind::Read {
                auto_resize: self.auto_resize_images,
                profile: self.image_profile,
                unsupported_image_model: self.unsupported_image_model.clone(),
            },
            Kind::Write,
            Kind::Edit(self.edit_diff_observer),
            Kind::Grep,
            Kind::Find,
            Kind::List,
        ];
        if cfg!(windows) {
            kinds.push(Kind::PowerShell);
        }
        if !cfg!(windows) || self.unrestricted {
            kinds.push(Kind::Bash);
        }
        kinds
            .into_iter()
            .map(|kind| {
                let tool = CodingTool {
                    root: self.root.clone(),
                    unrestricted: self.unrestricted,
                    shell: self.shell.clone(),
                    kind,
                };
                if matches!(tool.kind, Kind::Read { .. })
                    && let Some(operations) = &self.read_operations
                {
                    Arc::new(RemoteReadTool {
                        tool,
                        operations: operations.clone(),
                        shell_outputs: self.shell_outputs.clone(),
                        remote_home: self.remote_home.clone(),
                    }) as Arc<dyn Tool>
                } else if matches!(tool.kind, Kind::Write)
                    && let Some(operations) = &self.write_operations
                {
                    Arc::new(RemoteWriteTool {
                        tool,
                        operations: operations.clone(),
                        remote_home: self.remote_home.clone(),
                    }) as Arc<dyn Tool>
                } else if matches!(tool.kind, Kind::Edit(_))
                    && let Some(operations) = &self.edit_operations
                {
                    Arc::new(RemoteEditTool {
                        tool,
                        operations: operations.clone(),
                        options: self.edit_options,
                        remote_home: self.remote_home.clone(),
                    }) as Arc<dyn Tool>
                } else if matches!(tool.kind, Kind::Bash)
                    && let Some(operations) = &self.bash_operations
                {
                    Arc::new(RemoteShellTool {
                        tool,
                        operations: operations.clone(),
                        shell_outputs: self.shell_outputs.clone(),
                    }) as Arc<dyn Tool>
                } else if matches!(tool.kind, Kind::Read { .. })
                    && let Some(UnsupportedImageModel::Current(model)) =
                        &self.unsupported_image_model
                {
                    Arc::new(LiveReadTool {
                        tool,
                        model: model.clone(),
                    }) as Arc<dyn Tool>
                } else {
                    Arc::new(tool) as Arc<dyn Tool>
                }
            })
            .collect()
    }
}

struct LiveReadTool {
    tool: CodingTool,
    model: ReadImageModel,
}

impl LiveReadTool {
    fn snapshot(&self) -> CodingTool {
        let settings = self.model.snapshot();
        let auto_resize = matches!(
            self.tool.kind,
            Kind::Read {
                auto_resize: true,
                ..
            }
        );
        CodingTool {
            kind: Kind::Read {
                auto_resize,
                profile: settings.profile,
                unsupported_image_model: settings
                    .unsupported_model
                    .map(UnsupportedImageModel::Selected),
            },
            ..self.tool.clone()
        }
    }
}

#[async_trait::async_trait]
impl Tool for LiveReadTool {
    fn spec(&self) -> ToolSpec {
        self.tool.spec()
    }

    fn constrained_sampling(&self) -> Option<ToolConstraint> {
        self.tool.constrained_sampling()
    }

    fn event_structured_content(&self, outcome: &Outcome) -> Option<Value> {
        self.tool.event_structured_content(outcome)
    }

    fn execution(&self) -> ToolExecution {
        self.tool.execution()
    }

    fn output_limit(&self) -> usize {
        self.tool.output_limit()
    }

    fn pi_argument_diagnostics(&self) -> bool {
        self.tool.pi_argument_diagnostics()
    }

    async fn prepare_arguments(&self, arguments: Value) -> pi_rs::ExtensionResult<Value> {
        self.tool.prepare_arguments(arguments).await
    }

    async fn invoke(&self, arguments: Value, context: ToolContext) -> Outcome {
        self.snapshot().invoke(arguments, context).await
    }

    async fn invoke_with_host(
        &self,
        arguments: Value,
        context: ToolContext,
        state: Option<&pi_rs::ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        self.snapshot()
            .invoke_with_host(arguments, context, state, host)
            .await
    }

    async fn invoke_programmatic(
        &self,
        arguments: Value,
        context: ToolContext,
        state: Option<&pi_rs::ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ToolReply {
        self.snapshot()
            .invoke_programmatic(arguments, context, state, host)
            .await
    }
}

/// File operations for an unrestricted model-facing read tool. Paths are absolute
/// and normalized relative to the configured working directory. Implementations
/// are responsible for enforcing any remote access policy and for cancelling work
/// when their futures are dropped.
/// A seekable blocking reader consumed on the blocking worker pool.
pub trait ReadSeek: Read + Seek + Send {}
impl<T: Read + Seek + Send> ReadSeek for T {}

#[async_trait::async_trait]
pub trait ReadOperations: Send + Sync {
    /// Return `Error::Io` with `NotFound` to allow filename fallback probing.
    /// Other errors stop resolution immediately.
    async fn access(&self, path: &Path) -> Result<()>;
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>>;
    /// Optionally provide a seekable reader so large files need not be buffered
    /// in memory. Reader methods run on a blocking worker and must return in
    /// bounded time; cancellation is observed between reads. When absent,
    /// `read_file` is used.
    async fn open_file(&self, _path: &Path) -> Result<Option<Box<dyn ReadSeek>>> {
        Ok(None)
    }
    async fn detect_image_mime_type(&self, _path: &Path) -> Result<Option<String>> {
        Ok(None)
    }
}

/// Local implementation of the read operations interface.
pub struct LocalReadOperations;

// Inspect before and after opening, and use nonblocking open on Unix so a
// replacement with a FIFO cannot strand a worker between those checks.
fn open_regular_file(path: &Path) -> Result<std::fs::File> {
    if !std::fs::metadata(path)?.is_file() {
        return Err(Error::Config("expected a regular file".into()));
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(Error::Config("expected a regular file".into()));
    }
    Ok(file)
}
async fn open_local_read_file(path: &Path) -> Result<std::fs::File> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || open_regular_file(&path))
        .await
        .map_err(|error| Error::Config(error.to_string()))?
}
#[async_trait::async_trait]
impl ReadOperations for LocalReadOperations {
    async fn access(&self, path: &Path) -> Result<()> {
        open_local_read_file(path).await?;
        Ok(())
    }
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        let file = open_local_read_file(path).await?;
        let mut file = tokio::fs::File::from_std(file);
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).await?;
        Ok(bytes)
    }
    async fn open_file(&self, path: &Path) -> Result<Option<Box<dyn ReadSeek>>> {
        Ok(Some(Box::new(open_local_read_file(path).await?)))
    }
    async fn detect_image_mime_type(&self, path: &Path) -> Result<Option<String>> {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || -> Result<Option<String>> {
            let file = open_regular_file(&path)?;
            let reader =
                image::ImageReader::new(std::io::BufReader::new(file)).with_guessed_format()?;
            Ok(reader
                .format()
                .map(|format| format.to_mime_type().to_owned()))
        })
        .await
        .map_err(|error| Error::Config(error.to_string()))?
    }
}

/// Path configuration shared by injected read, write and edit tools.
/// `None` rejects home-relative paths; the host home is never inferred.
#[derive(Clone, Debug, Default)]
pub struct RemotePathOptions {
    pub remote_home: Option<PathBuf>,
}

fn remote_file_path(root: &Path, home: Option<&Path>, spelling: &str) -> Result<PathBuf> {
    let input = crate::coding_paths::remote_input(spelling, home)?;
    crate::coding_paths::resolve_remote(root, &input)
}

struct RemoteFileCandidate {
    spelling: String,
    path: PathBuf,
}

fn remote_file_candidates(
    root: &Path,
    home: Option<&Path>,
    name: &str,
) -> Result<Vec<RemoteFileCandidate>> {
    let mut candidates: Vec<RemoteFileCandidate> = Vec::new();
    for spelling in pi_rs_file_url::tool_spellings(name) {
        let path = remote_file_path(root, home, &spelling)?;
        if !candidates.iter().any(|candidate| candidate.path == path) {
            candidates.push(RemoteFileCandidate { spelling, path });
        }
    }
    Ok(candidates)
}

fn remote_path_missing(error: &Error) -> bool {
    matches!(error, Error::Io(cause) if cause.kind() == std::io::ErrorKind::NotFound)
}

fn validate_remote_home(home: Option<&Path>) -> Result<()> {
    if home.is_some_and(|home| !home.is_absolute()) {
        return Err(Error::Config(
            "remote home directory must be absolute".into(),
        ));
    }
    Ok(())
}

/// Construct a model-facing read tool backed by custom operations. This factory
/// uses Pi's unrestricted path semantics; the backend owns access enforcement.
pub fn create_read_tool(root: &Path, operations: Arc<dyn ReadOperations>) -> Result<Arc<dyn Tool>> {
    create_read_tool_with_options(root, operations, RemotePathOptions::default())
}

/// Construct a read tool with access to transcripts from shell tools sharing `outputs`.
pub fn create_read_tool_with_shell_outputs(
    root: &Path,
    operations: Arc<dyn ReadOperations>,
    outputs: ShellOutputStore,
) -> Result<Arc<dyn Tool>> {
    create_read_tool_with_options_and_shell_outputs(
        root,
        operations,
        RemotePathOptions::default(),
        outputs,
    )
}

/// Construct an injected read tool with an explicit backend home.
pub fn create_read_tool_with_options(
    root: &Path,
    operations: Arc<dyn ReadOperations>,
    options: RemotePathOptions,
) -> Result<Arc<dyn Tool>> {
    create_read_tool_with_options_and_shell_outputs(
        root,
        operations,
        options,
        ShellOutputStore::default(),
    )
}

/// Configure backend paths and a shared shell transcript store together.
pub fn create_read_tool_with_options_and_shell_outputs(
    root: &Path,
    operations: Arc<dyn ReadOperations>,
    options: RemotePathOptions,
    outputs: ShellOutputStore,
) -> Result<Arc<dyn Tool>> {
    validate_remote_home(options.remote_home.as_deref())?;
    if !root.is_absolute() {
        return Err(Error::Config(
            "remote working directory must be absolute".into(),
        ));
    }
    Ok(Arc::new(RemoteReadTool {
        tool: CodingTool {
            root: crate::coding_paths::resolve(root, Path::new(".")),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        },
        operations,
        shell_outputs: outputs,
        remote_home: options.remote_home,
    }))
}

struct RemoteReadTool {
    tool: CodingTool,
    operations: Arc<dyn ReadOperations>,
    shell_outputs: ShellOutputStore,
    remote_home: Option<PathBuf>,
}

impl RemoteReadTool {
    async fn resolve_read_path(
        &self,
        name: &str,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<(RemoteFileCandidate, bool)> {
        let candidates =
            remote_file_candidates(&self.tool.root, self.remote_home.as_deref(), name)?;
        let mut missing = None;
        for mut candidate in candidates {
            if cancellation.is_cancelled() {
                return Err(Error::Cancelled);
            }
            // Compare the selected spelling before backend path resolution can
            // collapse a parent segment onto a published host path.
            let input = crate::coding_paths::remote_input(
                &candidate.spelling,
                self.remote_home.as_deref(),
            )?;
            if !input.components().any(|part| part == Component::ParentDir) {
                let named_path = self.tool.root.join(input);
                let transcript = self
                    .shell_outputs
                    .0
                    .lock()
                    .map_err(|_| Error::Config("shell output store poisoned".into()))?
                    .get(&named_path)
                    .cloned();
                if let Some(published) = transcript {
                    candidate.path = published;
                    return Ok((candidate, true));
                }
            }
            let access = self.operations.access(&candidate.path).await;
            if cancellation.is_cancelled() {
                return Err(Error::Cancelled);
            }
            match access {
                Ok(()) => return Ok((candidate, false)),
                Err(error) if remote_path_missing(&error) => {
                    missing.get_or_insert(error);
                }
                Err(error) => return Err(error),
            }
        }
        Err(missing.expect("at least the path as written was checked"))
    }
}

// A blocking read cannot be interrupted in progress, but no further backend
// reads or seeks should begin after cancellation.
struct CancellableReader<R> {
    inner: R,
    cancellation: pi_rs::CancellationToken,
}
fn read_event_content(outcome: &Outcome) -> Option<Value> {
    match outcome {
        Outcome::Succeeded(output)
        | Outcome::SucceededWithDetails { output, .. }
        | Outcome::TextResult { output, .. } => Some(json!(output)),
        Outcome::Structured { data, attachments }
        | Outcome::StructuredWithDetails {
            data, attachments, ..
        } if attachments.is_empty() => {
            let blocks = data.get("content")?.as_array()?;
            let note = blocks
                .iter()
                .find_map(|block| {
                    (block.get("type")?.as_str()? == "text")
                        .then(|| block.get("text")?.as_str())
                        .flatten()
                })
                .unwrap_or("");
            if let Some(image) = blocks
                .iter()
                .find(|block| block.get("type").and_then(Value::as_str) == Some("image"))
            {
                let data = image.get("data")?.as_str()?;
                let mime_type = image.get("mimeType")?.as_str()?;
                if data.len() > 8 * 1024 * 1024 {
                    return None;
                }
                Some(json!({"type":"image", "data":data, "mimeType":mime_type, "note":note}))
            } else {
                Some(json!(note))
            }
        }
        _ => None,
    }
}

impl<R> CancellableReader<R> {
    fn check(&self) -> std::io::Result<()> {
        if self.cancellation.is_cancelled() {
            // Interrupted would cause read_to_end to retry indefinitely.
            Err(std::io::Error::other("operation cancelled"))
        } else {
            Ok(())
        }
    }
}
impl<R: Read> Read for CancellableReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.check()?;
        self.inner.read(buffer)
    }
}
impl<R: Seek> Seek for CancellableReader<R> {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.check()?;
        self.inner.seek(position)
    }
}

#[async_trait::async_trait]
impl Tool for RemoteReadTool {
    fn spec(&self) -> ToolSpec {
        let mut spec = self.tool.spec();
        for parameter in ["offset", "limit"] {
            spec.parameters["properties"][parameter] = read_page_parameter(false);
        }
        spec
    }
    fn constrained_sampling(&self) -> Option<ToolConstraint> {
        self.tool.constrained_sampling()
    }
    fn event_structured_content(&self, outcome: &Outcome) -> Option<Value> {
        read_event_content(outcome)
    }
    fn execution(&self) -> ToolExecution {
        self.tool.execution()
    }
    fn output_limit(&self) -> usize {
        self.tool.output_limit()
    }
    async fn invoke(&self, args: Value, context: ToolContext) -> Outcome {
        let cancellation = context.cancellation.child_token();
        let _guard = cancellation.clone().drop_guard();
        let operation = async {
            let name = string(&args, "path")?;
            let (RemoteFileCandidate { spelling, path }, transcript) =
                self.resolve_read_path(name, &cancellation).await?;
            if transcript {
                let token = cancellation.clone();
                let offset =
                    usize::try_from(args["offset"].as_u64().unwrap_or(1).saturating_sub(1))
                        .unwrap_or(usize::MAX);
                let limit = args["limit"]
                    .as_u64()
                    .map(|n| usize::try_from(n).unwrap_or(usize::MAX));
                return tokio::task::spawn_blocking(move || {
                    crate::text_page::read(&path, &spelling, offset, limit, &token)
                })
                .await
                .map_err(|error| Error::Config(error.to_string()))?;
            }
            let mime = self.operations.detect_image_mime_type(&path).await?;
            let source: Box<dyn ReadSeek> = match self.operations.open_file(&path).await? {
                Some(reader) => reader,
                None => Box::new(Cursor::new(self.operations.read_file(&path).await?)),
            };
            let tool = self.tool.clone();
            let token = cancellation.clone();
            tokio::task::spawn_blocking(move || -> Result<Outcome> {
                if token.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if let Some(mime) = mime {
                    let mut source = CancellableReader {
                        inner: source,
                        cancellation: token.clone(),
                    };
                    if source.seek(SeekFrom::End(0))? > 20 * 1024 * 1024 {
                        return Err(Error::Config("image exceeds 20 MiB".into()));
                    }
                    source.seek(SeekFrom::Start(0))?;
                    let format = image::ImageFormat::from_mime_type(&mime).ok_or_else(|| {
                        Error::Config(format!("unsupported image MIME type: {mime}"))
                    })?;
                    let reader =
                        image::ImageReader::with_format(std::io::BufReader::new(source), format);
                    let data = tool.process_image(&path, reader, format, Some(&token))?;
                    Ok(tool.image_outcome(data, true))
                } else {
                    let offset =
                        usize::try_from(args["offset"].as_u64().unwrap_or(1).saturating_sub(1))
                            .unwrap_or(usize::MAX);
                    let limit = args["limit"]
                        .as_u64()
                        .map(|n| usize::try_from(n).unwrap_or(usize::MAX));
                    crate::text_page::read_from(
                        std::io::BufReader::new(source),
                        &spelling,
                        offset,
                        limit,
                        &token,
                    )
                }
            })
            .await
            .map_err(|error| Error::Config(error.to_string()))?
        };
        let result = tokio::select! { biased; _ = cancellation.cancelled() => Err(Error::Cancelled), result = operation => result };
        match result {
            Ok(outcome) => outcome,
            Err(Error::Cancelled) => Outcome::Failed("Operation aborted".into()),
            Err(error) => Outcome::Failed(error.to_string()),
        }
    }
    async fn invoke_programmatic(
        &self,
        args: Value,
        context: ToolContext,
        _: Option<&pi_rs::ExtensionState>,
        _: Arc<dyn ToolHost>,
    ) -> ToolReply {
        match self.invoke(args, context).await {
            Outcome::Structured { data, attachments }
            | Outcome::StructuredWithDetails {
                data, attachments, ..
            } => {
                if let Some(blocks) = data["content"].as_array()
                    && !blocks.iter().any(|block| block["type"] == "image")
                    && let Some(text) = blocks.iter().find_map(|block| block["text"].as_str())
                {
                    return Outcome::Succeeded(text.to_owned()).into();
                }
                let mut image = data["content"]
                    .as_array()
                    .and_then(|blocks| blocks.iter().find(|b| b["type"] == "image"))
                    .cloned()
                    .unwrap_or_else(|| data.clone());
                if image["type"] == "image" {
                    image["note"] = json!(
                        data["content"]
                            .as_array()
                            .and_then(|blocks| blocks.iter().find_map(|b| b["text"].as_str()))
                            .unwrap_or_default()
                    );
                }
                Outcome::Structured {
                    data: image,
                    attachments,
                }
                .into()
            }
            outcome => outcome.into(),
        }
    }
}

/// Asynchronous operations for a model-facing write tool. Paths are absolute
/// and the backend must enforce its own access policy. Operations must not
/// return until their externally visible effects have settled; a cancellation
/// can be observed after an in-flight operation completes.
#[async_trait::async_trait]
pub trait WriteOperations: Send + Sync {
    /// Return true only when paths address this host's local filesystem. This
    /// makes writes share the canonicalized cross-process lock used by local edits.
    /// This is cooperative locking, not a security boundary: path components can
    /// be replaced by outside processes after resolution and before an operation.
    fn uses_local_filesystem(&self) -> bool {
        false
    }
    /// Stable identity for aliases of the same remote resource. Implementations
    /// must use the same identity across their read/write/edit interfaces.
    /// This read-only lookup may be dropped on cancellation. On NotFound,
    /// the write can create the file and reserves its path while it runs.
    async fn resource_identity(&self, path: &Path) -> Result<PathBuf> {
        Ok(path.to_owned())
    }
    async fn mkdir(&self, directory: &Path) -> Result<()>;
    async fn write_file(&self, path: &Path, content: &str) -> Result<()>;
}

/// Local filesystem implementation of Pi's write operations interface.
pub struct LocalWriteOperations;

#[async_trait::async_trait]
impl WriteOperations for LocalWriteOperations {
    fn uses_local_filesystem(&self) -> bool {
        true
    }
    async fn mkdir(&self, directory: &Path) -> Result<()> {
        tokio::fs::create_dir_all(directory).await?;
        Ok(())
    }
    async fn write_file(&self, path: &Path, content: &str) -> Result<()> {
        let path = path.to_owned();
        let file = tokio::task::spawn_blocking(move || open_local_write_file(&path))
            .await
            .map_err(|error| Error::Config(error.to_string()))??;
        let mut file = tokio::fs::File::from_std(file);
        file.set_len(0).await?;
        file.write_all(content.as_bytes()).await?;
        file.flush().await?;
        Ok(())
    }
}

// Open without truncation, then verify the opened object before changing it.
// O_NONBLOCK prevents a FIFO substituted after the metadata check from hanging.
fn open_local_write_file(path: &Path) -> Result<std::fs::File> {
    match std::fs::metadata(path) {
        Ok(metadata) if !metadata.is_file() => {
            return Err(Error::Config("expected a regular file".into()));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if let Ok(metadata) = std::fs::symlink_metadata(path)
                && metadata.file_type().is_symlink()
            {
                return Err(Error::Config(
                    "dangling symlink cannot be used as a mutation target".into(),
                ));
            }
        }
        Err(error) => return Err(error.into()),
    }
    #[cfg(all(test, unix))]
    pause_local_write_open(path);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(Error::Config("expected a regular file".into()));
    }
    Ok(file)
}

#[cfg(all(test, unix))]
struct LocalWriteOpenHook {
    expected: PathBuf,
    ready: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}
#[cfg(all(test, unix))]
static LOCAL_WRITE_OPEN_HOOK: std::sync::Mutex<Option<LocalWriteOpenHook>> =
    std::sync::Mutex::new(None);
#[cfg(all(test, unix))]
fn pause_local_write_open(path: &Path) {
    if let Some(hook) = LOCAL_WRITE_OPEN_HOOK.lock().unwrap().as_ref()
        && hook.expected == path
    {
        let _ = hook.ready.send(());
        let _ = hook.resume.recv_timeout(Duration::from_secs(5));
    }
}

/// Create an unrestricted model-facing write tool for a remote directory.
/// The backend is responsible for access control and filesystem semantics.
pub fn create_write_tool(
    root: &Path,
    operations: Arc<dyn WriteOperations>,
) -> Result<Arc<dyn Tool>> {
    create_write_tool_with_options(root, operations, RemotePathOptions::default())
}

/// Construct an injected write tool with an explicit backend home.
pub fn create_write_tool_with_options(
    root: &Path,
    operations: Arc<dyn WriteOperations>,
    options: RemotePathOptions,
) -> Result<Arc<dyn Tool>> {
    validate_remote_home(options.remote_home.as_deref())?;
    if !root.is_absolute() {
        return Err(Error::Config(
            "remote working directory must be absolute".into(),
        ));
    }
    Ok(Arc::new(RemoteWriteTool {
        tool: CodingTool {
            root: crate::coding_paths::resolve(root, Path::new(".")),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Write,
        },
        operations,
        remote_home: options.remote_home,
    }))
}

struct RemoteWriteTool {
    tool: CodingTool,
    operations: Arc<dyn WriteOperations>,
    remote_home: Option<PathBuf>,
}

struct MutationGuard {
    turn: MutationTurn,
    deferred_spellings: bool,
    local: Option<(std::fs::File, PathBuf)>,
    targets: std::vec::IntoIter<Result<PathBuf>>,
}

impl MutationGuard {
    fn target<'a>(&'a self, path: &'a Path) -> &'a Path {
        self.local
            .as_ref()
            .map_or(path, |(_, target)| target.as_path())
    }

    // Built-in tools and injected local operations register in the same
    // queue before the first access check. Release the short registration
    // lock before waiting for the preceding mutation to finish.
    async fn reserve_local(
        paths: Vec<PathBuf>,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<Self> {
        static REGISTRATION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let registration = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Error::Cancelled),
            registration = REGISTRATION.lock() => registration,
        };
        let token = cancellation.clone();
        // The worker owns registration until the in-flight probe settles,
        // including when the caller drops its future.
        let (turn, targets) = tokio::task::spawn_blocking(move || {
            let mut keys = Vec::with_capacity(paths.len());
            let mut targets = Vec::with_capacity(paths.len());
            let mut primary = None;
            let primary_identity = std::cell::OnceCell::new();
            let has_alternates = paths.len() > 1;
            for (index, path) in paths.into_iter().enumerate() {
                // A failed alternate is relevant only if lookup gets to it.
                let target = canonical_local_target(&path, &token);
                check_mutation_cancelled(&token)?;
                let (place, known) = match &target {
                    Ok((resolved, exists)) => (resolved, *exists),
                    Err(_) => (&path, false),
                };
                if index == 0 && has_alternates && known {
                    primary = Some(place.to_path_buf());
                }
                // Only an unresolved alternate needs the primary's inode.
                let unused_alternate = if index > 0 && !known {
                    check_mutation_cancelled(&token)?;
                    *primary_identity
                        .get_or_init(|| primary.as_deref().and_then(local_file_identity))
                } else {
                    None
                };
                keys.push((MutationKey::local(place), MutationMode::Exclusive));
                keys.extend(
                    MutationKey::spellings(None, place, known).map(|(key, mode)| {
                        (
                            key,
                            unused_alternate.map_or(mode, MutationMode::UnusedAlternate),
                        )
                    }),
                );
                targets.push(target.map(|(target, _)| target));
            }
            check_mutation_cancelled(&token)?;
            let turn = MutationTurn::register_with_modes(keys);
            drop(registration);
            Ok::<_, Error>((turn, targets))
        })
        .await
        .map_err(|error| Error::Config(error.to_string()))??;
        // Two existing, distinct first candidates can be checked in parallel
        // when the only overlap is a folded key for their unresolved alternates.
        turn.wait_for(cancellation, true).await?;
        let deferred_spellings = !turn.is_ready(false);
        Ok(Self {
            turn,
            deferred_spellings,
            local: None,
            targets: targets.into_iter(),
        })
    }

    // Injected local operations must use the same target that was reserved,
    // even if a symlink is redirected while waiting. Remote operations
    // already hold their backend's reservation and need no filesystem lock.
    async fn lock_candidate(
        &mut self,
        _path: &Path,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<()> {
        let Some(target) = self.targets.next() else {
            return Ok(());
        };
        let target = target?;
        #[cfg(test)]
        notify_local_lock_resolved(_path);
        let token = cancellation.clone();
        self.local = Some(
            tokio::task::spawn_blocking(move || {
                let file = mutation_lock(&target, &token)?;
                Ok::<_, Error>((file, target))
            })
            .await
            .map_err(|error| Error::Config(error.to_string()))??,
        );
        Ok(())
    }
}

#[cfg(test)]
type LocalRegistrationProbe = Arc<dyn Fn(&Path) + Send + Sync>;

#[cfg(test)]
static LOCAL_REGISTRATION_PROBE: std::sync::Mutex<Option<(PathBuf, LocalRegistrationProbe)>> =
    std::sync::Mutex::new(None);

// The flag distinguishes an existing canonical name from a missing suffix.
fn canonical_local_target(
    path: &Path,
    cancellation: &pi_rs::CancellationToken,
) -> Result<(PathBuf, bool)> {
    let mut ancestor = path;
    let mut missing = Vec::new();
    loop {
        check_mutation_cancelled(cancellation)?;
        let canonical = ancestor.canonicalize();
        #[cfg(test)]
        {
            let hook = LOCAL_REGISTRATION_PROBE
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(root, _)| ancestor.starts_with(root))
                .map(|(_, hook)| hook.clone());
            if let Some(hook) = hook {
                hook(ancestor);
            }
        }
        check_mutation_cancelled(cancellation)?;
        match canonical {
            Ok(mut resolved) => {
                for part in missing.iter().rev() {
                    resolved.push(part);
                }
                return Ok((resolved, missing.is_empty()));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let metadata = std::fs::symlink_metadata(ancestor);
                check_mutation_cancelled(cancellation)?;
                if let Ok(metadata) = metadata
                    && metadata.file_type().is_symlink()
                {
                    return Err(Error::Config(
                        "dangling symlink cannot be used as a mutation target".into(),
                    ));
                }
                missing.push(
                    ancestor
                        .file_name()
                        .ok_or_else(|| Error::Config("invalid target path".into()))?
                        .to_os_string(),
                );
                ancestor = ancestor
                    .parent()
                    .ok_or_else(|| Error::Config("invalid target path".into()))?;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn local_file_identity(_path: &Path) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = _path.metadata().ok()?;
        let inode = metadata.ino();
        (inode != 0).then_some((metadata.dev(), inode))
    }
    #[cfg(not(unix))]
    {
        None
    }
}

#[cfg(test)]
static LOCAL_LOCK_RESOLVED: std::sync::Mutex<Option<(PathBuf, std::sync::mpsc::Sender<()>)>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
fn notify_local_lock_resolved(path: &Path) {
    if let Some((expected, sender)) = LOCAL_LOCK_RESOLVED.lock().unwrap().as_ref()
        && expected == path
    {
        let _ = sender.send(());
    }
}

enum MutationRegistration {
    Local(MutationGuard),
    Remote(RemoteMutationRegistration),
}

struct RemoteMutationRegistration {
    backend: usize,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

impl RemoteMutationRegistration {
    async fn acquire<T: ?Sized>(
        operations: &Arc<T>,
        local: bool,
        paths: impl FnOnce() -> Vec<PathBuf>,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<MutationRegistration> {
        if local {
            return Ok(MutationRegistration::Local(
                MutationGuard::reserve_local(paths(), cancellation).await?,
            ));
        }

        // Acquire before spawning the worker to preserve invocation order on this backend.
        type Registrations =
            std::collections::HashMap<usize, std::sync::Weak<tokio::sync::Mutex<()>>>;
        static REGISTRATIONS: std::sync::LazyLock<std::sync::Mutex<Registrations>> =
            std::sync::LazyLock::new(Default::default);
        let backend = Arc::as_ptr(operations) as *const () as usize;
        let lock = {
            let mut locks = REGISTRATIONS.lock().expect("remote mutation registrations");
            locks.retain(|_, lock| lock.strong_count() != 0);
            if let Some(lock) = locks.get(&backend).and_then(std::sync::Weak::upgrade) {
                lock
            } else {
                let lock = Arc::new(tokio::sync::Mutex::new(()));
                locks.insert(backend, Arc::downgrade(&lock));
                lock
            }
        };
        let guard = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Error::Cancelled),
            guard = lock.lock_owned() => guard,
        };
        Ok(MutationRegistration::Remote(Self {
            backend,
            _guard: guard,
        }))
    }

    async fn wait(
        self,
        resources: impl IntoIterator<Item = (PathBuf, Option<PathBuf>)>,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<MutationGuard> {
        let mut keys = Vec::new();
        for (path, identity) in resources {
            // Keep spelling keys even when identity resolves, since either
            // side may have looked up the file before its creation. Known
            // identities share these keys while their exact keys stay exclusive.
            keys.extend(MutationKey::spellings(
                Some(self.backend),
                &path,
                identity.is_some(),
            ));
            keys.push((
                MutationKey::Remote(self.backend, path),
                MutationMode::Exclusive,
            ));
            if let Some(identity) = identity {
                keys.push((
                    MutationKey::Remote(self.backend, identity),
                    MutationMode::Exclusive,
                ));
            }
        }
        let turn = MutationTurn::register_with_modes(keys);
        drop(self);
        turn.wait(cancellation).await?;
        Ok(MutationGuard {
            turn,
            deferred_spellings: false,
            local: None,
            targets: Vec::new().into_iter(),
        })
    }
}

#[async_trait::async_trait]
impl Tool for RemoteWriteTool {
    fn spec(&self) -> ToolSpec {
        self.tool.spec()
    }
    fn nested_call_subject(
        &self,
        arguments: &Value,
    ) -> pi_rs::ExtensionResult<Option<serde_json::Map<String, Value>>> {
        self.tool.nested_call_subject(arguments)
    }
    fn constrained_sampling(&self) -> Option<ToolConstraint> {
        self.tool.constrained_sampling()
    }
    fn execution(&self) -> ToolExecution {
        self.tool.execution()
    }
    fn output_limit(&self) -> usize {
        self.tool.output_limit()
    }
    async fn invoke(&self, args: Value, context: ToolContext) -> Outcome {
        let result = async {
            let display = string(&args, "path")?.to_owned();
            let content = string(&args, "content")?.to_owned();
            let path = remote_file_path(&self.tool.root, self.remote_home.as_deref(), &display)?;
            let cancellation = context.cancellation.child_token();
            let _guard = cancellation.clone().drop_guard();
            let operations = self.operations.clone();
            let registration = RemoteMutationRegistration::acquire(
                &operations,
                operations.uses_local_filesystem(),
                || vec![path.clone()],
                &cancellation,
            )
            .await?;
            // The detached worker holds the mutation guard until in-flight operations settle.
            let worker = tokio::spawn(async move {
                check_mutation_cancelled(&cancellation)?;
                let mut guard = match registration {
                    MutationRegistration::Local(guard) => guard,
                    MutationRegistration::Remote(registration) => {
                        let identity = tokio::select! {
                            biased;
                            _ = cancellation.cancelled() => return Err(Error::Cancelled),
                            result = operations.resource_identity(&path) => result,
                        };
                        let identity = match identity {
                            Ok(identity) => Some(identity),
                            Err(error) if remote_path_missing(&error) => None,
                            Err(error) => return Err(error),
                        };
                        registration
                            .wait([(path.clone(), identity)], &cancellation)
                            .await?
                    }
                };
                guard.lock_candidate(&path, &cancellation).await?;
                check_mutation_cancelled(&cancellation)?;
                let path = guard.target(&path);
                let parent = path
                    .parent()
                    .ok_or_else(|| Error::Config("file needs a parent".into()))?;
                operations.mkdir(parent).await?;
                check_mutation_cancelled(&cancellation)?;
                operations.write_file(path, &content).await?;
                check_mutation_cancelled(&cancellation)?;
                Ok::<_, Error>(format!("Successfully wrote to {display}"))
            });
            worker
                .await
                .map_err(|error| Error::Config(error.to_string()))?
        }
        .await;
        match result {
            Ok(output) => Outcome::Succeeded(output),
            Err(Error::Cancelled) => Outcome::Failed("Operation aborted".into()),
            Err(error) => Outcome::Failed(error.to_string()),
        }
    }
}

/// Operations for a model-facing edit. A backend shared with WriteOperations
/// must use the same Arc allocation for both interfaces to share remote locks.
/// Operations must not return until any effects have settled.
/// Result of an atomic backend compare-and-replace attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConditionalEdit {
    Applied,
    Conflict,
    Unsupported,
}

#[async_trait::async_trait]
pub trait EditOperations: Send + Sync {
    /// Return the same stable identity for all aliases of one backend resource.
    /// This read-only lookup may be dropped on cancellation. A missing path
    /// or an alternative spelling whose identity lookup fails is reserved by
    /// path. The backend's access check runs once it is our turn.
    /// Case variants of the same path are reserved together if either lookup
    /// has no identity. Other aliases require a shared identity.
    async fn resource_identity(&self, path: &Path) -> Result<PathBuf> {
        Ok(path.to_owned())
    }
    /// Return true only for paths in this host's local filesystem.
    fn uses_local_filesystem(&self) -> bool {
        false
    }
    /// Return `Error::Io` with `NotFound` to allow filename fallback probing.
    /// Other errors stop resolution immediately.
    async fn access(&self, path: &Path) -> Result<()>;
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>>;
    async fn write_file(&self, path: &Path, content: &str) -> Result<()>;
    /// Atomically compare current bytes and write when equal. Return Unsupported
    /// without mutating if the backend cannot provide this operation.
    async fn write_if_unchanged(
        &self,
        _path: &Path,
        _expected: &[u8],
        _content: &str,
    ) -> Result<ConditionalEdit> {
        Ok(ConditionalEdit::Unsupported)
    }
}

/// Local Pi-style edit operations; the default local tool retains atomic writes.
pub struct LocalEditOperations;

#[cfg(unix)]
fn local_edit_access(path: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    if unsafe { libc::access(path.as_ptr(), libc::R_OK | libc::W_OK) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn unix_edit_access_code(error: &std::io::Error) -> Option<&'static str> {
    Some(match error.raw_os_error() {
        Some(libc::EACCES) => "EACCES",
        Some(libc::ENOENT) => "ENOENT",
        Some(libc::ENOTDIR) => "ENOTDIR",
        Some(libc::ELOOP) => "ELOOP",
        Some(libc::EROFS) => "EROFS",
        Some(libc::EPERM) => "EPERM",
        Some(libc::ENAMETOOLONG) => "ENAMETOOLONG",
        _ => return None,
    })
}

#[cfg(unix)]
fn unix_edit_access_error(error: std::io::Error, display_path: &str) -> Error {
    let Some(code) = unix_edit_access_code(&error) else {
        return error.into();
    };
    Error::Config(format!(
        "Could not edit file: {display_path}. Error code: {code}."
    ))
}

#[cfg(windows)]
fn windows_edit_access_error(error: std::io::Error, display_path: &str) -> Error {
    let code = match error.kind() {
        std::io::ErrorKind::NotFound => "ENOENT",
        std::io::ErrorKind::PermissionDenied => "EACCES",
        _ => return error.into(),
    };
    Error::Config(format!(
        "Could not edit file: {display_path}. Error code: {code}."
    ))
}

fn open_local_edit_file(path: &Path) -> Result<std::fs::File> {
    if !std::fs::metadata(path)?.is_file() {
        return Err(Error::Config("expected a regular file".into()));
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(Error::Config("expected a regular file".into()));
    }
    Ok(file)
}
async fn local_edit_file(path: &Path) -> Result<tokio::fs::File> {
    let path = path.to_owned();
    let file = tokio::task::spawn_blocking(move || open_local_edit_file(&path))
        .await
        .map_err(|error| Error::Config(error.to_string()))??;
    Ok(tokio::fs::File::from_std(file))
}
#[async_trait::async_trait]
impl EditOperations for LocalEditOperations {
    fn uses_local_filesystem(&self) -> bool {
        true
    }
    async fn access(&self, path: &Path) -> Result<()> {
        local_edit_file(path).await?;
        Ok(())
    }
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        let mut file = local_edit_file(path).await?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).await?;
        Ok(bytes)
    }
    async fn write_file(&self, path: &Path, content: &str) -> Result<()> {
        let path = path.to_owned();
        let content = content.as_bytes().to_vec();
        tokio::task::spawn_blocking(move || {
            // Resolve a symlink before replacement: the symlink itself remains intact.
            let file = open_local_edit_file(&path)?;
            let target = path.canonicalize()?;
            open_local_edit_file(&target)?;
            // Windows can reject the replacement while the destination is open.
            drop(file);
            atomic_write(&target, &content, &pi_rs::CancellationToken::new())
        })
        .await
        .map_err(|error| Error::Config(error.to_string()))?
    }
}

/// Controls whether an injected edit may use a non-atomic compatibility fallback.
#[derive(Clone, Copy, Debug, Default)]
pub struct EditToolOptions {
    /// Explicitly allow reread-then-write when the backend lacks compare-and-replace.
    /// External writers can still race between that reread and the write.
    pub allow_non_atomic_fallback: bool,
}

/// Construct an unrestricted edit tool requiring atomic backend comparison.
pub fn create_edit_tool(root: &Path, operations: Arc<dyn EditOperations>) -> Result<Arc<dyn Tool>> {
    create_edit_tool_with_options(root, operations, EditToolOptions::default())
}

/// Construct an edit tool with explicit compatibility options.
pub fn create_edit_tool_with_options(
    root: &Path,
    operations: Arc<dyn EditOperations>,
    options: EditToolOptions,
) -> Result<Arc<dyn Tool>> {
    create_edit_tool_with_path_options(root, operations, options, RemotePathOptions::default())
}

/// Construct an injected edit tool with explicit backend path configuration.
pub fn create_edit_tool_with_path_options(
    root: &Path,
    operations: Arc<dyn EditOperations>,
    options: EditToolOptions,
    paths: RemotePathOptions,
) -> Result<Arc<dyn Tool>> {
    validate_remote_home(paths.remote_home.as_deref())?;
    if !root.is_absolute() {
        return Err(Error::Config(
            "remote working directory must be absolute".into(),
        ));
    }
    Ok(Arc::new(RemoteEditTool {
        tool: CodingTool {
            root: crate::coding_paths::resolve(root, Path::new(".")),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        },
        operations,
        options,
        remote_home: paths.remote_home,
    }))
}
struct RemoteEditTool {
    tool: CodingTool,
    operations: Arc<dyn EditOperations>,
    options: EditToolOptions,
    remote_home: Option<PathBuf>,
}

async fn lock_remote_edit_path<'a>(
    operations: &dyn EditOperations,
    candidates: &'a [RemoteFileCandidate],
    registration: MutationRegistration,
    cancellation: &pi_rs::CancellationToken,
) -> Result<(&'a RemoteFileCandidate, MutationGuard)> {
    let mut guard = match registration {
        MutationRegistration::Local(guard) => guard,
        MutationRegistration::Remote(registration) => {
            let mut resources = Vec::with_capacity(candidates.len());
            for (index, candidate) in candidates.iter().enumerate() {
                let identity = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(Error::Cancelled),
                    result = operations.resource_identity(&candidate.path) => result,
                };
                // Reserve unresolved spellings too. A preceding write can
                // create the path, and access decides if a fallback is usable.
                let identity = match identity {
                    Ok(identity) => Some(identity),
                    Err(error) if index == 0 && !remote_path_missing(&error) => {
                        return Err(remote_edit_access_error(&candidate.spelling, error));
                    }
                    Err(_) => None,
                };
                resources.push((candidate.path.clone(), identity));
            }
            registration.wait(resources, cancellation).await?
        }
    };

    let mut missing = None;
    for candidate in candidates {
        check_mutation_cancelled(cancellation)?;
        guard
            .lock_candidate(&candidate.path, cancellation)
            .await
            .map_err(|error| remote_edit_access_error(&candidate.spelling, error))?;
        check_mutation_cancelled(cancellation)?;
        let access = operations.access(guard.target(&candidate.path)).await;
        check_mutation_cancelled(cancellation)?;
        match access {
            Ok(()) => return Ok((candidate, guard)),
            Err(error) if remote_path_missing(&error) => {
                missing.get_or_insert(error);
                guard.local = None;
                if guard.deferred_spellings {
                    guard.turn.wait(cancellation).await?;
                    guard.deferred_spellings = false;
                }
            }
            Err(error) => return Err(remote_edit_access_error(&candidate.spelling, error)),
        }
    }
    Err(remote_edit_access_error(
        &candidates[0].spelling,
        missing.expect("at least the path as written was checked"),
    ))
}

fn remote_edit_access_error(spelling: &str, error: Error) -> Error {
    if matches!(error, Error::Cancelled) {
        return error;
    }
    let code = match &error {
        Error::Io(cause) if cause.kind() == std::io::ErrorKind::NotFound => Some("ENOENT"),
        Error::Io(cause) if cause.kind() == std::io::ErrorKind::PermissionDenied => Some("EACCES"),
        #[cfg(unix)]
        Error::Io(cause) => unix_edit_access_code(cause),
        _ => None,
    };
    let message = code.map_or_else(|| error.to_string(), |code| format!("Error code: {code}"));
    Error::Config(format!("Could not edit file: {spelling}. {message}."))
}

#[async_trait::async_trait]
impl Tool for RemoteEditTool {
    fn spec(&self) -> ToolSpec {
        self.tool.spec()
    }
    fn nested_call_subject(
        &self,
        arguments: &Value,
    ) -> pi_rs::ExtensionResult<Option<serde_json::Map<String, Value>>> {
        self.tool.nested_call_subject(arguments)
    }
    fn constrained_sampling(&self) -> Option<ToolConstraint> {
        self.tool.constrained_sampling()
    }
    fn execution(&self) -> ToolExecution {
        self.tool.execution()
    }
    fn output_limit(&self) -> usize {
        self.tool.output_limit()
    }
    async fn prepare_arguments(&self, arguments: Value) -> pi_rs::ExtensionResult<Value> {
        crate::text_edit::prepare_arguments(arguments).map_err(edit_error_text)
    }
    async fn invoke(&self, mut args: Value, context: ToolContext) -> Outcome {
        let result = async {
            let display = string(&args, "path")?.to_owned();
            let candidates =
                remote_file_candidates(&self.tool.root, self.remote_home.as_deref(), &display)?;
            let cancellation = context.cancellation.child_token();
            let _guard = cancellation.clone().drop_guard();
            let operations = self.operations.clone();
            let options = self.options;
            let registration = RemoteMutationRegistration::acquire(
                &operations,
                operations.uses_local_filesystem(),
                || candidates.iter().map(|c|c.path.clone()).collect(),
                &cancellation,
            )
            .await?;
            let worker = tokio::spawn(async move {
                let (candidate, guard) = lock_remote_edit_path(
                    operations.as_ref(),
                    &candidates,
                    registration,
                    &cancellation,
                )
                .await?;
                let path = guard.target(&candidate.path);
                let bytes = operations.read_file(path).await?;
                check_mutation_cancelled(&cancellation)?;
                let original =
                    String::from_utf8(bytes).map_err(|error| Error::Config(error.to_string()))?;
                let display = candidate.spelling.clone();
                args["path"] = json!(&display);
                let before = original.clone();
                let edit_token = cancellation.clone();
                let (output, count) = tokio::task::spawn_blocking(move || {
                    check_mutation_cancelled(&edit_token)?;
                    crate::text_edit::apply(&before, &args)
                })
                .await
                .map_err(|error| Error::Config(error.to_string()))??;
                check_mutation_cancelled(&cancellation)?;
                let conditional = operations
                    .write_if_unchanged(path, original.as_bytes(), &output)
                    .await?;
                check_mutation_cancelled(&cancellation)?;
                match conditional {
                    ConditionalEdit::Applied => {}
                    ConditionalEdit::Conflict => {
                        return Err(Error::Config(
                            "file changed while preparing edits; read it again".into(),
                        ));
                    }
                    ConditionalEdit::Unsupported => {
                        if !options.allow_non_atomic_fallback {
                            return Err(Error::Config("backend does not support atomic conditional edit; enable non-atomic fallback explicitly to use reread-then-write".into()));
                        }
                        let current = operations.read_file(path).await?;
                        check_mutation_cancelled(&cancellation)?;
                        if current != original.as_bytes() {
                            return Err(Error::Config(
                                "file changed while preparing edits; read it again".into(),
                            ));
                        }
                        operations.write_file(path, &output).await?;
                        check_mutation_cancelled(&cancellation)?;
                    }
                }
                tokio::task::spawn_blocking(move || {
                    edit_success(&display, &original, &output, count, |_, _, _| {})
                })
                .await
                .map_err(|error| Error::Config(error.to_string()))
            });
            worker
                .await
                .map_err(|error| Error::Config(error.to_string()))?
        }
        .await;
        match result {
            Ok(outcome) => outcome,
            Err(Error::Cancelled) => Outcome::Failed("Operation aborted".into()),
            Err(error) => Outcome::Failed(edit_error_text(error)),
        }
    }
}

fn edit_diff_sha256(diff: &str) -> String {
    format!("{:x}", Sha256::digest(diff))
}

fn edit_success(
    display_path: &str,
    original: &str,
    output: &str,
    count: usize,
    observe_diff: impl FnOnce(&str, &str, &str),
) -> Outcome {
    let (original, edited) = crate::text_edit::normalized_diff_inputs(original, output);
    let diff = crate::text_edit::EditDiff::new(&original, &edited);
    let first_changed_line = diff.first_changed_line();
    let full_diff = diff.numbered_diff();
    let display = bounded_numbered_edit_diff(&full_diff);
    let patch = diff.unified_patch(display_path);
    observe_diff(&full_diff, &display, &patch);
    Outcome::SucceededWithDetails {
        output: format!("Successfully replaced {count} block(s) in {display_path}."),
        details: json!({"diff":display,"patch":bounded(patch),"firstChangedLine":first_changed_line}),
    }
}

fn validate_text_file(metadata: std::fs::Metadata, unrestricted: bool) -> Result<()> {
    if !metadata.is_file() || (!unrestricted && metadata.len() > MAX_FILE_BYTES) {
        return Err(Error::Config(
            "expected a regular text file up to 4 MiB".into(),
        ));
    }
    Ok(())
}

/// Compute the local edit's display diff using a read-only file handle.
/// Use the canonical workspace captured by the local coding tools at startup.
/// Incomplete arguments have no preview.
pub fn preview_local_edit(
    root: &Path,
    args: &Value,
) -> Option<std::result::Result<String, String>> {
    local_edit_preview_diff(root, args)
        .map(|result| result.map(|diff| bounded_numbered_edit_diff(&diff)))
}

#[doc(hidden)]
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LocalEditPreview {
    pub text: String,
    pub diff_sha256: String,
}

#[doc(hidden)]
pub fn preview_local_edit_with_digest(
    root: &Path,
    args: &Value,
) -> Option<std::result::Result<LocalEditPreview, String>> {
    local_edit_preview_diff(root, args).map(|result| {
        result.map(|diff| LocalEditPreview {
            diff_sha256: edit_diff_sha256(&diff),
            text: bounded_numbered_edit_diff(&diff),
        })
    })
}

fn local_edit_preview_diff(
    root: &Path,
    args: &Value,
) -> Option<std::result::Result<String, String>> {
    let requested = args["path"].as_str().filter(|path| !path.is_empty())?;
    let args = crate::text_edit::prepare_arguments(args.clone()).ok()?;
    let preview = || {
        let mut args = args;
        let tool = CodingTool {
            root: root.to_owned(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let (display, path) = tool.edit_path(requested, None, None)?;
        let access_error = |error| tool.edit_access_error(Error::Io(error), &display);
        validate_text_file(path.metadata().map_err(access_error)?, true)?;
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NONBLOCK);
        }
        let mut file = options.open(path).map_err(access_error)?;
        validate_text_file(file.metadata()?, true)?;
        let mut original = String::new();
        file.read_to_string(&mut original)?;
        args["path"] = json!(&display);
        let (edited, _) = crate::text_edit::apply(&original, &args)?;
        let (original, edited) = crate::text_edit::normalized_diff_inputs(&original, &edited);
        let diff = crate::text_edit::EditDiff::new(&original, &edited);
        Ok(diff.numbered_diff())
    };
    Some(preview().map_err(|error| bounded(edit_error_text(error))))
}

/// Asynchronous streaming model-shell execution. The backend owns remote
/// access control and must stop work when the cancellation token is cancelled
/// or the returned future is dropped. Output must be sent before returning.
#[async_trait::async_trait]
pub trait BashOperations: Send + Sync {
    /// Local adapters may opt into the host environment; remote adapters default to an empty one.
    fn is_local(&self) -> bool {
        false
    }
    /// Whether the backend owns the requested timeout and reports its own
    /// diagnostic. Other backends also receive a deadline from the tool.
    fn owns_timeout(&self) -> bool {
        false
    }
    async fn exec(
        &self,
        context: ShellSpawnContext,
        timeout: Option<Duration>,
        cancellation: pi_rs::CancellationToken,
        output: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>>;
}

/// Create Pi-style local bash operations for hosts that wrap the shell backend.
/// Command prefixes and spawn hooks belong to the calling tool and are not
/// applied again here.
pub fn create_local_bash_operations(shell_path: Option<&str>) -> Arc<dyn BashOperations> {
    Arc::new(LocalBashOperations {
        shell: ShellConfig::new(shell_path, None),
        #[cfg(all(test, unix))]
        drain_observation: None,
    })
}

#[cfg(all(test, unix))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DrainReason {
    Idle,
    Maximum,
}

#[cfg(all(test, unix))]
type DrainObserver = std::sync::Arc<std::sync::Mutex<Option<DrainReason>>>;

struct LocalBashOperations {
    shell: ShellConfig,
    #[cfg(all(test, unix))]
    drain_observation: Option<DrainObserver>,
}

#[cfg(all(test, unix))]
#[path = "continuous_drain_tests.rs"]
mod continuous_drain_tests;

async fn check_local_shell_cwd(
    cwd: &Path,
    shell_name: &str,
    cancellation: &pi_rs::CancellationToken,
) -> Result<()> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(Error::Cancelled),
        result = tokio::fs::metadata(cwd) => result.map(|_| ()).map_err(|_| {
            Error::Config(format!("Working directory does not exist: {}\nCannot execute {shell_name} commands.", cwd.display()))
        }),
    }
}

/// Space out shell progress reports. A finished command drops the sender, and
/// its last output is then reported at once, as upstream pi cancels its timer.
async fn throttle_progress<T: Clone>(receiver: &tokio::sync::watch::Receiver<T>) {
    let mut finished = receiver.clone();
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        _ = async { while finished.changed().await.is_ok() {} } => {}
    }
}

#[cfg(test)]
mod progress_throttle_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn waits_while_running_and_not_after_the_command_ends() {
        let (sender, receiver) = tokio::sync::watch::channel(0);
        let start = tokio::time::Instant::now();
        sender.send_replace(1);
        throttle_progress(&receiver).await;
        assert_eq!(start.elapsed(), Duration::from_millis(100));
        drop(sender);
        let start = tokio::time::Instant::now();
        throttle_progress(&receiver).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
}

const SHELL_POST_EXIT_IDLE: Duration = Duration::from_millis(100);
// Bound completion even when a descendant writes continuously without a timeout.
const SHELL_POST_EXIT_MAX: Duration = Duration::from_secs(2);

#[async_trait::async_trait]
impl BashOperations for LocalBashOperations {
    fn is_local(&self) -> bool {
        true
    }
    fn owns_timeout(&self) -> bool {
        true
    }
    async fn exec(
        &self,
        context: ShellSpawnContext,
        timeout: Option<Duration>,
        cancellation: pi_rs::CancellationToken,
        output: tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<Option<i32>> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let crate::shell_config::Launch {
            mut command,
            input,
            cwd,
        } = self
            .shell
            .launch(&context.cwd, false, true, &context.command, false)?;
        // The backend owns the deadline so it can report a shell that has
        // already exited. The same deadline bounds the directory check.
        let deadline = async {
            match timeout {
                Some(value) => {
                    tokio::time::sleep(value).await;
                    value
                }
                None => std::future::pending().await,
            }
        };
        tokio::pin!(deadline);
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Error::Cancelled),
            timeout = &mut deadline => return Err(operation_timeout(timeout, None)),
            result = check_local_shell_cwd(&cwd, "bash", &cancellation) => result?,
        }
        command
            .current_dir(cwd)
            .env_clear()
            .envs(context.env)
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        let mut process = ProcessGroup::spawn(command)?;
        let spawned_at = tokio::time::Instant::now();
        let input_task = input.map(|input| {
            let mut stdin = process.stdin();
            tokio::spawn(async move {
                let _ = stdin.write_all(input.as_bytes()).await;
            })
        });
        let stdout = process.stdout();
        let stderr = process.stderr();
        let status = self
            .drain_output(
                (stdout, stderr),
                &mut process,
                deadline,
                spawned_at,
                &cancellation,
                &output,
            )
            .await?;
        if let Some(task) = input_task {
            task.abort();
        }
        process.finished = true;
        Ok(Some(exit_code(status)))
    }
}

impl LocalBashOperations {
    async fn drain_output(
        &self,
        (mut stdout, mut stderr): (
            impl tokio::io::AsyncRead + Unpin,
            impl tokio::io::AsyncRead + Unpin,
        ),
        process: &mut impl DrainProcess,
        deadline: impl std::future::Future<Output = Duration>,
        spawned_at: tokio::time::Instant,
        cancellation: &pi_rs::CancellationToken,
        output: &tokio::sync::mpsc::Sender<Vec<u8>>,
    ) -> Result<std::process::ExitStatus> {
        tokio::pin!(deadline);
        let mut stdout_open = true;
        let mut stderr_open = true;
        let mut stdout_buffer = [0u8; 8192];
        let mut stderr_buffer = [0u8; 8192];
        let mut shell_exit = None;
        let mut drain_deadline = None;
        let mut drain_max = None;
        // Recreate the wait on each select. A child wrapper may have cached
        // the exit status before pending on a separate job notification.
        // Terminate before dropping the pipes on cancellation or timeout.
        'drain: while shell_exit.is_none() || stdout_open || stderr_open {
            let (count, buffer) = tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    process.terminate();
                    return Err(Error::Cancelled);
                },
                timeout = &mut deadline => {
                    process.terminate();
                    return Err(operation_timeout(timeout, shell_exit.filter(|_| stdout_open || stderr_open)));
                },
                result = process.wait(), if shell_exit.is_none() => {
                    shell_exit = Some((result?, spawned_at.elapsed()));
                    drain_deadline = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_IDLE);
                    drain_max = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_MAX);
                    continue;
                },
                _ = wait_for_drain_deadline(drain_deadline) => {
                    #[cfg(all(test, unix))]
                    if let Some(observer) = &self.drain_observation {
                        *observer.lock().unwrap() = Some(DrainReason::Idle);
                    }
                    break;
                },
                _ = wait_for_drain_deadline(drain_max) => {
                    #[cfg(all(test, unix))]
                    if let Some(observer) = &self.drain_observation {
                        *observer.lock().unwrap() = Some(DrainReason::Maximum);
                    }
                    break;
                },
                count = stdout.read(&mut stdout_buffer), if stdout_open => {
                    let count = count?;
                    stdout_open = count != 0;
                    (count, &stdout_buffer)
                },
                count = stderr.read(&mut stderr_buffer), if stderr_open => {
                    let count = count?;
                    stderr_open = count != 0;
                    (count, &stderr_buffer)
                },
            };
            if count == 0 {
                continue;
            }
            if shell_exit.is_some() {
                drain_deadline = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_IDLE);
            }
            // Keep watching for exit and the absolute cap while the receiver
            // applies backpressure. The idle interval applies to pipe reads.
            loop {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => {
                        process.terminate();
                        return Err(Error::Cancelled);
                    },
                    timeout = &mut deadline => {
                        process.terminate();
                        return Err(operation_timeout(timeout, shell_exit.filter(|_| stdout_open || stderr_open)));
                    },
                    result = process.wait(), if shell_exit.is_none() => {
                        shell_exit = Some((result?, spawned_at.elapsed()));
                        drain_deadline = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_IDLE);
                        drain_max = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_MAX);
                    },
                    _ = wait_for_drain_deadline(drain_max) => {
                        #[cfg(all(test, unix))]
                        if let Some(observer) = &self.drain_observation {
                            *observer.lock().unwrap() = Some(DrainReason::Maximum);
                        }
                        break 'drain;
                    },
                    result = output.send(buffer[..count].to_vec()) => {
                        if result.is_err() {
                            return Err(Error::Cancelled);
                        }
                        break;
                    },
                }
            }
        }
        Ok(shell_exit.expect("shell status observed").0)
    }
}

async fn wait_for_drain_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Construct a model-facing bash tool for an absolute remote working directory.
/// The backend is responsible for access control. User shell commands are separate.
pub fn create_bash_tool(
    root: &Path,
    shell: ShellConfig,
    operations: Arc<dyn BashOperations>,
) -> Result<Arc<dyn Tool>> {
    create_bash_tool_with_shell_outputs(root, shell, operations, ShellOutputStore::default())
}

/// Construct a shell tool whose transcripts are available to paired read tools.
pub fn create_bash_tool_with_shell_outputs(
    root: &Path,
    shell: ShellConfig,
    operations: Arc<dyn BashOperations>,
    outputs: ShellOutputStore,
) -> Result<Arc<dyn Tool>> {
    if !root.is_absolute() {
        return Err(Error::Config(
            "remote working directory must be absolute".into(),
        ));
    }
    Ok(Arc::new(RemoteShellTool {
        tool: CodingTool {
            root: crate::coding_paths::resolve(root, Path::new(".")),
            unrestricted: true,
            shell,
            kind: Kind::Bash,
        },
        operations,
        shell_outputs: outputs,
    }))
}

struct RemoteShellTool {
    tool: CodingTool,
    operations: Arc<dyn BashOperations>,
    shell_outputs: ShellOutputStore,
}
struct RemoteShellResult {
    output: crate::shell_output::Output,
    exit_code: i32,
    elapsed: f64,
}

impl RemoteShellTool {
    async fn run(
        &self,
        args: &Value,
        cancellation: &pi_rs::CancellationToken,
        host: Option<Arc<dyn ToolHost>>,
    ) -> Result<RemoteShellResult> {
        if cancellation.is_cancelled() {
            return if self.operations.is_local() {
                Err(Error::Config("Command aborted".into()))
            } else {
                Err(Error::Cancelled)
            };
        }
        let started = std::time::Instant::now();
        let timeout = shell_timeout(args, false)?;
        let context = self.tool.shell.spawn_context(
            &self.tool.root,
            true,
            string(args, "command")?,
            true,
            self.operations.is_local(),
        )?;
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<Vec<u8>>(16);
        let child = cancellation.child_token();
        let _guard = child.clone().drop_guard();
        let mut output = crate::shell_output::Accumulator::default();
        let progress = host.filter(|host| host.supports_progress()).map(|host| {
            let (sender, mut receiver) = tokio::sync::watch::channel::<Option<Value>>(None);
            let worker = tokio::spawn(async move {
                let _ = host.report_progress(json!({"content":[]})).await;
                while receiver.changed().await.is_ok() {
                    throttle_progress(&receiver).await;
                    let value = receiver.borrow_and_update().clone();
                    if let Some(value) = value {
                        let _ = host.report_progress(value).await;
                    }
                }
            });
            (sender, worker)
        });
        let deadline = async {
            match timeout {
                Some(value) => tokio::time::sleep(value).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(deadline);
        let backend_owns_timeout = self.operations.owns_timeout();
        let (code, cancelled, timed_out) = {
            let operation = self
                .operations
                .exec(context, timeout, child.clone(), sender);
            tokio::pin!(operation);
            let mut open = true;
            loop {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => { child.cancel(); break (Ok(None), true, false); }
                    _ = &mut deadline, if !backend_owns_timeout => { child.cancel(); break (Ok(None), true, true); }
                    chunk = receiver.recv(), if open => match chunk {
                        Some(chunk) => { output.append(&chunk); if let Some((sender, _)) = &progress { let _ = sender.send_replace(Some(output.partial_result())); } },
                        None => open = false,
                    },
                    result = &mut operation => { break (result, false, false); }
                }
            }
        };
        while let Ok(chunk) = receiver.try_recv() {
            output.append(&chunk);
            if let Some((sender, _)) = &progress {
                let _ = sender.send_replace(Some(output.partial_result()));
            }
        }
        if let Some((sender, mut worker)) = progress {
            drop(sender);
            if tokio::time::timeout(Duration::from_secs(1), &mut worker)
                .await
                .is_err()
            {
                worker.abort();
            }
        }
        let output = output.finish();
        if let Some(path) = &output.path {
            self.shell_outputs
                .0
                .lock()
                .map_err(|_| Error::Config("shell output store poisoned".into()))?
                .insert(path.clone());
        }
        if timed_out {
            return Err(Error::Config(shell_status(
                &output.display,
                &format!(
                    "Command timed out after {} seconds",
                    timeout.expect("timeout").as_secs_f64()
                ),
            )));
        }
        if cancelled {
            return Err(Error::Config(shell_status(
                &output.display,
                "Command aborted",
            )));
        }
        let code = code
            .map_err(|error| {
                let message = match error {
                    Error::Config(message)
                        if self.operations.is_local()
                            && message.starts_with("Working directory does not exist: ") =>
                    {
                        message
                    }
                    Error::Config(message)
                        if backend_owns_timeout
                            && message.starts_with("Command timed out after ") =>
                    {
                        message
                    }
                    Error::Cancelled if self.operations.is_local() => "Command aborted".into(),
                    error => error.to_string(),
                };
                Error::Config(shell_status(&output.display, &message))
            })?
            .ok_or_else(|| {
                Error::Config(shell_status(
                    &output.result_display(),
                    "Command terminated without an exit code",
                ))
            })?;
        Ok(RemoteShellResult {
            output,
            exit_code: code,
            elapsed: started.elapsed().as_secs_f64(),
        })
    }
}

#[async_trait::async_trait]
impl Tool for RemoteShellTool {
    fn spec(&self) -> ToolSpec {
        let mut spec = self.tool.spec();
        spec.parameters["properties"]["timeout"] = shell_timeout_schema(false);
        spec
    }
    fn constrained_sampling(&self) -> Option<ToolConstraint> {
        self.tool.constrained_sampling()
    }
    fn execution(&self) -> ToolExecution {
        self.tool.execution()
    }
    fn output_limit(&self) -> usize {
        self.tool.output_limit()
    }
    async fn invoke(&self, args: Value, context: ToolContext) -> Outcome {
        match self.run(&args, &context.cancellation, None).await {
            Ok(result) => shell_outcome(result.output, result.exit_code, result.elapsed),
            Err(Error::Config(message)) => Outcome::Failed(message),
            Err(error) => Outcome::Failed(error.to_string()),
        }
    }
    async fn invoke_with_host(
        &self,
        args: Value,
        context: ToolContext,
        _: Option<&pi_rs::ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        match self.run(&args, &context.cancellation, Some(host)).await {
            Ok(result) => shell_outcome(result.output, result.exit_code, result.elapsed),
            Err(Error::Config(message)) => Outcome::Failed(message),
            Err(error) => Outcome::Failed(error.to_string()),
        }
    }
    async fn invoke_programmatic(
        &self,
        args: Value,
        context: ToolContext,
        _: Option<&pi_rs::ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ToolReply {
        match self.run(&args, &context.cancellation, Some(host)).await {
            Ok(result) => {
                let mut data = json!({"output":result.output.script,"truncated":result.output.script_truncated,"exit_code":result.exit_code,"wall_time_seconds":(result.elapsed * 10.0).round() / 10.0});
                result.output.add_structured_file_details(&mut data);
                Outcome::Structured {
                    data,
                    attachments: vec![],
                }
                .into()
            }
            Err(error) => Outcome::Failed(error.to_string()).into(),
        }
    }
}

fn pi_tool_failure(output: String) -> Outcome {
    Outcome::TextResult {
        output,
        details: Some(json!({})),
        is_error: true,
    }
}

fn shell_outcome(output: crate::shell_output::Output, code: i32, elapsed: f64) -> Outcome {
    let text = output.result_display();
    let mut structured_content = json!({"output":output.script,"truncated":output.script_truncated,"exit_code":code,"wall_time_seconds":(elapsed * 10.0).round() / 10.0});
    output.add_structured_file_details(&mut structured_content);
    Outcome::TextResultWithStructuredContent {
        output: if code == 0 {
            text
        } else {
            shell_status(&text, &format!("Command exited with code {code}"))
        },
        details: output.details,
        structured_content,
        is_error: code != 0,
    }
}

#[derive(Clone)]
enum UnsupportedImageModel {
    Legacy,
    Current(ReadImageModel),
    Selected(Arc<str>),
}

#[derive(Clone)]
enum Kind {
    Read {
        auto_resize: bool,
        profile: Option<crate::image_profile::ImageResizeProfile>,
        unsupported_image_model: Option<UnsupportedImageModel>,
    },
    Write,
    Edit(Option<EditDiffObserver>),
    Bash,
    PowerShell,
    Grep,
    Find,
    List,
}

#[derive(Clone)]
struct CodingTool {
    root: PathBuf,
    unrestricted: bool,
    shell: ShellConfig,
    kind: Kind,
}

#[doc(hidden)]
pub const READ_PAGE_BYTES: usize = crate::tool_output::MAX_BYTES;

fn read_page_parameter(pi_numeric: bool) -> Value {
    if pi_numeric {
        json!({"type":"number"})
    } else {
        json!({"type":"integer","minimum":1})
    }
}

#[async_trait::async_trait]
impl Tool for CodingTool {
    fn nested_call_subject(
        &self,
        arguments: &Value,
    ) -> pi_rs::ExtensionResult<Option<serde_json::Map<String, Value>>> {
        if !matches!(self.kind, Kind::Write | Kind::Edit(_)) {
            return Ok(None);
        }
        let path = arguments["path"].as_str().ok_or("missing file path")?;
        Ok(Some(serde_json::Map::from_iter([(
            "path".into(),
            Value::String(path.into()),
        )])))
    }

    fn spec(&self) -> ToolSpec {
        let path = json!({"type":"string","description":if self.unrestricted { "Absolute path or path relative to the workspace" } else { "Path relative to the workspace, or an absolute path inside it" }});
        let (name, description, properties, required) = match self.kind {
            Kind::Read { .. } => (
                "read",
                "Read text with optional one-based line offset and line limit, or return a PNG/JPEG/GIF/WebP/BMP/TIFF image to the model.",
                json!({"path":path,"offset":read_page_parameter(self.unrestricted),"limit":read_page_parameter(self.unrestricted)}),
                vec!["path"],
            ),
            Kind::Write => (
                "write",
                "Create or overwrite a UTF-8 file, creating parent directories.",
                json!({"path":path,"content":{"type":"string"}}),
                vec!["path", "content"],
            ),
            Kind::Edit(_) => {
                let replacement = json!({
                    "type": "object",
                    "properties": {
                        "oldText": {"type":"string", "minLength":1},
                        "newText": {"type":"string"}
                    },
                    "required": ["oldText", "newText"],
                    "additionalProperties": false
                });
                (
                    "edit",
                    "Apply unique non-overlapping replacements against the original file, preserving UTF-8 BOMs and line endings.",
                    json!({
                        "path": path,
                        "edits": {"type":"array", "minItems":1, "items":replacement}
                    }),
                    vec!["path", "edits"],
                )
            }
            Kind::Bash | Kind::PowerShell => (
                if matches!(self.kind, Kind::PowerShell) {
                    "powershell"
                } else {
                    "bash"
                },
                "Run a shell command in the workspace. Returns the last 2000 lines or 50 KiB and saves complete output to a temporary file when truncated.",
                json!({"command":{"type":"string"},"timeout":shell_timeout_schema(self.unrestricted)}),
                vec!["command"],
            ),
            Kind::Grep => (
                "grep",
                "Search UTF-8 file contents. Respects ignore files and returns path, line number, and matching text.",
                json!({
                    "pattern": {"type": "string"},
                    "path": path,
                    "glob": {
                        "type": "string",
                        "description": if self.unrestricted {
                            "Filter by glob relative to the search directory, e.g. 'src/**/*.ts'. A basename glob such as '*.ts' matches at any depth."
                        } else {
                            "Filter by glob relative to the workspace root."
                        }
                    },
                    "ignoreCase": {"type": "boolean"},
                    "literal": {"type": "boolean"},
                    "context": {"type": "integer", "minimum": 0},
                    "limit": if self.unrestricted { json!({"type":"number"}) } else { json!({"type":"integer","minimum":1,"maximum":100000}) }
                }),
                vec!["pattern"],
            ),
            Kind::Find => (
                "find",
                "Search for files by glob pattern. Returns matching file paths relative to the search directory. Respects .gitignore. Output is truncated to 1000 results or 50KB (whichever is hit first).",
                json!({"pattern":{"type":"string"},"path":path,"limit": if self.unrestricted { json!({"type":"number"}) } else { json!({"type":"integer","minimum":1,"maximum":100000}) }}),
                vec!["pattern"],
            ),
            Kind::List => (
                "ls",
                "List directory contents. Returns entries sorted alphabetically, with '/' suffix for directories. Includes dotfiles. Output is truncated to 500 entries or 50KB (whichever is hit first).",
                json!({"path":path,"limit": if self.unrestricted { json!({"type":"number"}) } else { json!({"type":"integer","minimum":1,"maximum":100000}) }}),
                vec![],
            ),
        };
        let parameters = json!({"type":"object","properties":properties,"required":required,"additionalProperties":false});
        ToolSpec {
            name: name.into(),
            description: description.into(),
            parameters,
        }
    }

    fn constrained_sampling(&self) -> Option<ToolConstraint> {
        matches!(
            self.kind,
            Kind::Read { .. } | Kind::Write | Kind::Edit(_) | Kind::Bash
        )
        .then_some(ToolConstraint::JsonSchema {
            strict: StrictToolPolicy::Prefer,
        })
    }

    fn event_structured_content(&self, outcome: &Outcome) -> Option<Value> {
        if matches!(self.kind, Kind::Read { .. }) {
            read_event_content(outcome)
        } else {
            None
        }
    }
    fn execution(&self) -> ToolExecution {
        match self.kind {
            Kind::Read { .. } | Kind::Grep | Kind::Find | Kind::List => ToolExecution::ParallelRead,
            _ => ToolExecution::Sequential,
        }
    }

    fn output_limit(&self) -> usize {
        if self.unrestricted
            && matches!(self.kind, Kind::Read { .. } | Kind::Bash | Kind::PowerShell)
        {
            // Include room for inline images and JSON-escaped structured shell
            // output in addition to the bounded model-facing display text.
            8 * 1024 * 1024
        } else {
            1024 * 1024
        }
    }

    fn pi_argument_diagnostics(&self) -> bool {
        self.unrestricted
    }

    async fn prepare_arguments(&self, mut arguments: Value) -> pi_rs::ExtensionResult<Value> {
        if self.unrestricted {
            if matches!(self.kind, Kind::Edit(_))
                && let Some(edits) = arguments.get_mut("edits")
                && let Some(encoded) = edits.as_str()
                && let Ok(decoded @ (Value::Array(_) | Value::Object(_))) =
                    serde_json::from_str(encoded)
            {
                *edits = decoded;
            }
            coerce_local_tool_argument(&mut arguments, &self.spec().parameters);
        }
        if matches!(self.kind, Kind::Edit(_)) {
            let legacy_pair = arguments["oldText"].is_string() && arguments["newText"].is_string();
            if self.unrestricted && arguments.get("edits").is_none() && !legacy_pair {
                return Ok(arguments);
            }
            if self.unrestricted
                && !legacy_pair
                && arguments["edits"].as_array().is_some_and(Vec::is_empty)
            {
                return Err(
                    "Edit tool input is invalid. edits must contain at least one replacement."
                        .into(),
                );
            }
            match crate::text_edit::prepare_arguments_in_place(&mut arguments) {
                // Keep the normalized shape for the schema validator to identify
                // the offending field. Valid edit arguments still use edit preparation.
                Ok(()) => {}
                Err(Error::Json(_)) if self.unrestricted => {}
                Err(error) => return Err(edit_error_text(error)),
            }
        }
        Ok(arguments)
    }
    async fn invoke(&self, args: Value, context: ToolContext) -> Outcome {
        let result = match self.kind {
            Kind::Read { .. } | Kind::Grep | Kind::Find | Kind::List => {
                let tool = self.clone();
                let cancellation = context.cancellation.child_token();
                let _guard = cancellation.clone().drop_guard();
                let worker_token = cancellation.clone();
                let worker = tokio::task::spawn_blocking(move || match tool.kind {
                    Kind::Read { .. } => tool.read(&args, &worker_token),
                    Kind::Grep | Kind::Find => tool.search(&args, &worker_token),
                    Kind::List => tool.list(&args, &worker_token),
                    _ => unreachable!("only local read operations run here"),
                });
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => Err(Error::Cancelled),
                    result = worker => result.unwrap_or_else(|error| Err(Error::Config(error.to_string()))),
                }
            }
            Kind::Write => {
                self.invoke_local_mutation(args, &context.cancellation, None)
                    .await
            }
            Kind::Edit(_) => return self.invoke_edit(args, context, None).await,
            Kind::Bash | Kind::PowerShell => {
                return self
                    .bash_with_host(&args, &context.cancellation, None)
                    .await;
            }
        };
        match result {
            Ok(outcome) => outcome,
            Err(Error::Cancelled) => Outcome::Failed("Operation aborted".into()),
            Err(Error::Config(message))
                if self.unrestricted
                    && matches!(self.kind, Kind::Read { .. })
                    && (message.starts_with("ENOENT: no such file or directory, access '")
                        || message.starts_with("ENOTDIR: not a directory, access '")
                        || message.starts_with("EACCES: permission denied, access '")
                        || message == "EISDIR: illegal operation on a directory, read"
                        || message == crate::text_page::PI_FRACTIONAL_OVERSIZE_LINE
                        || (message.starts_with("Offset ")
                            && message.contains(" is beyond end of file (")
                            && message.ends_with(" lines total)"))) =>
            {
                Outcome::Failed(message)
            }
            Err(Error::Config(message))
                if self.unrestricted
                    && (matches!(self.kind, Kind::Grep | Kind::List)
                        || (matches!(self.kind, Kind::Find)
                            && (message.starts_with("[fd error]: ")
                                || message.starts_with("Could not check ")))) =>
            {
                Outcome::Failed(message)
            }
            Err(error) => Outcome::Failed(error.to_string()),
        }
    }
    async fn invoke_with_host(
        &self,
        args: Value,
        context: ToolContext,
        _state: Option<&pi_rs::ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> Outcome {
        let outcome = if matches!(self.kind, Kind::Bash | Kind::PowerShell) {
            self.bash_with_host(&args, &context.cancellation, Some(host))
                .await
        } else if let Kind::Edit(observer) = self.kind {
            self.invoke_edit(args, context, observer).await
        } else {
            self.invoke(args, context).await
        };
        // Pi reports the tool's diagnostic as model-facing text with a separate error bit.
        match outcome {
            Outcome::Failed(output) if self.unrestricted => pi_tool_failure(output),
            outcome => outcome,
        }
    }

    async fn invoke_programmatic(
        &self,
        args: Value,
        context: ToolContext,
        _state: Option<&pi_rs::ExtensionState>,
        host: Arc<dyn ToolHost>,
    ) -> ToolReply {
        if matches!(self.kind, Kind::Bash | Kind::PowerShell) {
            return match self
                .shell_with_host(&args, &context.cancellation, Some(host))
                .await
            {
                Ok(result) => {
                    let elapsed = if self.unrestricted {
                        (result.elapsed * 10.0).round() / 10.0
                    } else {
                        result.elapsed
                    };
                    let mut data = json!({"output":result.output.script,"truncated":result.output.script_truncated,"exit_code":exit_code(result.status),"wall_time_seconds":elapsed});
                    result.output.add_structured_file_details(&mut data);
                    Outcome::Structured {
                        data,
                        attachments: vec![],
                    }
                    .into()
                }
                Err(error) => Outcome::Failed(error.to_string()).into(),
            };
        }
        let outcome = self.invoke(args, context).await;
        match outcome {
            Outcome::Structured { data, attachments }
            | Outcome::StructuredWithDetails {
                data, attachments, ..
            } if matches!(self.kind, Kind::Read { .. }) => {
                if let Some(blocks) = data["content"].as_array()
                    && !blocks.iter().any(|block| block["type"] == "image")
                    && let Some(text) = blocks.iter().find_map(|block| block["text"].as_str())
                {
                    return Outcome::Succeeded(text.to_owned()).into();
                }
                let mut image = data["content"]
                    .as_array()
                    .and_then(|blocks| blocks.iter().find(|block| block["type"] == "image"))
                    .cloned()
                    .unwrap_or_else(|| data.clone());
                if image["type"] == "image" {
                    let note = data["content"]
                        .as_array()
                        .and_then(|blocks| blocks.iter().find_map(|block| block["text"].as_str()))
                        .unwrap_or_default();
                    image["note"] = json!(note);
                }
                Outcome::Structured {
                    data: image,
                    attachments,
                }
                .into()
            }
            outcome => outcome.into(),
        }
    }
}

fn image_omission(mime: &str, reason: &str) -> Value {
    json!({"content":[{"type":"text", "text":format!("Read image file [{mime}]\n{reason}")}]})
}

fn sort_local_ls_entries<T>(
    entries: &mut [(OsString, String, T)],
    collator: &icu_collator::CollatorBorrowed<'_>,
    bytewise_ties: bool,
) {
    entries.sort_by(
        |(left_name, left_folded, _), (right_name, right_folded, _)| {
            let order = collator.compare(left_folded, right_folded);
            if bytewise_ties {
                order.then_with(|| {
                    left_name
                        .as_encoded_bytes()
                        .cmp(right_name.as_encoded_bytes())
                })
            } else {
                order
            }
        },
    );
}

fn directory_read_error(error: std::io::Error, requested: &Path, unrestricted: bool) -> Error {
    #[cfg(unix)]
    if unrestricted && error.raw_os_error() == Some(libc::EACCES) {
        return Error::Config(format!(
            "Cannot read directory: EACCES: permission denied, scandir '{}'",
            requested.display()
        ));
    }
    #[cfg(not(unix))]
    let _ = (requested, unrestricted);
    Error::Config(format!("Cannot read directory: {error}"))
}

fn is_ecmascript_whitespace(character: char) -> bool {
    matches!(character, '\u{0009}'..='\u{000d}' | '\u{0020}' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}

// Pi consumes fd's stdout with readline, trims each line, then relativizes
// absolute lines against the search root. File names may themselves contain
// line breaks, so a single fd result can become several displayed results.
fn find_pi_lines(root: &Path, path: &Path, is_directory: bool) -> Vec<String> {
    let mut raw = path.to_string_lossy().into_owned();
    if is_directory {
        raw.push(std::path::MAIN_SEPARATOR);
    }
    raw.split(['\r', '\n'])
        .map(|line| line.trim_matches(is_ecmascript_whitespace))
        .filter(|line| !line.is_empty())
        .map(|line| {
            let path = Path::new(line);
            if !path.is_absolute() {
                return line.replace(std::path::MAIN_SEPARATOR, "/");
            }
            let trailing = line.ends_with(std::path::MAIN_SEPARATOR);
            let target = crate::coding_paths::resolve(root, path);
            let root_parts: Vec<_> = root.components().collect();
            let target_parts: Vec<_> = target.components().collect();
            let common = root_parts
                .iter()
                .zip(&target_parts)
                .take_while(|(a, b)| a == b)
                .count();
            let mut relative = PathBuf::new();
            if common == 0 {
                relative.push(&target);
            } else {
                for _ in common..root_parts.len() {
                    relative.push("..");
                }
                for component in &target_parts[common..] {
                    relative.push(component.as_os_str());
                }
            }
            let mut relative = relative
                .to_string_lossy()
                .replace(std::path::MAIN_SEPARATOR, "/");
            if trailing && !relative.ends_with('/') {
                relative.push('/');
            }
            relative
        })
        .collect()
}

#[cfg(unix)]
fn is_unix_access_denied(error: &std::io::Error) -> bool {
    error.raw_os_error() == Some(libc::EACCES)
}

#[cfg(not(unix))]
fn is_unix_access_denied(_error: &std::io::Error) -> bool {
    false
}

// These are the scalar and container types advertised by the local tool specs.
fn coerce_local_tool_argument(value: &mut Value, schema: &Value) {
    match schema["type"].as_str() {
        Some("object") => {
            let (Some(object), Some(properties)) =
                (value.as_object_mut(), schema["properties"].as_object())
            else {
                return;
            };
            let required = schema["required"].as_array();
            for (key, property) in properties {
                if object.get(key) == Some(&Value::Null)
                    && !required
                        .is_some_and(|fields| fields.iter().any(|field| field == key.as_str()))
                {
                    object.remove(key);
                } else if let Some(member) = object.get_mut(key) {
                    coerce_local_tool_argument(member, property);
                }
            }
        }
        Some("array") => {
            if !value.is_array() {
                *value = Value::Array(vec![value.take()]);
            }
            if let Some(values) = value.as_array_mut() {
                for item in values {
                    coerce_local_tool_argument(item, &schema["items"]);
                }
            }
        }
        Some("string") => {
            let converted = match value {
                Value::Bool(boolean) => Some(boolean.to_string()),
                Value::Number(number) => number.as_f64().map(js_number),
                Value::Null => Some("null".into()),
                _ => None,
            };
            if let Some(converted) = converted {
                *value = Value::String(converted);
            }
        }
        Some(kind @ ("number" | "integer")) if !value.is_number() || kind == "integer" => {
            let parsed = match value {
                Value::Bool(boolean) => Some(u8::from(*boolean).into()),
                Value::Null => Some(0.0),
                Value::String(text) => parse_local_tool_number(text),
                Value::Number(number) if number.is_f64() => number.as_f64(),
                _ => None,
            };
            if let Some(number) = parsed {
                *value = if kind == "integer"
                    && number.fract() == 0.0
                    && (0.0..u64::MAX as f64).contains(&number)
                {
                    json!(number as u64)
                } else {
                    json!(number)
                };
            }
        }
        Some("boolean") => {
            let converted = match value {
                Value::String(text) if text == "1" || text.eq_ignore_ascii_case("true") => {
                    Some(true)
                }
                Value::String(text) if text == "0" || text.eq_ignore_ascii_case("false") => {
                    Some(false)
                }
                Value::Number(number) if number.as_f64() == Some(1.0) => Some(true),
                Value::Number(number) if number.as_f64() == Some(0.0) => Some(false),
                Value::Null => Some(false),
                _ => None,
            };
            if let Some(converted) = converted {
                *value = Value::Bool(converted);
            }
        }
        _ => {}
    }
}

fn parse_local_tool_number(text: &str) -> Option<f64> {
    let trimmed = text.trim_matches(is_ecmascript_whitespace);
    if trimmed.is_empty() {
        return Some(0.0);
    }
    let radix = match trimmed.get(..2) {
        Some("0b" | "0B") => Some(2),
        Some("0o" | "0O") => Some(8),
        Some("0x" | "0X") => Some(16),
        _ => None,
    };
    if let Some(radix) = radix {
        let digits = &trimmed[2..];
        if digits.is_empty() || !digits.chars().all(|digit| digit.is_digit(radix)) {
            return None;
        }
        let digits = digits.trim_start_matches('0');
        if digits.is_empty() {
            return Some(0.0);
        }
        let bits_per_digit = radix.trailing_zeros() as usize;
        let (prefix, suffix) = digits.split_at(digits.len().min(128 / bits_per_digit));
        let shift = suffix.len().saturating_mul(bits_per_digit);
        if shift >= 1024 {
            return None;
        }
        // Keep a sticky bit so the cast rounds correctly when digits were discarded.
        let prefix = u128::from_str_radix(prefix, radix).ok()?;
        let sticky = suffix.bytes().any(|digit| digit != b'0');
        let number = (prefix | u128::from(sticky)) as f64 * 2.0_f64.powi(shift as i32);
        return number.is_finite().then_some(number);
    }
    if let Ok(number) = trimmed.parse::<f64>()
        && number.is_finite()
    {
        return Some(number);
    }
    if text.eq_ignore_ascii_case("true") {
        return Some(1.0);
    }
    if text.eq_ignore_ascii_case("false") {
        return Some(0.0);
    }
    let bigint = text.strip_suffix('n')?;
    let digits = bigint.strip_prefix('-').unwrap_or(bigint);
    if digits == "0"
        || (!digits.starts_with('0') && digits.bytes().all(|digit| digit.is_ascii_digit()))
    {
        let number: i64 = bigint.parse().ok()?;
        return (number.unsigned_abs() <= 9_007_199_254_740_991).then_some(number as f64);
    }
    None
}

// Pi parses JSON numbers as JavaScript doubles and formats them using Number.toString.
fn local_numeric_limit(args: &Value, default: f64) -> f64 {
    args.get("limit").and_then(Value::as_f64).unwrap_or(default)
}

// Pi passes String(limit + 1) to fd to detect when the result set exceeds the displayed limit.
fn fd_numeric_limit(value: f64) -> std::result::Result<usize, String> {
    let text = js_number(value);
    text.parse::<usize>().map_err(|reason| {
        format!(
            "error: invalid value '{text}' for '--max-results <count>': {reason}\n\nFor more information, try '--help'."
        )
    })
}

fn grep_glob_overrides(
    root: &Path,
    glob: &str,
    unrestricted: bool,
) -> Result<ignore::overrides::Override> {
    let normalized = if unrestricted {
        // Directory globs are rooted at the search directory. Strip explicit
        // current-directory markers after any negation marker as well.
        let (negation, pattern) = glob
            .strip_prefix('!')
            .map_or(("", glob), |pattern| ("!", pattern));
        let pattern = pattern.trim_start_matches("./");
        if negation.is_empty() {
            std::borrow::Cow::Borrowed(pattern)
        } else {
            std::borrow::Cow::Owned(format!("{negation}{pattern}"))
        }
    } else {
        std::borrow::Cow::Borrowed(glob)
    };
    let mut builder = ignore::overrides::OverrideBuilder::new(root);
    builder
        .add(&normalized)
        .and_then(|builder| builder.build())
        .map_err(|error| {
            Error::Config(match error {
                ignore::Error::Glob { glob: Some(_), err } if unrestricted => {
                    format!("rg: error parsing glob '{glob}': {err}")
                }
                error if unrestricted => format!("rg: {error}"),
                error => error.to_string(),
            })
        })
}

impl CodingTool {
    fn path(&self, value: &str) -> Result<PathBuf> {
        self.canonical_path(&self.input_path(&self.root, value)?)
    }

    fn input_path(&self, root: &Path, value: &str) -> Result<PathBuf> {
        self.check_input(value)?;
        crate::coding_paths::existing(root, value).map(|(_, path)| path)
    }

    fn check_input(&self, value: &str) -> Result<()> {
        if !self.unrestricted
            && crate::coding_paths::normalize(value)?
                .components()
                .any(|part| matches!(part, Component::ParentDir))
        {
            return Err(Error::Config("parent traversal is not supported".into()));
        }
        Ok(())
    }

    fn existing_input(
        &self,
        value: &str,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<(String, PathBuf)> {
        self.check_input(value)?;
        let probe =
            if self.unrestricted && matches!(self.kind, Kind::List | Kind::Grep | Kind::Find) {
                crate::coding_paths::Probe::Search
            } else {
                crate::coding_paths::Probe::File
            };
        crate::coding_paths::lookup(&self.root, value, Some(cancellation), probe)
    }

    fn canonical_path(&self, path: &Path) -> Result<PathBuf> {
        let resolved = path.canonicalize().map_err(|error| {
            if self.unrestricted
                && error.kind() == std::io::ErrorKind::NotFound
                && matches!(self.kind, Kind::Read { .. })
            {
                Error::Config(format!(
                    "ENOENT: no such file or directory, access '{}'",
                    path.display()
                ))
            } else if self.unrestricted
                && cfg!(unix)
                && error.kind() == std::io::ErrorKind::NotADirectory
                && matches!(self.kind, Kind::Read { .. })
            {
                Error::Config(format!(
                    "ENOTDIR: not a directory, access '{}'",
                    path.display()
                ))
            } else if self.unrestricted
                && is_unix_access_denied(&error)
                && matches!(self.kind, Kind::Read { .. })
            {
                Error::Config(format!(
                    "EACCES: permission denied, access '{}'",
                    path.display()
                ))
            } else if self.unrestricted
                && matches!(self.kind, Kind::Grep)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                crate::coding_paths::lookup_failure(path, &error, "stat")
            } else if matches!(self.kind, Kind::Grep | Kind::List)
                && (self.unrestricted || error.kind() == std::io::ErrorKind::NotFound)
            {
                Error::Config(format!("Path not found: {}", path.display()))
            } else {
                error.into()
            }
        })?;
        if !self.unrestricted && !resolved.starts_with(&self.root) {
            return Err(Error::Config("path is outside the workspace".into()));
        }
        Ok(resolved)
    }

    fn text(&self, path: &Path) -> Result<String> {
        validate_text_file(path.metadata()?, self.unrestricted)?;
        Ok(std::fs::read_to_string(path)?)
    }

    fn read_image(&self, path: &Path) -> Result<Option<Value>> {
        self.read_image_inner(path, true)
    }

    fn read_image_inner(&self, path: &Path, infer_extension: bool) -> Result<Option<Value>> {
        self.read_image_cancellable(path, infer_extension, None)
    }

    fn read_image_cancellable(
        &self,
        path: &Path,
        infer_extension: bool,
        cancellation: Option<&pi_rs::CancellationToken>,
    ) -> Result<Option<Value>> {
        crate::image_profile::check_cancelled(cancellation)?;
        if !path.is_file() {
            return Err(Error::Config("expected a regular file".into()));
        }
        let reader = if infer_extension {
            image::ImageReader::open(path)?
        } else {
            image::ImageReader::new(std::io::BufReader::new(std::fs::File::open(path)?))
        }
        .with_guessed_format()?;
        crate::image_profile::check_cancelled(cancellation)?;
        let Some(format) = reader.format() else {
            return Ok(None);
        };
        if path.metadata()?.len() > 20 * 1024 * 1024 {
            return Err(Error::Config("image exceeds 20 MiB".into()));
        }
        self.process_image(path, reader, format, cancellation)
            .map(Some)
    }

    fn process_image<R: std::io::BufRead + std::io::Seek>(
        &self,
        path: &Path,
        reader: image::ImageReader<R>,
        format: image::ImageFormat,
        cancellation: Option<&pi_rs::CancellationToken>,
    ) -> Result<Value> {
        crate::image_profile::check_cancelled(cancellation)?;
        if self.unrestricted
            && let Kind::Read {
                auto_resize: true,
                profile,
                ..
            } = self.kind
        {
            let original_mime = format.to_mime_type();
            let profile = profile.unwrap_or_default();
            if !profile.valid() {
                return Err(Error::Config("invalid model image resize profile".into()));
            }
            let supported = matches!(
                original_mime,
                "image/png" | "image/jpeg" | "image/gif" | "image/webp"
            );
            let prepared = if supported {
                crate::image_profile::normalize_cancellable(reader, profile, cancellation)
            } else {
                let image = match crate::image_profile::decode_source_cancellable(
                    reader,
                    crate::image_profile::MAX_IMAGE_SOURCE_BYTES,
                    cancellation,
                ) {
                    Ok(image) => image,
                    Err(Error::Config(message))
                        if message.starts_with("cannot prepare model image:") =>
                    {
                        return Ok(image_omission(
                            original_mime,
                            "[Image omitted: could not be converted to a supported inline image format.]",
                        ));
                    }
                    Err(error) => return Err(error),
                };
                crate::image_profile::prepare_pixels_cancellable(image, profile, cancellation)
            };
            let prepared = match prepared {
                Ok(prepared) => prepared,
                Err(Error::Config(message))
                    if profile.valid()
                        && (message.starts_with("cannot prepare model image:")
                            || message == "image cannot fit the configured model size limit") =>
                {
                    return Ok(image_omission(
                        original_mime,
                        "[Image omitted: could not be resized below the inline image size limit.]",
                    ));
                }
                Err(error) => return Err(error),
            };
            crate::image_profile::check_cancelled(cancellation)?;
            let mut note = format!("Read image file [{}]", prepared.mime_type);
            if !supported {
                note.push_str(&format!(
                    "\n[Image converted from {original_mime} to {}.]",
                    prepared.mime_type
                ));
            }
            if prepared.source != prepared.output {
                let x_scale = format!("{:.2}", prepared.source.0 as f64 / prepared.output.0 as f64);
                let y_scale = format!("{:.2}", prepared.source.1 as f64 / prepared.output.1 as f64);
                let mapping = if x_scale == y_scale {
                    format!("Multiply coordinates by {x_scale}")
                } else {
                    format!("Multiply x coordinates by {x_scale} and y coordinates by {y_scale}")
                };
                note.push_str(&format!(
                    "\n[Image: original {}x{}, displayed at {}x{}. {mapping} to map to original image.]",
                    prepared.source.0, prepared.source.1, prepared.output.0, prepared.output.1
                ));
            }
            return Ok(json!({"content":[
                {"type":"text", "text":note},
                {"type":"image", "mimeType":prepared.mime_type, "data":base64::engine::general_purpose::STANDARD.encode(prepared.bytes)}
            ]}));
        }
        let (bytes, mime_type, source, output) = if matches!(
            self.kind,
            Kind::Read {
                auto_resize: false,
                ..
            }
        ) {
            let mime_type = format.to_mime_type();
            if !matches!(
                mime_type,
                "image/png" | "image/jpeg" | "image/gif" | "image/webp"
            ) {
                if self.unrestricted {
                    let png = match crate::image_profile::convert_to_png_cancellable(
                        reader,
                        MAX_ORIGINAL_IMAGE_BYTES,
                        cancellation,
                    ) {
                        Ok(png) => png,
                        Err(Error::Config(message))
                            if message.starts_with("cannot prepare model image:") =>
                        {
                            return Ok(image_omission(
                                mime_type,
                                "[Image omitted: could not be converted to a supported inline image format.]",
                            ));
                        }
                        Err(error) => return Err(error),
                    };
                    if png.len() > MAX_ORIGINAL_IMAGE_BYTES {
                        return Err(Error::Config(
                            "image exceeds the 6 MiB original image limit".into(),
                        ));
                    }
                    return Ok(json!({"content":[
                        {"type":"text", "text":format!("Read image file [image/png]\n[Image converted from {mime_type} to image/png.]")},
                        {"type":"image", "mimeType":"image/png", "data":base64::engine::general_purpose::STANDARD.encode(png)}
                    ]}));
                }
                return Err(Error::Config("unsupported image format".into()));
            }
            let mut bytes = Vec::new();
            reader
                .into_inner()
                .take((MAX_ORIGINAL_IMAGE_BYTES + 1) as u64)
                .read_to_end(&mut bytes)?;
            crate::image_profile::check_cancelled(cancellation)?;
            if bytes.len() > MAX_ORIGINAL_IMAGE_BYTES {
                return Err(Error::Config(
                    "image exceeds the 6 MiB original image limit".into(),
                ));
            }
            if self.unrestricted {
                return Ok(json!({"content":[
                    {"type":"text", "text":format!("Read image file [{mime_type}]")},
                    {"type":"image", "mimeType":mime_type, "data":base64::engine::general_purpose::STANDARD.encode(bytes)}
                ]}));
            }
            let dimensions = image::ImageReader::with_format(Cursor::new(&bytes), format)
                .into_dimensions()
                .map_err(|error| Error::Config(format!("cannot decode image: {error}")))?;
            crate::image_profile::check_cancelled(cancellation)?;
            (bytes, mime_type, dimensions, dimensions)
        } else if let Kind::Read {
            profile: Some(profile),
            ..
        } = self.kind
        {
            let prepared =
                crate::image_profile::normalize_cancellable(reader, profile, cancellation)?;
            (
                prepared.bytes,
                prepared.mime_type,
                prepared.source,
                prepared.output,
            )
        } else {
            let prepared = normalize_image_cancellable(reader, cancellation)?;
            (
                prepared.png,
                "image/png",
                (prepared.source_width, prepared.source_height),
                (prepared.width, prepared.height),
            )
        };
        crate::image_profile::check_cancelled(cancellation)?;
        let note = if self.unrestricted {
            format!("Read image file [{mime_type}]")
        } else {
            format!(
                "Read image {} ({}×{}, provided at {}×{})",
                path.display(),
                source.0,
                source.1,
                output.0,
                output.1
            )
        };
        Ok(json!({"content":[
            {"type":"text","text":note},
            {"type":"image","mimeType":mime_type,"data":base64::engine::general_purpose::STANDARD.encode(bytes)}
        ]}))
    }

    fn read(&self, args: &Value, cancellation: &pi_rs::CancellationToken) -> Result<Outcome> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let (spelling, requested) = self.existing_input(string(args, "path")?, cancellation)?;
        let display_path = spelling.as_str();
        let path = self.canonical_path(&requested)?;
        #[cfg(unix)]
        if self.unrestricted {
            use std::os::unix::ffi::OsStrExt;
            let access_path = std::ffi::CString::new(path.as_os_str().as_bytes())
                .map_err(|error| Error::Config(error.to_string()))?;
            if unsafe { libc::access(access_path.as_ptr(), libc::R_OK) } != 0 {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::EACCES) {
                    return Err(Error::Config(format!(
                        "EACCES: permission denied, access '{}'",
                        requested.display()
                    )));
                }
                return Err(error.into());
            }
            if path.is_dir() {
                return Err(Error::Config(
                    "EISDIR: illegal operation on a directory, read".into(),
                ));
            }
        }
        if let Some(data) = self.read_image_cancellable(&path, true, Some(cancellation))? {
            return Ok(self.image_outcome(data, self.unrestricted));
        }
        if self.unrestricted {
            return crate::text_page::read_pi(
                &path,
                display_path,
                args["offset"].as_f64().unwrap_or(1.0),
                args["limit"].as_f64(),
                cancellation,
            );
        }
        let offset = usize::try_from(args["offset"].as_u64().unwrap_or(1).saturating_sub(1))
            .unwrap_or(usize::MAX);
        let limit = args["limit"]
            .as_u64()
            .map(|limit| usize::try_from(limit).unwrap_or(usize::MAX));
        crate::text_page::read(&path, display_path, offset, limit, cancellation)
    }

    fn image_outcome(&self, mut data: Value, include_model_warning: bool) -> Outcome {
        if include_model_warning
            && let Kind::Read {
                unsupported_image_model: Some(model),
                ..
            } = &self.kind
        {
            match model {
                UnsupportedImageModel::Current(_) | UnsupportedImageModel::Selected(_) => {
                    let id = match model {
                        UnsupportedImageModel::Current(model) => model.snapshot().unsupported_model,
                        UnsupportedImageModel::Selected(id) => Some(id.clone()),
                        UnsupportedImageModel::Legacy => unreachable!(),
                    };
                    if data["content"]
                        .as_array()
                        .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "image"))
                        && let Some(id) = id
                    {
                        return Outcome::StructuredWithDetails {
                            data,
                            attachments: vec![],
                            details: json!({"imageUnsupportedByModel": id.as_ref()}),
                        };
                    }
                }
                UnsupportedImageModel::Legacy => {
                    if let Some(note) = data["content"][0]["text"].as_str() {
                        data["content"][0]["text"] = json!(format!(
                            "{note}\n[Current model does not support images. The image will be omitted from this request.]"
                        ));
                    }
                }
            }
        }
        Outcome::Structured {
            data,
            attachments: vec![],
        }
    }

    async fn invoke_local_mutation(
        &self,
        args: Value,
        parent_cancellation: &pi_rs::CancellationToken,
        observation: Option<(uuid::Uuid, EditDiffObserver)>,
    ) -> Result<Outcome> {
        let cancellation = parent_cancellation.child_token();
        let _cancel_on_drop = cancellation.clone().drop_guard();
        let tool = self.clone();
        let target = tool.local_mutation_path(&args)?;
        let paths = tool.local_mutation_paths(string(&args, "path")?, &target);
        let guard = MutationGuard::reserve_local(paths, &cancellation).await?;
        let (guard, exact) = if guard.deferred_spellings {
            let path = target.clone();
            // The probe owns its reservation until it returns, including on cancellation.
            let probe_token = cancellation.clone();
            let (guard, exact) = tokio::task::spawn_blocking(move || {
                check_mutation_cancelled(&probe_token)?;
                let exact = path.symlink_metadata().is_ok();
                check_mutation_cancelled(&probe_token)?;
                Ok::<_, Error>((guard, exact))
            })
            .await
            .map_err(|error| Error::Config(error.to_string()))??;
            if !exact {
                guard.turn.wait(&cancellation).await?;
            }
            (guard, exact)
        } else {
            (guard, false)
        };
        let (outcome, digests) = tokio::task::spawn_blocking(move || {
            // Keep our place until the filesystem work ends, even if the caller goes away.
            let _guard = guard;
            let mut digests = None;
            let outcome = match tool.kind {
                Kind::Write => tool
                    .write_cancellable(&args, &target, &cancellation)
                    .map(Outcome::Succeeded),
                Kind::Edit(_) => tool.edit_cancellable(
                    args,
                    &cancellation,
                    exact.then_some(target.as_path()),
                    |path, full_diff, display, patch| {
                        if observation.is_some() && !full_diff.is_empty() {
                            digests = Some((
                                edit_diff_sha256(full_diff),
                                edit_diff_sha256(display),
                                redundant_edit_patch_digest(path, full_diff, display, patch),
                            ));
                        }
                    },
                ),
                _ => unreachable!("only local mutations use the mutation queue"),
            }?;
            Ok::<_, Error>((outcome, digests))
        })
        .await
        .map_err(|error| Error::Config(error.to_string()))??;
        // Notify the host in the caller's task only after a successful write.
        if let (Some((operation, observe)), Some((full_diff, display, patch))) =
            (observation, digests)
        {
            observe(operation, &full_diff, &display, patch.as_deref());
        }
        Ok(outcome)
    }

    fn local_mutation_path(&self, args: &Value) -> Result<PathBuf> {
        let writing = matches!(self.kind, Kind::Write);
        if writing {
            let content = string(args, "content")?;
            if !self.unrestricted && content.len() as u64 > MAX_FILE_BYTES {
                return Err(Error::Config("content exceeds 4 MiB".into()));
            }
        }
        let input = crate::coding_paths::normalize(string(args, "path")?)?;
        let target = crate::coding_paths::resolve(&self.root, &input);
        if !self.unrestricted {
            let traverses_parent = input.components().any(|part| part == Component::ParentDir);
            if writing && (traverses_parent || !target.starts_with(&self.root)) {
                return Err(Error::Config("path is outside the workspace".into()));
            }
            if traverses_parent {
                return Err(Error::Config("parent traversal is not supported".into()));
            }
        }
        Ok(target)
    }

    fn local_mutation_paths(&self, requested: &str, target: &Path) -> Vec<PathBuf> {
        let mut places = vec![target.to_owned()];
        if matches!(self.kind, Kind::Edit(_)) {
            // Include every place before the lookup, which may see files created by an earlier write.
            for spelling in pi_rs_file_url::tool_spellings(requested)
                .into_iter()
                .skip(1)
            {
                // Resolve errors in lookup order, only if we need this spelling.
                if let Ok(input) = crate::coding_paths::normalize(&spelling) {
                    let path = crate::coding_paths::resolve(&self.root, &input);
                    if !places.contains(&path) {
                        places.push(path);
                    }
                }
            }
        }
        places
    }

    #[cfg(test)]
    fn write(&self, args: &Value) -> Result<String> {
        let target = self.local_mutation_path(args)?;
        self.write_cancellable(args, &target, &pi_rs::CancellationToken::new())
    }

    fn write_cancellable(
        &self,
        args: &Value,
        target: &Path,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<String> {
        check_mutation_cancelled(cancellation)?;
        let content = string(args, "content")?;
        let display_path = string(args, "path")?;
        // Validate each existing ancestor before creating any missing directory.
        let parent = target
            .parent()
            .ok_or_else(|| Error::Config("file needs a parent".into()))?;
        let mut ancestor = parent;
        while !ancestor.exists() {
            ancestor = ancestor
                .parent()
                .ok_or_else(|| Error::Config("invalid parent".into()))?;
        }
        self.canonical_path(ancestor)?;
        check_mutation_cancelled(cancellation)?;
        std::fs::create_dir_all(parent).map_err(|error| {
            if self.unrestricted && cfg!(unix) {
                local_write_mkdir_error(error, parent)
            } else {
                error.into()
            }
        })?;
        let parent = self.canonical_path(parent)?;
        let mut destination = parent.join(
            target
                .file_name()
                .ok_or_else(|| Error::Config("file name missing".into()))?,
        );
        if destination.symlink_metadata().is_ok() {
            let existing = self.canonical_path(&destination)?;
            if !existing.is_file() {
                if self.unrestricted && cfg!(unix) && existing.is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::IsADirectory,
                        format!(
                            "EISDIR: illegal operation on a directory, open '{}'",
                            target.display()
                        ),
                    )
                    .into());
                }
                return Err(Error::Config("expected a regular file".into()));
            }
            destination = existing;
        }
        let _lock = mutation_lock(&destination, cancellation)?;
        check_mutation_cancelled(cancellation)?;
        atomic_write(&destination, content.as_bytes(), cancellation)?;
        check_mutation_cancelled(cancellation)?;
        Ok(format!("Successfully wrote to {display_path}"))
    }

    async fn invoke_edit(
        &self,
        args: Value,
        context: ToolContext,
        observer: Option<EditDiffObserver>,
    ) -> Outcome {
        let observation = observer.map(|observe| (context.operation_id, observe));
        match self
            .invoke_local_mutation(args, &context.cancellation, observation)
            .await
        {
            Ok(outcome) => outcome,
            Err(Error::Cancelled) => Outcome::Failed("Operation aborted".into()),
            Err(error) => Outcome::Failed(edit_error_text(error)),
        }
    }

    #[cfg(test)]
    fn edit(&self, args: &Value) -> Result<Outcome> {
        self.local_mutation_path(args)?;
        self.edit_cancellable(
            args.clone(),
            &pi_rs::CancellationToken::new(),
            None,
            |_, _, _, _| {},
        )
    }

    fn edit_access_error(&self, error: Error, display_path: &str) -> Error {
        match error {
            #[cfg(unix)]
            Error::Io(cause) if self.unrestricted => unix_edit_access_error(cause, display_path),
            #[cfg(windows)]
            Error::Io(cause) if self.unrestricted => windows_edit_access_error(cause, display_path),
            Error::Io(ref cause)
                if self.unrestricted && cause.kind() == std::io::ErrorKind::NotFound =>
            {
                Error::Config(format!(
                    "Could not edit file: {display_path}. Error code: ENOENT."
                ))
            }
            error => error,
        }
    }

    fn edit_path(
        &self,
        requested: &str,
        cancellation: Option<&pi_rs::CancellationToken>,
        exact: Option<&Path>,
    ) -> Result<(String, PathBuf)> {
        let (display, selected) = match exact {
            Some(path) => (requested.to_owned(), path.to_owned()),
            None => crate::coding_paths::lookup(
                &self.root,
                requested,
                cancellation,
                crate::coding_paths::Probe::File,
            )
            .map_err(|error| self.edit_access_error(error, requested))?,
        };
        if let Some(cancellation) = cancellation {
            check_mutation_cancelled(cancellation)?;
        }
        let path = self
            .canonical_path(&selected)
            .map_err(|error| self.edit_access_error(error, &display))?;
        Ok((display, path))
    }

    fn edit_cancellable(
        &self,
        mut args: Value,
        cancellation: &pi_rs::CancellationToken,
        exact: Option<&Path>,
        observe_diff: impl FnOnce(&str, &str, &str, &str),
    ) -> Result<Outcome> {
        check_mutation_cancelled(cancellation)?;
        let (display_path, path) =
            self.edit_path(string(&args, "path")?, Some(cancellation), exact)?;
        let _lock = mutation_lock(&path, cancellation)?;
        check_mutation_cancelled(cancellation)?;
        #[cfg(unix)]
        if self.unrestricted {
            local_edit_access(&path)
                .map_err(|error| unix_edit_access_error(error, &display_path))?;
        }
        #[cfg(windows)]
        if self.unrestricted {
            let metadata = std::fs::metadata(&path)
                .map_err(|error| windows_edit_access_error(error, &display_path))?;
            if metadata.permissions().readonly() {
                return Err(Error::Config(format!(
                    "Could not edit file: {display_path}. Error code: EPERM."
                )));
            }
        }
        let original = self.text(&path)?;
        args["path"] = json!(&display_path);
        let (output, count) = crate::text_edit::apply(&original, &args)?;
        if !self.unrestricted && output.len() as u64 > MAX_FILE_BYTES {
            return Err(Error::Config("edited file exceeds 4 MiB".into()));
        }
        let outcome = edit_success(
            &display_path,
            &original,
            &output,
            count,
            |full, display, patch| {
                observe_diff(&display_path, full, display, patch);
            },
        );
        if self.text(&path)? != original {
            return Err(Error::Config(
                "file changed while preparing edits; read it again".into(),
            ));
        }
        check_mutation_cancelled(cancellation)?;
        atomic_write(&path, output.as_bytes(), cancellation)?;
        check_mutation_cancelled(cancellation)?;
        Ok(outcome)
    }

    fn list(&self, args: &Value, cancellation: &pi_rs::CancellationToken) -> Result<Outcome> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let requested_path = args["path"].as_str().unwrap_or(".");
        let (_, requested) = self.existing_input(requested_path, cancellation)?;
        let path = self.canonical_path(&requested)?;
        let numeric_limit = local_numeric_limit(args, 500.0).floor().max(1.0);
        let limit = args["limit"].as_u64().unwrap_or(500).min(100_000) as usize;
        if !path.is_dir() {
            return Err(Error::Config(format!(
                "Not a directory: {}",
                requested.display()
            )));
        }
        let directory = std::fs::read_dir(&path)
            .map_err(|error| directory_read_error(error, &requested, self.unrestricted))?;
        let mut entries = Vec::new();
        for entry in directory {
            if cancellation.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let entry = entry
                .map_err(|error| directory_read_error(error, &requested, self.unrestricted))?;
            let name = entry.file_name();
            let folded = name.to_string_lossy().to_lowercase();
            entries.push((name, folded, entry));
        }
        let locale = crate::locale::select(|key| std::env::var(key).ok());
        let collator = crate::locale::collator(&locale).map_err(|error| {
            Error::Config(format!("Cannot initialize directory collation: {error}"))
        })?;
        // Node's Unix readdir starts in raw filename order. Pi's stable locale
        // sort keeps that order for ties. On Windows readdir keeps scan order.
        sort_local_ls_entries(&mut entries, &collator, self.unrestricted && cfg!(unix));
        let mut listing = crate::tool_output::Listing::new();
        let mut result_count = 0usize;
        let mut entry_limit_reached = false;
        for (name, _, entry) in entries {
            if cancellation.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if if self.unrestricted {
                (result_count as f64) >= numeric_limit
            } else {
                result_count >= limit
            } {
                entry_limit_reached = true;
                break;
            }
            if let Ok(metadata) = std::fs::metadata(entry.path()) {
                listing.push(&format!(
                    "{}{}",
                    name.to_string_lossy(),
                    if metadata.is_dir() { "/" } else { "" }
                ));
                result_count += 1;
            }
        }
        if result_count == 0 {
            return Ok(Outcome::Succeeded("(empty directory)".into()));
        }
        let mut details = Map::new();
        let mut notices = Vec::new();
        if entry_limit_reached {
            if self.unrestricted {
                details.insert("entryLimitReached".into(), json!(numeric_limit));
                notices.push(format!(
                    "{} entries limit reached. Use limit={} for more",
                    js_number(numeric_limit),
                    js_number(numeric_limit * 2.0)
                ));
            } else {
                details.insert("entryLimitReached".into(), json!(limit));
                notices.push(format!(
                    "{limit} entries limit reached. Use limit={} for more",
                    limit.saturating_mul(2)
                ));
            }
        }
        Ok(listing.finish(details, notices))
    }

    fn search(&self, args: &Value, cancellation: &pi_rs::CancellationToken) -> Result<Outcome> {
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let is_find = matches!(self.kind, Kind::Find);
        let numeric_find_limit = local_numeric_limit(args, 1000.0).floor().max(1.0);
        // fd parses its arguments before checking the search path.
        let unrestricted_find_limit = if is_find && self.unrestricted {
            match fd_numeric_limit(numeric_find_limit + 1.0) {
                Ok(limit) => Some(limit),
                Err(output) => return Ok(pi_tool_failure(output)),
            }
        } else {
            None
        };
        let requested_path = args["path"].as_str().unwrap_or(".");
        let (_, requested) = self.existing_input(requested_path, cancellation)?;
        let base = if is_find && self.unrestricted {
            requested
                .canonicalize()
                .ok()
                .filter(|path| path.is_dir())
                .ok_or_else(|| Error::Config(format!(
                    "[fd error]: Search path {requested:?} is not a directory.\n[fd error]: No valid search paths given."
                )))?
        } else {
            self.canonical_path(&requested)?
        };
        // Keep the matched name when following a symlink for single-file grep.
        let grep_file_name = if !is_find && base.is_file() {
            requested
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
        } else {
            None
        };
        let requested_limit = args["limit"]
            .as_u64()
            .unwrap_or(if is_find { 1000 } else { 100 });
        let limit = unrestricted_find_limit.unwrap_or_else(|| {
            let limit = if self.unrestricted {
                requested_limit
            } else {
                requested_limit.min(100_000)
            };
            usize::try_from(limit).unwrap_or(usize::MAX)
        });
        let limit = if is_find { limit } else { limit.max(1) };
        let pattern = string(args, "pattern")?;
        let windows_pattern =
            (is_find && self.unrestricted && cfg!(windows)).then(|| pattern.replace('\\', "/"));
        let pattern = windows_pattern.as_deref().unwrap_or(pattern);
        let pattern = if is_find && self.unrestricted {
            pattern.trim_start_matches("./")
        } else {
            pattern
        };
        let is_path_pattern = pattern.contains('/');
        let relative_find_pattern =
            self.unrestricted && is_path_pattern && !Path::new(pattern).has_root();
        // fd treats an empty pattern as a search with no pattern filter.
        let glob = if is_find && (!self.unrestricted || !pattern.is_empty()) {
            let pattern = if !self.unrestricted
                && is_path_pattern
                && !pattern.starts_with('/')
                && !pattern.starts_with("**/")
            {
                format!("**/{pattern}")
            } else {
                pattern.to_owned()
            };
            Some(
                globset::GlobBuilder::new(&pattern)
                    .case_insensitive(!pattern.chars().any(char::is_uppercase))
                    .literal_separator(true)
                    .build()
                    .map_err(|error| {
                        Error::Config(if self.unrestricted {
                            format!("[fd error]: {error}")
                        } else {
                            error.to_string()
                        })
                    })?
                    .compile_matcher(),
            )
        } else {
            None
        };
        let grep_glob = (!is_find).then(|| args["glob"].as_str()).flatten();
        let overrides = if self.unrestricted
            && let Some(glob) = grep_glob.filter(|glob| !glob.is_empty())
        {
            // Ripgrep builds its glob filter before compiling the regex.
            let root = if grep_file_name.is_some() {
                Path::new(".")
            } else {
                &base
            };
            Some(grep_glob_overrides(root, glob, true)?)
        } else {
            None
        };
        let mut grep = if is_find {
            None
        } else {
            let grep = crate::file_search::Grep::new(args, limit).map_err(|error| match error {
                Error::Config(message)
                    if self.unrestricted && message.starts_with("regex parse error:") =>
                {
                    let advice = if message.contains("look-around")
                        || message.contains("backreferences")
                    {
                        "\n\nConsider enabling PCRE2 with the --pcre2 flag, which can handle backreferences\nand look-around."
                    } else {
                        ""
                    };
                    Error::Config(format!("rg: {message}{advice}"))
                }
                error => error,
            })?;
            let grep = if self.unrestricted {
                grep.with_numeric_limit(args["limit"].as_f64().unwrap_or(100.0))
            } else {
                grep
            };
            Some(if base.is_file() {
                grep.with_explicit_file()
            } else {
                grep
            })
        };
        let mut results = Vec::new();
        let mut find_count = 0usize;
        let mut find_listing = crate::tool_output::Listing::new();
        let mut find_line_count = 0usize;
        let mut find_limit_exceeded = false;
        let mut walker = ignore::WalkBuilder::new(&base);
        walker.hidden(false);
        if is_find {
            if !base.is_dir() {
                return Err(Error::Config(format!(
                    "Not a directory: {}",
                    base.display()
                )));
            }
            let inside_git = base.ancestors().any(|path| path.join(".git").exists());
            walker
                .require_git(inside_git)
                .add_custom_ignore_filename(".fdignore")
                .filter_entry(|entry| {
                    entry.depth() == 0
                        || entry.file_name() != ".git"
                        || !entry.file_type().is_some_and(|kind| kind.is_dir())
                })
                // ignore's serial sorted walker visits each parent before its
                // children and sorts siblings by Path::cmp. Path ordering is
                // component-wise, so all descendants of a sibling precede the
                // next sibling: this is the same global order as sorting the
                // selected full paths afterwards.
                .sort_by_file_path(std::path::Path::cmp);
        } else if let Some(overrides) = overrides {
            walker.overrides(overrides);
        } else if !self.unrestricted
            && let Some(glob) = grep_glob
        {
            walker.overrides(grep_glob_overrides(&self.root, glob, false)?);
        }
        let mut find_error = None;
        'entries: for entry in walker.build() {
            if cancellation.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if is_find => {
                    // fd can return useful matches alongside a traversal error.
                    // Preserve the error only if no matching path is produced.
                    find_error.get_or_insert_with(|| error.to_string());
                    continue;
                }
                Err(error) => return Err(Error::Config(error.to_string())),
            };
            if (is_find && entry.depth() == 0)
                || (!is_find && !entry.file_type().is_some_and(|kind| kind.is_file()))
            {
                continue;
            }
            let relative = entry
                .path()
                .strip_prefix(&base)
                .ok()
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new(entry.file_name()));
            let match_path = if relative_find_pattern {
                relative
            } else if is_path_pattern {
                entry.path()
            } else {
                Path::new(entry.file_name())
            };
            if glob.as_ref().is_some_and(|glob| !glob.is_match(match_path)) {
                continue;
            }
            if let Some(grep) = &mut grep {
                let display = grep_file_name.as_deref().map_or_else(
                    || {
                        let relative = relative.to_string_lossy();
                        if self.unrestricted && relative.starts_with("..") {
                            entry.file_name().to_string_lossy().into_owned().into()
                        } else if self.unrestricted || cfg!(windows) {
                            std::borrow::Cow::Owned(relative.replace('\\', "/"))
                        } else {
                            relative
                        }
                    },
                    std::borrow::Cow::from,
                );
                if !grep.search(entry.path(), &display, cancellation)? {
                    break;
                }
            } else {
                let is_directory = entry.file_type().is_some_and(|kind| kind.is_dir());
                if self.unrestricted {
                    for line in find_pi_lines(&base, entry.path(), is_directory) {
                        if find_line_count as f64 >= numeric_find_limit {
                            find_limit_exceeded = true;
                            break 'entries;
                        }
                        find_listing.push(&line);
                        find_line_count += 1;
                    }
                } else {
                    let mut path = relative
                        .to_string_lossy()
                        .replace(std::path::MAIN_SEPARATOR, "/");
                    if is_directory {
                        path.push('/');
                    }
                    results.push(path);
                }
                find_count += 1;
                if find_count >= limit {
                    break;
                }
            }
        }
        if cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if is_find && self.unrestricted {
            if find_line_count == 0 {
                if let Some(error) = find_error {
                    return Err(Error::Config(error));
                }
                return Ok(Outcome::Succeeded("No files found matching pattern".into()));
            }
            let mut details = Map::new();
            let mut notices = Vec::new();
            if find_limit_exceeded {
                details.insert("resultLimitReached".into(), json!(numeric_find_limit));
                notices.push(format!(
                    "{} results limit reached. Use limit={} for more, or refine pattern",
                    js_number(numeric_find_limit),
                    js_number(numeric_find_limit * 2.0)
                ));
            }
            return Ok(find_listing.finish(details, notices));
        }
        Ok(match grep {
            Some(grep) => grep.finish(),
            None => {
                if results.is_empty() {
                    if let Some(error) = find_error {
                        return Err(Error::Config(error));
                    }
                    return Ok(Outcome::Succeeded("No files found matching pattern".into()));
                }
                if !self.unrestricted {
                    results.sort();
                }
                let mut details = Map::new();
                let mut notices = Vec::new();
                if results.len() >= limit {
                    details.insert("resultLimitReached".into(), json!(limit));
                    notices.push(format!(
                        "{limit} results limit reached. Use limit={} for more, or refine pattern",
                        limit.saturating_mul(2)
                    ));
                }
                crate::tool_output::listing(results.join("\n"), details, notices)
            }
        })
    }

    #[cfg(test)]
    async fn bash(&self, args: &Value, cancellation: &pi_rs::CancellationToken) -> Outcome {
        self.bash_with_host(args, cancellation, None).await
    }

    async fn bash_with_host(
        &self,
        args: &Value,
        cancellation: &pi_rs::CancellationToken,
        host: Option<Arc<dyn ToolHost>>,
    ) -> Outcome {
        let result = match self.shell_with_host(args, cancellation, host).await {
            Ok(result) => result,
            Err(Error::Config(message)) if self.unrestricted => return Outcome::Failed(message),
            Err(error) => return Outcome::Failed(error.to_string()),
        };
        if !self.unrestricted {
            let output = format!("{}\nExit status: {}", result.output.display, result.status);
            return if result.status.success() {
                Outcome::Succeeded(output)
            } else {
                Outcome::Failed(Error::Config(output).to_string())
            };
        }
        shell_outcome(result.output, exit_code(result.status), result.elapsed)
    }

    #[cfg(test)]
    async fn shell(
        &self,
        args: &Value,
        cancellation: &pi_rs::CancellationToken,
    ) -> Result<ShellResult> {
        self.shell_with_host(args, cancellation, None).await
    }
    async fn shell_with_host(
        &self,
        args: &Value,
        cancellation: &pi_rs::CancellationToken,
        host: Option<Arc<dyn ToolHost>>,
    ) -> Result<ShellResult> {
        if cancellation.is_cancelled() {
            return if self.unrestricted {
                Err(Error::Config("Command aborted".into()))
            } else {
                Err(Error::Cancelled)
            };
        }
        let result = self
            .shell_stream(args, cancellation, &mut |_| {}, false, host)
            .await?;
        if result.timed_out {
            let seconds = if self.unrestricted {
                js_number(args["timeout"].as_f64().expect("validated timeout"))
            } else {
                shell_timeout(args, false)?
                    .expect("elapsed timeout")
                    .as_secs_f64()
                    .to_string()
            };
            let status = format!("Command timed out after {seconds} seconds");
            return Err(Error::Config(shell_status(
                &result.output.display,
                &append_shell_exit_status(status, result.exit_before_timeout),
            )));
        }
        if result.cancelled {
            return Err(Error::Config(shell_status(
                &result.output.display,
                "Command aborted",
            )));
        }
        Ok(result)
    }
    async fn shell_stream(
        &self,
        args: &Value,
        cancellation: &pi_rs::CancellationToken,
        progress: &mut (dyn FnMut(&str) + Send),
        sanitize_user_output: bool,
        host: Option<Arc<dyn ToolHost>>,
    ) -> Result<ShellResult> {
        let started = std::time::Instant::now();
        let timeout = shell_timeout(args, self.unrestricted && !sanitize_user_output)?;
        let crate::shell_config::Launch {
            mut command,
            input,
            cwd,
        } = self.shell.launch(
            &self.root,
            matches!(self.kind, Kind::PowerShell),
            self.unrestricted,
            string(args, "command")?,
            !sanitize_user_output,
        )?;
        if self.unrestricted && !sanitize_user_output {
            let shell_name = if matches!(self.kind, Kind::PowerShell) {
                "PowerShell"
            } else {
                "bash"
            };
            check_local_shell_cwd(&cwd, shell_name, cancellation)
                .await
                .map_err(|error| match error {
                    Error::Cancelled => Error::Config("Command aborted".into()),
                    error => error,
                })?;
        }
        command
            .current_dir(cwd)
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);
        let mut process = ProcessGroup::spawn(command)?;
        let spawned_at = tokio::time::Instant::now();
        let input_task = input.map(|input| {
            let mut stdin = process.stdin();
            tokio::spawn(async move {
                let _ = stdin.write_all(input.as_bytes()).await;
            })
        });
        let mut stdout = process.stdout();
        let mut stderr = process.stderr();
        let deadline = async {
            match timeout {
                Some(timeout) => tokio::time::sleep(timeout).await,
                None => std::future::pending().await,
            }
        };
        tokio::pin!(deadline);
        let mut output = if sanitize_user_output {
            crate::shell_output::Accumulator::for_user_shell()
        } else {
            crate::shell_output::Accumulator::default()
        };
        let progress_forwarder = host.filter(|host| host.supports_progress()).map(|host| {
            let (sender, mut receiver) = tokio::sync::watch::channel::<Option<Value>>(None);
            let worker = tokio::spawn(async move {
                let _ = host.report_progress(json!({"content":[]})).await;
                while receiver.changed().await.is_ok() {
                    throttle_progress(&receiver).await;
                    let value = receiver.borrow_and_update().clone();
                    if let Some(value) = value {
                        let _ = host.report_progress(value).await;
                    }
                }
            });
            (sender, worker)
        });
        let mut stdout_open = true;
        let mut stderr_open = true;
        let mut shell_exit = None;
        let mut stdout_chunk = [0; 8192];
        let mut stderr_chunk = [0; 8192];
        let mut drain_deadline = None;
        let mut drain_max = None;
        let mut cancelled = false;
        let mut timed_out = false;
        let mut exit_before_timeout = None;
        #[cfg(all(test, unix))]
        let mut drain_reason = "pipes closed";
        let mut stdout_text = ShellStream::default();
        let mut stderr_text = ShellStream::default();
        let mut stdout_filter = UserShellFilter::default();
        while shell_exit.is_none() || stdout_open || stderr_open {
            tokio::select! {
                _ = cancellation.cancelled(), if !cancelled => {
                    cancelled = true;
                    process.terminate();
                    if shell_exit.is_some() {
                        drain_deadline = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_IDLE);
                    }
                }
                _ = &mut deadline, if !cancelled => {
                    timed_out = true;
                    cancelled = true;
                    // Pi captures its exit event before the deadline callback.
                    // Only describe inherited pipes when the exit was observed
                    // and the output loop was still draining at the deadline.
                    exit_before_timeout = shell_exit.filter(|_| stdout_open || stderr_open);
                    process.terminate();
                    if shell_exit.is_some() {
                        drain_deadline = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_IDLE);
                    }
                }
                result = process.wait(), if shell_exit.is_none() => {
                    shell_exit = Some((result?, spawned_at.elapsed()));
                    process.finished = true;
                    // Descendants may retain inherited pipes after the shell exits.
                    drain_deadline = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_IDLE);
                    drain_max = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_MAX);
                }
                count = stdout.read(&mut stdout_chunk), if stdout_open => {
                    let count = count?;
                    stdout_open = count != 0;
                    if count != 0 && shell_exit.is_some() && !cancelled {
                        drain_deadline = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_IDLE);
                    }
                    if sanitize_user_output {
                        output.record_raw_bytes(count);
                        let mut clean = String::new();
                        stdout_text.push(&stdout_chunk[..count], &mut |text| clean.push_str(&stdout_filter.filter(text)));
                        if !clean.is_empty() {
                            progress(&clean);
                            output.append(clean.as_bytes());
                        }
                    } else {
                        output.append(&stdout_chunk[..count]);
                        stdout_text.push(&stdout_chunk[..count], progress);
                    }
                    if count != 0 && let Some((sender, _)) = &progress_forwarder {
                        let _ = sender.send_replace(Some(output.partial_result()));
                    }
                }
                count = stderr.read(&mut stderr_chunk), if stderr_open => {
                    let count = count?;
                    stderr_open = count != 0;
                    if count != 0 && shell_exit.is_some() && !cancelled {
                        drain_deadline = Some(tokio::time::Instant::now() + SHELL_POST_EXIT_IDLE);
                    }
                    if sanitize_user_output {
                        output.record_raw_bytes(count);
                        let mut clean = String::new();
                        stdout_text.push(&stderr_chunk[..count], &mut |text| clean.push_str(&stdout_filter.filter(text)));
                        if !clean.is_empty() {
                            progress(&clean);
                            output.append(clean.as_bytes());
                        }
                    } else {
                        output.append(&stderr_chunk[..count]);
                        stderr_text.push(&stderr_chunk[..count], progress);
                    }
                    if count != 0 && let Some((sender, _)) = &progress_forwarder {
                        let _ = sender.send_replace(Some(output.partial_result()));
                    }
                }
                _ = async {
                    match drain_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    #[cfg(all(test, unix))] { drain_reason = "idle deadline"; }
                    break;
                },
                _ = async {
                    match drain_max {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    #[cfg(all(test, unix))] { drain_reason = "maximum deadline"; }
                    break;
                },
            }
        }
        if let Some(input_task) = input_task {
            input_task.abort();
        }
        if sanitize_user_output {
            let mut remaining = String::new();
            stdout_text.finish(&mut |text| remaining.push_str(&stdout_filter.filter(text)));
            remaining.push_str(&stdout_filter.finish());
            if !remaining.is_empty() {
                progress(&remaining);
                output.append(remaining.as_bytes());
            }
        } else {
            stdout_text.finish(progress);
            stderr_text.finish(progress);
        }
        if let Some((sender, mut worker)) = progress_forwarder {
            drop(sender);
            if tokio::time::timeout(Duration::from_secs(1), &mut worker)
                .await
                .is_err()
            {
                worker.abort();
            }
        }
        let (status, _) = shell_exit.expect("shell status observed");
        Ok(ShellResult {
            cancelled,
            timed_out,
            exit_before_timeout,
            output: output.finish(),
            status,
            elapsed: started.elapsed().as_secs_f64(),
            #[cfg(all(test, unix))]
            drain_reason,
        })
    }
}

pub struct PreparedImage {
    pub png: Vec<u8>,
    pub source_width: u32,
    pub source_height: u32,
    pub width: u32,
    pub height: u32,
}
/// Normalize supported image readers under the shared decoding and output limits.
pub fn normalize_image<R: std::io::BufRead + std::io::Seek>(
    reader: image::ImageReader<R>,
) -> Result<PreparedImage> {
    normalize_image_cancellable(reader, None)
}

fn normalize_image_cancellable<R: std::io::BufRead + std::io::Seek>(
    mut reader: image::ImageReader<R>,
    cancellation: Option<&pi_rs::CancellationToken>,
) -> Result<PreparedImage> {
    crate::image_profile::check_cancelled(cancellation)?;
    let mut limits = image::Limits::default();
    limits.max_alloc = Some(128 * 1024 * 1024);
    reader.limits(limits);
    let original = reader.decode();
    crate::image_profile::check_cancelled(cancellation)?;
    let original =
        original.map_err(|error| Error::Config(format!("cannot decode image: {error}")))?;
    prepare_image_with_resize_cancellable(original, true, cancellation)
}

/// Normalize a decoded image under the same limits as file and clipboard input.
pub fn prepare_image(original: image::DynamicImage) -> Result<PreparedImage> {
    prepare_image_with_resize(original, true)
}

/// Encode clipboard pixels with or without resizing.
pub fn prepare_image_with_resize(
    original: image::DynamicImage,
    resize: bool,
) -> Result<PreparedImage> {
    prepare_image_with_resize_cancellable(original, resize, None)
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum ImageCheckpoint {
    Thumbnail,
    Png,
}

#[cfg(test)]
thread_local! {
    static IMAGE_CANCEL_AT: std::cell::RefCell<Option<(ImageCheckpoint, pi_rs::CancellationToken)>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn cancel_at_image_checkpoint(checkpoint: ImageCheckpoint) {
    IMAGE_CANCEL_AT.with(|slot| {
        let pending = slot.borrow_mut().take();
        if let Some((target, token)) = pending {
            if target == checkpoint {
                token.cancel();
            } else {
                *slot.borrow_mut() = Some((target, token));
            }
        }
    });
}

fn prepare_image_with_resize_cancellable(
    original: image::DynamicImage,
    resize: bool,
    cancellation: Option<&pi_rs::CancellationToken>,
) -> Result<PreparedImage> {
    crate::image_profile::check_cancelled(cancellation)?;
    let source_width = original.width();
    let source_height = original.height();
    let mut resized = if resize && (source_width > 2000 || source_height > 2000) {
        original.thumbnail(2000, 2000)
    } else {
        original
    };
    #[cfg(test)]
    cancel_at_image_checkpoint(ImageCheckpoint::Thumbnail);
    crate::image_profile::check_cancelled(cancellation)?;
    let limit = if resize {
        512 * 1024
    } else {
        MAX_ORIGINAL_IMAGE_BYTES
    };
    let mut png = Vec::new();
    loop {
        png.clear();
        crate::image_profile::check_cancelled(cancellation)?;
        let encoded = resized.write_to(&mut Cursor::new(&mut png), image::ImageFormat::Png);
        #[cfg(test)]
        cancel_at_image_checkpoint(ImageCheckpoint::Png);
        crate::image_profile::check_cancelled(cancellation)?;
        encoded.map_err(|error| Error::Config(error.to_string()))?;
        if png.len() <= limit {
            break;
        }
        if !resize {
            return Err(Error::Config(
                "image exceeds the 6 MiB original image limit".into(),
            ));
        }
        let width = (resized.width() * 3 / 4).max(1);
        let height = (resized.height() * 3 / 4).max(1);
        if width == resized.width() && height == resized.height() {
            return Err(Error::Config("image cannot fit the output limit".into()));
        }
        resized = resized.thumbnail(width, height);
        crate::image_profile::check_cancelled(cancellation)?;
    }
    Ok(PreparedImage {
        png,
        source_width,
        source_height,
        width: resized.width(),
        height: resized.height(),
    })
}

struct ShellResult {
    cancelled: bool,
    timed_out: bool,
    exit_before_timeout: Option<(std::process::ExitStatus, Duration)>,
    output: crate::shell_output::Output,
    status: std::process::ExitStatus,
    elapsed: f64,
    #[cfg(all(test, unix))]
    drain_reason: &'static str,
}

struct UserShellFilter {
    pending: String,
    at_start: bool,
}

impl Default for UserShellFilter {
    fn default() -> Self {
        Self {
            pending: String::new(),
            at_start: true,
        }
    }
}

impl UserShellFilter {
    fn filter(&mut self, text: &str) -> String {
        let text = if self.at_start && !text.is_empty() {
            self.at_start = false;
            text.strip_prefix('\u{feff}').unwrap_or(text)
        } else {
            text
        };
        static PENDING: std::sync::OnceLock<fancy_regex::Regex> = std::sync::OnceLock::new();
        let value = format!("{}{text}", self.pending);
        self.pending.clear();
        if value.contains(['\u{1b}', '\u{9b}']) {
            let mut units = 0;
            let mut window = value.len();
            for (index, ch) in value.char_indices().rev() {
                if units + ch.len_utf16() > 256 {
                    break;
                }
                units += ch.len_utf16();
                window = index;
            }
            let pending = PENDING.get_or_init(|| fancy_regex::Regex::new(
                r"(?:\x1b\](?:[^\x07\u009c\x1b]|\x1b(?!\\))*|(?:(?:\x1b\[|\u009b)[<=>]|[\x1b\u009b][\[\]()#;?]*)(?:[0-9]{1,4}(?:[;:][0-9]{0,4})*)?)$"
            ).expect("valid ANSI suffix pattern"));
            if let Ok(Some(found)) = pending.find(&value[window..]) {
                let start = window + found.start();
                self.pending.push_str(&value[start..]);
                return sanitize_user_shell_text(&value[..start]);
            }
        }
        sanitize_user_shell_text(&value)
    }

    fn finish(&mut self) -> String {
        sanitize_user_shell_text(&std::mem::take(&mut self.pending))
    }
}

// ANSI patterns follow Pi's ansi-regex-based implementation, MIT-licensed by Sindre Sorhus.
fn sanitize_user_shell_text(text: &str) -> String {
    static ANSI: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let ansi = ANSI.get_or_init(|| regex::Regex::new(
        r"(?:\x1b\][\s\S]*?(?:\x07|\x1b\\|\u009c))|(?:(?:\x1b\[|\u009b)[<=>]|[\x1b\u009b][\[\]()#;?]*)(?:[0-9]{1,4}(?:[;:][0-9]{0,4})*)?[0-9A-PR-TZcf-nq-uy=><~]"
    ).expect("valid ANSI pattern"));
    ansi.replace_all(text, "")
        .chars()
        .filter(
            |ch| !matches!(*ch, '\u{0}'..='\u{8}' | '\u{b}'..='\u{1f}' | '\u{fff9}'..='\u{fffb}'),
        )
        .collect()
}

#[derive(Default)]
struct ShellStream(Vec<u8>);
impl ShellStream {
    fn push(&mut self, bytes: &[u8], progress: &mut (dyn FnMut(&str) + Send)) {
        self.0.extend_from_slice(bytes);
        while !self.0.is_empty() {
            let (valid, invalid) = match std::str::from_utf8(&self.0) {
                Ok(text) => {
                    progress(text);
                    self.0.clear();
                    return;
                }
                Err(error) => (error.valid_up_to(), error.error_len()),
            };
            if valid > 0 {
                progress(std::str::from_utf8(&self.0[..valid]).expect("valid UTF-8 prefix"));
                self.0.drain(..valid);
            }
            match invalid {
                Some(count) => {
                    progress("�");
                    self.0.drain(..count);
                }
                None => break,
            }
        }
    }
    fn finish(&mut self, progress: &mut (dyn FnMut(&str) + Send)) {
        if !self.0.is_empty() {
            progress(&String::from_utf8_lossy(&self.0));
            self.0.clear();
        }
    }
}

fn string<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value[name]
        .as_str()
        .ok_or_else(|| Error::Config(format!("{name} must be a string")))
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum MutationKey {
    Local(PathBuf),
    Remote(usize, PathBuf),
    Spelling(Option<usize>, PathBuf),
}

impl MutationKey {
    fn local(path: &Path) -> Self {
        #[cfg(windows)]
        let key = PathBuf::from(path.to_string_lossy().to_lowercase());
        #[cfg(not(windows))]
        let key = path.to_owned();
        Self::Local(key)
    }

    // An existing file has a stable identity. When one side has not been created
    // yet, reserve possible aliases until the real access check can choose a file.
    // These comparison keys are never used for I/O.
    fn spellings(
        backend: Option<usize>,
        path: &Path,
        known: bool,
    ) -> impl Iterator<Item = (Self, MutationMode)> {
        let mode = if known {
            MutationMode::Shared
        } else {
            MutationMode::Exclusive
        };
        let key = path
            .iter()
            .map(|part| {
                let Some(text) = part.to_str() else {
                    // A non-UTF-8 ancestor must not disable folding in the filename.
                    return part.to_ascii_uppercase();
                };
                if text.is_ascii() {
                    return part.to_ascii_uppercase();
                }
                let folded = unicase::UniCase::unicode(text).to_folded_case();
                // Folding turns U+0345 into Greek iota, a starter that blocks
                // canonical reordering. After decomposition, map capital iota
                // back to U+0345 and reorder so both orders share a component key.
                std::ffi::OsString::from(
                    folded
                        .chars()
                        .flat_map(char::to_uppercase)
                        .nfd()
                        .map(|ch| if ch == '\u{0399}' { '\u{0345}' } else { ch })
                        .nfd()
                        .collect::<String>(),
                )
            })
            .collect();
        std::iter::once((Self::Spelling(backend, key), mode))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum MutationMode {
    Shared,
    UnusedAlternate((u64, u64)),
    Exclusive,
}

impl MutationMode {
    fn merge(self, other: Self) -> Self {
        // A key for an existing candidate cannot be bypassed as an alternate.
        match (self, other) {
            (Self::Shared, Self::UnusedAlternate(_)) | (Self::UnusedAlternate(_), Self::Shared) => {
                Self::Exclusive
            }
            _ => self.max(other),
        }
    }

    fn can_pass(self, earlier: Self, checking_first: bool) -> bool {
        match (self, earlier) {
            (Self::Shared, Self::Shared) => true,
            (Self::UnusedAlternate(left), Self::UnusedAlternate(right)) => {
                checking_first && left != right
            }
            _ => false,
        }
    }
}

struct MutationQueueEntry {
    notify: Arc<tokio::sync::Notify>,
    mode: MutationMode,
}

type MutationQueues =
    std::collections::HashMap<MutationKey, std::collections::VecDeque<MutationQueueEntry>>;
static MUTATION_QUEUES: std::sync::LazyLock<std::sync::Mutex<MutationQueues>> =
    std::sync::LazyLock::new(Default::default);

struct MutationTurn {
    keys: std::collections::HashMap<MutationKey, MutationMode>,
    notify: Arc<tokio::sync::Notify>,
}

impl MutationTurn {
    #[cfg(test)]
    fn register(keys: impl IntoIterator<Item = MutationKey>) -> Self {
        Self::register_with_modes(keys.into_iter().map(|key| (key, MutationMode::Exclusive)))
    }

    fn register_with_modes(keys: impl IntoIterator<Item = (MutationKey, MutationMode)>) -> Self {
        let mut modes = std::collections::HashMap::new();
        for (key, mode) in keys {
            modes
                .entry(key)
                .and_modify(|current: &mut MutationMode| *current = current.merge(mode))
                .or_insert(mode);
        }
        let notify = Arc::new(tokio::sync::Notify::new());
        let mut queues = MUTATION_QUEUES.lock().expect("mutation queues");
        for (key, mode) in &modes {
            queues
                .entry(key.clone())
                .or_default()
                .push_back(MutationQueueEntry {
                    notify: notify.clone(),
                    mode: *mode,
                });
        }
        Self {
            keys: modes,
            notify,
        }
    }

    fn is_ready(&self, checking_first: bool) -> bool {
        let queues = MUTATION_QUEUES.lock().expect("mutation queues");
        self.keys.iter().all(|(key, mode)| {
            queues[key]
                .iter()
                .take_while(|entry| !Arc::ptr_eq(&entry.notify, &self.notify))
                .all(|entry| mode.can_pass(entry.mode, checking_first))
        })
    }

    async fn wait(&self, cancellation: &pi_rs::CancellationToken) -> Result<()> {
        self.wait_for(cancellation, false).await
    }

    async fn wait_for(
        &self,
        cancellation: &pi_rs::CancellationToken,
        checking_first: bool,
    ) -> Result<()> {
        loop {
            check_mutation_cancelled(cancellation)?;
            if self.is_ready(checking_first) {
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(Error::Cancelled),
                _ = self.notify.notified() => {},
            }
        }
    }
}

impl Drop for MutationTurn {
    fn drop(&mut self) {
        let mut queues = MUTATION_QUEUES.lock().expect("mutation queues");
        for key in self.keys.keys() {
            let queue = queues.get_mut(key).expect("registered mutation queue");
            let first = queue.front().expect("registered mutation");
            if Arc::ptr_eq(&first.notify, &self.notify) {
                queue.pop_front();
            } else {
                queue.retain(|entry| !Arc::ptr_eq(&entry.notify, &self.notify));
            }
            if let Some(first) = queue.front() {
                first.notify.notify_one();
                // Shared reservations and tentative alternate probes may
                // proceed past other entries of the same kind.
                for entry in queue.iter().skip(1).take_while(|entry| {
                    matches!(
                        (first.mode, entry.mode),
                        (MutationMode::Shared, MutationMode::Shared)
                            | (
                                MutationMode::UnusedAlternate(_),
                                MutationMode::UnusedAlternate(_)
                            )
                    )
                }) {
                    entry.notify.notify_one();
                }
            } else {
                queues.remove(key);
            }
        }
    }
}

fn mutation_lock(path: &Path, cancellation: &pi_rs::CancellationToken) -> Result<std::fs::File> {
    check_mutation_cancelled(cancellation)?;
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .unwrap_or_default();
    let owner = Sha256::digest(home.as_encoded_bytes());
    let directory = std::env::temp_dir().join(format!("pi-rs-file-locks-{owner:x}"));
    std::fs::create_dir_all(&directory)?;
    check_mutation_cancelled(cancellation)?;
    let digest = Sha256::digest(path.as_os_str().as_encoded_bytes());
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join(format!("{digest:x}.lock")))?;
    loop {
        check_mutation_cancelled(cancellation)?;
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(std::fs::TryLockError::WouldBlock) => {
                std::thread::sleep(std::time::Duration::from_millis(20))
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
    }
}

fn check_mutation_cancelled(cancellation: &pi_rs::CancellationToken) -> Result<()> {
    if cancellation.is_cancelled() {
        Err(Error::Cancelled)
    } else {
        Ok(())
    }
}

fn atomic_write(
    path: &Path,
    content: &[u8],
    cancellation: &pi_rs::CancellationToken,
) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::Config("file needs a parent".into()))?;
    #[cfg(unix)]
    let mut builder = tempfile::Builder::new();
    #[cfg(not(unix))]
    let builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    let mut file = builder.tempfile_in(parent)?;
    if let Ok(metadata) = path.metadata() {
        file.as_file().set_permissions(metadata.permissions())?;
    }
    file.write_all(content)?;
    file.as_file().sync_all()?;
    check_mutation_cancelled(cancellation)?;
    file.persist(path).map_err(|error| Error::Io(error.error))?;
    #[cfg(unix)]
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

fn local_write_mkdir_error(error: std::io::Error, parent: &Path) -> Error {
    let kind = error.kind();
    let diagnostic = match kind {
        std::io::ErrorKind::AlreadyExists => "EEXIST: file already exists",
        std::io::ErrorKind::NotADirectory => "ENOTDIR: not a directory",
        _ => return error.into(),
    };
    std::io::Error::new(kind, format!("{diagnostic}, mkdir '{}'", parent.display())).into()
}

fn edit_error_text(error: Error) -> String {
    match error {
        Error::Config(message) => message,
        error => error.to_string(),
    }
}

const OUTPUT_TRUNCATED: &str = "\n[Output truncated at 50 KiB]";

fn output_prefix(text: &str, limit: usize) -> &str {
    if text.len() <= limit {
        return text;
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..text[..end].rfind('\n').unwrap_or(end)]
}

fn bounded(mut output: String) -> String {
    if output.len() > MAX_OUTPUT_BYTES {
        output.truncate(output_prefix(&output, MAX_OUTPUT_BYTES).len());
        output.push_str(OUTPUT_TRUNCATED);
    }
    output
}

fn redundant_edit_patch_digest(
    path: &str,
    full_diff: &str,
    display: &str,
    patch: &str,
) -> Option<String> {
    // The numbered view cannot represent a missing final newline.
    if patch.contains("\n\\ No newline at end of file\n") {
        return None;
    }
    if patch.len() <= MAX_OUTPUT_BYTES {
        return (full_diff == display).then(|| edit_diff_sha256(patch));
    }

    // The bounded patch contains only a prefix of the original changed rows.
    // Require that prefix in the numbered excerpt, including line numbers,
    // and hash the exact patch (with notice) that result hooks receive.
    let prefix = output_prefix(patch, MAX_OUTPUT_BYTES);
    let headers = format!("--- {path}\n+++ {path}");
    let body = prefix.strip_prefix(headers.as_str())?;
    let is_change = |line: &&str| line.starts_with(['-', '+']);
    let count = body.lines().filter(is_change).count();
    let mut visible = display.lines().filter(is_change);
    full_diff
        .lines()
        .filter(is_change)
        .take(count)
        .all(|row| visible.next() == Some(row))
        .then(|| edit_diff_sha256(&format!("{prefix}{OUTPUT_TRUNCATED}")))
}

/// Compare the saved result's two views when the live execution digest is unavailable.
#[doc(hidden)]
pub fn recorded_edit_patch_is_redundant(path: &str, diff: &str, patch: &str) -> bool {
    match_recorded_edit_patch(path, diff, patch).is_some()
}

fn match_recorded_edit_patch(path: &str, diff: &str, patch: &str) -> Option<()> {
    let prefix = patch.strip_suffix(OUTPUT_TRUNCATED);
    if prefix.is_none() && !patch.ends_with('\n') {
        return None;
    }
    let body = prefix
        .unwrap_or(patch)
        .strip_prefix(format!("--- {path}\n+++ {path}").as_str())?;
    if body.is_empty() {
        // The bounded patch can end at the file headers without showing any rows.
        return prefix.map(|_| ());
    }

    let mut numbered = diff
        .strip_suffix(OUTPUT_TRUNCATED)
        .unwrap_or(diff)
        .lines()
        .filter(|line| {
            line.strip_prefix(' ')
                .is_none_or(|rest| rest.trim_start_matches(' ') != "...")
        });
    let mut patch = body.strip_prefix('\n')?.lines().peekable();
    while let Some(header) = patch.next() {
        let (old_range, new_range) = header
            .strip_prefix("@@ -")?
            .strip_suffix(" @@")?
            .split_once(" +")?;
        let mut old = edit_patch_range(old_range)?;
        let mut new = edit_patch_range(new_range)?;
        let mut matched_row = false;
        while patch.peek().is_some_and(|line| !line.starts_with("@@ ")) {
            let (kind, text) = patch.next()?.split_at_checked(1)?;
            let number = match kind {
                "-" => old.next()?,
                "+" => new.next()?,
                " " => {
                    new.next()?;
                    old.next()?
                }
                // This includes EOF newline markers, which the numbered view cannot express.
                _ => return None,
            };
            if numbered_edit_row(numbered.next()?)? != (kind, number, text) {
                return None;
            }
            matched_row = true;
        }

        if !old.is_empty() || !new.is_empty() {
            if prefix.is_none() || patch.peek().is_some() {
                return None;
            }
            if !matched_row {
                // A byte-limited patch can end just after the last hunk header.
                let (kind, number, _) = numbered_edit_row(numbered.next()?)?;
                let start = if kind == "+" { new.start } else { old.start };
                if number != start {
                    return None;
                }
            }
            return Some(());
        }
    }

    // A full patch must account for every numbered row. A bounded patch can
    // omit a suffix that is still shown in the numbered diff.
    (prefix.is_some() || numbered.next().is_none()).then_some(())
}

fn edit_patch_range(range: &str) -> Option<std::ops::Range<usize>> {
    let (start, count) = range.split_once(',')?;
    let count = count.parse::<usize>().ok()?;
    let start = start.parse::<usize>().ok()?;
    let start = start.checked_add(usize::from(count == 0))?;
    Some(start..start.checked_add(count)?)
}

fn numbered_edit_row(row: &str) -> Option<(&str, usize, &str)> {
    let (kind, rest) = row.split_at_checked(1)?;
    if !matches!(kind, "+" | "-" | " ") {
        return None;
    }
    let (number, text) = rest.trim_start_matches(' ').split_once(' ')?;
    Some((kind, number.parse().ok()?, text))
}

fn bounded_numbered_edit_diff(diff: &str) -> String {
    if diff.len() <= MAX_OUTPUT_BYTES {
        return diff.to_owned();
    }
    let change_start = |marker, prefixed| {
        if diff.starts_with(marker) {
            Some(0)
        } else {
            diff.find(prefixed).map(|offset| offset + 1)
        }
    };
    let mut starts = [change_start('-', "\n-"), change_start('+', "\n+")];
    starts.sort_unstable();
    let cutoff = output_prefix(diff, MAX_OUTPUT_BYTES).len();
    match starts {
        [Some(first), Some(second)] if second >= cutoff => {
            // Keep the first row of each kind even if one side alone fills the output budget.
            let gap = "\n ...\n";
            let budget = MAX_OUTPUT_BYTES - gap.len();
            let head_text = diff[first..second].trim_end_matches('\n');
            let tail_text = &diff[second..];
            // Give each side half first, then transfer bytes it could not use.
            let tail = output_prefix(tail_text, budget.div_ceil(2));
            let head = output_prefix(head_text, budget - tail.len());
            let tail = output_prefix(tail_text, budget - head.len());
            let focused = focus_long_edit_rows(head_text, tail_text, head.len(), tail.len());
            let (head, tail) = match &focused {
                Some((head, tail)) => (head.as_str(), tail.as_str()),
                None => (head, tail),
            };
            format!("{head}{gap}{tail}{OUTPUT_TRUNCATED}")
        }
        [None, Some(first)] if first >= cutoff => {
            let gap = " ...\n";
            let tail = output_prefix(&diff[first..], MAX_OUTPUT_BYTES - gap.len());
            format!("{gap}{tail}{OUTPUT_TRUNCATED}")
        }
        _ => format!("{}{OUTPUT_TRUNCATED}", &diff[..cutoff]),
    }
}

// Both slices start at a numbered change row. Show the first differing
// bytes when both rows are clipped inside a long common prefix.
fn focus_long_edit_rows(
    head: &str,
    tail: &str,
    head_limit: usize,
    tail_limit: usize,
) -> Option<(String, String)> {
    fn row_parts(text: &str) -> Option<(&str, &str)> {
        let row = text.split('\n').next()?;
        let (_, content) = row.get(1..)?.trim_start_matches(' ').split_once(' ')?;
        Some(row.split_at(row.len() - content.len()))
    }

    let (head_gutter, head_content) = row_parts(head)?;
    let (tail_gutter, tail_content) = row_parts(tail)?;
    if head_gutter.len() + head_content.len() <= head_limit
        || tail_gutter.len() + tail_content.len() <= tail_limit
    {
        return None;
    }
    let shared = head_content
        .bytes()
        .zip(tail_content.bytes())
        .take_while(|(head, tail)| head == tail)
        .count();
    if shared < (head_limit - head_gutter.len()).min(tail_limit - tail_gutter.len())
        || (shared == head_content.len() && shared == tail_content.len())
    {
        return None;
    }
    let mut start = shared.saturating_sub(24);
    while !head_content.is_char_boundary(start) {
        start -= 1;
    }
    let excerpt = |gutter: &str, content: &str, limit: usize| {
        let marker = "… ";
        let content = output_prefix(&content[start..], limit - gutter.len() - marker.len());
        format!("{gutter}{marker}{content}")
    };
    Some((
        excerpt(head_gutter, head_content, head_limit),
        excerpt(tail_gutter, tail_content, tail_limit),
    ))
}

fn operation_timeout(
    timeout: Duration,
    shell_exit: Option<(std::process::ExitStatus, Duration)>,
) -> Error {
    let message = format!("Command timed out after {} seconds", timeout.as_secs_f64());
    Error::Config(append_shell_exit_status(message, shell_exit))
}

fn append_shell_exit_status(
    mut message: String,
    shell_exit: Option<(std::process::ExitStatus, Duration)>,
) -> String {
    if let Some((status, elapsed)) = shell_exit {
        use std::fmt::Write as _;
        let code = exit_code(status);
        let seconds = (elapsed.as_secs_f64() * 10.0).round() / 10.0;
        // Pi uses this wording whenever inherited pipes remain open at the
        // deadline, including when the descendant did not write to them.
        let _ = write!(
            message,
            ". The shell exited with code {code} after {seconds} seconds, but background processes it started kept writing output until the timeout."
        );
    }
    message
}

fn shell_status(output: &str, status: &str) -> String {
    if output.is_empty() {
        status.to_owned()
    } else {
        format!("{output}\n\n{status}")
    }
}

const MAX_SHELL_TIMEOUT_MILLIS: f64 = 2_147_483_647.0;
const MAX_SHELL_TIMEOUT_SECONDS: f64 = MAX_SHELL_TIMEOUT_MILLIS / 1_000.0;

fn shell_timeout_schema(pi_diagnostics: bool) -> Value {
    if pi_diagnostics {
        // Pi's tool code distinguishes nonpositive values from excessive timeouts.
        json!({"type":"number"})
    } else {
        json!({"type":"number","exclusiveMinimum":0,"maximum":MAX_SHELL_TIMEOUT_SECONDS})
    }
}

fn shell_timeout(args: &Value, pi_diagnostics: bool) -> Result<Option<Duration>> {
    let Some(value) = args.get("timeout") else {
        return Ok(None);
    };
    let native_error = || {
        Error::Config(
            "timeout must be a positive number no greater than 2147483.647 seconds".into(),
        )
    };
    let Some(seconds) = value
        .as_f64()
        .filter(|seconds| seconds.is_finite() && *seconds > 0.0)
    else {
        return Err(if pi_diagnostics {
            Error::Config("Invalid timeout: must be a finite number of seconds".into())
        } else {
            native_error()
        });
    };
    if pi_diagnostics {
        if seconds * 1_000.0 > MAX_SHELL_TIMEOUT_MILLIS {
            return Err(Error::Config(format!(
                "Invalid timeout: maximum is {MAX_SHELL_TIMEOUT_SECONDS} seconds"
            )));
        }
    } else if seconds > MAX_SHELL_TIMEOUT_SECONDS {
        return Err(native_error());
    }
    Ok(Some(Duration::from_secs_f64(seconds)))
}

fn exit_code(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status.signal().map_or(1, |signal| 128 + signal)
    }
    #[cfg(not(unix))]
    {
        1
    }
}

#[cfg(not(windows))]
type ShellChild = tokio::process::Child;
#[cfg(windows)]
type ShellChild = Box<dyn process_wrap::tokio::ChildWrapper>;

struct ProcessGroup {
    child: ShellChild,
    #[cfg(unix)]
    group: Option<u32>,
    finished: bool,
}
impl ProcessGroup {
    fn spawn(command: tokio::process::Command) -> std::io::Result<Self> {
        #[cfg(windows)]
        let child = {
            let mut wrapped = process_wrap::tokio::CommandWrap::from(command);
            wrapped.wrap(process_wrap::tokio::JobObject);
            wrapped.wrap(process_wrap::tokio::KillOnDrop);
            wrapped.spawn()?
        };
        #[cfg(not(windows))]
        let child = {
            let mut command = command;
            command.spawn()?
        };
        Ok(Self {
            #[cfg(unix)]
            group: child.id(),
            child,
            finished: false,
        })
    }
    fn stdin(&mut self) -> tokio::process::ChildStdin {
        #[cfg(windows)]
        {
            self.child.stdin().take().expect("piped stdin")
        }
        #[cfg(not(windows))]
        {
            self.child.stdin.take().expect("piped stdin")
        }
    }
    fn stdout(&mut self) -> tokio::process::ChildStdout {
        #[cfg(windows)]
        {
            self.child.stdout().take().expect("piped stdout")
        }
        #[cfg(not(windows))]
        {
            self.child.stdout.take().expect("piped stdout")
        }
    }
    fn stderr(&mut self) -> tokio::process::ChildStderr {
        #[cfg(windows)]
        {
            self.child.stderr().take().expect("piped stderr")
        }
        #[cfg(not(windows))]
        {
            self.child.stderr.take().expect("piped stderr")
        }
    }
}

trait DrainProcess {
    fn wait(
        &mut self,
    ) -> impl std::future::Future<Output = std::io::Result<std::process::ExitStatus>> + Send;
    fn terminate(&mut self);
}

impl DrainProcess for ProcessGroup {
    fn terminate(&mut self) {
        #[cfg(unix)]
        if let Some(id) = self.group {
            unsafe {
                libc::kill(-(id as i32), libc::SIGKILL);
            }
        }
        let _ = self.child.start_kill();
    }

    async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child.wait().await
    }
}
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        if !self.finished {
            self.terminate();
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn local_image_read_honors_cancellation_before_processing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image.png");
        image::RgbImage::new(2, 2).save(&path).unwrap();
        let tool = CodingTool {
            root: dir.path().to_path_buf(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        let token = pi_rs::CancellationToken::new();
        assert!(
            tool.read_image_cancellable(&path, true, Some(&token))
                .unwrap()
                .is_some()
        );
        token.cancel();
        assert!(matches!(
            tool.read_image_cancellable(&path, true, Some(&token)),
            Err(Error::Cancelled)
        ));
        assert!(matches!(
            tool.read(&json!({"path": "image.png"}), &token),
            Err(Error::Cancelled)
        ));
    }

    #[test]
    fn image_processing_stops_when_cancelled_during_input_read() {
        use std::io::{BufRead, Read, Seek, SeekFrom};

        struct CancelOnRead {
            data: std::io::Cursor<Vec<u8>>,
            token: pi_rs::CancellationToken,
        }
        impl Read for CancelOnRead {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.token.cancel();
                Read::read(&mut self.data, buf)
            }
        }
        impl BufRead for CancelOnRead {
            fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
                self.token.cancel();
                self.data.fill_buf()
            }
            fn consume(&mut self, amount: usize) {
                self.data.consume(amount);
            }
        }
        impl Seek for CancelOnRead {
            fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
                self.data.seek(pos)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image.png");
        image::RgbImage::new(2, 2).save(&path).unwrap();
        for unrestricted in [true, false] {
            let tool = CodingTool {
                root: dir.path().to_path_buf(),
                unrestricted,
                shell: ShellConfig::default(),
                kind: Kind::Read {
                    auto_resize: true,
                    profile: None,
                    unsupported_image_model: None,
                },
            };
            let token = pi_rs::CancellationToken::new();
            let reader = CancelOnRead {
                data: std::io::Cursor::new(std::fs::read(&path).unwrap()),
                token: token.clone(),
            };
            let reader = image::ImageReader::with_format(reader, image::ImageFormat::Png);
            assert!(matches!(
                tool.process_image(&path, reader, image::ImageFormat::Png, Some(&token)),
                Err(Error::Cancelled)
            ));
        }
    }

    #[test]
    fn restricted_image_cancels_after_thumbnail_and_png_encoding() {
        let image = image::DynamicImage::new_rgb8(2001, 2);
        let mut encoded = Cursor::new(Vec::new());
        image
            .write_to(&mut encoded, image::ImageFormat::Png)
            .unwrap();
        let encoded = encoded.into_inner();
        for checkpoint in [ImageCheckpoint::Thumbnail, ImageCheckpoint::Png] {
            let token = pi_rs::CancellationToken::new();
            IMAGE_CANCEL_AT.with(|slot| *slot.borrow_mut() = Some((checkpoint, token.clone())));
            let reader = image::ImageReader::with_format(
                Cursor::new(encoded.clone()),
                image::ImageFormat::Png,
            );
            assert!(matches!(
                normalize_image_cancellable(reader, Some(&token)),
                Err(Error::Cancelled)
            ));
            assert!(token.is_cancelled());
        }
    }

    #[test]
    fn restricted_image_preserves_dimensions_pixels_and_decode_errors() {
        let pixels = image::RgbImage::from_pixel(4000, 2000, image::Rgb([12, 34, 56]));
        let mut bytes = Cursor::new(Vec::new());
        image::DynamicImage::ImageRgb8(pixels)
            .write_to(&mut bytes, image::ImageFormat::Png)
            .unwrap();
        let reader = image::ImageReader::with_format(
            Cursor::new(bytes.into_inner()),
            image::ImageFormat::Png,
        );
        let token = pi_rs::CancellationToken::new();
        let actual = normalize_image_cancellable(reader, Some(&token)).unwrap();
        assert_eq!((actual.source_width, actual.source_height), (4000, 2000));
        assert_eq!((actual.width, actual.height), (2000, 1000));
        let decoded = image::load_from_memory(&actual.png).unwrap().to_rgb8();
        assert_eq!(decoded.dimensions(), (2000, 1000));
        assert_eq!(*decoded.get_pixel(0, 0), image::Rgb([12, 34, 56]));
        assert_eq!(*decoded.get_pixel(1000, 500), image::Rgb([12, 34, 56]));

        let invalid =
            image::ImageReader::with_format(Cursor::new(vec![0u8; 8]), image::ImageFormat::Png);
        assert!(matches!(normalize_image_cancellable(invalid, Some(&token)),
            Err(Error::Config(message)) if message.starts_with("cannot decode image:") && message.contains("PNG")));
    }

    #[test]
    fn image_read_structured_projection_uses_first_text_and_image() {
        use pi_rs::{AttachmentRef, Outcome};
        use serde_json::json;
        let image = Outcome::Structured {
            data: json!({"content":[
                {"type":"text", "text":"read note"},
                {"type":"image", "mimeType":"image/png", "data":"aW1hZ2U="},
                {"type":"text", "text":"other"}
            ]}),
            attachments: vec![],
        };
        assert_eq!(
            super::read_event_content(&image),
            Some(
                json!({"type":"image", "mimeType":"image/png", "data":"aW1hZ2U=", "note":"read note"})
            )
        );
        let omitted = Outcome::Structured {
            data: json!({"content":[{"type":"text", "text":"image omitted"}]}),
            attachments: vec![],
        };
        assert_eq!(
            super::read_event_content(&omitted),
            Some(json!("image omitted"))
        );
        let malformed = Outcome::Structured {
            data: json!({"content":[{"type":"image", "data":"x"}]}),
            attachments: vec![],
        };
        assert_eq!(super::read_event_content(&malformed), None);
        let external = Outcome::Structured {
            data: json!({"content":[]}),
            attachments: vec![AttachmentRef {
                id: "asset".into(),
                media_type: "image/png".into(),
            }],
        };
        assert_eq!(super::read_event_content(&external), None);
        let oversized = Outcome::Structured {
            data: json!({"content":[{"type":"image", "mimeType":"image/png", "data":"x".repeat(8 * 1024 * 1024 + 1)}]}),
            attachments: vec![],
        };
        assert_eq!(super::read_event_content(&oversized), None);
    }

    #[test]
    fn attachment_image_io_invalid_data_does_not_fall_back_to_text() {
        let image_error = std::io::Error::new(std::io::ErrorKind::InvalidData, "image read failed");
        let result = super::finish_attachment(Err(image_error.into()), || {
            panic!("image errors must not invoke text decoding")
        });
        assert!(
            matches!(result, Err(pi_rs::Error::Io(error)) if error.kind() == std::io::ErrorKind::InvalidData)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_structured_result_preserves_output_and_exit_status() {
        let root = tempfile::tempdir().unwrap();
        let tool = super::CodingTool {
            root: root.path().into(),
            unrestricted: true,
            shell: super::ShellConfig::default(),
            kind: super::Kind::Bash,
        };
        for (command, expected, code) in [
            ("printf hello", "hello", 0),
            ("printf bad; exit 7", "bad\n\nCommand exited with code 7", 7),
        ] {
            let outcome = tool
                .bash(
                    &serde_json::json!({"command":command}),
                    &pi_rs::CancellationToken::new(),
                )
                .await;
            assert_eq!(outcome.tool_content(), expected);
            assert_eq!(outcome.is_error(), code != 0);
            let pi_rs::Outcome::TextResultWithStructuredContent {
                structured_content, ..
            } = outcome
            else {
                panic!("missing structured result")
            };
            assert_eq!(
                structured_content["output"],
                if code == 0 { "hello" } else { "bad" }
            );
            assert_eq!(structured_content["exit_code"], code);
            assert_eq!(structured_content["truncated"], false);
            assert!(structured_content["wall_time_seconds"].as_f64().is_some());
        }
        for (signal, code) in [("TERM", 143), ("KILL", 137)] {
            let terminated = tool
                .bash(
                    &serde_json::json!({"command":format!("printf partial; kill -{signal} $$")}),
                    &pi_rs::CancellationToken::new(),
                )
                .await;
            let pi_rs::Outcome::TextResultWithStructuredContent {
                output,
                structured_content,
                is_error,
                ..
            } = terminated
            else {
                panic!("signal termination must return a structured result")
            };
            assert_eq!(
                output,
                format!("partial\n\nCommand exited with code {code}")
            );
            assert!(is_error);
            assert_eq!(structured_content["output"], "partial");
            assert_eq!(structured_content["exit_code"], code);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_spill_failure_keeps_the_command_exit_and_bounded_result() {
        const CHILD_ROOT: &str = "PI_RS_TEST_SHELL_SPILL_ROOT";
        let Some(root) = std::env::var_os(CHILD_ROOT) else {
            let root = tempfile::tempdir().unwrap();
            let test = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "shell_spill_failure_keeps_the_command_exit_and_bounded_result",
                    "--nocapture",
                ])
                .env(CHILD_ROOT, root.path())
                .env("TMPDIR", root.path().join("not-created"))
                .output()
                .unwrap();
            assert!(
                test.status.success(),
                "{}{}",
                String::from_utf8_lossy(&test.stdout),
                String::from_utf8_lossy(&test.stderr),
            );
            assert!(String::from_utf8_lossy(&test.stdout).contains("1 passed"));
            return;
        };
        let tool = super::CodingTool {
            root: root.into(),
            unrestricted: true,
            shell: super::ShellConfig::default(),
            kind: super::Kind::Bash,
        };
        let outcome = tool
            .bash(
                &serde_json::json!({
                    "command":"printf START; printf '%1049000s' ''; printf END; exit 7",
                    "timeout": 5
                }),
                &pi_rs::CancellationToken::new(),
            )
            .await;
        let pi_rs::Outcome::TextResultWithStructuredContent {
            output,
            structured_content,
            details,
            is_error,
        } = outcome
        else {
            panic!("save failure discarded the shell outcome: {outcome:?}");
        };
        let details = details.unwrap();
        assert!(is_error);
        assert_eq!(structured_content["exit_code"], 7);
        assert_eq!(structured_content["truncated"], true);
        assert!(details["fullOutputError"].is_string());
        assert_eq!(
            structured_content["full_output_error"],
            details["fullOutputError"]
        );
        assert!(details.get("fullOutputPath").is_none());
        assert!(structured_content.get("full_output_path").is_none());
        let retained = structured_content["output"].as_str().unwrap();
        assert!(retained.starts_with("START") && retained.ends_with("END"));
        assert!(output.contains("END\n\n[Showing last"));
        assert!(output.contains("Could not save the full output:"));
        assert!(output.ends_with("Command exited with code 7"));
    }

    #[test]
    fn shell_structured_result_reports_bounded_full_output() {
        let mut output = super::super::shell_output::Accumulator::default();
        output.append(&vec![b'x'; 1024 * 1024 + 1]);
        let outcome = super::shell_outcome(output.finish(), 0, 1.26);
        let pi_rs::Outcome::TextResultWithStructuredContent {
            structured_content,
            details,
            ..
        } = outcome
        else {
            panic!("missing structured result")
        };
        let text = structured_content["output"].as_str().unwrap();
        assert!(text.contains("\n\n[... 1 bytes omitted ...]\n\n"));
        assert_eq!(
            text.bytes().filter(|byte| *byte == b'x').count(),
            1024 * 1024
        );
        assert_eq!(structured_content["truncated"], true);
        assert_eq!(structured_content["wall_time_seconds"], 1.3);
        assert!(
            std::path::Path::new(structured_content["full_output_path"].as_str().unwrap())
                .is_file()
        );
        assert!(details.is_some());
        std::fs::remove_file(structured_content["full_output_path"].as_str().unwrap()).unwrap();
    }

    #[test]
    fn shell_partial_line_snapshot_keeps_output_and_exit_status() {
        for code in [0, 2] {
            let input = format!("{}\n", "x".repeat(300_000));
            let mut output = super::super::shell_output::Accumulator::default();
            for chunk in input.as_bytes().chunks(313) {
                output.append(chunk);
            }
            let output = output.finish();
            let path = output.path.clone().unwrap();
            let outcome = super::shell_outcome(output, code, 0.0);
            let pi_rs::Outcome::TextResultWithStructuredContent {
                output,
                details,
                structured_content,
                is_error,
            } = outcome
            else {
                panic!("missing structured result")
            };
            assert!(output.starts_with(&format!(
                "{}\n\n[Showing last 50.0KB of line 1 (line is 0B). Full output: ",
                "x".repeat(50 * 1024)
            )));
            assert_eq!(is_error, code != 0);
            assert_eq!(output.ends_with("Command exited with code 2"), code == 2);
            assert_eq!(details.unwrap()["truncation"]["outputLines"], 1);
            assert_eq!(structured_content["output"], input);
            assert_eq!(std::fs::read(&path).unwrap(), input.as_bytes());
            std::fs::remove_file(path).unwrap();
        }
    }
    use super::*;

    #[test]
    fn coding_tool_sampling_declarations_survive_backend_wrappers() {
        let root = tempfile::tempdir().unwrap();
        for wrapped in [false, true] {
            let mut tools = CodingTools::local(root.path()).unwrap();
            if wrapped {
                tools = tools
                    .with_read_operations(Arc::new(LocalReadOperations))
                    .unwrap()
                    .with_write_operations(Arc::new(LocalWriteOperations))
                    .unwrap()
                    .with_edit_operations(Arc::new(LocalEditOperations))
                    .unwrap()
                    .with_bash_operations(create_local_bash_operations(None))
                    .unwrap();
            }
            let mut registry = pi_rs::Registry::default();
            registry.register(Arc::new(tools)).unwrap();
            let declarations = registry.active_tool_declarations();
            for declaration in &declarations {
                let expected = matches!(
                    declaration.spec.name.as_str(),
                    "read" | "write" | "edit" | "bash"
                )
                .then_some(ToolConstraint::JsonSchema {
                    strict: StrictToolPolicy::Prefer,
                });
                assert_eq!(
                    declaration.constrained_sampling, expected,
                    "{}",
                    declaration.spec.name
                );
            }
            for name in ["read", "write", "edit", "bash"] {
                assert!(declarations.iter().any(|tool| tool.spec.name == name));
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn write_preserves_the_filesystem_spelling_of_a_symlink_target() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let actual = root.join("real\u{00a0}dir");
        let lookalike = root.join("real dir");
        std::fs::create_dir(&actual).unwrap();
        std::fs::create_dir(&lookalike).unwrap();
        std::fs::write(actual.join("file"), "original").unwrap();
        std::fs::write(lookalike.join("file"), "untouched").unwrap();
        std::os::unix::fs::symlink(&actual, root.join("alias")).unwrap();

        for unrestricted in [false, true] {
            let tool = CodingTool {
                root: root.clone(),
                unrestricted,
                shell: ShellConfig::default(),
                kind: Kind::Write,
            };
            tool.write(&json!({"path":"alias/file", "content":"updated"}))
                .unwrap();
            assert_eq!(
                std::fs::read_to_string(actual.join("file")).unwrap(),
                "updated"
            );
            assert_eq!(
                std::fs::read_to_string(lookalike.join("file")).unwrap(),
                "untouched"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unrestricted_write_matches_pi_directory_diagnostics() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::create_dir(root.join("dir")).unwrap();
        std::fs::write(root.join("parent-file"), "retained").unwrap();
        std::os::unix::fs::symlink("dir", root.join("dir-link")).unwrap();
        std::os::unix::fs::symlink("parent-file", root.join("file-link")).unwrap();
        let tool = CodingTool {
            root: root.clone(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Write,
        };
        for (path, reported_path, diagnostic) in [
            (
                "dir",
                "dir",
                "EISDIR: illegal operation on a directory, open",
            ),
            (
                "dir-link",
                "dir-link",
                "EISDIR: illegal operation on a directory, open",
            ),
            (
                "parent-file/child",
                "parent-file",
                "EEXIST: file already exists, mkdir",
            ),
            (
                "parent-file/nested/child",
                "parent-file/nested",
                "ENOTDIR: not a directory, mkdir",
            ),
            (
                "file-link/child",
                "file-link",
                "EEXIST: file already exists, mkdir",
            ),
            (
                "file-link/nested/child",
                "file-link/nested",
                "ENOTDIR: not a directory, mkdir",
            ),
        ] {
            let result = tool
                .invoke(
                    json!({"path":path,"content":"replacement"}),
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            let expected = format!("{diagnostic} '{}'", root.join(reported_path).display());
            assert!(
                matches!(&result, Outcome::Failed(actual) if actual == &expected),
                "{result:?}"
            );
        }
        assert_eq!(
            std::fs::read_to_string(root.join("parent-file")).unwrap(),
            "retained"
        );
        assert!(
            std::fs::read_dir(root.join("dir"))
                .unwrap()
                .next()
                .is_none()
        );
        let scoped = CodingTool {
            unrestricted: false,
            ..tool
        };
        assert!(matches!(
            scoped.write(&json!({"path":"dir","content":"replacement"})),
            Err(Error::Config(message)) if message == "expected a regular file"
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_write_fifo_substitution_settles_after_cancellation() {
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::FileTypeExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let path = root.join("target");
        std::fs::write(&path, "original").unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        *LOCAL_WRITE_OPEN_HOOK.lock().unwrap() = Some(LocalWriteOpenHook {
            expected: path.clone(),
            ready: ready_tx,
            resume: resume_rx,
        });
        let tool = create_write_tool(&root, Arc::new(LocalWriteOperations)).unwrap();
        let cancellation = pi_rs::CancellationToken::new();
        let token = cancellation.clone();
        let task = tokio::spawn(async move {
            tool.invoke(
                json!({"path":"target", "content":"new"}),
                ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: token,
                },
            )
            .await
        });
        tokio::task::spawn_blocking(move || ready_rx.recv_timeout(Duration::from_secs(2)))
            .await
            .unwrap()
            .expect("open precheck completed");
        std::fs::remove_file(&path).unwrap();
        let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        // A reader lets open succeed, exercising post-open fstat, not just ENXIO.
        let fd = unsafe { libc::open(name.as_ptr(), libc::O_RDONLY | libc::O_NONBLOCK) };
        assert!(fd >= 0);
        let _reader = unsafe { std::fs::File::from_raw_fd(fd) };
        cancellation.cancel();
        resume_tx.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("FIFO open must not block")
            .unwrap();
        *LOCAL_WRITE_OPEN_HOOK.lock().unwrap() = None;
        assert!(matches!(result, Outcome::Failed(_)));
        assert!(std::fs::metadata(&path).unwrap().file_type().is_fifo());
        let mut byte = [0u8; 1];
        let count = unsafe { libc::read(fd, byte.as_mut_ptr().cast(), 1) };
        assert_eq!(count, 0, "no content was written to the FIFO");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_injected_mutations_bind_target_before_waiting_for_lock() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let a = root.join("a");
        let b = root.join("b");
        let alias = root.join("alias");
        for edit in [true, false] {
            std::fs::write(&a, "before").unwrap();
            std::fs::write(&b, "before").unwrap();
            let _ = std::fs::remove_file(&alias);
            std::os::unix::fs::symlink(&a, &alias).unwrap();
            let held = mutation_lock(&a, &pi_rs::CancellationToken::new()).unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            *LOCAL_LOCK_RESOLVED.lock().unwrap() = Some((alias.clone(), tx));
            let tool = if edit {
                create_edit_tool_with_options(
                    &root,
                    Arc::new(LocalEditOperations),
                    EditToolOptions {
                        allow_non_atomic_fallback: true,
                    },
                )
                .unwrap()
            } else {
                create_write_tool(&root, Arc::new(LocalWriteOperations)).unwrap()
            };
            let args = if edit {
                json!({"path":"alias", "edits":[{"oldText":"before", "newText":"after"}]})
            } else {
                json!({"path":"alias", "content":"after"})
            };
            let task = tokio::spawn(async move {
                tool.invoke(
                    args,
                    ToolContext {
                        operation_id: uuid::Uuid::new_v4(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await
            });
            tokio::task::spawn_blocking(move || rx.recv_timeout(Duration::from_secs(2)))
                .await
                .unwrap()
                .expect("tool resolved its target");
            std::fs::remove_file(&alias).unwrap();
            std::os::unix::fs::symlink(&b, &alias).unwrap();
            *LOCAL_LOCK_RESOLVED.lock().unwrap() = None;
            drop(held);
            let outcome = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                outcome,
                Outcome::Succeeded(_) | Outcome::SucceededWithDetails { .. }
            ));
            assert_eq!(std::fs::read_to_string(&a).unwrap(), "after");
            assert_eq!(std::fs::read_to_string(&b).unwrap(), "before");
        }
    }

    #[test]
    fn atomic_edit_failure_before_replace_preserves_original() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        std::fs::write(&path, "original").unwrap();
        let cancellation = pi_rs::CancellationToken::new();
        cancellation.cancel();
        assert!(matches!(
            atomic_write(&path, b"replacement", &cancellation),
            Err(Error::Cancelled)
        ));
        assert_eq!(std::fs::read_to_string(path).unwrap(), "original");
    }

    #[test]
    fn atomic_write_preserves_directory_at_destination() {
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("target");
        std::fs::create_dir(&destination).unwrap();
        let child = destination.join("child");
        std::fs::write(&child, "original").unwrap();

        let result = atomic_write(
            &destination,
            b"replacement",
            &pi_rs::CancellationToken::new(),
        );
        // Windows can report AccessDenied when the destination is a directory.
        assert!(matches!(&result, Err(Error::Io(_))), "{result:?}");
        assert_eq!(std::fs::read_to_string(child).unwrap(), "original");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn model_shell_reports_bounded_cumulative_progress() {
        struct ProgressHost(std::sync::Mutex<Vec<Value>>);
        #[async_trait::async_trait]
        impl ToolHost for ProgressHost {
            fn tools(&self) -> Vec<ToolSpec> {
                Vec::new()
            }
            fn supports_progress(&self) -> bool {
                true
            }
            async fn report_progress(&self, value: Value) -> pi_rs::ExtensionResult<()> {
                self.0.lock().unwrap().push(value);
                Ok(())
            }
            async fn call(&self, _: &str, _: Value) -> Outcome {
                unreachable!()
            }
        }
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Bash,
        };
        let host = Arc::new(ProgressHost(std::sync::Mutex::new(Vec::new())));
        let result = tool
            .invoke_with_host(
                json!({"command":"printf first; sleep 0.3; printf second"}),
                ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
                None,
                host.clone(),
            )
            .await;
        assert_eq!(result.tool_content(), "firstsecond");
        assert!(!result.is_error());
        let events = host.0.lock().unwrap();
        assert_eq!(events[0]["content"], json!([]));
        assert!(
            events
                .iter()
                .any(|event| event["content"][0]["text"] == "first")
        );
        assert!(
            events
                .iter()
                .any(|event| event["content"][0]["text"] == "firstsecond")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn model_shell_spawn_hook_changes_command_directory_and_environment() {
        let root = tempfile::tempdir().unwrap();
        let subdir = root.path().join("nested");
        std::fs::create_dir(&subdir).unwrap();
        let subdir = subdir.canonicalize().unwrap();
        let target = subdir.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = calls.clone();
        let config = ShellConfig::new(None, Some("export PI_TEST_PREFIX=prefix")).with_spawn_hook(
            Arc::new(move |mut context| {
                observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                assert!(
                    context
                        .command
                        .starts_with("export PI_TEST_PREFIX=prefix\n")
                );
                assert_eq!(
                    context.env.get(std::ffi::OsStr::new("PI_MODEL")).unwrap(),
                    "model-fixture"
                );
                assert!(
                    std::env::split_paths(context.env.get(std::ffi::OsStr::new("PATH")).unwrap())
                        .any(|path| path == crate::agent_dir().join("bin"))
                );
                context.command.push_str("; printf '|rewritten'");
                context.cwd = target.clone();
                context.env.insert("PI_TEST_HOOK".into(), "hooked".into());
                Ok(context)
            }),
        );
        config.set_context(ShellContext {
            id: uuid::Uuid::nil(),
            path: None,
            provider: "fixture".into(),
            model: "model-fixture".into(),
            reasoning_level: Some("low".into()),
        });
        let tool = CodingTool {
            root: root.path().into(),
            unrestricted: true,
            shell: config.clone(),
            kind: Kind::Bash,
        };
        let result = tool.shell(&json!({"command":"printf '%s|%s|%s|%s' \"$PI_TEST_PREFIX\" \"$PI_TEST_HOOK\" \"$PI_MODEL\" \"$PWD\""}), &pi_rs::CancellationToken::new()).await.unwrap();
        assert_eq!(
            result.output.script,
            format!("prefix|hooked|model-fixture|{}|rewritten", subdir.display())
        );
        let user = CodingTools::local(root.path())
            .unwrap()
            .with_shell_config(config);
        let result = user
            .execute_shell(
                "printf '%s' \"$PI_TEST_PREFIX\"",
                None,
                &pi_rs::CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert_eq!(result.output, "prefix");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn model_shell_can_disable_session_metadata() {
        let root = tempfile::tempdir().unwrap();
        let config = ShellConfig::default()
            .with_session_environment(false)
            .with_spawn_hook(Arc::new(|context| {
                assert!(
                    !context
                        .env
                        .contains_key(std::ffi::OsStr::new("PI_SESSION_ID"))
                );
                assert!(!context.env.contains_key(std::ffi::OsStr::new("PI_MODEL")));
                Ok(context)
            }));
        config.set_context(ShellContext {
            id: uuid::Uuid::nil(),
            path: None,
            provider: "fixture".into(),
            model: "model-fixture".into(),
            reasoning_level: None,
        });
        let tool = CodingTool {
            root: root.path().into(),
            unrestricted: true,
            shell: config,
            kind: Kind::Bash,
        };
        let result = tool
            .shell(
                &json!({"command":"printf '%s' \"${PI_MODEL-unset}\""}),
                &pi_rs::CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(result.output.script, "unset");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn model_shell_receives_external_session_identity() {
        let root = tempfile::tempdir().unwrap();
        let config = ShellConfig::default();
        config.set_context_with_external_id(
            ShellContext {
                id: uuid::Uuid::new_v4(),
                path: None,
                provider: "fixture".into(),
                model: "model".into(),
                reasoning_level: None,
            },
            "legacy 日本語".into(),
        );
        let tool = CodingTool {
            root: root.path().into(),
            unrestricted: true,
            shell: config,
            kind: Kind::Bash,
        };
        let result = tool
            .shell(
                &json!({"command":"printf '%s' \"$PI_SESSION_ID\""}),
                &pi_rs::CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(result.output.script, "legacy 日本語");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn failing_shell_spawn_hook_stops_execution() {
        let root = tempfile::tempdir().unwrap();
        let config = ShellConfig::default()
            .with_spawn_hook(Arc::new(|_| Err(Error::Config("blocked by hook".into()))));
        let tool = CodingTool {
            root: root.path().into(),
            unrestricted: true,
            shell: config,
            kind: Kind::Bash,
        };
        let result = tool
            .shell(
                &json!({"command":"touch should-not-exist"}),
                &pi_rs::CancellationToken::new(),
            )
            .await;
        assert!(matches!(result, Err(Error::Config(message)) if message == "blocked by hook"));
        assert!(!root.path().join("should-not-exist").exists());
    }

    struct StreamingShell;
    #[async_trait::async_trait]
    impl pi_rs::Extension for StreamingShell {
        fn id(&self) -> &str {
            "streaming-shell"
        }
        async fn execute_user_bash(
            &self,
            event: &pi_rs::UserBashEvent,
            _: Option<&pi_rs::ExtensionState>,
            _: Option<Duration>,
            cancel: pi_rs::CancellationToken,
            output: tokio::sync::mpsc::Sender<Vec<u8>>,
        ) -> pi_rs::ExtensionResult<Option<i32>> {
            if event.command == "large" {
                output
                    .send(vec![b'x'; 60_000])
                    .await
                    .map_err(|error| error.to_string())?;
                return Ok(Some(0));
            }
            for chunk in [
                b"\x1b[31m\xe6".as_slice(),
                b"\x97\xa5\xe6\x9c\xac\x1b[0m\r\n".as_slice(),
            ] {
                output
                    .send(chunk.to_vec())
                    .await
                    .map_err(|error| error.to_string())?;
            }
            if event.command == "wait" {
                cancel.cancelled().await;
            }
            Ok(Some(7))
        }
    }

    #[tokio::test]
    async fn user_shell_operations_stream_sanitized_utf8_and_keep_output_on_timeout() {
        let directory = tempfile::tempdir().unwrap();
        let tools = CodingTools::local(directory.path()).unwrap();
        let mut event = pi_rs::UserBashEvent {
            command: "remote".into(),
            exclude_from_context: true,
            cwd: directory.path().into(),
        };
        let mut streamed = String::new();
        let execution = tools
            .execute_shell_operations(
                &event,
                &StreamingShell,
                None,
                None,
                &pi_rs::CancellationToken::new(),
                &mut |chunk| streamed.push_str(chunk),
            )
            .await
            .unwrap();
        assert_eq!(execution.output, "日本\n");
        assert_eq!(streamed, execution.output);
        assert_eq!(execution.exit_code, Some(7));
        assert!(execution.exclude_from_context);
        event.command = "wait".into();
        let execution = tools
            .execute_shell_operations(
                &event,
                &StreamingShell,
                None,
                Some(Duration::from_millis(30)),
                &pi_rs::CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert!(execution.cancelled);
        assert!(execution.output.starts_with("日本\n"));
        assert!(execution.output.contains("Command timed out"));
        event.command = "large".into();
        let execution = tools
            .execute_shell_operations(
                &event,
                &StreamingShell,
                None,
                None,
                &pi_rs::CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert!(execution.truncated);
        let path = execution.full_output_path.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), vec![b'x'; 60_000]);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn grep_exposes_and_honors_large_context() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("fixture"),
            format!("{}needle\n", "before\n".repeat(1001)),
        )
        .unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
        };
        assert!(
            tool.spec().parameters["properties"]["context"]
                .get("maximum")
                .is_none()
        );
        let validator = jsonschema::validator_for(&tool.spec().parameters).unwrap();
        for context in [json!(1001), json!(1001.0), json!(1e20)] {
            let args = json!({"pattern":"needle", "context":context});
            assert!(validator.is_valid(&args));
            let outcome = tool
                .invoke(
                    args,
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            assert!(outcome.tool_content().starts_with("fixture-1- before\n"));
        }
    }

    #[test]
    fn unrestricted_grep_accepts_more_than_one_hundred_thousand_matches() {
        let root = tempfile::tempdir().unwrap();
        let count = 100_001usize;
        std::fs::write(root.path().join("fixture"), "needle\n".repeat(count)).unwrap();
        let mut tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
        };
        let args = json!({"pattern":"needle", "limit":200_000, "context":1});
        assert!(
            jsonschema::validator_for(&tool.spec().parameters)
                .unwrap()
                .is_valid(&args)
        );
        match tool
            .search(&args, &pi_rs::CancellationToken::new())
            .unwrap()
        {
            Outcome::SucceededWithDetails { details, .. } => {
                assert!(details.get("matchLimitReached").is_none());
                assert_eq!(details["truncation"]["totalLines"], count);
            }
            other => panic!("expected truncated result with details, got {other:?}"),
        }
        tool.unrestricted = false;
        assert!(
            !jsonschema::validator_for(&tool.spec().parameters)
                .unwrap()
                .is_valid(&args)
        );
    }

    #[tokio::test]
    async fn local_tool_argument_coercion_stays_within_the_unrestricted_profile() {
        let root = tempfile::tempdir().unwrap();
        let mut tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
        };
        let args = json!({
            "pattern": 42,
            "path": null,
            "ignoreCase": "TRUE",
            "literal": 1,
            "limit": "1.5",
            "context": "0x2",
        });
        let prepared = tool.prepare_arguments(args.clone()).await.unwrap();
        assert_eq!(
            prepared,
            json!({"pattern":"42", "ignoreCase":true, "literal":true, "limit":1.5, "context":2})
        );
        assert!(
            jsonschema::validator_for(&tool.spec().parameters)
                .unwrap()
                .is_valid(&prepared)
        );
        tool.unrestricted = false;
        assert_eq!(tool.prepare_arguments(args.clone()).await.unwrap(), args);

        tool.unrestricted = true;
        tool.kind = Kind::Edit(None);
        let prepared = tool
            .prepare_arguments(json!({"path":true,"edits":"[{\"oldText\":42,\"newText\":null}]"}))
            .await
            .unwrap();
        assert_eq!(
            prepared,
            json!({"path":"true", "edits":[{"oldText":"42","newText":"null"}]})
        );
    }

    #[test]
    fn local_tool_numeric_strings_follow_javascript_conversion() {
        for (input, expected) in [
            ("", Some(0.0)),
            ("\u{feff} 4.5e1 ", Some(45.0)),
            ("0Xf", Some(15.0)),
            ("0b10", Some(2.0)),
            ("0o10", Some(8.0)),
            ("1n", Some(1.0)),
            ("-1n", Some(-1.0)),
            ("FALSE", Some(0.0)),
            (" true ", None),
            ("0x+1", None),
            ("-0x10", None),
            ("01n", None),
            ("9007199254740992n", None),
            ("1e400", None),
        ] {
            assert_eq!(parse_local_tool_number(input), expected, "{input}");
        }
        // A radix value just above a halfway point must round up even when its
        // lowest set bit falls outside the integer prefix.
        let long = format!("0b1{}1{}1", "0".repeat(52), "0".repeat(80));
        assert_eq!(
            parse_local_tool_number(&long),
            Some(2.0_f64.powi(134) + 2.0_f64.powi(82))
        );
    }

    #[tokio::test]
    async fn unrestricted_grep_numeric_limits_through_dispatch() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("fixture"), "needle\n".repeat(4)).unwrap();
        let mut tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
        };
        let validator = jsonschema::validator_for(&tool.spec().parameters).unwrap();
        for (limit, count, notice, effective) in [
            (
                json!(0),
                1,
                "1 matches limit reached. Use limit=2",
                json!(1.0),
            ),
            (
                json!(-3),
                1,
                "1 matches limit reached. Use limit=2",
                json!(1.0),
            ),
            (
                json!(2.0),
                2,
                "2 matches limit reached. Use limit=4",
                json!(2.0),
            ),
            (
                json!(2.5),
                2,
                "2 matches limit reached. Use limit=4",
                json!(2.0),
            ),
            (
                json!("0b10"),
                2,
                "2 matches limit reached. Use limit=4",
                json!(2.0),
            ),
        ] {
            let args = tool
                .prepare_arguments(json!({"pattern":"needle", "limit":limit, "context":1}))
                .await
                .unwrap();
            assert!(validator.is_valid(&args));
            let outcome = tool
                .invoke(
                    args,
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            match outcome {
                Outcome::SucceededWithDetails { output, details } => {
                    assert_eq!(
                        output
                            .lines()
                            .filter(|line| line.contains(": needle"))
                            .count(),
                        count
                    );
                    assert!(output.contains(notice), "{output}");
                    assert_eq!(details["matchLimitReached"], effective);
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        for limit in [json!(1e100), json!(18446744073709551615u64)] {
            let args = json!({"pattern":"needle", "limit":limit});
            assert!(validator.is_valid(&args));
            let outcome = tool
                .invoke(
                    args,
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            assert_eq!(outcome.tool_content().lines().count(), 4);
        }
        tool.unrestricted = false;
        let scoped = jsonschema::validator_for(&tool.spec().parameters).unwrap();
        assert!(!scoped.is_valid(&json!({"pattern":"needle", "limit":2.5})));
    }

    #[tokio::test]
    async fn local_file_queries_report_missing_paths_and_cancellation() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("file.txt"), "match\nmatch\n").unwrap();
        let mut tool = CodingTool {
            root: root.clone(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
        };
        let cancellation = pi_rs::CancellationToken::new();
        let context = || ToolContext {
            operation_id: uuid::Uuid::nil(),
            cancellation: cancellation.clone(),
        };
        let output = tool
            .invoke(json!({"pattern": "match", "limit": 0}), context())
            .await
            .tool_content();
        assert!(output.starts_with("file.txt:1: match\n"));
        assert!(!output.contains("file.txt:2:"));
        for kind in [Kind::Grep, Kind::List] {
            tool.kind = kind;
            for path in ["missing", "file.txt/child"] {
                let mut args = json!({"path": path});
                if matches!(tool.kind, Kind::Grep) {
                    args["pattern"] = json!("match");
                }
                let output = tool.invoke(args, context()).await;
                if cfg!(unix) && matches!(tool.kind, Kind::Grep) && path == "file.txt/child" {
                    let absolute = root.join(path);
                    assert!(matches!(output, Outcome::Failed(message)
                        if message == format!("Could not check {0}: ENOTDIR: not a directory, stat '{0}'", absolute.display())));
                } else {
                    assert!(matches!(output, Outcome::Failed(message)
                        if message == format!("Path not found: {}", root.join(path).display())));
                }
            }
        }
        tool.kind = Kind::Read {
            auto_resize: true,
            profile: None,
            unsupported_image_model: None,
        };
        for path in ["missing", "missing/nested file.txt"] {
            let output = tool.invoke(json!({"path": path}), context()).await;
            assert!(matches!(output, Outcome::Failed(message)
                if message == format!("ENOENT: no such file or directory, access '{}'", root.join(path).display())));
        }
        cancellation.cancel();
        tool.kind = Kind::Read {
            auto_resize: true,
            profile: None,
            unsupported_image_model: None,
        };
        assert!(matches!(
            tool.invoke(json!({"path":"file.txt"}), context()).await,
            Outcome::Failed(message) if message == "Operation aborted"
        ));
        for kind in [Kind::Grep, Kind::Find, Kind::List] {
            tool.kind = kind;
            let output = tool.invoke(json!({"pattern": "match"}), context()).await;
            assert!(matches!(output, Outcome::Failed(message) if message == "Operation aborted"));
        }
    }

    #[tokio::test]
    async fn unrestricted_grep_reports_ripgrep_glob_errors_before_regex_errors() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("file.txt"), "needle").unwrap();
        let grep = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
        };
        let context = || ToolContext {
            operation_id: uuid::Uuid::nil(),
            cancellation: pi_rs::CancellationToken::new(),
        };
        for (glob, path, pattern) in [
            ("[abc", ".", "needle"),
            ("![abc", ".", "needle"),
            ("./[abc", ".", "needle"),
            ("[abc", "file.txt", "needle"),
            ("[abc", ".", "["),
        ] {
            let outcome = grep
                .invoke(
                    json!({"pattern":pattern, "path":path, "glob":glob}),
                    context(),
                )
                .await;
            let expected =
                format!("rg: error parsing glob '{glob}': unclosed character class; missing ']'");
            assert!(
                matches!(&outcome, Outcome::Failed(message) if *message == expected),
                "{outcome:?}"
            );
        }
    }

    #[tokio::test]
    async fn grep_reports_ripgrep_regex_parse_error() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("file.txt"), "text").unwrap();
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
        };
        let result = tool
            .invoke(
                json!({"pattern":"[","path":"file.txt"}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        assert!(
            matches!(&result, Outcome::Failed(message)
            if message == "rg: regex parse error:\n    (?:[)\n       ^\nerror: unclosed character class"),
            "{result:?}"
        );
        let result = tool
            .invoke(
                json!({"pattern":"(?=a)","path":"file.txt"}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        assert!(
            matches!(&result, Outcome::Failed(message)
            if message == "rg: regex parse error:\n    (?:(?=a))\n       ^^^\nerror: look-around, including look-ahead and look-behind, is not supported\n\nConsider enabling PCRE2 with the --pcre2 flag, which can handle backreferences\nand look-around."),
            "{result:?}"
        );
        for pattern in [r"\1", "backreferences["] {
            let result = tool
                .invoke(
                    json!({"pattern":pattern,"path":"file.txt"}),
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            assert!(
                matches!(&result, Outcome::Failed(message)
                if message.ends_with("\n\nConsider enabling PCRE2 with the --pcre2 flag, which can handle backreferences\nand look-around.")),
                "{result:?}"
            );
        }
        let scoped = CodingTool {
            unrestricted: false,
            ..tool
        };
        let result = scoped
            .invoke(
                json!({"pattern":"[","path":"file.txt"}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        assert!(
            matches!(&result, Outcome::Failed(message) if message.starts_with("configuration: regex parse error:")),
            "{result:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn read_reports_non_directory_parent_with_requested_path() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("file"), "contents").unwrap();
        std::os::unix::fs::symlink("file", root.join("alias")).unwrap();
        let tool = CodingTool {
            root: root.clone(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        let result = tool
            .invoke(
                json!({"path":"alias/child"}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        assert!(
            matches!(&result, Outcome::Failed(message)
            if message == &format!("ENOTDIR: not a directory, access '{}'", root.join("alias/child").display())),
            "{result:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn read_reports_access_denied_with_requested_symlink_path() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        assert!(is_unix_access_denied(&std::io::Error::from_raw_os_error(
            libc::EACCES
        )));
        assert!(!is_unix_access_denied(&std::io::Error::from_raw_os_error(
            libc::EPERM
        )));
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let path = root.join("private");
        let link = root.join("alias");
        std::fs::write(&path, "contents").unwrap();
        symlink("private", &link).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let probe = std::fs::File::open(&path);
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        let result = tool
            .invoke(
                json!({"path":"alias"}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        if let Err(error) = probe {
            assert_eq!(error.raw_os_error(), Some(libc::EACCES));
            assert!(matches!(result, Outcome::Failed(message)
                if message == format!("EACCES: permission denied, access '{}'", link.display())));
        } else {
            assert!(matches!(result, Outcome::Succeeded(text) if text == "contents"));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn read_reports_inaccessible_parent() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let parent = root.join("private");
        let path = parent.join("file");
        std::fs::create_dir(&parent).unwrap();
        std::fs::write(&path, "contents").unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o000)).unwrap();
        let probe = std::fs::File::open(&path);
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        let result = tool
            .invoke(
                json!({"path":"private/file"}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
        if let Err(error) = probe {
            assert_eq!(error.raw_os_error(), Some(libc::EACCES));
            assert!(matches!(result, Outcome::Failed(message)
                if message == format!("EACCES: permission denied, access '{}'", path.display())));
        } else {
            assert!(matches!(result, Outcome::Succeeded(text) if text == "contents"));
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn edit_rejects_read_only_file_even_with_writable_parent() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let path = root.join("readonly.txt");
        std::fs::write(&path, "before\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();
        let probe = local_edit_access(&path);
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let result = tool
            .invoke(
                json!({"path":"readonly.txt","edits":[{"oldText":"before","newText":"after"}]}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        let content = std::fs::read_to_string(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        if let Err(error) = probe {
            assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
            assert!(
                matches!(result, Outcome::Failed(message) if message == "Could not edit file: readonly.txt. Error code: EACCES.")
            );
            assert_eq!(content, "before\n");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn edit_reports_inaccessible_parent() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let parent = root.join("private");
        std::fs::create_dir(&parent).unwrap();
        let file = parent.join("file");
        std::fs::write(&file, "before").unwrap();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o000)).unwrap();
        let probe = local_edit_access(&file);
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let result = tool
            .invoke(
                json!({"path":"private/file","edits":[{"oldText":"before","newText":"after"}]}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
        if let Err(error) = probe {
            assert_eq!(error.raw_os_error(), Some(libc::EACCES));
            assert!(
                matches!(result, Outcome::Failed(message) if message == "Could not edit file: private/file. Error code: EACCES.")
            );
            assert_eq!(std::fs::read_to_string(file).unwrap(), "before");
        }
    }

    #[cfg(unix)]
    #[test]
    fn edit_formats_unix_access_codes() {
        for (errno, code) in [
            (libc::EROFS, "EROFS"),
            (libc::ENOTDIR, "ENOTDIR"),
            (libc::ELOOP, "ELOOP"),
            (libc::ENAMETOOLONG, "ENAMETOOLONG"),
        ] {
            assert!(
                matches!(unix_edit_access_error(std::io::Error::from_raw_os_error(errno), "name"),
                Error::Config(message) if message == format!("Could not edit file: name. Error code: {code}."))
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn edit_reports_oversized_path_component() {
        let directory = tempfile::tempdir().unwrap();
        let name = "a".repeat(4096);
        let tool = CodingTool {
            root: directory.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let result = tool
            .invoke(
                json!({"path":name,"edits":[{"oldText":"before","newText":"after"}]}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        assert!(
            matches!(result, Outcome::Failed(message) if message == format!("Could not edit file: {name}. Error code: ENAMETOOLONG."))
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn edit_rejects_windows_readonly_file_before_matching() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let path = root.join("readonly.txt");
        std::fs::write(&path, "before").unwrap();
        let original_permissions = std::fs::metadata(&path).unwrap().permissions();
        let mut permissions = original_permissions.clone();
        permissions.set_readonly(true);
        std::fs::set_permissions(&path, permissions).unwrap();
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let result = tool
            .invoke(
                json!({"path":"readonly.txt","edits":[{"oldText":"missing","newText":"after"}]}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        std::fs::set_permissions(&path, original_permissions).unwrap();
        assert!(
            matches!(result, Outcome::Failed(message) if message == "Could not edit file: readonly.txt. Error code: EPERM.")
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), "before");
    }

    #[cfg(unix)]
    #[test]
    fn grep_single_file_uses_requested_symlink_name() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("original.txt"), "before\nneedle\nafter\n").unwrap();
        std::os::unix::fs::symlink("original.txt", root.path().join("alias.txt")).unwrap();
        let cancellation = pi_rs::CancellationToken::new();
        for unrestricted in [false, true] {
            let tool = CodingTool {
                root: root.path().canonicalize().unwrap(),
                unrestricted,
                shell: ShellConfig::default(),
                kind: Kind::Grep,
            };
            for (path, expected) in [("alias.txt", "alias.txt"), ("original.txt", "original.txt")] {
                let output = tool
                    .search(
                        &json!({"path":path,"pattern":"needle","context":1}),
                        &cancellation,
                    )
                    .unwrap()
                    .tool_content();
                assert_eq!(
                    output,
                    format!("{expected}-1- before\n{expected}:2: needle\n{expected}-3- after")
                );
            }
        }
        let outside = tempfile::NamedTempFile::new().unwrap();
        std::os::unix::fs::symlink(outside.path(), root.path().join("outside.txt")).unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
        };
        assert!(
            tool.search(
                &json!({"path":"outside.txt","pattern":"needle"}),
                &cancellation
            )
            .unwrap_err()
            .to_string()
            .contains("path is outside the workspace")
        );
    }

    #[test]
    fn user_shell_stream_removes_only_the_initial_utf8_bom() {
        let mut stream = ShellStream::default();
        let mut filter = UserShellFilter::default();
        let mut text = String::new();
        for byte in "\u{feff}first\u{feff}second".as_bytes() {
            stream.push(&[*byte], &mut |part| text.push_str(&filter.filter(part)));
        }
        stream.finish(&mut |part| text.push_str(&filter.filter(part)));
        text.push_str(&filter.finish());
        assert_eq!(text, "first\u{feff}second");
    }

    #[test]
    fn user_shell_filter_handles_fragmented_escape_sequences() {
        let mut filter = UserShellFilter::default();
        let output = [
            "A\u{1b}[",
            "31mred\u{1b}[0m\r\n",
            "\u{1b}]0;title",
            "\u{7}ok\u{0}\u{fff9}",
        ]
        .into_iter()
        .map(|part| filter.filter(part))
        .collect::<String>();
        assert_eq!(output, "Ared\nok");
    }

    #[test]
    fn user_shell_filter_flushes_incomplete_escapes_and_preserves_delete() {
        let mut filter = UserShellFilter::default();
        assert_eq!(filter.filter("x\u{1b}[<35;59"), "x");
        assert_eq!(filter.finish(), "");
        assert_eq!(filter.filter("x\u{7f}y"), "x\u{7f}y");
        assert_eq!(filter.filter("x\u{1b}]title"), "x");
        assert_eq!(filter.finish(), "itle");
    }

    #[test]
    fn shell_updates_preserve_multibyte_boundaries() {
        let mut decoder = ShellStream::default();
        let mut text = String::new();
        let mut output = |chunk: &str| text.push_str(chunk);
        for byte in "日本語".as_bytes() {
            decoder.push(&[*byte], &mut output);
        }
        decoder.finish(&mut output);
        assert_eq!(text, "日本語");
    }
    #[tokio::test]
    async fn explicit_shell_preserves_failed_output_and_cancelled_processes() {
        let directory = tempfile::tempdir().unwrap();
        let tools = CodingTools::local(directory.path()).unwrap();
        if !cfg!(windows) {
            let mut streamed = String::new();
            let result = tools
                .execute_shell(
                    "printf '\\033[31mred\\033[0m\\r\\n'",
                    None,
                    &pi_rs::CancellationToken::new(),
                    &mut |chunk| streamed.push_str(chunk),
                )
                .await
                .unwrap();
            assert_eq!(result.output, "red\n");
            assert_eq!(streamed, result.output);
        }
        if !cfg!(windows) {
            let result = tools
                .execute_shell(
                    "head -c 52000 /dev/zero; printf hello",
                    None,
                    &pi_rs::CancellationToken::new(),
                    &mut |_| {},
                )
                .await
                .unwrap();
            assert_eq!(result.output, "hello");
            assert!(!result.truncated);
            let path = result.full_output_path.unwrap();
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello");
            std::fs::remove_file(path).unwrap();
        }
        if !cfg!(windows) {
            for (command, expected) in [
                ("printf '\\357\\273\\277first'", "first"),
                ("printf '\\000\\357\\273\\277second'", "\u{feff}second"),
            ] {
                let mut streamed = String::new();
                let result = tools
                    .execute_shell(
                        command,
                        None,
                        &pi_rs::CancellationToken::new(),
                        &mut |part| streamed.push_str(part),
                    )
                    .await
                    .unwrap();
                assert_eq!(streamed, expected);
                assert_eq!(result.output, expected);
            }
        }
        for command in ["", "  "] {
            let result = tools
                .execute_shell(command, None, &pi_rs::CancellationToken::new(), &mut |_| {})
                .await
                .unwrap();
            assert_eq!(result.exit_code, Some(0));
            assert!(result.output.is_empty());
        }
        let command = if cfg!(windows) {
            "Write-Output 'failed'; exit 7"
        } else {
            "printf failed; exit 7"
        };
        let result = tools
            .execute_shell(command, None, &pi_rs::CancellationToken::new(), &mut |_| {})
            .await
            .unwrap();
        assert_eq!(result.exit_code, Some(7));
        assert!(result.output.contains("failed"));
        let cancellation = pi_rs::CancellationToken::new();
        let cancel = cancellation.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            cancel.cancel();
        });
        let command = if cfg!(windows) {
            "Start-Sleep -Seconds 10"
        } else {
            "sleep 10"
        };
        let result = tools
            .execute_shell(command, None, &cancellation, &mut |_| {})
            .await
            .unwrap();
        assert!(result.cancelled);
        let result = tools
            .execute_shell(
                command,
                Some(Duration::from_millis(10)),
                &pi_rs::CancellationToken::new(),
                &mut |_| {},
            )
            .await
            .unwrap();
        assert!(result.cancelled);
        assert!(result.output.contains("Command timed out"));
    }

    #[test]
    fn concurrent_disjoint_edits_are_serialized_and_return_diffs() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("file.txt"), "alpha beta\n").unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let handles = [("alpha", "A"), ("beta", "B")]
            .into_iter()
            .map(|(old, new)| {
                let root = root.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let tool = CodingTool {
                        root,
                        unrestricted: false,
                        shell: ShellConfig::default(),
                        kind: Kind::Edit(None),
                    };
                    barrier.wait();
                    tool.edit(&json!({"path":"file.txt","oldText":old,"newText":new}))
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        barrier.wait();
        for handle in handles {
            let Outcome::SucceededWithDetails { output, details } = handle.join().unwrap() else {
                panic!("expected edit details");
            };
            assert_eq!(output, "Successfully replaced 1 block(s) in file.txt.");
            assert!(details["patch"].as_str().unwrap().contains("@@"));
        }
        assert_eq!(
            std::fs::read_to_string(root.join("file.txt")).unwrap(),
            "A B\n"
        );
    }

    #[tokio::test]
    async fn read_image_records_model_omission_as_metadata_only() {
        let directory = tempfile::tempdir().unwrap();
        image::RgbImage::from_pixel(2, 2, image::Rgb([1, 2, 3]))
            .save(directory.path().join("image.png"))
            .unwrap();
        let selected = ReadImageModel::default();
        let tools = CodingTools::local(directory.path())
            .unwrap()
            .with_read_image_model(selected.clone());
        let tool = tools
            .tools()
            .into_iter()
            .find(|tool| tool.spec().name == "read")
            .unwrap();
        for (id, capability) in [
            ("text-model", Some(false)),
            ("vision-model", Some(true)),
            ("another-text-model", Some(false)),
            ("unknown-model", None),
        ] {
            selected.set(id, capability);
            let result = tool
                .invoke(
                    json!({"path":"image.png"}),
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            let (data, details) = match &result {
                Outcome::StructuredWithDetails { data, details, .. } => (data, Some(details)),
                Outcome::Structured { data, .. } => (data, None),
                other => panic!("expected image, got {other:?}"),
            };
            assert_eq!(
                details,
                (capability == Some(false))
                    .then(|| json!({"imageUnsupportedByModel":id}))
                    .as_ref()
            );
            assert_eq!(data["content"][0]["text"], "Read image file [image/png]");
            assert_eq!(data["content"][1]["type"], "image");
            let (text, images) = pi_rs::extract_tool_images(result.tool_content());
            assert_eq!(images.len(), 1);
            assert!(!text.contains(id));
            assert!(!text.contains("does not support images"));
        }
    }

    #[test]
    fn read_image_notes_when_current_model_is_text_only() {
        let directory = tempfile::tempdir().unwrap();
        image::RgbImage::from_pixel(2, 2, image::Rgb([1, 2, 3]))
            .save(directory.path().join("image.png"))
            .unwrap();
        std::fs::write(directory.path().join("text.txt"), "plain").unwrap();
        for support in [None, Some(true), Some(false)] {
            let tool = CodingTool {
                root: directory.path().canonicalize().unwrap(),
                unrestricted: true,
                shell: ShellConfig::default(),
                kind: Kind::Read {
                    auto_resize: true,
                    profile: None,
                    unsupported_image_model: (support == Some(false))
                        .then_some(UnsupportedImageModel::Legacy),
                },
            };
            let Outcome::Structured { data, .. } = tool
                .read(
                    &json!({"path":"image.png"}),
                    &pi_rs::CancellationToken::new(),
                )
                .unwrap()
            else {
                panic!("expected image")
            };
            let note = data["content"][0]["text"].as_str().unwrap();
            assert_eq!(note.contains("[Current model does not support images. The image will be omitted from this request.]"), support == Some(false));
            assert_eq!(data["content"][1]["type"], "image");
            assert_eq!(
                tool.read(
                    &json!({"path":"text.txt"}),
                    &pi_rs::CancellationToken::new()
                )
                .unwrap()
                .tool_content(),
                "plain"
            );
        }
    }

    #[test]
    fn oriented_tiff_is_applied_with_and_without_resizing() {
        // Little-endian TIFF: two RGB pixels with orientation 6 (90° clockwise).
        let mut tiff = b"II\x2a\0\x08\0\0\0".to_vec();
        let entries: [(u16, u16, u32, u32); 11] = [
            (256, 4, 1, 2),
            (257, 4, 1, 1),
            (258, 3, 3, 146),
            (259, 3, 1, 1),
            (262, 3, 1, 2),
            (273, 4, 1, 152),
            (274, 3, 1, 6),
            (277, 3, 1, 3),
            (278, 4, 1, 1),
            (279, 4, 1, 6),
            (284, 3, 1, 1),
        ];
        tiff.extend_from_slice(&(entries.len() as u16).to_le_bytes());
        for (tag, ty, count, value) in entries {
            tiff.extend_from_slice(&tag.to_le_bytes());
            tiff.extend_from_slice(&ty.to_le_bytes());
            tiff.extend_from_slice(&count.to_le_bytes());
            tiff.extend_from_slice(&value.to_le_bytes());
        }
        tiff.extend_from_slice(&0u32.to_le_bytes());
        tiff.extend_from_slice(&[8, 0, 8, 0, 8, 0, 255, 0, 0, 0, 255, 0]);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("oriented.tiff");
        std::fs::write(&path, tiff).unwrap();
        for auto_resize in [true, false] {
            let tool = CodingTool {
                root: dir.path().to_path_buf(),
                unrestricted: true,
                shell: ShellConfig::default(),
                kind: Kind::Read {
                    auto_resize,
                    profile: None,
                    unsupported_image_model: None,
                },
            };
            let value = tool.read_image(&path).unwrap().unwrap();
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(value["content"][1]["data"].as_str().unwrap())
                .unwrap();
            let image = image::load_from_memory(&bytes).unwrap().to_rgb8();
            assert_eq!(image.dimensions(), (1, 2));
            assert_eq!(image.get_pixel(0, 0).0, [255, 0, 0]);
            assert_eq!(image.get_pixel(0, 1).0, [0, 255, 0]);
        }
    }

    #[test]
    fn converted_image_can_exceed_source_limit_before_resize() {
        let (width, height) = (2048, 3413);
        let mut state = 0x12345678u32;
        let pixels: Vec<u8> = (0..width * height * 3)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect();
        let image = image::RgbImage::from_raw(width, height, pixels).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.bmp");
        image.save(&path).unwrap();
        assert!(
            path.metadata().unwrap().len() < crate::image_profile::MAX_IMAGE_SOURCE_BYTES as u64
        );
        let mut png = Vec::new();
        image::DynamicImage::ImageRgb8(image)
            .write_to(&mut Cursor::new(&mut png), image::ImageFormat::Png)
            .unwrap();
        assert!(
            png.len() > crate::image_profile::MAX_IMAGE_SOURCE_BYTES,
            "PNG size: {}",
            png.len()
        );
        drop(png);
        let tool = CodingTool {
            root: dir.path().to_path_buf(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: Some(crate::image_profile::ImageResizeProfile {
                    max_width: Some(32),
                    max_height: Some(32),
                    ..Default::default()
                }),
                unsupported_image_model: None,
            },
        };
        let value = tool.read_image(&path).unwrap().unwrap();
        assert_eq!(value["content"][1]["type"], "image");
    }

    #[test]
    fn no_resize_passes_through_corrupt_inline_images() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("broken.gif");
        let bytes = b"GIF89a broken";
        std::fs::write(&path, bytes).unwrap();
        let tool = CodingTool {
            root: dir.path().to_path_buf(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: false,
                profile: None,
                unsupported_image_model: None,
            },
        };
        let value = tool.read_image(&path).unwrap().unwrap();
        assert_eq!(value["content"][0]["text"], "Read image file [image/gif]");
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(value["content"][1]["data"].as_str().unwrap())
                .unwrap(),
            bytes
        );
        for (format, bytes) in [
            (
                image::ImageFormat::Png,
                b"\x89PNG\r\n\x1a\nbroken".as_slice(),
            ),
            (image::ImageFormat::Jpeg, b"\xff\xd8\xffbroken".as_slice()),
            (image::ImageFormat::Gif, b"GIF89a broken".as_slice()),
            (
                image::ImageFormat::WebP,
                b"RIFF\0\0\0\0WEBPbroken".as_slice(),
            ),
        ] {
            let reader = image::ImageReader::with_format(Cursor::new(bytes), format);
            let value = tool.process_image(&path, reader, format, None).unwrap();
            assert_eq!(value["content"][1]["mimeType"], format.to_mime_type());
            assert_eq!(
                base64::engine::general_purpose::STANDARD
                    .decode(value["content"][1]["data"].as_str().unwrap())
                    .unwrap(),
                bytes
            );
        }
    }

    #[test]
    fn bmp_conversion_and_resize_failures_are_distinct() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("image.bmp");
        image::RgbImage::from_pixel(8, 8, image::Rgb([1, 2, 3]))
            .save(&path)
            .unwrap();
        let tool = CodingTool {
            root: directory.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: Some(crate::image_profile::ImageResizeProfile {
                    max_bytes: Some(1),
                    ..Default::default()
                }),
                unsupported_image_model: None,
            },
        };
        let result = tool.read_image(&path).unwrap().unwrap();
        assert_eq!(
            result["content"][0]["text"],
            "Read image file [image/bmp]\n[Image omitted: could not be resized below the inline image size limit.]"
        );
        let tool = CodingTool {
            kind: Kind::Read {
                auto_resize: false,
                profile: None,
                unsupported_image_model: None,
            },
            ..tool
        };
        let result = tool.read_image(&path).unwrap().unwrap();
        assert_eq!(
            result["content"][0]["text"],
            "Read image file [image/png]\n[Image converted from image/bmp to image/png.]"
        );
        assert_eq!(result["content"][1]["mimeType"], "image/png");
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(result["content"][1]["data"].as_str().unwrap())
            .unwrap();
        assert_eq!(
            image::load_from_memory(&bytes)
                .unwrap()
                .to_rgb8()
                .get_pixel(0, 0)
                .0,
            [1, 2, 3]
        );
        std::fs::write(&path, b"BM broken").unwrap();
        let result = tool.read_image(&path).unwrap().unwrap();
        assert_eq!(
            result["content"][0]["text"],
            "Read image file [image/bmp]\n[Image omitted: could not be converted to a supported inline image format.]"
        );
    }

    #[test]
    fn invalid_image_profile_precedes_conversion_failure() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("broken.bmp");
        std::fs::write(&path, b"BM broken").unwrap();
        let tool = CodingTool {
            root: directory.path().to_path_buf(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: Some(crate::image_profile::ImageResizeProfile {
                    max_bytes: Some(0),
                    ..Default::default()
                }),
                unsupported_image_model: None,
            },
        };
        let error = tool.read_image(&path).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("invalid model image resize profile")
        );
    }

    #[test]
    fn live_read_policy_preserves_in_flight_image_limits_and_updates_the_next_read() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("sample.png");
        image::RgbImage::from_pixel(64, 32, image::Rgb([12, 34, 56]))
            .save(&path)
            .unwrap();
        let model = ReadImageModel::default();
        let read = LiveReadTool {
            tool: CodingTool {
                root: directory.path().into(),
                unrestricted: true,
                shell: ShellConfig::default(),
                kind: Kind::Read {
                    auto_resize: true,
                    profile: None,
                    unsupported_image_model: None,
                },
            },
            model: model.clone(),
        };
        let profile = |width| crate::image_profile::ImageResizeProfile {
            max_width: Some(width),
            ..Default::default()
        };
        model.set_profile("small", Some(false), Some(profile(32)));
        let in_flight = read.snapshot();
        model.set_profile("smaller", Some(true), Some(profile(16)));
        for (tool, dimensions, unsupported) in [
            (in_flight, "32x16", Some("small")),
            (read.snapshot(), "16x8", None),
        ] {
            let result = tool.read_image(&path).unwrap().unwrap();
            assert!(
                result["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains(dimensions)
            );
            let outcome = tool.image_outcome(result, true);
            let model_id = match &outcome {
                Outcome::StructuredWithDetails { details, .. } => {
                    details["imageUnsupportedByModel"].as_str()
                }
                Outcome::Structured { .. } => None,
                other => panic!("expected an image, got {other:?}"),
            };
            assert_eq!(model_id, unsupported);
        }
    }

    #[test]
    fn local_image_reads_preserve_supported_bytes_and_report_resized_coordinates() {
        let directory = tempfile::tempdir().unwrap();
        let small = directory.path().join("small.jpg");
        image::RgbImage::from_pixel(32, 24, image::Rgb([12, 34, 56]))
            .save(&small)
            .unwrap();
        let wide = directory.path().join("wide.png");
        image::RgbImage::from_pixel(2100, 42, image::Rgb([12, 34, 56]))
            .save(&wide)
            .unwrap();
        let tool = CodingTool {
            root: directory.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        assert_eq!(tool.output_limit(), 8 * 1024 * 1024);
        let result = tool.read_image(&small).unwrap().unwrap();
        assert_eq!(result["content"][0]["text"], "Read image file [image/jpeg]");
        assert_eq!(result["content"][1]["mimeType"], "image/jpeg");
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(result["content"][1]["data"].as_str().unwrap())
                .unwrap(),
            std::fs::read(&small).unwrap()
        );
        let result = tool.read_image(&wide).unwrap().unwrap();
        let note = result["content"][0]["text"].as_str().unwrap();
        assert!(
            note.contains("original 2100x42, displayed at 2000x40"),
            "{note}"
        );
        assert!(note.contains("Multiply coordinates by 1.05"), "{note}");
        let tall = directory.path().join("tall.png");
        image::RgbImage::from_pixel(1, 4000, image::Rgb([12, 34, 56]))
            .save(&tall)
            .unwrap();
        let result = tool.read_image(&tall).unwrap().unwrap();
        let note = result["content"][0]["text"].as_str().unwrap();
        assert!(
            note.contains("Multiply x coordinates by 1.00 and y coordinates by 2.00"),
            "{note}"
        );
        let result = CodingTool {
            kind: Kind::Read {
                auto_resize: false,
                profile: None,
                unsupported_image_model: None,
            },
            ..tool
        }
        .read_image(&small)
        .unwrap()
        .unwrap();
        assert_eq!(result["content"][0]["text"], "Read image file [image/jpeg]");
    }

    #[test]
    fn image_reads_preserve_alpha_and_emit_bounded_multimodal_content() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("sample.png");
        image::RgbaImage::from_pixel(32, 24, image::Rgba([255, 0, 0, 128]))
            .save(&path)
            .unwrap();
        let tool = CodingTool {
            root: directory.path().canonicalize().unwrap(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        let value = tool.read_image(&path).unwrap().unwrap();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(value["content"][1]["data"].as_str().unwrap())
            .unwrap();
        let image = image::load_from_memory(&bytes).unwrap().to_rgba8();
        assert_eq!(image.dimensions(), (32, 24));
        assert_eq!(image.get_pixel(0, 0).0, [255, 0, 0, 128]);
        assert!(bytes.len() <= 512 * 1024);
    }

    #[test]
    fn local_profile_can_read_personal_skills_while_scoped_profile_cannot() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("project");
        std::fs::create_dir(&workspace).unwrap();
        let skill = directory.path().join("SKILL.md");
        std::fs::write(&skill, "personal skill").unwrap();
        let scoped = CodingTool {
            root: workspace.clone(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        assert!(scoped.path(skill.to_str().unwrap()).is_err());
        let local = CodingTool {
            root: workspace,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        assert_eq!(
            local
                .read(&json!({"path":skill}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            "personal skill"
        );
    }

    #[test]
    fn local_edit_diff_reports_a_new_leading_bom() {
        let directory = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            unrestricted: true,
            shell: ShellConfig::default(),
            root: directory.path().canonicalize().unwrap(),
            kind: Kind::Edit(None),
        };
        let path = tool.root.join("file.txt");
        for original_bom in ["", "\u{feff}"] {
            std::fs::write(&path, format!("{original_bom}one\r\nthree\r\n")).unwrap();
            let outcome = tool
                .edit(&json!({
                    "path": "file.txt",
                    "edits": [{"oldText": "one", "newText": "\u{feff}one"}]
                }))
                .unwrap();
            let Outcome::SucceededWithDetails { details, .. } = outcome else {
                panic!("expected edit details, got {outcome:?}");
            };
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                format!("{original_bom}\u{feff}one\r\nthree\r\n")
            );
            assert_eq!(details["firstChangedLine"], 1);
            assert_eq!(details["diff"], "-1 one\n+1 \u{feff}one\n 2 three");
            assert_eq!(
                details["patch"],
                "--- file.txt\n+++ file.txt\n@@ -1,2 +1,2 @@\n-one\n+\u{feff}one\n three\n"
            );
        }
    }

    #[test]
    fn edits_match_original_and_reject_overlap_without_writing() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("a.txt");
        std::fs::write(&path, "alpha beta gamma").unwrap();
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Edit(None),
        };
        tool.edit(&json!({"path":"a.txt","edits":[{"oldText":"alpha","newText":"beta"},{"oldText":"beta","newText":"delta"}]})).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "beta delta gamma");
        assert!(tool.edit(&json!({"path":"a.txt","edits":[{"oldText":"beta delta","newText":"x"},{"oldText":"delta","newText":"y"}]})).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "beta delta gamma");
    }

    #[tokio::test]
    async fn unrestricted_read_accepts_pi_numeric_paging() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("page.txt"), "a\nb\nc\nd\ne\n").unwrap();
        std::fs::write(root.join("long.txt"), "x".repeat(MAX_OUTPUT_BYTES + 1)).unwrap();
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        let validator = jsonschema::validator_for(&tool.spec().parameters).unwrap();
        let scoped = CodingTool {
            unrestricted: false,
            ..tool.clone()
        };
        let scoped_validator = jsonschema::validator_for(&scoped.spec().parameters).unwrap();
        assert!(!scoped_validator.is_valid(&json!({"path": "page.txt", "offset": 2.7})));
        assert!(!scoped_validator.is_valid(&json!({"path": "page.txt", "limit": -1})));
        for (offset, limit, expected) in [
            (0.0, 100.0, "a\nb\nc\nd\ne\n"),
            (
                -2.5,
                1.5,
                "a\n\n[4.5 more lines in file. Use offset=2.5 to continue.]",
            ),
            (
                2.7,
                1.5,
                "b\nc\n\n[2.8 more lines in file. Use offset=4.2 to continue.]",
            ),
            (
                1.0,
                0.0,
                "\n\n[6 more lines in file. Use offset=1 to continue.]",
            ),
            (
                1.0,
                -1.0,
                "a\nb\nc\nd\ne\n\n[7 more lines in file. Use offset=0 to continue.]",
            ),
            (
                2.2,
                -2.5,
                "b\nc\nd\ne\n\n[7.3 more lines in file. Use offset=-0.2999999999999998 to continue.]",
            ),
            (
                4.1,
                -1.0,
                "\n\n[3.9000000000000004 more lines in file. Use offset=3.0999999999999996 to continue.]",
            ),
        ] {
            let args = json!({"path":"page.txt", "offset":offset, "limit":limit});
            assert!(validator.is_valid(&args), "{args}");
            let result = tool
                .invoke(
                    args,
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            assert!(
                matches!(&result, Outcome::Succeeded(text) if text == expected),
                "{result:?}"
            );
        }
        for (path, offset, expected) in [
            (
                "page.txt",
                7.2,
                "Offset 7.2 is beyond end of file (6 lines total)",
            ),
            (
                "page.txt",
                1e30,
                "Offset 1e+30 is beyond end of file (6 lines total)",
            ),
            (
                "long.txt",
                1.5,
                crate::text_page::PI_FRACTIONAL_OVERSIZE_LINE,
            ),
        ] {
            let result = tool
                .invoke(
                    json!({"path":path, "offset":offset}),
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            assert!(
                matches!(&result, Outcome::Failed(message) if message == expected),
                "{result:?}"
            );
        }
    }

    #[test]
    fn write_creates_parents_and_read_pages_utf8() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Write,
        };
        assert_eq!(
            tool.write(&json!({"path":"src/a.txt","content":"first\n日本語\nlast\n"}))
                .unwrap(),
            "Successfully wrote to src/a.txt"
        );
        assert_eq!(
            tool.read(
                &json!({"path":"src/a.txt","offset":2,"limit":1}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "日本語\n\n[2 more lines in file. Use offset=3 to continue.]"
        );
        assert!(
            tool.write(&json!({"path":"../escape.txt","content":"bad"}))
                .is_err()
        );
    }

    #[tokio::test]
    async fn local_coding_tools_keep_literal_at_paths_distinct() {
        for unrestricted in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let plain_dir = root.path().join("types");
            let literal_dir = root.path().join("@types");
            std::fs::create_dir(&plain_dir).unwrap();
            std::fs::create_dir(&literal_dir).unwrap();
            let plain = plain_dir.join("global.d.ts");
            let literal = literal_dir.join("global.d.ts");
            std::fs::write(&plain, "plain needle\n").unwrap();
            std::fs::write(&literal, "literal needle\n").unwrap();
            std::fs::write(plain_dir.join("plain-only.d.ts"), "").unwrap();
            std::fs::write(literal_dir.join("literal-only.d.ts"), "").unwrap();
            let tools = if unrestricted {
                CodingTools::local(root.path())
            } else {
                CodingTools::new(root.path())
            }
            .unwrap()
            .tools();
            let call = async |name: &str, args: Value| {
                let tool = tools.iter().find(|tool| tool.spec().name == name).unwrap();
                let args = tool.prepare_arguments(args).await.unwrap();
                tool.invoke(
                    args,
                    ToolContext {
                        operation_id: uuid::Uuid::new_v4(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await
            };

            let read = call("read", json!({"path":"@types/global.d.ts"})).await;
            assert!(!read.is_error(), "{read:?}");
            assert!(read.tool_content().contains("literal needle"), "{read:?}");
            for (name, args) in [
                ("ls", json!({"path":"@types"})),
                ("find", json!({"path":"@types","pattern":"*.d.ts"})),
            ] {
                let result = call(name, args).await;
                assert!(!result.is_error(), "{result:?}");
                let output = result.tool_content();
                assert!(output.contains("literal-only.d.ts"), "{name}: {output}");
                assert!(!output.contains("plain-only.d.ts"), "{name}: {output}");
            }
            let grep = call("grep", json!({"path":"@types","pattern":"needle"})).await;
            assert!(!grep.is_error(), "{grep:?}");
            let output = grep.tool_content();
            assert!(output.contains("literal needle"), "{output}");
            assert!(!output.contains("plain needle"), "{output}");

            let write = call(
                "write",
                json!({"path":"@types/global.d.ts","content":"written\n"}),
            )
            .await;
            assert!(!write.is_error(), "{write:?}");
            assert_eq!(std::fs::read_to_string(&literal).unwrap(), "written\n");
            let edit = call(
                "edit",
                json!({"path":"@types/global.d.ts","oldText":"written","newText":"edited"}),
            )
            .await;
            assert!(!edit.is_error(), "{edit:?}");
            assert_eq!(std::fs::read_to_string(&literal).unwrap(), "edited\n");
            if !unrestricted {
                let denied = call(
                    "write",
                    json!({"path":"@types/../types/global.d.ts","content":"blocked"}),
                )
                .await;
                assert!(denied.is_error(), "{denied:?}");
            }
            assert_eq!(std::fs::read_to_string(&plain).unwrap(), "plain needle\n");
        }
    }

    #[tokio::test]
    async fn local_read_and_search_tools_choose_path_spellings_in_order() {
        for unrestricted in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let written_dir = "meeting\u{3000}notes";
            let plain_dir = "meeting notes";
            let written_marker = "unicode-only.txt";
            let plain_marker = "plain-only.txt";
            for (name, marker) in [(written_dir, written_marker), (plain_dir, plain_marker)] {
                let directory = root.path().join(name).join("files");
                std::fs::create_dir_all(&directory).unwrap();
                std::fs::write(directory.join("shared.txt"), format!("needle {marker}")).unwrap();
                std::fs::write(directory.join(marker), "").unwrap();
            }

            let tools = if unrestricted {
                CodingTools::local(root.path())
            } else {
                CodingTools::new(root.path())
            }
            .unwrap()
            .tools();
            let directory = format!("{written_dir}/files");
            let calls = [
                ("read", json!({"path":format!("{directory}/shared.txt")})),
                ("ls", json!({"path":directory})),
                ("grep", json!({"path":directory,"pattern":"needle"})),
                ("find", json!({"path":directory,"pattern":"*.txt"})),
            ];
            let call = async |name: &str, args: &Value| {
                let tool = tools.iter().find(|tool| tool.spec().name == name).unwrap();
                let args = tool.prepare_arguments(args.clone()).await.unwrap();
                tool.invoke(
                    args,
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await
            };
            let check_choice = async |selected: &str, other: &str| {
                for (name, args) in &calls {
                    let result = call(name, args).await;
                    let output = result.tool_content();
                    assert!(
                        !result.is_error() && output.contains(selected) && !output.contains(other),
                        "{name}, unrestricted={unrestricted}, expected {selected}: {result:?}"
                    );
                }
            };

            check_choice(written_marker, plain_marker).await;
            let written_path = root.path().join(written_dir);
            std::fs::remove_dir_all(&written_path).unwrap();
            check_choice(plain_marker, written_marker).await;

            #[cfg(unix)]
            {
                // The same input now hits ENOTDIR while the plain-space candidate still works.
                std::fs::write(&written_path, "not a directory").unwrap();
                for (name, args) in &calls {
                    let result = call(name, args).await;
                    if unrestricted && *name != "read" {
                        let Outcome::Failed(detail) = &result else {
                            panic!("{name}: {result:?}");
                        };
                        assert!(
                            detail.starts_with("Could not check ")
                                && detail.contains(written_dir)
                                && detail.contains("ENOTDIR: not a directory, lstat"),
                            "{name}: {result:?}"
                        );
                    }
                    assert!(
                        result.is_error() && !result.tool_content().contains(plain_marker),
                        "{name}, unrestricted={unrestricted}: {result:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn file_tools_share_path_normalization_and_reader_fallbacks() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::Write,
        };
        let written = root.path().join("@nested/some\u{202f}file.txt");
        tool.write(&json!({"path":"@nested/some\u{202f}file.txt", "content":"hello"}))
            .unwrap();
        assert_eq!(std::fs::read_to_string(&written).unwrap(), "hello");
        assert!(!root.path().join("@nested/some file.txt").exists());
        let url = reqwest::Url::from_file_path(written).unwrap();
        let reader = CodingTool {
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
            ..tool
        };
        assert_eq!(
            reader
                .read(
                    &json!({"path":url.as_str()}),
                    &pi_rs::CancellationToken::new()
                )
                .unwrap()
                .tool_content(),
            "hello"
        );
        assert!(
            reader
                .read(
                    &json!({"path":"@nested/../escape"}),
                    &pi_rs::CancellationToken::new()
                )
                .is_err()
        );
        std::fs::write(root.path().join("Capture d’ecran.txt"), "curly").unwrap();
        assert_eq!(
            reader
                .read(
                    &json!({"path":"Capture d'ecran.txt"}),
                    &pi_rs::CancellationToken::new()
                )
                .unwrap()
                .tool_content(),
            "curly"
        );
        let editor = CodingTool {
            kind: Kind::Edit(None),
            ..reader
        };
        let outcome = editor
            .edit(&json!({"path":"Capture d'ecran.txt", "oldText":"curly", "newText":"other"}))
            .unwrap();
        assert_eq!(
            outcome.tool_content(),
            "Successfully replaced 1 block(s) in Capture d’ecran.txt."
        );
    }

    #[test]
    fn local_edit_names_the_selected_file_url_in_the_result_and_patch() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let actual = root.path().join("100% #notes.md");
        let written = root.path().join("100%\u{3000}#notes.md");
        std::fs::write(&actual, "before\n").unwrap();
        let given = reqwest::Url::from_file_path(&written).unwrap();
        let chosen = reqwest::Url::from_file_path(&actual).unwrap();
        let missing_text =
            tool.edit(&json!({"path":given.as_str(),"oldText":"missing","newText":"after"}));
        assert!(matches!(missing_text, Err(Error::Config(message))
                if message.starts_with(&format!("Could not find the exact text in {chosen}."))));
        let result = tool
            .edit(&json!({"path":given.as_str(),"oldText":"before","newText":"after"}))
            .unwrap();
        let Outcome::SucceededWithDetails { output, details } = result else {
            panic!("expected edit details, got {result:?}");
        };
        assert_eq!(
            output,
            format!("Successfully replaced 1 block(s) in {chosen}.")
        );
        assert!(
            details["patch"]
                .as_str()
                .unwrap()
                .starts_with(&format!("--- {chosen}\n+++ {chosen}\n"))
        );
        assert_eq!(std::fs::read_to_string(actual).unwrap(), "after\n");
        assert!(!written.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_edit_keeps_the_written_entry_even_with_an_unusable_spelling() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let given = "meeting\u{3000}notes.md";
        let plain = "meeting notes.md";
        std::fs::write(tool.root.join(given), "before").unwrap();
        std::os::unix::fs::symlink(plain, tool.root.join(plain)).unwrap();

        let args = json!({"path":given,"oldText":"before","newText":"after"});
        let target = tool.local_mutation_path(&args).unwrap();
        let keys = tool.local_mutation_paths(given, &target);
        assert!(keys.contains(&tool.root.join(plain)));
        let outcome = tool
            .invoke(
                args.clone(),
                ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        assert!(!outcome.is_error(), "{outcome:?}");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "after");

        std::fs::remove_file(&target).unwrap();
        std::fs::remove_file(tool.root.join(plain)).unwrap();
        std::os::unix::fs::symlink("missing", &target).unwrap();
        std::fs::write(tool.root.join(plain), "before").unwrap();
        assert!(tool.edit(&args).is_err());
        assert_eq!(
            std::fs::read_to_string(tool.root.join(plain)).unwrap(),
            "before"
        );
    }

    #[cfg(unix)]
    #[test]
    fn scoped_local_edit_checks_parent_traversal_and_the_selected_symlink_target() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let outside_file = outside.path().join("notes.md");
        std::fs::write(&outside_file, "before").unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        std::os::unix::fs::symlink(&outside_file, tool.root.join("meeting notes.md")).unwrap();
        let mut args = json!({
            "path":"x/../meeting\u{3000}notes.md", "oldText":"before", "newText":"after"
        });
        assert!(matches!(tool.edit(&args), Err(Error::Config(message))
                if message == "parent traversal is not supported"));
        args["path"] = json!("meeting\u{3000}notes.md");
        assert!(matches!(tool.edit(&args), Err(Error::Config(message))
                if message == "path is outside the workspace"));
        assert_eq!(std::fs::read_to_string(outside_file).unwrap(), "before");
    }

    #[tokio::test]
    async fn local_edit_and_write_take_turns_before_looking_up_spellings() {
        let root = tempfile::tempdir().unwrap();
        let editor = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let writer = CodingTool {
            kind: Kind::Write,
            ..editor.clone()
        };
        let context = || ToolContext {
            operation_id: uuid::Uuid::new_v4(),
            cancellation: pi_rs::CancellationToken::new(),
        };
        let given = "meeting\u{3000}notes.md";
        let plain = "meeting notes.md";
        std::fs::write(editor.root.join(plain), "before").unwrap();
        let edit = json!({"path":given,"oldText":"before","newText":"after"});
        let (edited, written) = tokio::join!(
            biased;
            editor.invoke(edit.clone(), context()),
            writer.invoke(json!({"path":plain,"content":"before replacement"}), context()),
        );
        assert!(!edited.is_error(), "{edited:?}");
        assert!(!written.is_error(), "{written:?}");
        assert_eq!(
            std::fs::read_to_string(editor.root.join(plain)).unwrap(),
            "before replacement"
        );
        assert!(!editor.root.join(given).exists());

        // A write of the original spelling can create it before the edit chooses its target.
        let (written, edited) = tokio::join!(
            biased;
            writer.invoke(json!({"path":given,"content":"before"}), context()),
            editor.invoke(edit, context()),
        );
        assert!(!written.is_error(), "{written:?}");
        assert!(!edited.is_error(), "{edited:?}");
        assert_eq!(
            std::fs::read_to_string(editor.root.join(given)).unwrap(),
            "after"
        );
        assert_eq!(
            std::fs::read_to_string(editor.root.join(plain)).unwrap(),
            "before replacement"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_edits_to_distinct_exact_names_do_not_wait_on_unused_case_aliases() {
        let temp = tempfile::tempdir().unwrap();
        let editor = CodingTool {
            root: temp.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let (upper, lower) = ("Report's.md", "report's.md");
        std::fs::write(editor.root.join(upper), "upper").unwrap();
        match std::fs::metadata(editor.root.join(lower)) {
            Ok(_) => return, // This volume does not distinguish the two names.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("could not check the volume's case sensitivity: {error}"),
        }
        std::fs::write(editor.root.join(lower), "before").unwrap();

        let token = pi_rs::CancellationToken::new();
        let paths = editor.local_mutation_paths(upper, &editor.root.join(upper));
        let earlier_edit = MutationGuard::reserve_local(paths, &token).await.unwrap();
        let injected = create_edit_tool_with_options(
            &editor.root,
            Arc::new(LocalEditOperations),
            EditToolOptions {
                allow_non_atomic_fallback: true,
            },
        )
        .unwrap();
        let builtin: Arc<dyn Tool> = Arc::new(editor.clone());

        for (tool, old, new) in [(builtin, "before", "after"), (injected, "after", "again")] {
            let context = ToolContext {
                operation_id: uuid::Uuid::new_v4(),
                cancellation: token.clone(),
            };
            let outcome = tokio::time::timeout(
                Duration::from_secs(5),
                tool.invoke(
                    json!({"path":lower,"edits":[{"oldText":old,"newText":new}]}),
                    context,
                ),
            )
            .await
            .expect("an unused folded alternate must not block an exact edit");
            assert!(!outcome.is_error(), "{outcome:?}");
            assert_eq!(
                std::fs::read_to_string(editor.root.join(lower)).unwrap(),
                new
            );
        }
        drop(earlier_edit);
        assert_eq!(
            std::fs::read_to_string(editor.root.join(upper)).unwrap(),
            "upper"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_edit_waits_for_pending_write_through_case_alias() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let editor = CodingTool {
            root: root.join("notes"),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        std::fs::create_dir(&editor.root).unwrap();
        let requested = "meeting\u{3000}notes.md";
        let preferred = editor.root.join(requested);
        let fallback = editor.root.join("meeting notes.md");
        std::fs::write(&fallback, "fallback").unwrap();

        let write_path = match std::fs::metadata(editor.root.join("Meeting notes.md")) {
            Ok(_) => editor.root.join("Meeting\u{3000}notes.md"),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // Model two spellings of a missing file on a case-sensitive volume.
                let alias = root.join("Notes");
                std::os::unix::fs::symlink(&editor.root, &alias).unwrap();
                alias.join(requested)
            }
            Err(error) => panic!("could not check the volume's case sensitivity: {error}"),
        };
        assert_ne!(write_path, preferred);
        assert!(!write_path.exists());
        assert!(!preferred.exists());
        let fallback_key = MutationKey::local(&fallback.canonicalize().unwrap());
        let token = pi_rs::CancellationToken::new();

        tokio::time::timeout(Duration::from_secs(5), async {
            // Hold the same reservation as an injected local write, before creating the file.
            let write_turn = MutationGuard::reserve_local(vec![write_path.clone()], &token)
                .await
                .unwrap();
            let mut edit = std::pin::pin!(MutationGuard::reserve_local(
                editor.local_mutation_paths(requested, &preferred),
                &token,
            ));
            tokio::select! {
                biased;
                result = &mut edit => {
                    let _edit_turn = result.unwrap();
                    let (_, selected) =
                        crate::coding_paths::existing(&editor.root, requested).unwrap();
                    panic!("edit reached {selected:?} before the earlier write created its file");
                }
                () = async {
                    while !MUTATION_QUEUES.lock().unwrap().contains_key(&fallback_key) {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }

            std::fs::write(&write_path, "written").unwrap();
            drop(write_turn);
            let _edit_turn = edit.await.unwrap();
            let (_, selected) = crate::coding_paths::existing(&editor.root, requested).unwrap();
            assert_eq!(selected, preferred);
            assert_eq!(std::fs::read_to_string(selected).unwrap(), "written");
        })
        .await
        .expect("edit should queue behind the write and proceed after it finishes");
    }

    #[tokio::test]
    async fn local_mutation_cancellation_stops_registration_after_the_in_flight_probe() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        let blocked = root.join("blocked");
        std::fs::create_dir(&blocked).unwrap();
        let written = blocked.join("meeting\u{3000}notes.md");
        let alternate = blocked.join("meeting notes.md");
        let independent = root.join("independent.txt");
        std::fs::write(&written, "original").unwrap();
        std::fs::write(&alternate, "alternate").unwrap();

        let (probe_tx, mut probes) = tokio::sync::mpsc::unbounded_channel();
        let (resume, paused) = std::sync::mpsc::channel::<()>();
        let paused = std::sync::Mutex::new(paused);
        let paused_path = written.clone();
        *LOCAL_REGISTRATION_PROBE.lock().unwrap() = Some((
            blocked,
            Arc::new(move |path| {
                let _ = probe_tx.send(path.to_owned());
                if path == paused_path.as_path() {
                    let _ = paused.lock().unwrap().recv();
                }
            }),
        ));

        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let cancellation = pi_rs::CancellationToken::new();
            let mut reservation = std::pin::pin!(MutationGuard::reserve_local(
                vec![written.clone(), alternate],
                &cancellation,
            ));
            tokio::select! {
                path = probes.recv() => assert_eq!(path, Some(written)),
                _ = &mut reservation => panic!("registration finished before its first probe"),
            }

            cancellation.cancel();
            let independent_token = pi_rs::CancellationToken::new();
            let mut next = std::pin::pin!(MutationGuard::reserve_local(
                vec![independent],
                &independent_token,
            ));
            tokio::select! {
                biased;
                _ = &mut reservation => panic!("registration finished before its probe settled"),
                _ = &mut next => panic!("another mutation registered before the probe settled"),
                () = std::future::ready(()) => {}
            }
            drop(resume);
            assert!(matches!(reservation.await, Err(Error::Cancelled)));
            assert!(next.await.is_ok());
        })
        .await;
        *LOCAL_REGISTRATION_PROBE.lock().unwrap() = None;

        result.expect("cancelled registration should release the registration lock");
        assert_eq!(
            probes.try_recv().ok(),
            None,
            "probed an alternate after cancellation"
        );
    }

    #[tokio::test]
    async fn local_edit_cancellation_stops_after_the_in_flight_candidate_probe() {
        use crate::coding_paths::LOOKUP_PROBE_HOOK;

        let dir = tempfile::tempdir().unwrap();
        let editor = CodingTool {
            root: dir.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let writer = CodingTool {
            kind: Kind::Write,
            ..editor.clone()
        };
        let given = "meeting\u{3000}notes.md";
        let plain = "meeting notes.md";
        let first = editor.root.join(given);
        let fallback = editor.root.join(plain);
        std::fs::write(&fallback, "before").unwrap();
        let key = MutationKey::local(&fallback.canonicalize().unwrap());

        let (probe_tx, mut probes) = tokio::sync::mpsc::unbounded_channel();
        let (resume_probe, paused_probe) = std::sync::mpsc::channel::<()>();
        let paused_probe = std::sync::Mutex::new(paused_probe);
        let paused_path = first.clone();
        *LOOKUP_PROBE_HOOK.lock().unwrap() = Some((
            editor.root.clone(),
            Arc::new(move |path| {
                let _ = probe_tx.send(path.to_owned());
                if path == paused_path.as_path() {
                    let _ = paused_probe.lock().unwrap().recv();
                }
            }),
        ));

        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let cancellation = pi_rs::CancellationToken::new();
            let mut edit = std::pin::pin!(editor.invoke_local_mutation(
                json!({"path":given,"oldText":"before","newText":"after"}),
                &cancellation,
                None,
            ));
            tokio::select! {
                path = probes.recv() => assert_eq!(path, Some(first)),
                outcome = &mut edit => panic!("edit finished before probing the original name: {outcome:?}"),
            }

            let write_cancellation = pi_rs::CancellationToken::new();
            let mut write = std::pin::pin!(writer.invoke_local_mutation(
                json!({"path":plain,"content":"written"}),
                &write_cancellation,
                None,
            ));
            tokio::select! {
                outcome = &mut write => panic!("write overtook the in-flight edit: {outcome:?}"),
                () = async {
                    while MUTATION_QUEUES
                        .lock()
                        .unwrap()
                        .get(&key)
                        .is_none_or(|queue| queue.len() != 2)
                    {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }

            cancellation.cancel();
            tokio::select! {
                biased;
                outcome = &mut edit => panic!("edit finished before its probe settled: {outcome:?}"),
                outcome = &mut write => panic!("write overtook the cancelled edit: {outcome:?}"),
                () = std::future::ready(()) => {}
            }
            // Let the missing entry result return to the lookup.
            drop(resume_probe);
            let (edited, written) = tokio::join!(edit, write);
            assert!(matches!(edited, Err(Error::Cancelled)), "{edited:?}");
            assert!(written.is_ok(), "{written:?}");
        })
        .await;
        *LOOKUP_PROBE_HOOK.lock().unwrap() = None;

        result.expect("edit and write should both finish");
        assert_eq!(
            probes.try_recv().ok(),
            None,
            "edit probed a fallback after cancellation"
        );
        assert_eq!(std::fs::read_to_string(fallback).unwrap(), "written");
    }

    struct LocalEditProbeGate {
        first_candidate: PathBuf,
        probe_started: tokio::sync::Notify,
        resume_probe: tokio::sync::Mutex<()>,
    }

    #[async_trait::async_trait]
    impl EditOperations for LocalEditProbeGate {
        fn uses_local_filesystem(&self) -> bool {
            true
        }

        async fn access(&self, path: &Path) -> Result<()> {
            if path == self.first_candidate {
                self.probe_started.notify_one();
                let _resume = self.resume_probe.lock().await;
            }
            LocalEditOperations.access(path).await
        }

        async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
            LocalEditOperations.read_file(path).await
        }

        async fn write_file(&self, path: &Path, content: &str) -> Result<()> {
            LocalEditOperations.write_file(path, content).await
        }
    }

    async fn assert_injected_edit_precedes_local_write(injected_write: bool) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let given = "meeting\u{3000}notes.md";
        let plain = "meeting notes.md";
        let fallback = root.join(plain);
        std::fs::write(&fallback, "before").unwrap();

        let operations = Arc::new(LocalEditProbeGate {
            first_candidate: root.join(given),
            probe_started: tokio::sync::Notify::new(),
            resume_probe: tokio::sync::Mutex::new(()),
        });
        let editor = create_edit_tool_with_options(
            &root,
            operations.clone(),
            EditToolOptions {
                allow_non_atomic_fallback: true,
            },
        )
        .unwrap();
        let builtin_writer = CodingTool {
            root: root.clone(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Write,
        };
        let fallback_key = MutationKey::local(&fallback.canonicalize().unwrap());
        let writer: Arc<dyn Tool> = if injected_write {
            create_write_tool(&root, Arc::new(LocalWriteOperations)).unwrap()
        } else {
            Arc::new(builtin_writer)
        };
        let context = || ToolContext {
            operation_id: uuid::Uuid::new_v4(),
            cancellation: pi_rs::CancellationToken::new(),
        };
        let (edited, written) = tokio::time::timeout(Duration::from_secs(5), async {
            let pause = operations.resume_probe.lock().await;
            let mut edit = std::pin::pin!(editor.invoke(
                json!({"path":given,"edits":[{"oldText":"before","newText":"after"}]}),
                context(),
            ));
            tokio::select! {
                () = operations.probe_started.notified() => {},
                outcome = &mut edit => panic!("edit finished before probing its first candidate: {outcome:?}"),
            }

            let mut write = std::pin::pin!(writer.invoke(
                json!({"path":plain,"content":"before replacement"}),
                context(),
            ));
            // Keep the edit paused until the write has queued behind it.
            tokio::select! {
                outcome = &mut write => panic!("write overtook the paused edit: {outcome:?}"),
                () = async {
                    while MUTATION_QUEUES
                        .lock()
                        .unwrap()
                        .get(&fallback_key)
                        .is_none_or(|queue| queue.len() != 2)
                    {
                        tokio::task::yield_now().await;
                    }
                } => {}
            }
            drop(pause);
            tokio::join!(edit, write)
        })
        .await
        .expect("edit and write should both finish");

        assert!(!edited.is_error(), "{edited:?}");
        assert!(!written.is_error(), "{written:?}");
        assert_eq!(
            std::fs::read_to_string(&fallback).unwrap(),
            "before replacement"
        );
        assert!(!operations.first_candidate.exists());
    }

    #[tokio::test]
    async fn injected_local_edit_precedes_injected_write_to_fallback() {
        assert_injected_edit_precedes_local_write(true).await;
    }

    #[tokio::test]
    async fn injected_local_edit_precedes_builtin_write_to_fallback() {
        assert_injected_edit_precedes_local_write(false).await;
    }

    #[tokio::test]
    async fn local_mutation_queue_orders_overlaps_and_releases_cancelled_turns() {
        let root = tempfile::tempdir().unwrap();
        let [a, b, c, d] =
            ["a", "b", "c", "d"].map(|name| MutationKey::Local(root.path().join(name)));
        let token = pi_rs::CancellationToken::new();
        let first = MutationTurn::register([a.clone(), b.clone()]);
        let second = MutationTurn::register([b, c.clone()]);
        let third = MutationTurn::register([a, c]);
        let disjoint = MutationTurn::register([d]);

        first.wait(&token).await.unwrap();
        disjoint.wait(&token).await.unwrap();
        assert!(futures_util::poll!(Box::pin(second.wait(&token))).is_pending());
        assert!(futures_util::poll!(Box::pin(third.wait(&token))).is_pending());

        let cancelled = pi_rs::CancellationToken::new();
        cancelled.cancel();
        assert!(matches!(
            second.wait(&cancelled).await,
            Err(Error::Cancelled)
        ));
        drop(second);
        assert!(futures_util::poll!(Box::pin(third.wait(&token))).is_pending());
        drop(first);
        third.wait(&token).await.unwrap();
    }

    #[tokio::test]
    async fn local_mutation_queue_only_bypasses_alternates_for_distinct_exact_files() {
        let root = tempfile::tempdir().unwrap();
        let token = pi_rs::CancellationToken::new();
        let key = MutationKey::Spelling(None, root.path().join("REPORT’S.MD"));
        let alternate = |inode| {
            MutationTurn::register_with_modes([(
                key.clone(),
                MutationMode::UnusedAlternate((1, inode)),
            )])
        };
        let first = alternate(1);
        let distinct = alternate(2);
        let alias_of_first = alternate(1);
        let write = MutationTurn::register([key.clone()]);

        first.wait(&token).await.unwrap();
        assert!(futures_util::poll!(Box::pin(distinct.wait_for(&token, true))).is_ready());
        assert!(futures_util::poll!(Box::pin(distinct.wait(&token))).is_pending());
        assert!(futures_util::poll!(Box::pin(alias_of_first.wait_for(&token, true))).is_pending());
        assert!(futures_util::poll!(Box::pin(write.wait_for(&token, true))).is_pending());
        drop(first);
        distinct.wait(&token).await.unwrap();
        drop(distinct);
        alias_of_first.wait(&token).await.unwrap();
        drop(alias_of_first);
        write.wait(&token).await.unwrap();
    }

    #[tokio::test]
    async fn remote_mutation_spelling_waits_for_an_unresolved_turn() {
        let root = tempfile::tempdir().unwrap();
        let token = pi_rs::CancellationToken::new();
        let register = |name, mode| {
            MutationTurn::register_with_modes(MutationKey::spellings(
                Some(0),
                &root.path().join(name),
                mode == MutationMode::Shared,
            ))
        };
        let lower = "ς-cafe\u{301}.txt";
        let upper = "Σ-CAFÉ.TXT";
        let known_lower = register(lower, MutationMode::Shared);
        let known_upper = register(upper, MutationMode::Shared);
        let unresolved = register(lower, MutationMode::Exclusive);
        let later_known = register(upper, MutationMode::Shared);
        let disjoint = register("other.txt", MutationMode::Exclusive);

        known_lower.wait(&token).await.unwrap();
        known_upper.wait(&token).await.unwrap();
        disjoint.wait(&token).await.unwrap();
        assert!(futures_util::poll!(Box::pin(unresolved.wait(&token))).is_pending());
        drop(known_lower);
        drop(known_upper);

        unresolved.wait(&token).await.unwrap();
        assert!(futures_util::poll!(Box::pin(later_known.wait(&token))).is_pending());
        drop(unresolved);
        later_known.wait(&token).await.unwrap();
    }

    #[tokio::test]
    async fn local_edit_reports_missing_target_with_original_path() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        for path in ["missing.txt", "missing/child.txt", "@absent.txt"] {
            let context = ToolContext {
                operation_id: uuid::Uuid::new_v4(),
                cancellation: pi_rs::CancellationToken::new(),
            };
            let outcome = tool
                .invoke(json!({"path":path,"oldText":"a","newText":"b"}), context)
                .await;
            assert!(
                matches!(outcome, Outcome::Failed(message) if message == format!("Could not edit file: {path}. Error code: ENOENT."))
            );
        }
        assert!(!root.path().join("missing").exists());
    }

    #[tokio::test]
    async fn cancelled_mutation_stops_while_another_writer_holds_the_lock() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("file");
        std::fs::write(&path, "before").unwrap();
        let lock = mutation_lock(
            &path.canonicalize().unwrap(),
            &pi_rs::CancellationToken::new(),
        )
        .unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Write,
        };
        let cancellation = pi_rs::CancellationToken::new();
        let context = ToolContext {
            operation_id: uuid::Uuid::new_v4(),
            cancellation: cancellation.clone(),
        };
        let task = tokio::spawn(async move {
            tool.invoke(json!({"path":"file","content":"after"}), context)
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!task.is_finished());
        cancellation.cancel();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(outcome, Outcome::Failed(message) if message == "Operation aborted"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "before");
        drop(lock);
    }

    #[tokio::test]
    async fn cancelled_mutations_do_not_change_files() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("file");
        std::fs::write(&path, "before").unwrap();
        let mut tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Write,
        };
        let cancellation = pi_rs::CancellationToken::new();
        cancellation.cancel();
        for (kind, args) in [
            (Kind::Write, json!({"path":"file","content":"after"})),
            (
                Kind::Edit(None),
                json!({"path":"file","oldText":"before","newText":"after"}),
            ),
        ] {
            tool.kind = kind;
            let context = ToolContext {
                operation_id: uuid::Uuid::new_v4(),
                cancellation: cancellation.clone(),
            };
            assert!(
                matches!(tool.invoke(args, context).await, Outcome::Failed(message) if message == "Operation aborted")
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), "before");
        }
    }

    #[cfg(unix)]
    #[test]
    fn new_files_follow_umask_and_existing_file_permissions_survive_editing() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let reference = root.path().join("reference");
        std::fs::write(&reference, "reference").unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Write,
        };
        tool.write(&json!({"path":"new","content":"before"}))
            .unwrap();
        let target = root.path().join("new");
        assert_eq!(
            target.metadata().unwrap().permissions().mode() & 0o777,
            reference.metadata().unwrap().permissions().mode() & 0o777
        );
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o751)).unwrap();
        let editor = CodingTool {
            kind: Kind::Edit(None),
            ..tool
        };
        editor
            .edit(&json!({"path":"new","oldText":"before","newText":"after"}))
            .unwrap();
        assert_eq!(
            target.metadata().unwrap().permissions().mode() & 0o777,
            0o751
        );
    }

    #[test]
    fn local_write_and_edit_support_files_larger_than_four_mebibytes() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Write,
        };
        let content = format!("{}\nchange me\n", "a".repeat(MAX_FILE_BYTES as usize));
        tool.write(&json!({"path":"large.txt","content":content}))
            .unwrap();
        let editor = CodingTool {
            kind: Kind::Edit(None),
            ..tool
        };
        editor
            .edit(&json!({"path":"large.txt","oldText":"change me","newText":"changed"}))
            .unwrap();
        let result = std::fs::read_to_string(root.path().join("large.txt")).unwrap();
        assert_eq!(result.len(), content.len() - 2);
        assert!(result.ends_with("\nchanged\n"));
    }

    #[tokio::test]
    async fn preview_and_observed_queued_edit_use_the_same_alternate_spelling() {
        static OBSERVED: std::sync::OnceLock<(String, String, Option<String>)> =
            std::sync::OnceLock::new();
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("meeting notes.md");
        std::fs::write(&path, "before\n").unwrap();
        let args = json!({"path":"meeting\u{3000}notes.md","oldText":"before","newText":"after"});
        let preview = preview_local_edit(root.path(), &args).unwrap().unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "before\n");
        let editor = CodingTool {
            root: root.path().to_owned(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let mut invalid = args.clone();
        invalid["oldText"] = json!("missing");
        let preview_error = preview_local_edit(root.path(), &invalid)
            .unwrap()
            .unwrap_err();
        struct EditHost;
        #[async_trait::async_trait]
        impl ToolHost for EditHost {
            fn tools(&self) -> Vec<ToolSpec> {
                Vec::new()
            }
            async fn call(&self, _: &str, _: Value) -> Outcome {
                unreachable!("local edits do not call other tools")
            }
        }

        // Compare the preview to the model-facing diagnostic. A direct invoke
        // returns the SDK failure before the host separates text and error state.
        let result = editor
            .invoke_with_host(
                invalid,
                ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
                None,
                Arc::new(EditHost),
            )
            .await;
        assert!(result.is_error(), "{result:?}");
        assert_eq!(result.tool_content(), preview_error);
        assert!(preview_error.starts_with("Could not find the exact text in meeting notes.md."));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "before\n");

        let result = editor
            .invoke_local_mutation(
                args,
                &pi_rs::CancellationToken::new(),
                Some((uuid::Uuid::nil(), |operation, full, shown, patch| {
                    assert_eq!(operation, uuid::Uuid::nil());
                    OBSERVED
                        .set((full.to_owned(), shown.to_owned(), patch.map(str::to_owned)))
                        .unwrap();
                })),
            )
            .await
            .unwrap();
        let Outcome::SucceededWithDetails { output, details } = result else {
            panic!("expected a successful edit with details");
        };
        assert_eq!(
            output,
            "Successfully replaced 1 block(s) in meeting notes.md."
        );
        assert_eq!(details["diff"], preview);
        let patch = details["patch"].as_str().unwrap();
        assert!(patch.starts_with("--- meeting notes.md\n+++ meeting notes.md\n"));
        assert_eq!(
            OBSERVED.get().unwrap(),
            &(
                edit_diff_sha256(&preview),
                edit_diff_sha256(&preview),
                Some(edit_diff_sha256(patch))
            ),
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "after\n");
        assert!(!root.path().join("meeting\u{3000}notes.md").exists());
    }

    #[cfg(unix)]
    #[test]
    fn preview_local_edit_names_an_unusable_alternate() {
        let root = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink("absent.txt", root.path().join("meeting notes.md")).unwrap();
        let args = json!({"path":"meeting\u{3000}notes.md","oldText":"before","newText":"after"});
        let tool = CodingTool {
            root: root.path().to_owned(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let preview_error = preview_local_edit(root.path(), &args).unwrap().unwrap_err();
        let execution_error = edit_error_text(tool.edit(&args).unwrap_err());
        assert_eq!(preview_error, execution_error);
        assert_eq!(
            preview_error,
            "Could not edit file: meeting notes.md. Error code: ENOENT."
        );
    }

    #[test]
    fn preview_local_edit_matches_execution_and_does_not_write() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("sample.txt");
        let original = "\u{feff}a “quoted” line\r\nsecond\nthird\r";
        std::fs::write(&path, original).unwrap();
        let args = json!({"path":"sample.txt","edits":[
            {"oldText":"a \"quoted\" line","newText":"first"},
            {"oldText":"third","newText":"last"}
        ]});
        let mut permissions = path.metadata().unwrap().permissions();
        let writable = permissions.clone();
        permissions.set_readonly(true);
        std::fs::set_permissions(&path, permissions).unwrap();
        let preview = preview_local_edit(root.path(), &args).unwrap().unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        assert!(path.metadata().unwrap().permissions().readonly());
        std::fs::set_permissions(&path, writable).unwrap();

        let tool = CodingTool {
            root: root.path().to_owned(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let Outcome::SucceededWithDetails { details, .. } = tool.edit(&args).unwrap() else {
            panic!("expected a successful edit");
        };
        assert_eq!(details["diff"], preview);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "\u{feff}first\r\nsecond\nlast\n"
        );

        let missing = json!({"path":"missing","oldText":"old","newText":"new"});
        assert!(
            preview_local_edit(root.path(), &missing)
                .unwrap()
                .unwrap_err()
                .contains("ENOENT")
        );
        assert!(!root.path().join("missing").exists());
        let invalid = json!({"path":"sample.txt","edits":[{"oldText":"first"}]});
        assert!(preview_local_edit(root.path(), &invalid).is_none());
        let unmatched = json!({"path":"sample.txt","oldText":"absent","newText":"new"});
        assert_eq!(
            preview_local_edit(root.path(), &unmatched)
                .unwrap()
                .unwrap_err(),
            edit_error_text(tool.edit(&unmatched).unwrap_err())
        );
    }

    #[test]
    fn edit_preview_accepts_all_edit_argument_shapes_and_reports_inserted_bom() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("sample.txt");
        let tool = CodingTool {
            root: root.path().to_owned(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        for original in ["one\n", "\u{feff}one\n"] {
            for edits in [
                json!([{"oldText":"one","newText":"\u{feff}two"}]),
                json!({"oldText":"one","newText":"\u{feff}two"}),
                json!(r#"[{"oldText":"one","newText":"\uFEFFtwo"}]"#),
                json!(r#"{"oldText":"one","newText":"\uFEFFtwo"}"#),
            ] {
                std::fs::write(&path, original).unwrap();
                let args = json!({"path":"sample.txt","edits":edits});
                let preview = preview_local_edit(root.path(), &args).unwrap().unwrap();
                assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
                let Outcome::SucceededWithDetails { details, .. } = tool.edit(&args).unwrap()
                else {
                    panic!("expected successful edit");
                };
                assert_eq!(preview, details["diff"]);
                assert_eq!(preview, "-1 one\n+1 \u{feff}two");
            }
        }
        std::fs::write(&path, "one\n").unwrap();
        let args = json!({"path":"sample.txt","oldText":"one","newText":"two"});
        assert!(preview_local_edit(root.path(), &args).unwrap().is_ok());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "one\n");
    }

    #[test]
    fn recorded_edit_patch_matches_multiple_hunks_and_byte_limited_prefixes() {
        let path = "sample.txt";
        let context: String = (1..=12).map(|line| format!("context-{line}\n")).collect();
        let covers = |diff: &str, patch: &str| recorded_edit_patch_is_redundant(path, diff, patch);

        let original = format!("first-before\n{context}last-before\n");
        let edited = format!("first-after\ninserted\n{context}last-after\n");
        let result = crate::text_edit::EditDiff::new(&original, &edited);
        let numbered = result.numbered_diff();
        let patch = result.unified_patch(path);
        assert_eq!(
            patch.lines().filter(|row| row.starts_with("@@ ")).count(),
            2
        );
        assert!(covers(&numbered, &patch));
        assert!(!covers(
            &numbered,
            &patch.replace("last-after", "hook-after")
        ));
        assert!(!covers(
            &numbered,
            &patch.replace(" context-12", " hook-context")
        ));
        assert!(!covers(
            &numbered,
            &patch.replace("+++ sample.txt", "+++ redirected.txt")
        ));

        for (before, after) in [("", "inserted\n"), ("removed\n", "")] {
            let result = crate::text_edit::EditDiff::new(before, after);
            assert!(covers(&result.numbered_diff(), &result.unified_patch(path)));
        }
        for (before, after) in [("same", "same\n"), ("same\n", "same")] {
            let result = crate::text_edit::EditDiff::new(before, after);
            let patch = result.unified_patch(path);
            assert!(patch.contains("\\ No newline at end of file"));
            assert!(!covers(&result.numbered_diff(), &patch));
        }

        let long = "x".repeat(60 * 1024);
        let original = format!("first-before\n{context}old{long}\n");
        let edited = format!("first-after\ninserted\n{context}new{long}\n");
        let result = crate::text_edit::EditDiff::new(&original, &edited);
        let numbered = bounded_numbered_edit_diff(&result.numbered_diff());
        let patch = bounded(result.unified_patch(path));
        assert!(numbered.ends_with(OUTPUT_TRUNCATED));
        assert!(patch.ends_with(OUTPUT_TRUNCATED));
        assert!(covers(&numbered, &patch));
        assert!(!covers(
            &numbered,
            &patch.replace("+first-after", "+hook-after")
        ));

        // When the first changed row is too long, only the hunk header fits in the patch.
        let original = format!("old{long}\n");
        let result = crate::text_edit::EditDiff::new(&original, "new\n");
        let numbered = bounded_numbered_edit_diff(&result.numbered_diff());
        let patch = bounded(result.unified_patch(path));
        assert!(covers(&numbered, &patch));
        assert!(!covers(&numbered, &patch.replace("@@ -1,1", "@@ -2,1")));
    }

    #[test]
    fn large_numbered_edit_diff_keeps_first_removed_and_added_rows() {
        let long = format!(
            "{}LONG-SIDE-MARKER{}",
            "猫".repeat(10_240),
            "猫".repeat(10_240)
        );
        // Return unused bytes to either side, regardless of marker order.
        for (first, second) in [('-', '+'), ('+', '-')] {
            for (first_text, second_text) in [(long.as_str(), "short"), ("short", long.as_str())] {
                let diff = format!("{first}1 {first_text}\n{second}1 {second_text}");
                let preview = bounded_numbered_edit_diff(&diff);
                let body = preview.strip_suffix(OUTPUT_TRUNCATED).unwrap();
                assert!(body.starts_with(&format!("{first}1 ")));
                assert!(body.contains(&format!("\n{second}1 ")));
                assert!(body.contains("LONG-SIDE-MARKER"));
                let short_row = if first_text == "short" {
                    format!("{first}1 short")
                } else {
                    format!("{second}1 short")
                };
                assert!(body.lines().any(|line| line == short_row));
                assert!((MAX_OUTPUT_BYTES - 2..=MAX_OUTPUT_BYTES).contains(&body.len()));
            }
        }

        let diff = format!(" 1 {}\n+2 added", "context".repeat(MAX_OUTPUT_BYTES));
        let preview = bounded_numbered_edit_diff(&diff);
        assert!(preview.contains("\n+2 added"));
        assert!(preview.ends_with(OUTPUT_TRUNCATED));
        assert!(preview.len() <= MAX_OUTPUT_BYTES + OUTPUT_TRUNCATED.len());
    }

    #[test]
    fn redundant_truncated_edit_patch_requires_its_changed_rows_in_the_excerpt() {
        let path = "sample.txt";
        let long = format!("new{}\n", "x".repeat(60 * 1024));
        for (old, new) in [("old\n", long.as_str()), (long.as_str(), "old\n")] {
            let diff = crate::text_edit::EditDiff::new(old, new);
            let full_diff = diff.numbered_diff();
            let display = bounded_numbered_edit_diff(&full_diff);
            let patch = diff.unified_patch(path);
            let shown_patch = bounded(patch.clone());
            assert!(shown_patch.ends_with(OUTPUT_TRUNCATED));
            assert_eq!(
                redundant_edit_patch_digest(path, &full_diff, &display, &patch),
                Some(edit_diff_sha256(&shown_patch)),
            );
        }

        let common = "a".repeat(30 * 1024);
        let old = format!("{common}old\n");
        let new = format!("{common}new{}\n", "b".repeat(30 * 1024));
        let diff = crate::text_edit::EditDiff::new(&old, &new);
        let full_diff = diff.numbered_diff();
        let display = bounded_numbered_edit_diff(&full_diff);
        let patch = diff.unified_patch(path);
        assert!(output_prefix(&patch, MAX_OUTPUT_BYTES).contains(format!("-{old}").trim_end()));
        assert_eq!(
            redundant_edit_patch_digest(path, &full_diff, &display, &patch),
            None
        );

        let diff = crate::text_edit::EditDiff::new("old", &long);
        let full_diff = diff.numbered_diff();
        let display = bounded_numbered_edit_diff(&full_diff);
        let patch = diff.unified_patch(path);
        assert_eq!(
            redundant_edit_patch_digest(path, &full_diff, &display, &patch),
            None
        );
    }

    #[test]
    fn long_edit_rows_show_the_change_after_a_shared_prefix() {
        let common = "猫".repeat(10_240);
        let suffix = "犬".repeat(10_240);
        let diff = format!("- 1 {common}前{suffix}\n+ 1 {common}後{suffix}");
        let preview = bounded_numbered_edit_diff(&diff);
        let body = preview.strip_suffix(OUTPUT_TRUNCATED).unwrap();
        let rows: Vec<_> = body.lines().collect();
        assert_eq!(rows.len(), 3);
        assert!(rows[0].starts_with("- 1 … ") && rows[0].contains("猫前犬"));
        assert!(rows[2].starts_with("+ 1 … ") && rows[2].contains("猫後犬"));
        assert!(body.len() <= MAX_OUTPUT_BYTES);
    }

    #[test]
    fn preview_supports_readable_files_larger_than_four_mib() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("large.txt");
        let original = format!("{}old\n", format!("{}\n", "x".repeat(1024)).repeat(5120));
        std::fs::write(&path, &original).unwrap();
        let args = json!({"path":"large.txt","edits":[{"oldText":"old","newText":"new"}]});
        let preview = preview_local_edit(root.path(), &args).unwrap().unwrap();
        assert!(preview.contains("-5121 old"));
        assert!(preview.contains("+5121 new"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
    }

    #[test]
    fn local_edit_preserves_mixed_line_endings() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let path = root.path().join("mixed.txt");
        for (original, edits, expected) in [
            (
                "\u{feff}α\nb\r\nX = 1\r\n",
                json!([{"oldText":"X = 1","newText":"X = 2"}]),
                "\u{feff}α\nb\r\nX = 2\r\n",
            ),
            (
                "a\r\nb\nc",
                json!([{"oldText":"c","newText":"C\nD"}]),
                "a\r\nb\nC\nD",
            ),
            (
                "lf1\nlf2\ncr1\r\ncr2\r\n",
                json!([
                    {"oldText":"cr1\n","newText":"C\r\nD\n"},
                    {"oldText":"lf1\n","newText":"A\nB\n"}
                ]),
                "A\nB\nlf2\nC\r\nD\r\ncr2\r\n",
            ),
            (
                "a\r\n“keep”  \nfoo   \r\nb\n",
                json!([{"oldText":"foo\n","newText":"FOO\nMORE\n"}]),
                "a\r\n“keep”  \nFOO\r\nMORE\r\nb\n",
            ),
            ("a\rb\nc", json!([{"oldText":"b","newText":""}]), "a\r\n\nc"),
            (
                "a\rb\rc",
                json!([{"oldText":"b","newText":"B\nD"}]),
                "a\rB\rD\rc",
            ),
            (
                "a\rb\r\nc",
                json!([{"oldText":"a","newText":"A\nB"}]),
                "A\r\nB\rb\r\nc",
            ),
            (
                "a\nb\rc",
                json!([{"oldText":"c","newText":"C\nD"}]),
                "a\nb\rC\nD",
            ),
            (
                "head\r\na\n“b” tail\r\n",
                json!([
                    {"oldText":"a\n\"b\"","newText":"x"},
                    {"oldText":"tail","newText":"Y\nZ"}
                ]),
                "head\r\nx Y\nZ\n",
            ),
        ] {
            std::fs::write(&path, original).unwrap();
            tool.edit(&json!({"path":"mixed.txt","edits":edits}))
                .unwrap();
            assert_eq!(
                std::fs::read(&path).unwrap(),
                expected.as_bytes(),
                "{original:?}"
            );
        }
    }

    #[test]
    fn local_edit_does_not_remove_u0085_via_fuzzy_match() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("example.txt");
        let original = "alpha\u{0085}\nbeta\n";
        std::fs::write(&path, original).unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::Edit(None),
        };
        let error = tool
            .edit(&json!({"path":"example.txt","oldText":"alpha\nbeta","newText":"changed"}))
            .unwrap_err();
        assert!(
            matches!(error, Error::Config(message) if message.starts_with("Could not find the exact text"))
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), original);
    }

    #[tokio::test]
    async fn injected_edit_does_not_write_for_u0085_mismatch() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Backend(AtomicUsize);
        #[async_trait::async_trait]
        impl EditOperations for Backend {
            async fn access(&self, _: &Path) -> Result<()> {
                Ok(())
            }
            async fn read_file(&self, _: &Path) -> Result<Vec<u8>> {
                Ok("alpha\u{0085}\nbeta\n".as_bytes().to_vec())
            }
            async fn write_file(&self, _: &Path, _: &str) -> Result<()> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn write_if_unchanged(
                &self,
                _: &Path,
                _: &[u8],
                _: &str,
            ) -> Result<ConditionalEdit> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(ConditionalEdit::Applied)
            }
        }
        let root = tempfile::tempdir().unwrap();
        let backend = Arc::new(Backend(AtomicUsize::new(0)));
        let tool = create_edit_tool(&root.path().canonicalize().unwrap(), backend.clone()).unwrap();
        let result = tool
            .invoke(
                json!({"path":"example.txt","oldText":"alpha\nbeta","newText":"changed"}),
                ToolContext {
                    operation_id: uuid::Uuid::new_v4(),
                    cancellation: pi_rs::CancellationToken::new(),
                },
            )
            .await;
        assert!(
            matches!(result, Outcome::Failed(ref message) if message.starts_with("Could not find the exact text"))
        );
        assert_eq!(backend.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn directory_output_sorts_case_insensitively_and_reports_limits() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::List,
        };
        assert_eq!(
            tool.list(&json!({}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            "(empty directory)"
        );
        std::fs::write(root.path().join("Zeta"), "").unwrap();
        std::fs::write(root.path().join("alpha"), "").unwrap();
        std::fs::create_dir(root.path().join("Beta")).unwrap();
        assert_eq!(
            tool.list(&json!({}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            "alpha\nBeta/\nZeta"
        );
        let output = tool
            .list(&json!({"limit":1}), &pi_rs::CancellationToken::new())
            .unwrap()
            .tool_content();
        assert!(output.starts_with("alpha\n"));
        assert!(output.contains("1 entries limit reached"));
    }

    #[test]
    fn directory_collation_preserves_locale_and_breaks_unix_ties_by_original_bytes() {
        let collator = crate::locale::collator("sv_SE.UTF-8").unwrap();
        for ties in [["readme.txt", "README.txt"], ["README.txt", "readme.txt"]] {
            let mut entries = ["Älmhult", ties[0], "Zeta", ties[1]]
                .map(|name| (OsString::from(name), name.to_lowercase(), name));
            sort_local_ls_entries(&mut entries, &collator, false);
            assert_eq!(
                entries.each_ref().map(|entry| entry.2),
                [ties[0], ties[1], "Zeta", "Älmhult"]
            );
            sort_local_ls_entries(&mut entries, &collator, true);
            assert_eq!(
                entries.map(|entry| entry.2),
                ["README.txt", "readme.txt", "Zeta", "Älmhult"]
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unrestricted_directory_output_orders_folded_ties_before_applying_limit() {
        let root = tempfile::tempdir().unwrap();
        let lower = root.path().join("readme.txt");
        std::fs::write(&lower, "").unwrap();
        let (first, second) = match std::fs::create_dir(root.path().join("README.txt")) {
            Ok(()) => ("README.txt/", "readme.txt"),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                // The collator ignores the soft hyphen, even on volumes that
                // distinguish these filenames but cannot store case variants.
                match std::fs::create_dir(root.path().join("readme\u{00ad}.txt")) {
                    Ok(()) => ("readme.txt", "readme\u{00ad}.txt/"),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                        eprintln!("Skipping ls fixture: filesystem folds both test name pairs");
                        return;
                    }
                    Err(error) => panic!("create alternate directory for ls fixture: {error}"),
                }
            }
            Err(error) => panic!("create directory for ls fixture: {error}"),
        };
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::List,
        };
        let context = || ToolContext {
            operation_id: uuid::Uuid::new_v4(),
            cancellation: pi_rs::CancellationToken::new(),
        };
        let output = tool.invoke(json!({}), context()).await;
        assert_eq!(output.tool_content(), format!("{first}\n{second}"));
        let output = tool.invoke(json!({"limit":1}), context()).await;
        assert_eq!(
            output.tool_content(),
            format!("{first}\n\n[1 entries limit reached. Use limit=2 for more]")
        );
        assert!(matches!(
            output,
            Outcome::SucceededWithDetails { details, .. } if details == json!({"entryLimitReached":1.0})
        ));
    }

    #[cfg(unix)]
    #[test]
    fn directory_permission_error_uses_requested_path() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let root = tempfile::tempdir().unwrap();
        let root_path = root.path().canonicalize().unwrap();
        let directory = root_path.join("private");
        let link = root_path.join("alias");
        std::fs::create_dir(&directory).unwrap();
        symlink("private", &link).unwrap();
        let expected = format!(
            "Cannot read directory: EACCES: permission denied, scandir '{}'",
            link.display()
        );
        assert!(matches!(
            directory_read_error(std::io::Error::from_raw_os_error(libc::EACCES), &link, true),
            Error::Config(message) if message == expected
        ));
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o000)).unwrap();
        let probe = std::fs::read_dir(&directory);
        let tool = CodingTool {
            root: root_path,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::List,
        };
        let result = tool.list(&json!({"path":"alias"}), &pi_rs::CancellationToken::new());
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        // Privileged test runners can still read mode-000 directories.
        if let Err(error) = probe {
            assert_eq!(error.raw_os_error(), Some(libc::EACCES));
            assert!(matches!(result, Err(Error::Config(message)) if message == expected));
        }
    }

    #[test]
    fn directory_collation_matches_pi_for_punctuation_and_local_accents() {
        let sort = |locale, mut names: Vec<&'static str>| {
            let collator = crate::locale::collator(locale).unwrap();
            names.sort_by(|left, right| {
                collator.compare(&left.to_lowercase(), &right.to_lowercase())
            });
            names
        };
        assert_eq!(
            sort(
                "en_US.UTF-8",
                vec![
                    "Zeta", "_cache", ".git", "alpha", "éclair", "eagle", "Beta", "-build"
                ]
            ),
            [
                "_cache", "-build", ".git", "alpha", "Beta", "eagle", "éclair", "Zeta"
            ]
        );
        assert_eq!(
            sort("sv_SE.UTF-8", vec!["Älmhult", "Zeta", "Åre", "Örebro"]),
            ["Zeta", "Åre", "Älmhult", "Örebro"]
        );
        assert_eq!(
            sort("C.UTF-8", vec!["Zeta", "Älmhult"]),
            ["Älmhult", "Zeta"]
        );
    }

    #[test]
    fn directory_locale_uses_node_message_locale_precedence() {
        let select = |all: Option<&str>, messages: Option<&str>, lang: Option<&str>| {
            crate::locale::select(|key| match key {
                "LC_ALL" => all.map(str::to_owned),
                "LC_MESSAGES" => messages.map(str::to_owned),
                "LANG" => lang.map(str::to_owned),
                _ => None,
            })
        };
        assert_eq!(
            select(None, Some("sv_SE.UTF-8"), Some("en_US.UTF-8")),
            "sv_SE.UTF-8"
        );
        assert_eq!(
            select(Some("en_US.UTF-8"), Some("sv_SE.UTF-8"), None),
            "en_US.UTF-8"
        );
        assert_eq!(select(None, None, Some("en_US.UTF-8")), "en_US.UTF-8");
        assert_eq!(select(Some(""), Some("sv_SE.UTF-8"), None), "");
        let collator =
            crate::locale::collator(&select(None, Some("sv_SE.UTF-8"), Some("en_US.UTF-8")))
                .unwrap();
        assert!(collator.compare("z", "ä").is_lt());
    }

    #[cfg(unix)]
    #[test]
    fn listing_a_symlink_to_a_file_reports_the_requested_path() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("target"), "contents").unwrap();
        std::os::unix::fs::symlink("target", root.join("link")).unwrap();
        for unrestricted in [false, true] {
            let tool = CodingTool {
                root: root.clone(),
                unrestricted,
                shell: ShellConfig::default(),
                kind: Kind::List,
            };
            let error = tool
                .list(&json!({"path":"link"}), &pi_rs::CancellationToken::new())
                .unwrap_err();
            assert!(
                matches!(error, Error::Config(message) if message == format!("Not a directory: {}", root.join("link").display()))
            );
        }
    }

    #[test]
    fn directory_byte_limit_keeps_complete_entries_and_combines_notices() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::List,
        };
        let names: Vec<_> = (0..301)
            .map(|index| format!("{index:03}-{}", "x".repeat(196)))
            .collect();
        for name in &names {
            std::fs::write(root.path().join(name), "").unwrap();
        }
        let output = tool
            .list(&json!({"limit":300}), &pi_rs::CancellationToken::new())
            .unwrap()
            .tool_content();
        let (body, notice) = output.rsplit_once("\n\n").unwrap();
        assert!(body.len() <= MAX_OUTPUT_BYTES);
        assert_eq!(body.lines().collect::<Vec<_>>(), names[..254]);
        assert_eq!(
            notice,
            "[300 entries limit reached. Use limit=600 for more. 50.0KB limit reached]"
        );
        let output = tool
            .list(&json!({"limit":301}), &pi_rs::CancellationToken::new())
            .unwrap()
            .tool_content();
        assert!(output.ends_with("\n\n[50.0KB limit reached]"));
        let output = tool
            .list(&json!({"limit":1}), &pi_rs::CancellationToken::new())
            .unwrap()
            .tool_content();
        assert_eq!(
            output,
            format!(
                "{}\n\n[1 entries limit reached. Use limit=2 for more]",
                names[0]
            )
        );
        assert!(
            tool.list(&json!({"path":names[0]}), &pi_rs::CancellationToken::new())
                .unwrap_err()
                .to_string()
                .contains("Not a directory:")
        );
        let find = CodingTool {
            kind: Kind::Find,
            ..tool
        };
        let output = find
            .search(
                &json!({"pattern":"*", "limit":300}),
                &pi_rs::CancellationToken::new(),
            )
            .unwrap()
            .tool_content();
        let (body, notice) = output.rsplit_once("\n\n").unwrap();
        assert_eq!(body.lines().collect::<Vec<_>>(), names[..254]);
        assert_eq!(
            notice,
            "[300 results limit reached. Use limit=600 for more, or refine pattern. 50.0KB limit reached]"
        );
    }

    #[test]
    fn directory_byte_limit_includes_an_entry_ending_exactly_at_the_boundary() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::List,
        };
        let names: Vec<_> = (0..257)
            .map(|index| {
                format!(
                    "{index:03}-{}",
                    "x".repeat(if index < 255 { 195 } else { 196 })
                )
            })
            .collect();
        for name in &names {
            std::fs::write(root.path().join(name), "").unwrap();
        }
        let output = tool
            .list(&json!({}), &pi_rs::CancellationToken::new())
            .unwrap()
            .tool_content();
        let (body, notice) = output.rsplit_once("\n\n").unwrap();
        assert_eq!(body.len(), MAX_OUTPUT_BYTES);
        assert_eq!(body.lines().collect::<Vec<_>>(), names[..256]);
        assert_eq!(notice, "[50.0KB limit reached]");
    }

    #[tokio::test]
    async fn unrestricted_find_reports_fd_path_and_glob_errors() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("file.txt"), "").unwrap();
        let tool = CodingTool {
            root: root.clone(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Find,
        };
        for (path, pattern, expected) in [
            (
                "missing",
                "[abc",
                format!(
                    "[fd error]: Search path {:?} is not a directory.\n[fd error]: No valid search paths given.",
                    root.join("missing")
                ),
            ),
            (
                "file.txt",
                "*",
                format!(
                    "[fd error]: Search path {:?} is not a directory.\n[fd error]: No valid search paths given.",
                    root.join("file.txt")
                ),
            ),
            (
                ".",
                "[abc",
                "[fd error]: error parsing glob '[abc': unclosed character class; missing ']'"
                    .into(),
            ),
        ] {
            let outcome = tool
                .invoke(
                    json!({"pattern": pattern, "path": path}),
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation: pi_rs::CancellationToken::new(),
                    },
                )
                .await;
            assert!(
                matches!(&outcome, Outcome::Failed(message) if *message == expected),
                "{outcome:?}"
            );
        }
    }

    #[test]
    fn find_keeps_dependency_paths_but_respects_vcs_and_fd_ignores() {
        let root = tempfile::tempdir().unwrap();
        for directory in ["node_modules/nested", ".git/objects", "src", "fd-ignored"] {
            std::fs::create_dir_all(root.path().join(directory)).unwrap();
            std::fs::write(root.path().join(directory).join("sample.rs"), "").unwrap();
        }
        std::fs::write(root.path().join(".fdignore"), "fd-ignored/\n").unwrap();
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Find,
        };
        assert_eq!(
            tool.search(
                &json!({"pattern":"**/*.rs"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "node_modules/nested/sample.rs\nsrc/sample.rs"
        );
        assert_eq!(
            tool.search(
                &json!({"pattern":"**/*.rs", "path":"node_modules"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "nested/sample.rs"
        );
    }

    #[cfg(unix)]
    #[test]
    fn find_returns_partial_matches_when_a_subdirectory_is_unreadable() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let inaccessible = root.path().join("z-inaccessible");
        std::fs::create_dir(&inaccessible).unwrap();
        std::fs::write(root.path().join("a-readable.txt"), "content").unwrap();
        std::fs::set_permissions(&inaccessible, std::fs::Permissions::from_mode(0o000)).unwrap();
        // Privileged test runners can bypass directory permissions.
        if std::fs::read_dir(&inaccessible).is_ok() {
            std::fs::set_permissions(&inaccessible, std::fs::Permissions::from_mode(0o700))
                .unwrap();
            return;
        }
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Find,
        };
        let token = pi_rs::CancellationToken::new();
        let partial = tool.search(&json!({"pattern":"*.txt"}), &token);
        let no_match = tool.search(&json!({"pattern":"*.missing"}), &token);
        let grep = CodingTool {
            kind: Kind::Grep,
            ..tool
        };
        let grep_error = grep.search(&json!({"pattern":"content"}), &token);
        std::fs::set_permissions(&inaccessible, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(partial.unwrap().tool_content(), "a-readable.txt");
        assert!(no_match.is_err());
        assert!(grep_error.is_err());
    }

    #[cfg(unix)]
    #[test]
    fn find_fd_lines_trim_then_relativize_and_split() {
        let root = Path::new("/tmp/find-root");
        assert_eq!(find_pi_lines(root, &root.join(". "), false), [""]);
        assert_eq!(find_pi_lines(root, &root.join("sub/.. "), false), [""]);
        assert_eq!(
            find_pi_lines(root, &root.join("foo\n bar "), false),
            ["foo", "bar"]
        );
        assert_eq!(
            find_pi_lines(root, &root.join("foo\r\n bar "), false),
            ["foo", "bar"]
        );
        assert_eq!(find_pi_lines(root, &root.join("dir "), true), ["dir /"]);
        assert_eq!(
            find_pi_lines(root, &root.join("nel\u{85}"), false),
            ["nel\u{85}"]
        );
    }

    #[test]
    fn find_orders_fd_paths_before_expanding_lines() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::create_dir(root.join("a")).unwrap();
        std::fs::write(root.join("a").join("x"), "").unwrap();
        std::fs::write(root.join("a.txt"), "").unwrap();
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Find,
        };
        let output = tool
            .search(&json!({"pattern":"*"}), &pi_rs::CancellationToken::new())
            .unwrap()
            .tool_content();
        assert_eq!(output, "a/\na/x\na.txt");
    }

    #[test]
    fn find_and_ls_limit_schemas_preserve_scoped_cap() {
        for kind in [Kind::Find, Kind::List] {
            let tool = CodingTool {
                root: PathBuf::from("."),
                unrestricted: false,
                shell: ShellConfig::default(),
                kind,
            };
            assert_eq!(
                tool.spec().parameters["properties"]["limit"]["maximum"],
                json!(100000)
            );
            let unrestricted = CodingTool {
                unrestricted: true,
                ..tool
            };
            assert_eq!(
                unrestricted.spec().parameters["properties"]["limit"],
                json!({"type":"number"})
            );
        }
    }

    #[test]
    fn local_numeric_limit_details_and_javascript_formatting() {
        let root = tempfile::tempdir().unwrap();
        for name in ["a", "b", "c"] {
            std::fs::write(root.path().join(name), "").unwrap();
        }
        let mut tool = CodingTool {
            root: root.path().canonicalize().unwrap(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::List,
        };
        let token = pi_rs::CancellationToken::new();
        let outcome = tool.list(&json!({"limit": 1.5}), &token).unwrap();
        assert!(
            matches!(outcome, Outcome::SucceededWithDetails { details, .. } if details["entryLimitReached"] == json!(1.0))
        );
        tool.kind = Kind::Find;
        let outcome = tool
            .search(&json!({"pattern":"*", "limit": 0.0}), &token)
            .unwrap();
        assert!(
            matches!(&outcome, Outcome::SucceededWithDetails { details, .. } if details["resultLimitReached"] == json!(1.0))
        );
        let rounded = tool
            .search(&json!({"pattern":"*", "limit":1.5}), &token)
            .unwrap();
        assert_eq!(rounded.tool_content(), outcome.tool_content());
        let missing = json!({"pattern":"*", "path":"missing", "limit":1.5});
        let missing_error = tool.search(&missing, &token).unwrap_err().to_string();
        assert!(
            missing_error.contains("is not a directory."),
            "{missing_error}"
        );
        tool.unrestricted = false;
        assert!(tool.search(&missing, &token).is_err());
        assert_eq!(js_number(9007199254740993_u64 as f64), "9007199254740992");
        assert_eq!(js_number(u64::MAX as f64), "18446744073709552000");
        assert_eq!(js_number(-0.0), "0");
        assert_eq!(js_number(f64::MAX * 2.0), "Infinity");
        assert_eq!(fd_numeric_limit(0.0).unwrap(), 0);
        assert_eq!(fd_numeric_limit(2_147_483_647.0).unwrap(), 2_147_483_647);
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(
                fd_numeric_limit(18_446_744_073_709_550_000.0).unwrap(),
                18_446_744_073_709_550_000usize
            );
            assert!(
                fd_numeric_limit(u64::MAX as f64)
                    .unwrap_err()
                    .contains("number too large")
            );
        }
        assert!(
            fd_numeric_limit(f64::MAX)
                .unwrap_err()
                .contains("invalid digit found in string")
        );
        assert!(
            fd_numeric_limit(f64::MIN_POSITIVE)
                .unwrap_err()
                .contains("invalid digit found in string")
        );
    }

    #[test]
    fn find_sorted_walk_matches_global_path_order() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        for name in ["a", "a/z", "a/z/d", "a-", "a./x", "b"] {
            std::fs::create_dir_all(root.join(name)).unwrap();
        }
        let mut walker = ignore::WalkBuilder::new(root);
        walker.hidden(false).sort_by_file_path(Path::cmp);
        let paths: Vec<_> = walker
            .build()
            .map(|entry| entry.unwrap().into_path())
            .collect();
        let mut sorted = paths.clone();
        sorted.sort();
        assert_eq!(paths, sorted);
    }

    #[cfg(unix)]
    #[test]
    fn find_newline_filename_counts_displayed_lines_for_limit_notice() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("foo\n bar "), "").unwrap();
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Find,
        };
        for (limit, expected) in [
            (
                1,
                "foo\n\n[1 results limit reached. Use limit=2 for more, or refine pattern]",
            ),
            (2, "foo\nbar"),
        ] {
            let outcome = tool
                .search(
                    &json!({"pattern":"*","limit":limit}),
                    &pi_rs::CancellationToken::new(),
                )
                .unwrap();
            assert_eq!(outcome.tool_content(), expected);
        }
    }

    #[cfg(unix)]
    #[test]
    fn find_trims_upstream_line_whitespace_only_for_unrestricted_results() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        for name in ["space ", "bom\u{feff}", "nel\u{85}"] {
            std::fs::write(root.join(name), "").unwrap();
        }
        std::fs::create_dir(root.join("dir ")).unwrap();
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Find,
        };
        let cancellation = pi_rs::CancellationToken::new();
        let output = tool
            .search(&json!({"pattern":"*"}), &cancellation)
            .unwrap()
            .tool_content();
        assert_eq!(output, "bom\ndir /\nnel\u{85}\nspace");
        let scoped = CodingTool {
            unrestricted: false,
            ..tool
        };
        let output = scoped
            .search(&json!({"pattern":"*"}), &cancellation)
            .unwrap()
            .tool_content();
        assert_eq!(output, "bom\u{feff}\ndir /\nnel\u{85}\nspace ");
    }

    #[test]
    fn find_matches_directories_smart_case_and_path_globs() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("src/nested")).unwrap();
        std::fs::write(root.path().join("src/sample.rs"), "").unwrap();
        std::fs::write(root.path().join("src/nested/Upper.RS"), "").unwrap();
        std::fs::write(root.path().join(".hidden"), "").unwrap();
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Find,
        };
        assert_eq!(
            tool.search(&json!({"pattern":"*.rs"}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            "src/nested/Upper.RS\nsrc/sample.rs"
        );
        assert_eq!(
            tool.search(&json!({"pattern":"*.RS"}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            "src/nested/Upper.RS"
        );
        assert_eq!(
            tool.search(
                &json!({"pattern":"src/**/*.rs"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "src/nested/Upper.RS\nsrc/sample.rs"
        );
        assert_eq!(
            tool.search(&json!({"pattern":"src"}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            "src/"
        );
        assert_eq!(
            tool.search(&json!({"pattern":"*"}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            ".hidden\nsrc/\nsrc/nested/\nsrc/nested/Upper.RS\nsrc/sample.rs"
        );
        assert!(
            tool.search(
                &json!({"pattern":"*","path":".hidden"}),
                &pi_rs::CancellationToken::new()
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn unrestricted_find_treats_empty_patterns_as_match_all() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let subdirectory = root.join("src");
        std::fs::create_dir(&subdirectory).unwrap();
        std::fs::write(root.join(".fdignore"), "ignored.txt\n").unwrap();
        std::fs::write(root.join(".hidden"), "").unwrap();
        std::fs::write(subdirectory.join("included.txt"), "").unwrap();
        std::fs::write(subdirectory.join("ignored.txt"), "").unwrap();
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Find,
        };
        let context = || ToolContext {
            operation_id: uuid::Uuid::nil(),
            cancellation: pi_rs::CancellationToken::new(),
        };
        for pattern in ["", "././"] {
            let result = tool.invoke(json!({"pattern":pattern}), context()).await;
            assert!(
                matches!(result, Outcome::Succeeded(ref output)
                if output == ".fdignore\n.hidden\nsrc/\nsrc/included.txt"),
                "pattern {pattern:?}: {result:?}"
            );
        }
        let result = tool
            .invoke(json!({"pattern":"", "path":"src", "limit":1}), context())
            .await;
        assert!(matches!(result, Outcome::Succeeded(output) if output == "included.txt"));
        let result = tool
            .invoke(json!({"pattern":"", "limit":3}), context())
            .await;
        assert!(
            matches!(result, Outcome::SucceededWithDetails { output, details }
                if output == ".fdignore\n.hidden\nsrc/\n\n[3 results limit reached. Use limit=6 for more, or refine pattern]"
                    && details["resultLimitReached"].as_f64() == Some(3.0)
            )
        );

        let scoped = CodingTool {
            unrestricted: false,
            ..tool
        };
        let result = scoped.invoke(json!({"pattern":""}), context()).await;
        assert!(
            matches!(result, Outcome::Succeeded(output) if output == "No files found matching pattern")
        );
        let result = scoped
            .invoke(json!({"pattern":"", "path":".."}), context())
            .await;
        assert!(
            matches!(result, Outcome::Failed(message) if message.contains("parent traversal is not supported"))
        );
    }

    #[test]
    fn unrestricted_find_anchors_relative_globs_at_search_root() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        for path in ["src/a.ts", "pkg/src/b.ts", "CaseDir/mixed.ts"] {
            let target = root.join(path);
            std::fs::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::write(target, "").unwrap();
        }
        let tool = CodingTool {
            unrestricted: true,
            shell: ShellConfig::default(),
            root,
            kind: Kind::Find,
        };
        let token = pi_rs::CancellationToken::new();
        for (pattern, expected) in [
            ("src/*.ts", "src/a.ts"),
            ("./src/*.ts", "src/a.ts"),
            ("././src/*.ts", "src/a.ts"),
            ("**/src/*.ts", "pkg/src/b.ts\nsrc/a.ts"),
            ("casedir/*.ts", "CaseDir/mixed.ts"),
        ] {
            assert_eq!(
                tool.search(&json!({"pattern": pattern}), &token)
                    .unwrap()
                    .tool_content(),
                expected,
                "{pattern}"
            );
        }
        assert_eq!(
            tool.search(&json!({"pattern":"src/*.ts", "path":"pkg"}), &token)
                .unwrap()
                .tool_content(),
            "src/b.ts"
        );
        #[cfg(windows)]
        assert_eq!(
            tool.search(&json!({"pattern":r"src\*.ts"}), &token)
                .unwrap()
                .tool_content(),
            "src/a.ts"
        );
    }

    #[test]
    fn find_respects_gitignore_outside_a_repository_and_reports_limits() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("node_modules")).unwrap();
        std::fs::write(root.path().join("node_modules/dependency.rs"), "").unwrap();
        std::fs::write(root.path().join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::write(root.path().join("a.rs"), "").unwrap();
        std::fs::write(root.path().join("b.rs"), "").unwrap();
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Find,
        };
        assert_eq!(
            tool.search(&json!({"pattern":"*.rs"}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            "a.rs\nb.rs"
        );
        assert_eq!(
            tool.search(
                &json!({"pattern":"*.rs","limit":1}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "a.rs\n\n[1 results limit reached. Use limit=2 for more, or refine pattern]"
        );
    }

    #[cfg(unix)]
    #[test]
    fn find_lists_symlinks_without_traversing_their_targets() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("src")).unwrap();
        std::fs::write(root.path().join("src/a.rs"), "").unwrap();
        std::os::unix::fs::symlink("src", root.path().join("alias")).unwrap();
        std::os::unix::fs::symlink("missing", root.path().join("broken")).unwrap();
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Find,
        };
        assert_eq!(
            tool.search(&json!({"pattern":"*"}), &pi_rs::CancellationToken::new())
                .unwrap()
                .tool_content(),
            "alias\nbroken\nsrc/\nsrc/a.rs"
        );
    }

    #[test]
    fn glob_search_and_file_scoped_grep_use_the_correct_matcher() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("main.rs"), "fn main() {}\n").unwrap();
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Find,
        };
        assert_eq!(
            tool.search(
                &json!({"pattern":"**/*.rs"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "main.rs"
        );
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::Grep,
            ..tool
        };
        assert_eq!(
            tool.search(
                &json!({"pattern":"fn", "path":"main.rs"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "main.rs:1: fn main() {}"
        );
    }

    #[test]
    fn grep_globs_follow_the_search_directory() {
        let root = tempfile::tempdir().unwrap();
        for file in [
            "project/src/main.rs",
            "project/src/nested/sub.rs",
            "project/other/no.rs",
        ] {
            let path = root.path().join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "needle\n").unwrap();
        }
        let tool = CodingTool {
            unrestricted: true,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Grep,
        };
        for (glob, expected) in [
            ("project/src/**", vec![]),
            (
                "!project/src/**",
                vec![
                    "other/no.rs:1: needle",
                    "src/main.rs:1: needle",
                    "src/nested/sub.rs:1: needle",
                ],
            ),
            (
                "**/src/**",
                vec!["src/main.rs:1: needle", "src/nested/sub.rs:1: needle"],
            ),
            ("!**/src/**", vec!["other/no.rs:1: needle"]),
            (
                "src/**",
                vec!["src/main.rs:1: needle", "src/nested/sub.rs:1: needle"],
            ),
            (
                "././src/**",
                vec!["src/main.rs:1: needle", "src/nested/sub.rs:1: needle"],
            ),
            ("!./src/**", vec!["other/no.rs:1: needle"]),
            (
                "*.rs",
                vec![
                    "other/no.rs:1: needle",
                    "src/main.rs:1: needle",
                    "src/nested/sub.rs:1: needle",
                ],
            ),
            ("!*.rs", vec![]),
        ] {
            let output = tool
                .search(
                    &json!({"pattern":"needle","path":"project","glob":glob}),
                    &pi_rs::CancellationToken::new(),
                )
                .unwrap()
                .tool_content();
            let mut actual: Vec<_> = if output == "No matches found" {
                vec![]
            } else {
                output.lines().collect()
            };
            actual.sort_unstable();
            assert_eq!(actual, expected, "glob {glob}");
        }
        for glob in ["*.txt", "!*.rs"] {
            assert_eq!(
                tool.search(
                    &json!({"pattern":"needle","path":"project/src/main.rs","glob":glob}),
                    &pi_rs::CancellationToken::new()
                )
                .unwrap()
                .tool_content(),
                "main.rs:1: needle"
            );
        }
        let scoped = CodingTool {
            unrestricted: false,
            ..tool
        };
        let output = scoped
            .search(
                &json!({"pattern":"needle","path":"project","glob":"project/src/**"}),
                &pi_rs::CancellationToken::new(),
            )
            .unwrap()
            .tool_content();
        let mut actual: Vec<_> = output.lines().collect();
        actual.sort_unstable();
        assert_eq!(
            actual,
            ["src/main.rs:1: needle", "src/nested/sub.rs:1: needle"]
        );
    }

    #[cfg(unix)]
    #[test]
    fn grep_globs_follow_symlinked_search_directory() {
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join("repo");
        for name in ["migrations/main/a.js", "nested/migrations/main/b.js"] {
            let path = repo.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "hello\n").unwrap();
        }
        std::os::unix::fs::symlink(&repo, root.path().join("repo-link")).unwrap();
        let tool = CodingTool {
            unrestricted: true,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Grep,
        };
        for path in ["repo", "repo-link"] {
            for (glob, expected) in [
                (
                    "migrations/main/*.js",
                    vec!["migrations/main/a.js:1: hello"],
                ),
                (
                    "./migrations/main/*.js",
                    vec!["migrations/main/a.js:1: hello"],
                ),
                (
                    "**/migrations/main/*.js",
                    vec![
                        "migrations/main/a.js:1: hello",
                        "nested/migrations/main/b.js:1: hello",
                    ],
                ),
                (
                    "!./migrations/**",
                    vec!["nested/migrations/main/b.js:1: hello"],
                ),
            ] {
                let output = tool
                    .search(
                        &json!({"pattern":"hello", "path":path, "glob":glob}),
                        &pi_rs::CancellationToken::new(),
                    )
                    .unwrap()
                    .tool_content();
                let mut actual: Vec<_> = output.lines().collect();
                actual.sort_unstable();
                assert_eq!(actual, expected, "path={path}, glob={glob}");
            }
        }
    }

    #[test]
    fn grep_explicit_binary_file_and_directory_use_distinct_binary_modes() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("binary.dat"),
            b"match first\nnext line\n\0remaining match\n",
        )
        .unwrap();
        let tool = CodingTool {
            unrestricted: true,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Grep,
        };
        let token = pi_rs::CancellationToken::new();
        assert_eq!(
            tool.search(&json!({"pattern":"match", "path":"binary.dat"}), &token)
                .unwrap()
                .tool_content(),
            "binary.dat:1: match first\nbinary.dat:4: remaining match"
        );
        assert_eq!(
            tool.search(&json!({"pattern":"match"}), &token)
                .unwrap()
                .tool_content(),
            "No matches found"
        );
    }

    #[cfg(unix)]
    #[test]
    fn grep_normalizes_backslashes_only_for_directory_results() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("name\\part.txt"), "needle\n").unwrap();
        let tool = CodingTool {
            unrestricted: true,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Grep,
        };
        let token = pi_rs::CancellationToken::new();
        assert_eq!(
            tool.search(&json!({"pattern":"needle"}), &token)
                .unwrap()
                .tool_content(),
            "name/part.txt:1: needle"
        );
        assert_eq!(
            tool.search(
                &json!({"pattern":"needle", "path":"name\\part.txt"}),
                &token
            )
            .unwrap()
            .tool_content(),
            "name\\part.txt:1: needle"
        );
    }

    #[test]
    fn grep_uses_pi_basename_for_relative_paths_starting_with_dot_dot() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("..reports")).unwrap();
        std::fs::write(root.path().join("..reports/file.txt"), "needle\n").unwrap();
        let tool = CodingTool {
            unrestricted: true,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Grep,
        };
        assert_eq!(
            tool.search(
                &json!({"pattern":"needle"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "file.txt:1: needle"
        );
    }

    #[test]
    fn grep_globs_accept_exclusions_and_workspace_relative_patterns() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("src")).unwrap();
        for file in ["src/a.rs", "src/b.txt"] {
            std::fs::write(root.path().join(file), "needle\n").unwrap();
        }
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().canonicalize().unwrap(),
            kind: Kind::Grep,
        };
        assert_eq!(
            tool.search(
                &json!({"pattern":"needle","path":"src","glob":"!*.rs"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "b.txt:1: needle"
        );
        assert_eq!(
            tool.search(
                &json!({"pattern":"needle","path":"src","glob":"/src/*.rs"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "a.rs:1: needle"
        );
        assert_eq!(
            tool.search(
                &json!({"pattern":"needle","path":"src/a.rs","glob":"!*.rs"}),
                &pi_rs::CancellationToken::new()
            )
            .unwrap()
            .tool_content(),
            "a.rs:1: needle"
        );
    }

    #[tokio::test]
    async fn shell_timeout_retains_partial_output_and_rejects_invalid_values() {
        let root = tempfile::tempdir().unwrap();
        let ready = root.path().join("ready");
        let tool = CodingTool {
            root: root.path().to_path_buf(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: if cfg!(windows) {
                Kind::PowerShell
            } else {
                Kind::Bash
            },
        };
        let command = if cfg!(windows) {
            "Write-Output before; Set-Content -Path ready -Value ready; Start-Sleep -Seconds 300"
        } else {
            "printf before; printf ready > ready; sleep 300"
        };
        let cancellation = pi_rs::CancellationToken::new();
        let _cleanup = cancellation.clone().drop_guard();
        let mut task = tokio::spawn(async move {
            tool.bash(&json!({"command":command, "timeout":120}), &cancellation)
                .await
        });

        // The child uses wall time. Wait until it has written stdout before
        // advancing Tokio's clock so shell startup cannot consume the deadline.
        tokio::time::timeout(Duration::from_secs(10), async {
            while !ready.exists() {
                tokio::select! {
                    outcome = &mut task => panic!("shell ended before readiness: {outcome:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                }
            }
        })
        .await
        .expect("shell readiness timed out");
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(121)).await;
        tokio::time::resume();

        let outcome = tokio::time::timeout(Duration::from_secs(10), &mut task)
            .await
            .expect("shell did not finish after advancing the clock")
            .expect("shell task panicked");
        let Outcome::Failed(error) = outcome else {
            panic!("expected a timeout, got {outcome:?}")
        };
        assert!(error.contains("timed out after 120 seconds"), "{error}");
        assert!(error.contains("before"), "{error}");
        assert_eq!(shell_timeout(&json!({}), false).unwrap(), None);
        for value in [json!(0), json!(-1), json!(null), json!("1"), json!(2147484)] {
            assert!(shell_timeout(&json!({"timeout":value}), false).is_err());
        }
    }

    #[tokio::test]
    async fn unrestricted_local_shell_reports_pi_numeric_timeout_diagnostics() {
        let root = tempfile::tempdir().unwrap();
        for kind in [Kind::Bash, Kind::PowerShell] {
            let tool = CodingTool {
                root: root.path().to_path_buf(),
                unrestricted: true,
                shell: ShellConfig::default(),
                kind,
            };
            let validator = jsonschema::validator_for(&tool.spec().parameters).unwrap();
            for (value, expected) in [
                (0.0, "Invalid timeout: must be a finite number of seconds"),
                (-0.5, "Invalid timeout: must be a finite number of seconds"),
                (
                    2147483.648,
                    "Invalid timeout: maximum is 2147483.647 seconds",
                ),
                (1e100, "Invalid timeout: maximum is 2147483.647 seconds"),
            ] {
                let args = json!({"command":"exit 99", "timeout":value});
                assert!(validator.is_valid(&args));
                let outcome = tool.bash(&args, &pi_rs::CancellationToken::new()).await;
                assert!(
                    matches!(&outcome, Outcome::Failed(actual) if actual == expected),
                    "{outcome:?}"
                );
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_timeout_reports_an_exit_before_inherited_pipes_closed() {
        let directory = tempfile::tempdir().unwrap();
        let local: Arc<dyn Tool> = Arc::new(CodingTool {
            root: directory.path().to_path_buf(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Bash,
        });
        let installed = create_bash_tool(
            directory.path(),
            ShellConfig::default(),
            create_local_bash_operations(None),
        )
        .unwrap();

        for tool in [local, installed] {
            let pid_file = directory.path().join("shell-pid");
            let cancellation = pi_rs::CancellationToken::new();
            let _cleanup = cancellation.clone().drop_guard();
            tokio::time::pause();
            let task = tokio::spawn(async move {
                tool.invoke(
                    json!({
                        "command": "printf before; printf '%s' \"$$\" > shell-pid; sleep 300 & exit 7",
                        "timeout": 0.05
                    }),
                    ToolContext {
                        operation_id: uuid::Uuid::nil(),
                        cancellation,
                    },
                )
                .await
            });
            let readiness_deadline = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                if let Ok(pid) = std::fs::read_to_string(&pid_file)
                    && let Ok(pid) = pid.parse::<i32>()
                    && pid > 0
                    && unsafe { libc::kill(pid, 0) } != 0
                    && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                {
                    // The shell has been reaped while the background sleep
                    // still holds the pipes. The idle deadline is at 100 ms.
                    break;
                }
                assert!(!task.is_finished(), "shell finished before its deadline");
                assert!(
                    std::time::Instant::now() < readiness_deadline,
                    "shell exit not observed"
                );
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_millis(60)).await;
            tokio::time::resume();
            let outcome = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap();
            assert!(outcome.is_error(), "{outcome:?}");
            assert_eq!(
                outcome.tool_content(),
                "Tool failed: before\n\nCommand timed out after 0.05 seconds. The shell exited with code 7 after 0 seconds, but background processes it started kept writing output until the timeout."
            );
            std::fs::remove_file(pid_file).unwrap();
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_does_not_wait_for_inherited_background_pipes() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            root: root.path().to_path_buf(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::Bash,
        };
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            tool.shell(
                &json!({"command":"sleep 1 & printf done"}),
                &pi_rs::CancellationToken::new(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.output.script, "done");
        assert!(result.status.success());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_bash_reports_missing_working_directory() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let direct = CodingTool {
            root: root.clone(),
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Bash,
        };
        let factory = create_bash_tool(
            &root,
            ShellConfig::default(),
            create_local_bash_operations(None),
        )
        .unwrap();
        std::fs::remove_dir(&root).unwrap();
        let context = || ToolContext {
            operation_id: uuid::Uuid::nil(),
            cancellation: pi_rs::CancellationToken::new(),
        };
        let expected = format!(
            "Working directory does not exist: {}\nCannot execute bash commands.",
            root.display()
        );
        for result in [
            direct.invoke(json!({"command":"true"}), context()).await,
            factory.invoke(json!({"command":"true"}), context()).await,
        ] {
            assert!(
                matches!(&result, Outcome::Failed(message) if message == &expected),
                "{result:?}"
            );
        }
        let cancellation = pi_rs::CancellationToken::new();
        cancellation.cancel();
        let result = direct
            .shell_stream(
                &json!({"command":"true"}),
                &cancellation,
                &mut |_| {},
                false,
                None,
            )
            .await;
        assert!(matches!(result, Err(Error::Config(message)) if message == "Command aborted"));
        let result = direct
            .invoke(
                json!({"command":"true"}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation: cancellation.clone(),
                },
            )
            .await;
        assert!(matches!(result, Outcome::Failed(message) if message == "Command aborted"));
        let result = factory
            .invoke(
                json!({"command":"true"}),
                ToolContext {
                    operation_id: uuid::Uuid::nil(),
                    cancellation,
                },
            )
            .await;
        assert!(matches!(result, Outcome::Failed(message) if message == "Command aborted"));
    }

    #[tokio::test]
    async fn shell_cwd_check_preserves_powershell_wording_and_cancellation() {
        let directory = tempfile::tempdir().unwrap();
        let missing = directory.path().join("missing");
        let token = pi_rs::CancellationToken::new();
        let result = check_local_shell_cwd(&missing, "PowerShell", &token).await;
        assert!(
            matches!(result, Err(Error::Config(message)) if message == format!(
                "Working directory does not exist: {}\nCannot execute PowerShell commands.", missing.display()
            ))
        );
        token.cancel();
        assert!(matches!(
            check_local_shell_cwd(&missing, "PowerShell", &token).await,
            Err(Error::Cancelled)
        ));
    }

    #[tokio::test]
    async fn shell_drains_both_streams_and_reports_failure() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            unrestricted: false,
            shell: ShellConfig::default(),
            root: root.path().to_path_buf(),
            kind: if cfg!(windows) {
                Kind::PowerShell
            } else {
                Kind::Bash
            },
        };
        let command = if cfg!(windows) {
            "[Console]::Out.Write('out'); [Console]::Error.Write('err'); exit 7"
        } else {
            "printf out; printf err >&2; exit 7"
        };
        let Outcome::Failed(output) = tool
            .bash(
                &json!({"command":command}),
                &pi_rs::CancellationToken::new(),
            )
            .await
        else {
            panic!("expected a nonzero exit")
        };
        assert!(output.contains("out"));
        assert!(output.contains("err"));
        assert!(output.contains('7'));
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn local_shell_uses_pi_output_and_status_text() {
        let root = tempfile::tempdir().unwrap();
        let tool = CodingTool {
            unrestricted: true,
            shell: ShellConfig::default(),
            root: root.path().to_path_buf(),
            kind: Kind::Bash,
        };
        let cancellation = pi_rs::CancellationToken::new();
        for (command, expected, error) in [
            ("printf hello", "hello", false),
            ("true", "(no output)", false),
            (
                "printf hello; exit 7",
                "hello\n\nCommand exited with code 7",
                true,
            ),
        ] {
            let outcome = tool.bash(&json!({"command":command}), &cancellation).await;
            assert_eq!(outcome.tool_content(), expected);
            assert_eq!(outcome.is_error(), error);
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_default_shell_preserves_unicode_and_kills_child_processes() {
        let root = tempfile::tempdir().unwrap();
        let extension = CodingTools::local(root.path()).unwrap();
        assert!(
            extension
                .tools()
                .iter()
                .any(|tool| tool.spec().name == "powershell")
        );
        assert!(
            extension
                .tools()
                .iter()
                .any(|tool| tool.spec().name == "bash")
        );
        let tool = CodingTool {
            root: root.path().to_owned(),
            unrestricted: false,
            shell: ShellConfig::default(),
            kind: Kind::PowerShell,
        };
        let output = tool
            .shell(
                &json!({"command":"Write-Output '日本語'"}),
                &pi_rs::CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(output.output.script.contains("日本語"));
        use base64::Engine as _;
        use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, WAIT_OBJECT_0, WAIT_TIMEOUT};
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
        };

        struct ProcessHandle(HANDLE);
        impl Drop for ProcessHandle {
            fn drop(&mut self) {
                // SAFETY: this guard owns a successful OpenProcess handle.
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
        let quote = |path: &std::path::Path| path.display().to_string().replace('\'', "''");
        let ready = root.path().join("ready.txt");
        let pid_file = root.path().join("child.pid");
        let leaked = root.path().join("leaked.txt");
        let child_stderr = root.path().join("child-stderr.txt");
        let parent_stage = root.path().join("parent-stage.txt");
        let script = format!(
            "[IO.File]::WriteAllText('{}',[string]$PID); [IO.File]::WriteAllText('{}','ready'); Start-Sleep -Seconds 300; [IO.File]::WriteAllText('{}','leaked')",
            quote(&pid_file),
            quote(&ready),
            quote(&leaked),
        );
        let utf16 = script
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect::<Vec<_>>();
        let encoded = base64::engine::general_purpose::STANDARD.encode(utf16);
        let command = format!(
            "$ErrorActionPreference='Stop'; [IO.File]::WriteAllText('{}','starting child'); Start-Process -FilePath (Get-Process -Id $PID).Path -ArgumentList '-NoProfile','-EncodedCommand','{encoded}' -RedirectStandardError '{}' | Out-Null; [IO.File]::WriteAllText('{}','child started'); Start-Sleep -Seconds 300",
            quote(&parent_stage),
            quote(&child_stderr),
            quote(&parent_stage),
        );
        let cancellation = pi_rs::CancellationToken::new();
        let _cleanup = cancellation.clone().drop_guard();
        let task_cancel = cancellation.clone();
        let mut shell = tokio::spawn(async move {
            tool.shell(&json!({"command":command,"timeout":120}), &task_cancel)
                .await
        });
        let readiness = async {
            tokio::time::timeout(Duration::from_secs(60), async {
                while !ready.exists() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
        };
        tokio::select! {
            result = &mut shell => panic!("shell ended before child readiness: {}", match result {
                Ok(Ok(_)) => "unexpected success".into(),
                Ok(Err(error)) => error.to_string(),
                Err(error) => error.to_string(),
            }),
            result = readiness => if result.is_err() {
                panic!("child did not report readiness before deadline; parent stage: {:?}; child stderr: {:?}; child pid: {:?}",
                    std::fs::read_to_string(&parent_stage), std::fs::read_to_string(&child_stderr), std::fs::read_to_string(&pid_file));
            },
        }
        let pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SAFETY: requesting a synchronization-only handle for the reported child PID.
        let raw = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
        assert!(
            !raw.is_null(),
            "cannot open child process: {}",
            std::io::Error::last_os_error()
        );
        let child = ProcessHandle(raw);
        // SAFETY: the guard holds a live process handle. A zero timeout only observes its state.
        assert_eq!(
            unsafe { WaitForSingleObject(child.0, 0) },
            WAIT_TIMEOUT,
            "child must be running before timeout"
        );
        // Expire the running timeout only after observing the live descendant.
        // Advancing Tokio's clock avoids waiting two minutes or racing
        // PowerShell startup on a loaded Windows runner.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(121)).await;
        tokio::time::resume();
        let result = match tokio::time::timeout(Duration::from_secs(35), &mut shell).await {
            Ok(result) => result.expect("shell task panicked"),
            Err(_) => {
                cancellation.cancel();
                let stopped = tokio::time::timeout(Duration::from_secs(5), &mut shell).await;
                if stopped.is_err() {
                    shell.abort();
                    let _ = tokio::time::timeout(Duration::from_secs(5), &mut shell).await;
                }
                panic!("shell did not finish within the outer deadline after child readiness");
            }
        };
        assert!(
            matches!(result, Err(pi_rs::Error::Config(ref message)) if message.contains("timed out after 120 seconds")),
            "expected the configured timeout"
        );
        // SAFETY: the process handle remains owned by the guard during the wait.
        assert_eq!(
            unsafe { WaitForSingleObject(child.0, 5000) },
            WAIT_OBJECT_0,
            "timed-out descendant must terminate"
        );
        assert!(!leaked.exists(), "timed-out descendant must not continue");
    }

    #[tokio::test]
    async fn unrestricted_read_reports_pi_paging_and_directory_errors() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        std::fs::write(root.join("file"), "first\nsecond").unwrap();
        let tool = CodingTool {
            root,
            unrestricted: true,
            shell: ShellConfig::default(),
            kind: Kind::Read {
                auto_resize: true,
                profile: None,
                unsupported_image_model: None,
            },
        };
        let context = || ToolContext {
            operation_id: uuid::Uuid::nil(),
            cancellation: pi_rs::CancellationToken::new(),
        };
        let result = tool
            .invoke(json!({"path":"file","offset":2}), context())
            .await;
        assert!(
            matches!(&result, Outcome::Succeeded(text) if text == "second"),
            "{result:?}"
        );
        let result = tool
            .invoke(json!({"path":"file","offset":3}), context())
            .await;
        assert!(
            matches!(&result, Outcome::Failed(message) if message == "Offset 3 is beyond end of file (2 lines total)"),
            "{result:?}"
        );
        std::fs::write(tool.root.join("empty"), "").unwrap();
        let result = tool
            .invoke(json!({"path":"empty","offset":2}), context())
            .await;
        assert!(
            matches!(&result, Outcome::Failed(message) if message == "Offset 2 is beyond end of file (1 lines total)"),
            "{result:?}"
        );
        #[cfg(unix)]
        {
            let result = tool.invoke(json!({"path":"."}), context()).await;
            assert!(
                matches!(&result, Outcome::Failed(message) if message == "EISDIR: illegal operation on a directory, read"),
                "{result:?}"
            );
        }
        let scoped = CodingTool {
            unrestricted: false,
            ..tool
        };
        let result = scoped
            .invoke(json!({"path":"file","offset":4}), context())
            .await;
        assert!(
            matches!(&result, Outcome::Failed(message) if message.starts_with("configuration: Offset 4 is beyond end of file")),
            "{result:?}"
        );
    }
}
