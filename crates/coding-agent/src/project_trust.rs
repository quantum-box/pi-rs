//! Host-admitted native extension registration and terminal worker handoff.
use pi_rs::{Error, Result};
use pi_rs_extensions::ExecutableExtension;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The directory approved for this terminal activation, also checked by its worker.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct WorkspaceIdentity {
    path: PathBuf,
    // Keep the active spelling so a retargeted alias cannot look like a session switch.
    #[cfg(target_os = "macos")]
    #[serde(skip)]
    requested_path: PathBuf,
    device: u64,
    inode: u64,
    created: Option<std::time::SystemTime>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    metadata_only: bool,
    #[serde(skip)]
    _directory: Option<std::sync::Arc<std::fs::File>>,
}

impl WorkspaceIdentity {
    pub(super) fn capture(path: &Path) -> Result<Self> {
        Self::capture_with_mode(path, false)
    }

    fn capture_with_mode(path: &Path, metadata_only: bool) -> Result<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
            #[cfg(target_os = "macos")]
            let requested_path = path.to_owned();
            let path = path.canonicalize()?;
            let (metadata, directory) = if metadata_only {
                (path.symlink_metadata()?, None)
            } else {
                let directory = std::fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
                    .open(&path)?;
                (directory.metadata()?, Some(directory.into()))
            };
            if !metadata.is_dir() {
                return Err(Error::Config("project workspace is not a directory".into()));
            }
            let created = if cfg!(target_os = "macos") {
                Some(metadata.created()?)
            } else {
                metadata.created().ok()
            };
            Ok(Self {
                path,
                #[cfg(target_os = "macos")]
                requested_path,
                device: metadata.dev(),
                inode: metadata.ino(),
                created,
                metadata_only,
                _directory: directory,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (path, metadata_only);
            Err(Error::Config(
                "project workspace identity is unsupported".into(),
            ))
        }
    }

    pub(super) fn settings_directory(
        &self,
        workspace: &Path,
    ) -> Result<std::sync::Arc<std::fs::File>> {
        self.verify(workspace)?;
        if let Some(directory) = &self._directory {
            return Ok(directory.clone());
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

            #[cfg(target_os = "macos")]
            let access = libc::O_SEARCH;
            #[cfg(not(target_os = "macos"))]
            let access = libc::O_DIRECTORY;
            let directory = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(access | libc::O_NOFOLLOW)
                .open(&self.path)?;
            let metadata = directory.metadata()?;
            let current = Self {
                path: self.path.clone(),
                #[cfg(target_os = "macos")]
                requested_path: workspace.to_owned(),
                device: metadata.dev(),
                inode: metadata.ino(),
                created: metadata.created().ok(),
                metadata_only: self.metadata_only,
                _directory: None,
            };
            self.check_same_directory(&current)?;
            Ok(directory.into())
        }
        #[cfg(not(unix))]
        Err(Error::Config(
            "project workspace identity is unsupported".into(),
        ))
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn verify(&self, path: &Path) -> Result<()> {
        self.reopen(path).map(drop)
    }

    fn capture_replacement(&self, path: &Path) -> Result<Self> {
        if self.metadata_only {
            Self::capture_with_mode(path, true)
        } else {
            Self::capture(path)
        }
    }

    pub(super) fn reopen(&self, path: &Path) -> Result<Self> {
        let current = self.capture_replacement(path)?;
        self.check_same_directory(&current)?;
        Ok(current)
    }

    fn check_same_directory(&self, current: &Self) -> Result<()> {
        if current.path != self.path
            || current.device != self.device
            || current.inode != self.inode
            || current.created != self.created
        {
            return Err(Error::Config(
                "project workspace changed; reopen it to resolve trust again".into(),
            ));
        }
        Ok(())
    }
}

/// Resolve the target before deciding whether an untrusted workspace contains it.
pub(super) fn outside_untrusted_workspace(args: &super::Cli, path: &Path) -> Result<bool> {
    if args.trusted {
        return Ok(true);
    }
    args.verify_project_workspace()?;
    let workspace = match &args.project_workspace {
        Some(identity) => identity.path().to_owned(),
        None => args.workspace.canonicalize()?,
    };
    let Ok(path) = path.canonicalize() else {
        return Ok(false);
    };
    if path.starts_with(&workspace) {
        return Ok(false);
    }
    #[cfg(unix)]
    let directory_key = |path: &Path| {
        use std::os::unix::fs::MetadataExt;
        // Comparing identities only needs metadata on searchable directories.
        std::fs::metadata(path).map(|metadata| (metadata.dev(), metadata.ino()))
    };
    #[cfg(not(unix))]
    let directory_key = |path: &Path| same_file::Handle::from_path(path);

    let workspace = directory_key(&workspace)?;
    let ancestors = path.ancestors().skip(usize::from(!path.is_dir()));
    for ancestor in ancestors {
        if directory_key(ancestor)? == workspace {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(transparent)]
pub(super) struct Registrations(BTreeMap<PathBuf, Registration>);

#[derive(Clone, Deserialize, Serialize)]
struct Registration {
    sha256: String,
    identity: Option<(u64, u64)>,
    // A failed Describe is kept so startup cannot retry it without the sandbox.
    description: Option<Value>,
}

impl Registrations {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn load(
        &self,
        path: &Path,
        trusted_workspace: Option<&Path>,
    ) -> Option<Result<Option<ExecutableExtension>>> {
        #[cfg(target_os = "macos")]
        if !self.is_empty() {
            let canonical = path.canonicalize().ok();
            let identity = macos::executable_identity(path);
            let trusted_workspace = trusted_workspace.and_then(|path| path.canonicalize().ok());
            let (path, registration) = self
                .0
                .get_key_value(path)
                .or_else(|| self.0.get_key_value(canonical.as_ref()?))
                .or_else(|| {
                    // Discovery and package sources may already have
                    // dereferenced a replaced admission path. Retain the
                    // original policy for that target, including failures.
                    let canonical = canonical.as_ref()?;
                    self.0.iter().find(|(source, registration)| {
                        // An initially ineligible user alias must not shadow a
                        // separate project executable after project approval.
                        (registration.identity.is_some()
                            || !trusted_workspace
                                .as_ref()
                                .is_some_and(|workspace| canonical.starts_with(workspace)))
                            && (registration
                                .identity
                                .is_some_and(|original| Some(original) == identity)
                                || source.canonicalize().is_ok_and(|path| &path == canonical))
                    })
                })?;
            return Some((|| {
                let Some(description) = &registration.description else {
                    return Ok(None);
                };
                // Use the original regular file and verify its bytes again.
                // A changed or missing file never retries Describe.
                let (bytes, identity) = macos::verified_executable(path, &registration.sha256)?;
                if Some(identity) != registration.identity {
                    return Err(Error::Config(
                        "project_trust voter file identity changed".into(),
                    ));
                }
                pi_rs_extensions::project_trust::load_described(path, description, bytes).map(Some)
            })());
        }
        #[cfg(not(target_os = "macos"))]
        let _ = (path, trusted_workspace);
        None
    }
}

pub(super) fn resolve_terminal(args: &mut super::Cli, initial: bool) -> Result<Option<bool>> {
    #[cfg(target_os = "macos")]
    if args.explicit_project_trust().is_none() || args.project_workspace.is_some() {
        let decision = macos::resolve(args, &super::config::agent_dir(), initial)?;
        return args.check_resume_project_approval(decision);
    }
    let _ = initial;
    args.project_trust()
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;
    use crate::config::{self, ProjectTrustVote, ResolvedProjectTrust};
    use crate::resource_paths::{UserTrustExtension, user_trust_extensions, user_trust_root};
    use pi_rs::Extension;
    use pi_rs_extensions::project_trust::{Decision, Vote};
    use sha2::{Digest, Sha256};
    use std::fs::{File, OpenOptions};
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    use std::os::unix::process::CommandExt;
    use std::process::Command;

    const SANDBOX: &str = "/usr/bin/sandbox-exec";
    const PROFILE: &str = r#"
        (version 1)
        (deny default)
        (allow sysctl-read)
        (allow file-read-metadata (literal "/") (literal "/bin") (literal "/bin/bash")
            (literal "/private") (literal "/private/tmp") (literal (param "RUNDIR"))
            (literal (param "VOTER")) (subpath "/usr/lib") (subpath "/System/Library"))
        (allow file-read-data (literal "/") (literal "/bin/bash") (literal (param "VOTER"))
            (subpath "/usr/lib") (subpath "/System/Library"))
        (allow file-map-executable (literal "/bin/bash") (literal (param "VOTER"))
            (subpath "/usr/lib") (subpath "/System/Library"))
        (allow process-exec (literal "/bin/bash") (literal (param "VOTER")))
        (deny file-read* (subpath (param "WORKSPACE")))
    "#;

    pub(super) fn resolve(
        args: &mut crate::Cli,
        agent: &Path,
        initial: bool,
    ) -> Result<Option<bool>> {
        let cancelled = &args.command_cancel;
        let check_cancelled = || {
            if cancelled.is_cancelled() {
                return Err(Error::Cancelled);
            }
            Ok(())
        };
        check_cancelled()?;
        let observed = WorkspaceIdentity::capture_with_mode(&args.workspace, true)?;
        let workspace = observed.path();
        let previous = args.project_workspace.as_ref();
        if let Some(identity) = previous.filter(|identity| {
            identity.path() == workspace
                || identity.path() == args.workspace
                || identity.requested_path == args.workspace
        }) {
            identity.check_same_directory(&observed)?;
        }
        let disabled = &args.disable_extension;
        let allow_voting = initial && !args.no_extensions && args.extension_flags.is_empty();
        let explicit = args.explicit_project_trust();
        let decision = match explicit {
            Some(trusted) => Some(ResolvedProjectTrust::Host(trusted)),
            None => config::project_trust_before_preflight(workspace, agent)?,
        };
        check_cancelled()?;
        let pin_workspace = match decision {
            Some(ResolvedProjectTrust::Native(_)) => true,
            None if allow_voting => {
                let sources = admission_sources(agent, workspace, disabled);
                check_cancelled()?;
                match sources {
                    Ok(sources) => !sources.is_empty(),
                    Err(error) => {
                        warn(error.to_string());
                        false
                    }
                }
            }
            _ => false,
        };
        if !pin_workspace {
            let identity = if matches!(decision, Some(ResolvedProjectTrust::NoProjectResources))
                || previous.is_some()
                || !args.trust_registrations.is_empty()
                || workspace != args.workspace
            {
                observed.verify(&args.workspace)?;
                Some(observed)
            } else {
                None
            };
            args.project_workspace = identity;
            return Ok(decision.map(ResolvedProjectTrust::trusted));
        }

        let identity = match WorkspaceIdentity::capture(&args.workspace) {
            Ok(identity) => identity,
            Err(Error::Io(error))
                if matches!(decision, Some(ResolvedProjectTrust::Native(_)))
                    && error.kind() == std::io::ErrorKind::PermissionDenied =>
            {
                // The remembered directory was already verified. Bind the
                // searchable destination without opening it for a fresh vote.
                observed.clone()
            }
            Err(Error::Io(error))
                if decision.is_none() && error.kind() == std::io::ErrorKind::PermissionDenied =>
            {
                check_cancelled()?;
                observed.verify(&args.workspace)?;
                warn(format!("cannot open workspace for native voting: {error}"));
                args.project_workspace = Some(observed);
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        observed.check_same_directory(&identity)?;
        let check = || {
            check_cancelled()?;
            identity.verify(&args.workspace)
        };
        let registrations = &mut args.trust_registrations.0;
        let decision = config::resolve_project_trust_guarded(
            identity.path(),
            explicit,
            agent,
            Some(&identity),
            |workspace| {
                let workspace = workspace.to_owned();
                // Recheck admission after pinning the workspace. The probe above
                // only determines whether pinning is needed.
                let sources = if allow_voting && !identity.metadata_only {
                    admission_sources(agent, &workspace, disabled)
                } else {
                    Ok(Vec::new())
                };
                let (sources, error) = match sources {
                    Ok(sources) => (sources, None),
                    Err(error) => (Vec::new(), Some(Err(error.to_string()))),
                };
                let check = &check;
                error
                    .into_iter()
                    .chain(sources.into_iter().map(move |source| {
                        check().map_err(|error| error.to_string())?;
                        let id = source.id.clone();
                        dispatch(&workspace, source, cancelled, registrations)
                            .map_err(|error| format!("{id}: {error}"))
                    }))
            },
            warn,
            check,
        )?;
        check()?;
        args.project_workspace = Some(identity);
        Ok(decision)
    }

    fn warn(error: String) {
        eprintln!(
            "Warning: project_trust: {}",
            error
                .chars()
                .take(400)
                .flat_map(char::escape_default)
                .collect::<String>()
        );
    }

    fn admission_sources(
        agent: &Path,
        workspace: &Path,
        disabled: &[String],
    ) -> Result<Vec<UserTrustExtension>> {
        if !Path::new(SANDBOX).is_file()
            || workspace.starts_with("/System/Library")
            || workspace.starts_with("/usr/lib")
        {
            return Ok(Vec::new());
        }
        let Some(agent) = user_trust_root(agent, workspace) else {
            return Ok(Vec::new());
        };
        if agent.to_str().is_none() || workspace.to_str().is_none() {
            return Ok(Vec::new());
        }
        let file = match private_user_file(&agent.join("settings.json")) {
            Ok(file) => file,
            Err(_) => return Ok(Vec::new()),
        };
        let settings = read_limited(file, 1024 * 1024)?;
        let settings = settings.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&settings);
        let Ok(settings) = serde_json::from_slice(settings) else {
            return Ok(Vec::new());
        };
        user_trust_extensions(&agent, &settings, disabled)
    }

    fn private_user_file(path: &Path) -> Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || metadata.nlink() != 1
            || metadata.mode() & 0o022 != 0
            || metadata.uid() != unsafe { libc::geteuid() }
        {
            return Err(Error::Config(
                "expected a user-owned regular file with no writable aliases".into(),
            ));
        }
        Ok(file)
    }

    fn read_limited(file: File, limit: u64) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        file.take(limit + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > limit {
            return Err(Error::Config(
                "file exceeds the project_trust size limit".into(),
            ));
        }
        Ok(bytes)
    }

    pub(super) fn executable_identity(path: &Path) -> Option<(u64, u64)> {
        let metadata = path.metadata().ok()?;
        metadata.is_file().then(|| (metadata.dev(), metadata.ino()))
    }

    pub(super) fn verified_executable(path: &Path, sha256: &str) -> Result<(Vec<u8>, (u64, u64))> {
        let file = private_user_file(path)?;
        let metadata = file.metadata()?;
        if metadata.mode() & 0o100 == 0 {
            return Err(Error::Config(
                "project_trust voter must be executable".into(),
            ));
        }
        let bytes = read_limited(file, 64 * 1024 * 1024)?;
        if format!("{:x}", Sha256::digest(&bytes)) != sha256 {
            return Err(Error::Config("project_trust voter SHA-256 changed".into()));
        }
        Ok((bytes, (metadata.dev(), metadata.ino())))
    }

    fn dispatch(
        workspace: &Path,
        source: UserTrustExtension,
        cancelled: &pi_rs::CancellationToken,
        registrations: &mut BTreeMap<PathBuf, Registration>,
    ) -> std::result::Result<Option<ProjectTrustVote>, String> {
        if cancelled.is_cancelled() {
            return Ok(None);
        }
        let registration = registrations
            .entry(source.path.clone())
            .or_insert(Registration {
                sha256: source.sha256,
                identity: None,
                description: None,
            });
        let (bytes, identity) = verified_executable(&source.path, &registration.sha256)
            .map_err(|error| error.to_string())?;
        registration.identity = Some(identity);
        let (temporary, voter) =
            pi_rs_extensions::project_trust::stage(&bytes).map_err(|error| error.to_string())?;
        let workspace_handle =
            same_file::Handle::from_path(workspace).map_err(|error| error.to_string())?;
        for ancestor in temporary.path().ancestors() {
            if same_file::Handle::from_path(ancestor).map_err(|error| error.to_string())?
                == workspace_handle
            {
                return Err("native voter scratch overlaps the workspace".into());
            }
        }
        let argument = |prefix: &str, path: &Path| {
            let mut argument = std::ffi::OsString::from(prefix);
            argument.push(path.as_os_str());
            argument
        };
        // Caller-supplied file descriptors can bypass filesystem policy. Rust
        // opens its own files/pipes close-on-exec, but inherited fds need care.
        let highest_open = std::fs::read_dir("/dev/fd")
            .map_err(|error| error.to_string())?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<std::io::Result<Vec<_>>>()
            .map_err(|error| error.to_string())?
            .into_iter()
            .filter_map(|name| name.to_str()?.parse::<libc::c_int>().ok())
            .max()
            .unwrap_or(2);
        let mut max_files: libc::c_int = 0;
        let mut length = std::mem::size_of_val(&max_files);
        let status = unsafe {
            libc::sysctlbyname(
                c"kern.maxfilesperproc".as_ptr(),
                std::ptr::from_mut(&mut max_files).cast(),
                &mut length,
                std::ptr::null_mut(),
                0,
            )
        };
        let last_descriptor = highest_open.max(max_files);
        if status != 0
            || length != std::mem::size_of_val(&max_files)
            || max_files < 3
            || last_descriptor > 1_048_576
        {
            return Err("could not bound inherited native voter descriptors".into());
        }
        let mut command = Command::new(SANDBOX);
        unsafe {
            command.pre_exec(move || {
                // Scan after fork; a descriptor opened by another thread
                // between the parent scan and spawn is also covered.
                for descriptor in 3..=last_descriptor {
                    if libc::fcntl(descriptor, libc::F_SETFD, libc::FD_CLOEXEC) == -1 {
                        let error = std::io::Error::last_os_error();
                        if error.raw_os_error() != Some(libc::EBADF) {
                            return Err(error);
                        }
                    }
                }
                Ok(())
            });
        }
        command
            .current_dir(temporary.path())
            .env_clear()
            .arg("-p")
            .arg(PROFILE)
            .arg("-D")
            .arg(argument("VOTER=", &voter))
            .arg("-D")
            .arg(argument("RUNDIR=", temporary.path()))
            .arg("-D")
            .arg(argument("WORKSPACE=", workspace))
            .arg(&voter);
        let mut description =
            pi_rs_extensions::project_trust::describe(command, workspace, cancelled)?;
        let extension =
            pi_rs_extensions::project_trust::load_described(&source.path, &description, bytes)
                .map_err(|error| error.to_string())?;
        if extension.id() != source.id {
            return Err("Describe ID does not match the user admission".into());
        }
        let object = description
            .as_object_mut()
            .expect("validated description object");
        let vote = object.remove("project_trust");
        let error = object.remove("project_trust_error");
        registration.description = Some(description);
        if let Some(error) = error {
            return Err(error
                .as_str()
                .unwrap_or("invalid project_trust error")
                .to_owned());
        }
        let Some(vote) = vote else { return Ok(None) };
        let vote: Vote = serde_json::from_value(vote).map_err(|error| error.to_string())?;
        let trusted = match vote.trusted {
            Decision::Yes => true,
            Decision::No => false,
            Decision::Undecided => return Ok(None),
        };
        Ok(Some(ProjectTrustVote {
            trusted,
            remember: vote.remember,
        }))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use clap::Parser;
        use std::os::unix::fs::PermissionsExt;

        #[test]
        fn project_trust_host_decisions_and_empty_admission_skip_the_workspace_open() {
            let root = tempfile::tempdir().unwrap();
            let workspace = root.path().canonicalize().unwrap().join("workspace");
            let agent = root.path().join("agent");
            std::fs::create_dir(&workspace).unwrap();
            std::fs::create_dir_all(agent.join("extensions")).unwrap();
            let settings = agent.join("settings.json");
            let saved = agent.join("trust.json");
            std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o100)).unwrap();
            let result = std::panic::catch_unwind(|| {
                let run = |expected, disabled, metadata_only: bool| {
                    let mut args = crate::Cli::parse_from(["pi"]);
                    args.workspace = workspace.clone();
                    if disabled {
                        args.disable_extension.push("test-voter".into());
                    }
                    assert_eq!(resolve(&mut args, &agent, true).unwrap(), expected);
                    assert_eq!(
                        args.project_workspace
                            .as_ref()
                            .map(|identity| identity.metadata_only),
                        metadata_only.then_some(true)
                    );
                    assert!(args.trust_registrations.is_empty());
                };
                // An ancestor skill makes the host ask without reading the workspace.
                std::fs::create_dir_all(root.path().join(".agents/skills")).unwrap();
                run(None, false, false);
                let mut admission = serde_json::json!({
                    "extensions": ["extensions/voter"],
                    "projectTrustExtensions": [{
                        "path": "extensions/voter",
                        "id": "test-voter",
                        "sha256": "a".repeat(64)
                    }]
                });
                std::fs::write(&settings, admission.to_string()).unwrap();
                run(None, true, false);
                if Path::new(SANDBOX).is_file() && unsafe { libc::geteuid() } != 0 {
                    assert_eq!(
                        admission_sources(&agent, &workspace.canonicalize().unwrap(), &[])
                            .unwrap()
                            .len(),
                        1
                    );
                    run(None, false, true);
                }
                admission["defaultProjectTrust"] = serde_json::json!("always");
                std::fs::write(&settings, admission.to_string()).unwrap();
                run(Some(true), false, false);
                let path = workspace.canonicalize().unwrap();
                std::fs::write(
                    &saved,
                    serde_json::json!({(path.to_string_lossy()): false}).to_string(),
                )
                .unwrap();
                run(Some(false), false, false);
            });
            std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o700)).unwrap();
            if let Err(panic) = result {
                std::panic::resume_unwind(panic);
            }
        }

        #[test]
        fn project_trust_keeps_the_restored_workspace_alias_bound_to_its_identity() {
            use std::os::unix::fs::symlink;

            let root = tempfile::tempdir().unwrap();
            let root = root.path().canonicalize().unwrap();
            let actual = root.join("actual");
            let workspace = actual.join("sub");
            let alias = root.join("alias");
            let replacement = root.join("replacement");
            let agent = root.join("agent");
            std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
            std::fs::create_dir(&replacement).unwrap();
            std::fs::create_dir(&agent).unwrap();
            symlink("actual/sub", &alias).unwrap();
            std::fs::write(
                agent.join("trust.json"),
                serde_json::json!({(actual.to_str().unwrap()): true}).to_string(),
            )
            .unwrap();

            let resolve_alias = || {
                let mut args = crate::Cli::parse_from(["pi"]);
                args.workspace =
                    pi_rs_coding_agent::resolve_session_workspace(alias.to_str().unwrap()).unwrap();
                assert_eq!(resolve(&mut args, &agent, true).unwrap(), Some(true));
                assert_eq!(args.workspace, alias);
                assert_eq!(args.project_workspace.as_ref().unwrap().path(), workspace);
                args
            };
            let mut host = resolve_alias();
            let saved = host.project_workspace.as_ref().unwrap();
            std::fs::write(
                agent.join("native-project-trust.json"),
                serde_json::json!({
                    (workspace.to_str().unwrap()): {"trusted": true, "workspace": saved}
                })
                .to_string(),
            )
            .unwrap();
            std::fs::remove_file(agent.join("trust.json")).unwrap();
            let mut native = resolve_alias();
            std::fs::write(
                workspace.join(".pi/mcp.json"),
                b"\xef\xbb\xbf{\"autoEnableCodemode\":false}",
            )
            .unwrap();
            for args in [&host, &native] {
                assert_eq!(args.project_directory(), workspace);
                assert_eq!(
                    config::read_project_mcp(args).unwrap()["autoEnableCodemode"],
                    false
                );
            }
            let identity = native.project_workspace.as_ref().unwrap();
            assert!(!identity.metadata_only);
            let worker: WorkspaceIdentity =
                serde_json::from_value(serde_json::to_value(identity).unwrap()).unwrap();
            let worker = worker.reopen(&alias).unwrap();

            std::fs::remove_file(&alias).unwrap();
            symlink(&replacement, &alias).unwrap();
            assert!(worker.reopen(&alias).is_err());
            for args in [&mut host, &mut native] {
                assert!(args.verify_project_workspace().is_err());
                assert!(config::read_project_mcp(args).is_err());
                assert!(resolve(args, &agent, false).is_err());
            }
        }

        #[test]
        fn project_trust_implicit_approval_rejects_replacement_before_settings_reload() {
            let root = tempfile::tempdir().unwrap();
            let workspace = root.path().join("workspace");
            let agent = root.path().join("agent");
            std::fs::create_dir(&workspace).unwrap();
            std::fs::create_dir(&agent).unwrap();
            std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o100)).unwrap();
            let mut args = crate::Cli::parse_from(["pi"]);
            args.workspace = workspace.clone();
            let decision = resolve(&mut args, &agent, true);
            std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o700)).unwrap();

            assert_eq!(decision.unwrap(), Some(true));
            let identity = args.project_workspace.as_ref().unwrap();
            assert!(identity.metadata_only);
            let snapshot: WorkspaceIdentity =
                serde_json::from_value(serde_json::to_value(identity).unwrap()).unwrap();
            assert!(snapshot.reopen(&args.workspace).unwrap().metadata_only);

            std::fs::rename(&workspace, root.path().join("old-workspace")).unwrap();
            std::fs::create_dir_all(workspace.join(".pi")).unwrap();
            std::fs::write(workspace.join(".pi/settings.json"), "{}").unwrap();
            assert!(args.verify_project_workspace().is_err());
            assert!(snapshot.reopen(&args.workspace).is_err());
        }

        #[test]
        fn project_trust_inherited_native_vote_binds_a_search_only_workspace() {
            let root = tempfile::tempdir().unwrap();
            let ancestor = root.path().join("ancestor");
            let workspace = ancestor.join("workspace");
            let agent = root.path().join("agent");
            std::fs::create_dir_all(workspace.join(".pi")).unwrap();
            std::fs::write(workspace.join(".pi/settings.json"), "{}").unwrap();
            std::fs::create_dir(&agent).unwrap();
            let saved = WorkspaceIdentity::capture(&ancestor).unwrap();
            std::fs::write(
                agent.join("native-project-trust.json"),
                serde_json::json!({
                    (saved.path().to_string_lossy()): {"trusted": true, "workspace": saved}
                })
                .to_string(),
            )
            .unwrap();

            std::fs::set_permissions(&workspace, std::fs::Permissions::from_mode(0o100)).unwrap();
            let result = std::panic::catch_unwind(|| {
                let must_use_metadata = unsafe { libc::geteuid() } != 0;
                for initial in [true, false] {
                    let mut args = crate::Cli::parse_from(["pi"]);
                    args.workspace = workspace.clone();
                    assert_eq!(resolve(&mut args, &agent, initial).unwrap(), Some(true));
                    assert!(args.trust_registrations.is_empty());
                    let identity = args.project_workspace.unwrap();
                    assert_eq!(identity.path(), workspace.canonicalize().unwrap());
                    if must_use_metadata {
                        assert!(identity.metadata_only);
                    }
                    let worker: WorkspaceIdentity =
                        serde_json::from_value(serde_json::to_value(&identity).unwrap()).unwrap();
                    worker
                        .reopen(&workspace)
                        .unwrap()
                        .settings_directory(&workspace)
                        .unwrap();
                    if !initial {
                        std::fs::rename(&workspace, ancestor.join("old-workspace")).unwrap();
                        std::fs::create_dir(&workspace).unwrap();
                        assert!(identity.verify(&workspace).is_err());
                        assert!(worker.reopen(&workspace).is_err());
                    }
                }
            });
            let old_workspace = ancestor.join("old-workspace");
            let original = if old_workspace.exists() {
                &old_workspace
            } else {
                &workspace
            };
            std::fs::set_permissions(original, std::fs::Permissions::from_mode(0o700)).unwrap();
            if let Err(panic) = result {
                std::panic::resume_unwind(panic);
            }
        }

        #[test]
        fn project_trust_remembered_native_vote_keeps_the_workspace_pinned() {
            let root = tempfile::tempdir().unwrap();
            let workspace = root.path().join("workspace");
            let agent = root.path().join("agent");
            std::fs::create_dir(&workspace).unwrap();
            std::fs::create_dir(&agent).unwrap();
            let identity = WorkspaceIdentity::capture(&workspace).unwrap();
            std::fs::write(
                agent.join("native-project-trust.json"),
                serde_json::json!({
                    (identity.path().to_string_lossy()): {"trusted": true, "workspace": identity}
                })
                .to_string(),
            )
            .unwrap();
            let mut launches = Vec::new();
            for (initial, no_extensions, extension_flags) in [
                (true, false, false),
                (true, true, false),
                (true, false, true),
                (false, false, false),
            ] {
                let mut args = crate::Cli::parse_from(["pi"]);
                args.workspace = workspace.clone();
                args.no_extensions = no_extensions;
                if extension_flags {
                    args.extension_flags
                        .insert("fixture".into(), pi_rs::ExtensionFlagValue::Boolean(true));
                }
                assert_eq!(resolve(&mut args, &agent, initial).unwrap(), Some(true));
                let identity = args.project_workspace.as_ref().unwrap();
                assert!(!identity.metadata_only);
                let worker_identity: WorkspaceIdentity =
                    serde_json::from_value(serde_json::to_value(identity).unwrap()).unwrap();
                launches.push((args, worker_identity));
            }
            std::fs::rename(&workspace, root.path().join("old-workspace")).unwrap();
            std::fs::create_dir(&workspace).unwrap();
            for (args, worker_identity) in launches {
                assert!(args.verify_project_workspace().is_err());
                assert!(worker_identity.reopen(&args.workspace).is_err());
            }
        }
    }
}
