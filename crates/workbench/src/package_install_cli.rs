//! Shared implementation used by the native host installer and the CLI adapter.
use super::{PackageInstallPermissions, PackageTool, contained_file, open_package_directory};
use crate::package_filter::{normalize_filter_home, normalize_filter_path, resolve_filter_pattern};
use crate::package_manifest::{
    PackageManifest, extension_stem_matches, has_resource_fields, is_native_executable,
    local_startup_manifest_with, manifest_pi, read_optional_manifest, read_scoped_manifest,
    resource_patterns, select_resource_with_includes,
};
use crate::package_pattern::{
    ResourceMatcher, comparable_path, has_extglob, has_path_glob, relative_path,
};
use crate::process_cleanup::{Children, owns_kill_target};
use cap_std::fs::Dir;
use pi_rs::{Error, Result};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};

pub enum InstallSource<'a> {
    Local(&'a Path),
    Git {
        url: &'a str,
        reference: &'a str,
    },
    Registry {
        name: &'a str,
        version: Option<&'a str>,
    },
}

pub enum Runner<'a> {
    Cli {
        source: &'a str,
        cleanup: Option<&'a Children>,
    },
    Sdk {
        permissions: &'a PackageInstallPermissions,
        work: &'a Path,
        git_transport: Option<&'a str>,
    },
}

impl Runner<'_> {
    fn is_sdk(&self) -> bool {
        matches!(self, Self::Sdk { .. })
    }

    async fn run(&self, command: tokio::process::Command) -> Result<Vec<u8>> {
        match self {
            Self::Cli { source, cleanup } => run(command, source, *cleanup).await,
            Self::Sdk {
                permissions,
                work,
                git_transport,
            } => {
                let git = command.as_std().get_program() == "git";
                let tool = if git {
                    &permissions.git
                } else {
                    &permissions.cargo
                };
                let tool = tool.as_ref().ok_or_else(|| {
                    Error::Config(format!(
                        "package install requires host approval for {}",
                        if git { "Git" } else { "Cargo" }
                    ))
                })?;
                let mut scoped = sdk_command(tool, work)?;
                if !git {
                    check_cargo_ancestors(work, &permissions.cargo_ancestor_configs)?;
                }
                if git {
                    scoped
                        .env("GIT_TERMINAL_PROMPT", "0")
                        .env(
                            "GIT_ALLOW_PROTOCOL",
                            git_transport.expect("Git source transport"),
                        )
                        .args(["-c", "http.followRedirects=false"]);
                    if !tool
                        .environment
                        .contains_key(std::ffi::OsStr::new("GIT_CONFIG_NOSYSTEM"))
                    {
                        scoped.env("GIT_CONFIG_NOSYSTEM", "1");
                    }
                    if !tool
                        .environment
                        .contains_key(std::ffi::OsStr::new("GIT_CONFIG_GLOBAL"))
                    {
                        scoped.env("GIT_CONFIG_GLOBAL", work.join("gitconfig"));
                    }
                }
                scoped.args(command.as_std().get_args());
                capture_package_command(scoped, "", None, git, true).await
            }
        }
    }
}

fn sdk_command(tool: &PackageTool, work: &Path) -> Result<tokio::process::Command> {
    if !tool.program.is_absolute() {
        return Err(Error::Config(
            "package tool program must be absolute".into(),
        ));
    }
    let mut command = tokio::process::Command::new(&tool.program);
    command
        .env_clear()
        .current_dir(work)
        .env("HOME", work)
        .env("USERPROFILE", work)
        .env("XDG_CONFIG_HOME", work)
        .env("CARGO_HOME", work.join("cargo-home"))
        .envs(&tool.environment)
        .env("TMPDIR", work)
        .env("TMP", work)
        .env("TEMP", work);
    Ok(command)
}

fn check_cargo_ancestors(directory: &Path, approved: &[PathBuf]) -> Result<()> {
    for ancestor in dunce::canonicalize(directory)?.ancestors() {
        let cargo_dir = ancestor.join(".cargo");
        let metadata = match cargo_dir.symlink_metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        if metadata.is_symlink() {
            return Err(Error::Config(format!(
                "cannot inspect symlinked Cargo configuration directory {}",
                cargo_dir.display()
            )));
        }
        if !metadata.is_dir() {
            continue;
        }
        for name in ["config", "config.toml"] {
            let path = cargo_dir.join(name);
            match path.symlink_metadata() {
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
                Ok(metadata) if metadata.is_file() && approved.contains(&path) => {}
                Ok(_) => {
                    return Err(Error::Config(format!(
                        "Cargo ancestor configuration requires host approval: {}",
                        path.display()
                    )));
                }
            }
        }
    }
    Ok(())
}

pub async fn lock_source(directory: &Path) -> Result<std::fs::File> {
    std::fs::create_dir_all(directory)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(directory.join("install.lock"))?;
    loop {
        match lock.try_lock() {
            Ok(()) => return Ok(lock),
            Err(std::fs::TryLockError::WouldBlock) => {
                tokio::time::sleep(Duration::from_millis(50)).await
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(Error::Io(error)),
        }
    }
}

pub fn new_generation(directory: &Path) -> Result<tempfile::TempDir> {
    Ok(tempfile::Builder::new()
        .prefix("install-")
        .tempdir_in(directory)?)
}

pub struct PreparedPackage {
    pub root: PathBuf,
    pub version: Option<String>,
    pub commit: Option<String>,
    pub manifest: Value,
    pub installed_binaries: Vec<PathBuf>,
}

pub async fn prepare(
    source: InstallSource<'_>,
    directory: &Path,
    generation: &Path,
    offline: bool,
    runner: &Runner<'_>,
) -> Result<PreparedPackage> {
    prepare_with_policy(source, directory, generation, offline, runner, None).await
}

/// The CLI owns workspace trust. The SDK keeps its host-granted runner and
/// never supplies this extra activation policy.
pub trait CliPreparation: Send {
    fn check_root(&self, root: &Path) -> Result<()>;
    fn requires_dependency_check(&self) -> bool {
        false
    }
    fn cargo(
        &mut self,
        registry_install: bool,
        generation: &Path,
    ) -> Result<tokio::process::Command>;
}

fn cargo_metadata(command: &mut tokio::process::Command, manifest: &Path) {
    command
        .args([
            "metadata",
            "--no-deps",
            "--format-version",
            "1",
            "--manifest-path",
        ])
        .arg(manifest);
}

fn cargo_path(value: &Value) -> Result<&Path> {
    value
        .as_str()
        .map(Path::new)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| Error::Config("missing Cargo source path".into()))
}

// Cargo only applies overrides from the top-level workspace. They are not
// dependency declarations and do not appear in metadata with --no-deps.
fn local_overrides(workspace: &Path) -> Result<Vec<PathBuf>> {
    let bytes = read_optional_manifest(workspace, "Cargo.toml")?
        .ok_or_else(|| Error::Config("missing Cargo workspace manifest".into()))?;
    let manifest: toml::Table = toml::from_str(
        std::str::from_utf8(&bytes)
            .map_err(|error| Error::Config(format!("invalid Cargo manifest: {error}")))?,
    )
    .map_err(|error| Error::Config(format!("invalid Cargo manifest: {error}")))?;
    let overrides = manifest
        .get("patch")
        .and_then(toml::Value::as_table)
        .into_iter()
        .flat_map(|registries| registries.values())
        .chain(manifest.get("replace"));
    Ok(overrides
        .filter_map(toml::Value::as_table)
        .flat_map(|entries| entries.values())
        .filter_map(|entry| entry.get("path")?.as_str())
        .map(|path| workspace.join(path))
        .collect())
}

fn collect_cargo_paths(
    policy: &dyn CliPreparation,
    data: &Value,
    requested: Option<&Path>,
    seen: &mut HashSet<PathBuf>,
    pending: &mut Vec<PathBuf>,
) -> Result<()> {
    let invalid = || Error::Config("missing Cargo source information".into());
    let workspace = cargo_path(&data["workspace_root"])?;
    policy.check_root(workspace)?;
    policy.check_root(&workspace.join("Cargo.toml"))?;
    if requested.is_none() {
        pending.extend(local_overrides(workspace)?);
    }
    // Metadata lists every workspace member. Start with Cargo's selection
    // for the build, then enter only the packages named by local dependencies.
    let defaults = data["workspace_default_members"]
        .as_array()
        .ok_or_else(invalid)?;
    let mut matched = false;
    for package in data["packages"].as_array().ok_or_else(invalid)? {
        let manifest = cargo_path(&package["manifest_path"])?;
        let directory = manifest.parent().ok_or_else(invalid)?;
        let selected = match requested {
            Some(member) => {
                directory == member || directory.canonicalize().is_ok_and(|p| p == member)
            }
            None => defaults.contains(&package["id"]),
        };
        if !selected {
            continue;
        }
        matched = true;
        policy.check_root(manifest)?;
        if !seen.insert(directory.canonicalize()?) {
            continue;
        }
        for target in package["targets"].as_array().ok_or_else(invalid)? {
            let kinds = target["kind"].as_array().ok_or_else(invalid)?;
            if kinds.iter().any(|kind| {
                matches!(kind.as_str(), Some("example" | "test" | "bench"))
                    || (requested.is_some() && kind == "bin")
            }) {
                continue;
            }
            policy.check_root(cargo_path(&target["src_path"])?)?;
        }
        for dependency in package["dependencies"].as_array().ok_or_else(invalid)? {
            // The normal release build does not build test dependencies.
            if dependency["kind"] == "dev" {
                continue;
            }
            if let Some(path) = dependency.get("path").filter(|path| !path.is_null()) {
                pending.push(cargo_path(path)?.to_owned());
            }
        }
    }
    if !matched {
        return Err(invalid());
    }
    Ok(())
}

// Walk only local edges. Full resolution fetches crates even for other
// platforms and dev dependencies that a normal offline build does not need.
async fn check_cargo_sources(
    policy: &mut dyn CliPreparation,
    generation: &Path,
    runner: &Runner<'_>,
    metadata: &Value,
) -> Result<()> {
    let mut pending = Vec::new();
    let mut seen = HashSet::new();
    collect_cargo_paths(policy, metadata, None, &mut seen, &mut pending)?;
    while let Some(directory) = pending.pop() {
        policy.check_root(&directory)?;
        let manifest = directory.join("Cargo.toml");
        policy.check_root(&manifest)?;
        let member = directory.canonicalize()?;
        if seen.contains(&member) {
            continue;
        }
        let mut command = policy.cargo(false, generation)?;
        cargo_metadata(&mut command, &manifest);
        command.arg("--offline");
        let data: Value = serde_json::from_slice(&runner.run(command).await?)?;
        collect_cargo_paths(policy, &data, Some(&member), &mut seen, &mut pending)?;
    }
    Ok(())
}

pub async fn prepare_with_policy(
    source: InstallSource<'_>,
    directory: &Path,
    generation: &Path,
    offline: bool,
    runner: &Runner<'_>,
    mut policy: Option<&mut dyn CliPreparation>,
) -> Result<PreparedPackage> {
    let mut root;
    let mut commit = None;
    let registry_install = matches!(source, InstallSource::Registry { .. });
    let mut installed_binaries = Vec::new();
    match source {
        InstallSource::Local(path) => root = path.to_path_buf(),
        InstallSource::Registry { name, version } => {
            let mut command = match policy.as_deref_mut() {
                Some(policy) => policy.cargo(true, generation)?,
                None => tokio::process::Command::new("cargo"),
            };
            command
                .args([
                    "install",
                    name,
                    "--locked",
                    "--force",
                    "--message-format=json",
                    "--root",
                ])
                .arg(std::path::absolute(generation.join("cargo"))?);
            if let Some(version) = version {
                command.args(["--version", version]);
            }
            if let Runner::Sdk { work, .. } = runner {
                command.args(["--registry", "crates-io"]);
                command.arg("--target-dir").arg(work.join("target"));
            }
            let artifacts = runner.run(command).await?;
            root = artifacts
                .split(|byte| *byte == b'\n')
                .filter_map(|line| {
                    let artifact: Value = serde_json::from_slice(line).ok()?;
                    if artifact["reason"] != "compiler-artifact"
                        || !artifact["executable"].is_string()
                    {
                        return None;
                    }
                    Path::new(artifact["manifest_path"].as_str()?)
                        .parent()
                        .map(Path::to_path_buf)
                })
                .next_back()
                .ok_or_else(|| {
                    Error::Config("cargo did not report the installed package source".into())
                })?;
            installed_binaries = if runner.is_sdk() {
                scoped_executables(
                    generation,
                    &open_package_directory(generation)?,
                    Path::new("cargo/bin"),
                )?
            } else {
                executable_files(&generation.join("cargo/bin"))?
            };
        }
        InstallSource::Git { url, reference } => {
            if let Ok(parsed) = reqwest::Url::parse(url)
                && ((parsed.scheme() != "ssh" && !parsed.username().is_empty())
                    || parsed.password().is_some())
            {
                return Err(Error::Config(
                    "use a credential helper for git package authentication".into(),
                ));
            }
            root = generation.join("source");
            let abbreviated =
                is_git_commit_prefix(reference) && !matches!(reference.len(), 40 | 64);
            let mut command = tokio::process::Command::new("git");
            command.args(["clone", "--no-checkout"]);
            if !abbreviated {
                command.args(["--depth", "1"]);
            }
            command.args(["--", url]).arg(&root);
            runner.run(command).await?;

            let mut resolved = None;
            if abbreviated {
                let prefix = reference.to_ascii_lowercase();
                resolved = git_commit(&root, &prefix, runner)
                    .await
                    .filter(|commit| commit.starts_with(&prefix));
            }
            let target = if let Some(commit) = resolved.as_deref() {
                commit
            } else {
                let mut fetch = tokio::process::Command::new("git");
                fetch
                    .arg("-C")
                    .arg(&root)
                    .args(["fetch", "--depth", "1", "--", "origin", reference]);
                runner.run(fetch).await?;
                "FETCH_HEAD"
            };
            let mut checkout = tokio::process::Command::new("git");
            checkout
                .arg("-C")
                .arg(&root)
                .args(["reset", "--hard", target]);
            runner.run(checkout).await?;
            if runner.is_sdk() {
                commit = git_commit(&root, "HEAD", runner).await;
                if commit.as_deref() != Some(reference) {
                    return Err(Error::Config(
                        "Git checkout did not match the approved commit".into(),
                    ));
                }
            }
        }
    }
    if root.is_file() {
        installed_binaries.push(root.clone());
        root = root.parent().unwrap_or(Path::new(".")).into();
    }
    if let Some(policy) = policy.as_deref() {
        policy.check_root(&root)?;
    }
    // Registry installation has already built the crate to obtain its source.
    // Local and Git manifests are parsed before any Cargo commands.
    let scoped_root = runner
        .is_sdk()
        .then(|| open_package_directory(&root))
        .transpose()?;
    let PackageManifest {
        mut manifest,
        has_pi_manifest,
        has_cargo_manifest,
        ..
    } = local_startup_manifest_with(&root, |name| match &scoped_root {
        Some(directory) => read_scoped_manifest(directory, &root, name),
        None => read_optional_manifest(&root, name),
    })?;
    manifest_pi(&manifest)?;
    let mut registry_package_name = None;
    let mut version = manifest
        .get("version")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if has_cargo_manifest {
        if let Runner::Sdk { permissions, .. } = runner {
            check_cargo_ancestors(&root, &permissions.cargo_ancestor_configs)?;
        }
        let manifest_path = std::path::absolute(root.join("Cargo.toml"))?;
        let mut metadata = match policy.as_deref_mut() {
            Some(policy) => {
                let command = policy.cargo(false, generation)?;
                policy.check_root(&manifest_path)?;
                command
            }
            None => tokio::process::Command::new("cargo"),
        };
        cargo_metadata(&mut metadata, &manifest_path);
        if runner.is_sdk() {
            metadata.arg("--locked");
        }
        if offline && (runner.is_sdk() || policy.is_some()) {
            metadata.arg("--offline");
        }
        let metadata: Value = serde_json::from_slice(&runner.run(metadata).await?)?;
        if !registry_install
            && let Some(policy) = policy.as_deref_mut()
            && policy.requires_dependency_check()
        {
            check_cargo_sources(policy, generation, runner, &metadata).await?;
        }
        let expected_manifest = manifest_path.canonicalize()?;
        if let Some(package) = metadata["packages"].as_array().and_then(|packages| {
            packages.iter().find(|package| {
                package["manifest_path"].as_str().is_some_and(|path| {
                    Path::new(path)
                        .canonicalize()
                        .is_ok_and(|path| path == expected_manifest)
                })
            })
        }) {
            if !has_pi_manifest
                && let Some(pi) = package
                    .get("metadata")
                    .and_then(|metadata| metadata.get("pi"))
            {
                manifest = json!({"pi":pi});
                manifest_pi(&manifest)?;
            }
            version = package["version"].as_str().map(str::to_owned);
            registry_package_name = package["name"].as_str().map(str::to_owned);
        }
        if !registry_install {
            let target = match runner {
                Runner::Sdk { work, .. } => work.join("target"),
                Runner::Cli { .. } => directory.join("target"),
            };
            let mut build = match policy {
                Some(policy) => policy.cargo(false, generation)?,
                None => tokio::process::Command::new("cargo"),
            };
            build
                .args([
                    "build",
                    "--release",
                    "--message-format=json",
                    "--manifest-path",
                ])
                .arg(&manifest_path)
                .arg("--target-dir")
                .arg(std::path::absolute(&target)?);
            if offline {
                build.arg("--offline");
            }
            if runner.is_sdk() {
                build.arg("--locked");
            }
            let artifacts = runner.run(build).await?;
            for line in artifacts.split(|byte| *byte == b'\n') {
                if let Ok(artifact) = serde_json::from_slice::<Value>(line)
                    && artifact["reason"] == "compiler-artifact"
                    && let Some(executable) = artifact["executable"].as_str()
                {
                    let source = Path::new(executable);
                    if runner.is_sdk() {
                        contained_file(source, &target)?;
                    }
                    let binaries = generation.join("bin");
                    std::fs::create_dir_all(&binaries)?;
                    let destination = binaries.join(source.file_name().ok_or_else(|| {
                        Error::Config("compiled executable has no filename".into())
                    })?);
                    std::fs::copy(source, &destination)?;
                    installed_binaries.push(destination);
                }
            }
        }
    }
    if let InstallSource::Registry {
        name,
        version: Some(expected),
        ..
    } = source
        && runner.is_sdk()
        && (version.as_deref() != expected.strip_prefix('=')
            || registry_package_name.as_deref() != Some(name))
    {
        return Err(Error::Config(
            "Cargo installed a different crate or version".into(),
        ));
    }
    if registry_install {
        let snapshot_root = if runner.is_sdk() {
            generation
        } else {
            directory
        };
        root = snapshot_registry_source(&root, snapshot_root)?;
    }

    Ok(PreparedPackage {
        root,
        version,
        commit,
        manifest,
        installed_binaries,
    })
}

pub fn collect_executables(
    root: &Path,
    pi: &Value,
    explicit: bool,
    mut installed_binaries: Vec<PathBuf>,
    scoped: Option<&Dir>,
    selected: impl Fn(&Path, &Path, &[String]) -> bool,
) -> Result<Vec<PathBuf>> {
    let extension_files = || {
        if let Some(dir) = scoped {
            scoped_executables(root, dir, Path::new("extensions"))
        } else {
            executable_files(&root.join("extensions"))
        }
    };
    if installed_binaries.is_empty() {
        installed_binaries = extension_files()?;
    }
    let extensions = if let Some(names) = pi.get("extensions") {
        let names: Vec<String> = serde_json::from_value(names.clone())?;
        for name in &names {
            if scoped.is_some() && !is_literal_executable_source(name) {
                continue;
            }
            let path = root.join(name);
            let is_file = if let Some(dir) = scoped {
                let relative = Path::new(name);
                if !is_scoped_relative_path(relative) {
                    return Err(Error::Config(format!(
                        "package extension path must be relative to its approved root: {name}"
                    )));
                }
                scoped_executable_at(dir, relative)?
            } else {
                path.is_file()
            };
            if is_file && !installed_binaries.contains(&path) {
                installed_binaries.push(path);
            }
        }
        installed_binaries
            .into_iter()
            .filter(|path| selected(path, root, &names))
            .collect()
    } else if explicit {
        Vec::new()
    } else if !installed_binaries.is_empty() {
        installed_binaries
    } else {
        extension_files()?
    };
    Ok(extensions)
}

pub(super) fn local_extension_selected(
    path: &Path,
    root: &Path,
    patterns: &[String],
    alias: Option<(&Path, &Path)>,
    home: Option<&Path>,
) -> bool {
    select_resource_with_includes(
        patterns,
        // Plain manifest entries use package-relative spelling, even under ~/.
        |pattern| {
            ResourceMatcher::new(pattern, false, true).matches(path, root)
                || extension_stem_matches(path, pattern)
        },
        |pattern, exact| matches_local_extension_override(path, root, alias, home, pattern, exact),
    )
}

fn matches_local_extension_override(
    path: &Path,
    root: &Path,
    alias: Option<(&Path, &Path)>,
    home: Option<&Path>,
    pattern: &str,
    exact: bool,
) -> bool {
    let target = if exact {
        pattern
            .strip_prefix("./")
            .or_else(|| pattern.strip_prefix(".\\"))
            .unwrap_or(pattern)
    } else {
        pattern
    };
    let expanded_home = home.zip(home_filter_suffix(target));
    if let Some((home, suffix)) = expanded_home
        && exact
    {
        // Preserve the OS path for exact home comparisons.
        let target = normalize_filter_home(home, suffix);
        let target = comparable_path(&target);
        return comparable_path(path) == target
            || alias.is_some_and(|(path, _)| comparable_path(path) == target);
    }

    let Ok((resolved, _)) = resolve_filter_pattern(pattern, exact, || home.map(Path::to_owned))
    else {
        return false;
    };
    // Expanded home globs require an explicit dot to match hidden components.
    let matcher = ResourceMatcher::new(&resolved, exact, expanded_home.is_none());
    matcher.matches(path, root)
        || if expanded_home.is_some() {
            alias.is_some_and(|(path, root)| matcher.matches(path, root))
        } else {
            extension_stem_matches(path, pattern)
        }
}

/// Recheck local receipt candidates after the host approves installed-resource reads.
pub(crate) fn refresh_local_extension_candidates(
    root: &Path,
    generation: &Path,
    filter_root: &Path,
    home: Option<&Path>,
    candidates: &mut Vec<PathBuf>,
) -> Result<()> {
    let scope = open_package_directory(root)?;
    let manifest =
        match local_startup_manifest_with(root, |name| read_scoped_manifest(&scope, root, name)) {
            // The no-home API can still stage an empty receipt. Discovery validates
            // the manifest when it reads package resources.
            Err(_) if home.is_none() && candidates.is_empty() => return Ok(()),
            result => result?,
        };
    let pi = manifest_pi(&manifest.manifest)?;
    let patterns = resource_patterns(pi, "extensions")?;
    let literal_sources = || {
        patterns
            .iter()
            .filter(|name| is_literal_executable_source(name))
            .map(Path::new)
            .filter(|path| is_scoped_relative_path(path))
    };
    let declared: HashSet<_> = literal_sources().map(|path| root.join(path)).collect();
    // Reuse only candidates from the approved generation, current literal
    // sources or the convention directory. A cache may live inside the source.
    // Only a build that produced an executable creates bin/ in this local
    // generation. The previous manifest may have filtered out *every* binary
    // before the receipt was saved. Never infer a new grant from its contents.
    let has_binaries = match open_package_directory(generation)?.symlink_metadata("bin") {
        Ok(metadata) => metadata.is_dir(),
        Err(error) if missing_entry(&error) => false,
        Err(error) => return Err(error.into()),
    };
    let conventional = root.join("extensions");
    candidates.retain(|path| {
        path.starts_with(generation)
            || declared.contains(path)
            || (!has_binaries && path.parent() == Some(conventional.as_path()))
    });
    if !has_resource_fields(pi) {
        return Ok(());
    }
    let comparison_root = comparable_path(root);
    let alias_for = |path: &Path| {
        let comparison = comparable_path(path);
        // The configured spelling is only used for matching.
        relative_path(path, root, &comparison, &comparison_root)
            .map(|relative| normalize_filter_path(&filter_root.join(relative)))
    };
    let selected = |path: &Path| {
        let alias = alias_for(path);
        let alias = alias.as_deref().map(|path| (path, filter_root));
        local_extension_selected(path, root, &patterns, alias, home)
    };
    candidates.retain(|path| selected(path));

    let force_includes = patterns.iter().filter_map(|rule| rule.strip_prefix('+'));
    if home.is_none() && force_includes.clone().next().is_none() {
        return Ok(());
    }
    let mut seen: HashSet<_> = candidates.iter().cloned().collect();
    for relative in literal_sources() {
        let path = root.join(relative);
        if seen.contains(&path) || !selected(&path) {
            continue;
        }
        let alias = alias_for(&path);
        let alias = alias.as_deref().map(|path| (path, filter_root));
        let forced = force_includes.clone().any(|pattern| {
            matches_local_extension_override(&path, root, alias, home, pattern, true)
        });
        // A receipt prepared without home may have excluded a literal ~/ source.
        let released_by_home =
            home.is_some() && !local_extension_selected(&path, root, &patterns, None, None);
        if (forced || released_by_home) && scoped_executable_at(&scope, relative)? {
            seen.insert(path.clone());
            candidates.push(path);
        }
    }
    Ok(())
}

fn home_filter_suffix(target: &str) -> Option<&str> {
    if target == "~" {
        Some("")
    } else {
        #[cfg(windows)]
        if let Some(suffix) = target.strip_prefix("~\\") {
            return Some(suffix);
        }
        target.strip_prefix("~/")
    }
}

fn is_literal_executable_source(name: &str) -> bool {
    !name.starts_with(['!', '+', '-']) && !has_path_glob(name) && !has_extglob(name)
}

fn is_scoped_relative_path(path: &Path) -> bool {
    path.components()
        .all(|part| matches!(part, Component::Normal(_) | Component::CurDir))
}

fn scoped_executable_at(scope: &Dir, relative: &Path) -> Result<bool> {
    match scope.metadata(relative) {
        Ok(metadata) => Ok(is_scoped_executable(relative, &metadata)),
        Err(error) if missing_entry(&error) => Ok(false),
        Err(error) => Err(scoped_extension_error(relative, error)),
    }
}

fn scoped_executables(root: &Path, scope: &Dir, relative: &Path) -> Result<Vec<PathBuf>> {
    let directory = match scope.open_dir(relative) {
        Ok(directory) => directory,
        Err(error) if missing_entry(&error) => return Ok(Vec::new()),
        Err(error) => return Err(scoped_extension_error(relative, error)),
    };
    let mut files = Vec::new();
    for entry in directory.entries()? {
        let entry = entry?;
        let name = entry.file_name();
        let path = relative.join(name);
        // Resolve even symlinked files only through the approved root.
        match scope.metadata(&path) {
            Ok(metadata) if is_scoped_executable(&path, &metadata) => files.push(root.join(path)),
            Ok(_) => {}
            Err(error) if missing_entry(&error) => {}
            Err(error) => return Err(scoped_extension_error(&path, error)),
        }
    }
    Ok(files)
}

fn missing_entry(error: &std::io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

fn scoped_extension_error(relative: &Path, error: std::io::Error) -> Error {
    Error::Config(format!(
        "cannot inspect package extension path {} inside its approved root: {error}",
        relative.display()
    ))
}

fn is_scoped_executable(_path: &Path, metadata: &cap_std::fs::Metadata) -> bool {
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use cap_std::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        _path.extension().is_some_and(|ext| ext == "exe")
    }
}

pub fn is_git_commit_prefix(reference: &str) -> bool {
    (7..=64).contains(&reference.len()) && reference.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub async fn resolve_git_commit(
    root: &Path,
    reference: &str,
    source: &str,
    cleanup: Option<&Children>,
) -> Option<String> {
    git_commit(root, reference, &Runner::Cli { source, cleanup }).await
}

async fn git_commit(root: &Path, reference: &str, runner: &Runner<'_>) -> Option<String> {
    let mut command = tokio::process::Command::new("git");
    command
        .arg("-C")
        .arg(root)
        .args(["rev-parse", "--verify", "--end-of-options"])
        .arg(format!("{reference}^{{commit}}"));
    let output = runner.run(command).await.ok()?;
    let commit = std::str::from_utf8(&output).ok()?.trim();
    (matches!(commit.len(), 40 | 64) && commit.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| commit.to_ascii_lowercase())
}

pub fn key(source: &str) -> String {
    format!("{:x}", Sha256::digest(source.as_bytes()))
}
// Git URL userinfo is rejected before invoking Git, but declarations can
// still contain it. Never print it while reporting or listing a package.
pub fn display_source(source: &str) -> String {
    let Some(git) = source.strip_prefix("git:") else {
        return source.to_owned();
    };
    let Some(scheme_end) = git.find("://") else {
        return source.to_owned();
    };
    let start = "git:".len() + scheme_end + 3;
    let end = source[start..]
        .find(['/', '?', '#'])
        .map_or(source.len(), |i| start + i);
    let Some(at) = source[start..end].rfind('@') else {
        return source.to_owned();
    };
    format!("{}[redacted]{}", &source[..start], &source[start + at..])
}

/// Preserve the declaration's spelling for display, with the usual Git userinfo redaction.
pub fn display_configured_source(source: &str) -> String {
    let trimmed = pi_rs::trim_ecmascript_whitespace(source);
    let git = trimmed.strip_prefix("git:").map(str::trim);
    let normalized = match git {
        Some(git) if git.contains("://") => format!("git:{git}"),
        Some(git) if !git.starts_with("git@") => format!("git:https://{git}"),
        None if ["https://", "http://", "ssh://", "git://"]
            .iter()
            .any(|prefix| trimmed.starts_with(prefix)) =>
        {
            format!("git:{trimmed}")
        }
        _ => return source.to_owned(),
    };
    let display = display_source(&normalized);
    if display == normalized {
        source.to_owned()
    } else {
        display
    }
}

pub fn snapshot_registry_source(source: &Path, cache: &Path) -> Result<PathBuf> {
    use std::io::{Read, Write};
    let bundles = cache.join("sources");
    std::fs::create_dir_all(&bundles)?;
    let staging = tempfile::tempdir_in(&bundles)?;
    let mut digest = Sha256::new();
    let mut size = 0_u64;
    let mut count = 0_usize;
    for entry in ignore::WalkBuilder::new(source)
        .hidden(false)
        .parents(false)
        .ignore(false)
        .git_ignore(false)
        .git_global(false)
        .git_exclude(false)
        .sort_by_file_path(|a, b| a.cmp(b))
        .filter_entry(|entry| !matches!(entry.file_name().to_str(), Some(".git" | "target")))
        .build()
    {
        let entry = entry.map_err(|error| Error::Config(error.to_string()))?;
        let relative = entry
            .path()
            .strip_prefix(source)
            .map_err(|error| Error::Config(error.to_string()))?;
        if relative.as_os_str().is_empty() {
            continue;
        }
        let destination = staging.path().join(relative);
        let metadata = entry.path().symlink_metadata()?;
        if metadata.is_dir() {
            std::fs::create_dir_all(destination)?;
            continue;
        }
        if !metadata.is_file() {
            return Err(Error::Config(
                "published package contains a non-regular resource".into(),
            ));
        }
        count += 1;
        size = size.saturating_add(metadata.len());
        if count > 20_000 || size > 128 * 1024 * 1024 {
            return Err(Error::Config(
                "published package resources exceed the bundle limit".into(),
            ));
        }
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        digest.update(relative.as_os_str().as_encoded_bytes());
        digest.update([0]);
        digest.update(metadata.len().to_le_bytes());
        let mut input = std::fs::File::open(entry.path())?;
        let mut output = std::fs::File::create(&destination)?;
        let mut buffer = [0; 64 * 1024];
        loop {
            let read = input.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            output.write_all(&buffer[..read])?;
            digest.update(&buffer[..read]);
        }
        std::fs::set_permissions(&destination, metadata.permissions())?;
    }
    let destination = bundles.join(format!("{:x}", digest.finalize()));
    if !destination.exists() {
        std::fs::rename(staging.path(), &destination)?;
    }
    Ok(destination)
}

fn executable_files(path: &Path) -> Result<Vec<PathBuf>> {
    if !path.is_dir() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    for entry in std::fs::read_dir(path)? {
        let path = entry?.path();
        if let Ok(metadata) = path.metadata()
            && is_native_executable(&path, &metadata)
        {
            files.push(path);
        }
    }
    Ok(files)
}
async fn capture(mut stream: impl AsyncRead + Unpin, limit: usize) -> Result<(Vec<u8>, bool)> {
    let mut output = Vec::new();
    let mut overflow = false;
    let mut bytes = [0; 8192];
    loop {
        let count = stream.read(&mut bytes).await?;
        if count == 0 {
            break;
        }
        let available = limit.saturating_sub(output.len());
        overflow |= count > available;
        output.extend_from_slice(&bytes[..count.min(available)]);
    }
    Ok((output, overflow))
}
pub fn package_command_failed(source: &str, status: &str, stderr: &[u8], git: bool) -> Error {
    let stderr = String::from_utf8_lossy(stderr);
    let hint = if git && git_needs_credentials(&stderr) {
        "\nGit cannot ask for a password or passphrase while pi runs. Set up a Git credential helper or an SSH agent."
    } else {
        ""
    };
    // Subprocesses can echo the whole URL or just part of its userinfo.
    // Keep status but never expose their stderr for such sources.
    if display_source(source) != source {
        Error::Config(format!(
            "package command failed ({status}); subprocess output redacted{hint}"
        ))
    } else {
        Error::Config(format!("package command failed ({status}): {stderr}{hint}"))
    }
}

fn git_needs_credentials(stderr: &str) -> bool {
    let stderr = stderr.to_ascii_lowercase();
    [
        "terminal prompts disabled",
        "could not read username",
        "could not read password",
        "permission denied (publickey",
        "host key verification failed",
        "passphrase",
    ]
    .iter()
    .any(|message| stderr.contains(message))
}

// Tokio's kill-on-drop only terminates the direct child on Unix. Keep the
// process-wrap child so cancellation also signals its still-live group.
struct PackageChildGuard<'a> {
    child: Option<Box<dyn process_wrap::tokio::ChildWrapper>>,
    cleanup: Option<&'a Children>,
}

impl Drop for PackageChildGuard<'_> {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take()
            && owns_kill_target(child.as_ref())
        {
            if let Some(cleanup) = self.cleanup {
                cleanup.adopt(child);
            } else {
                let _ = child.start_kill();
            }
        }
    }
}

pub async fn run(
    mut command: tokio::process::Command,
    source: &str,
    cleanup: Option<&Children>,
) -> Result<Vec<u8>> {
    // Package commands are captured in both the terminal UI and native CLI.
    // Git and ssh therefore have no prompt the caller can answer.
    let git = command.as_std().get_program() == "git";
    if git {
        command.env("GIT_TERMINAL_PROMPT", "0");
        if std::env::var_os("GIT_SSH_COMMAND").is_none() {
            command.env("GIT_SSH_COMMAND", "ssh -o BatchMode=yes");
        }
    }
    capture_package_command(command, source, cleanup, git, false).await
}

/// Capture a TUI availability probe without prompting or exposing diagnostics.
pub async fn run_git_update_probe(
    mut command: tokio::process::Command,
    cleanup: &Children,
) -> Result<Vec<u8>> {
    command.env("GIT_TERMINAL_PROMPT", "0").env(
        "GIT_SSH_COMMAND",
        "ssh -F none -o BatchMode=yes -o StrictHostKeyChecking=yes -o UpdateHostKeys=no",
    );
    capture_package_command(command, "", Some(cleanup), true, true).await
}

async fn capture_package_command(
    mut command: tokio::process::Command,
    source: &str,
    cleanup: Option<&Children>,
    git: bool,
    redact_stderr: bool,
) -> Result<Vec<u8>> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut wrapped = process_wrap::tokio::CommandWrap::from(command);
    #[cfg(unix)]
    wrapped.wrap(process_wrap::tokio::ProcessGroup::leader());
    #[cfg(windows)]
    wrapped.wrap(process_wrap::tokio::JobObject);
    wrapped.wrap(process_wrap::tokio::KillOnDrop);
    let mut process = PackageChildGuard {
        child: Some(wrapped.spawn()?),
        cleanup,
    };
    let child = process.child.as_mut().expect("owned child");
    let stdout = child.stdout().take().expect("stdout");
    let stderr = child.stderr().take().expect("stderr");
    let (status, (stdout, overflow), (stderr, _)) =
        tokio::time::timeout(Duration::from_secs(1200), async {
            // Keep the group leader unreaped until all inherited output pipes
            // close. Its reserved PID prevents the process group ID being
            // reused while a descendant still holds either pipe.
            let (stdout, stderr) =
                tokio::try_join!(capture(stdout, 8 * 1024 * 1024), capture(stderr, 64 * 1024))?;
            let status = child.wait().await.map_err(Error::from)?;
            Ok::<_, Error>((status, stdout, stderr))
        })
        .await
        .map_err(|_| Error::Config("package command timed out".into()))??;
    process.child.take();
    if !status.success() {
        if redact_stderr {
            return Err(Error::Config(format!(
                "package {tool} failed ({status})",
                tool = if git { "Git" } else { "Cargo" }
            )));
        }
        return Err(package_command_failed(
            source,
            &status.to_string(),
            &stderr,
            git,
        ));
    }
    if overflow {
        return Err(Error::Config("package command output exceeds limit".into()));
    }
    Ok(stdout)
}
