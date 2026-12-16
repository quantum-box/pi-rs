//! Shared implementation used by the native host installer and the CLI adapter.
use super::{PackageInstallPermissions, PackageTool, contained_file, open_package_directory};
use crate::package_filter::{normalize_filter_home, normalize_filter_path, resolve_filter_pattern};
use crate::package_manifest::{
    PackageManifest, extension_stem_matches, is_native_executable, local_startup_manifest_with,
    manifest_pi, read_optional_manifest, read_scoped_manifest, resource_patterns,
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
    let mut root;
    let mut commit = None;
    let registry_install = matches!(source, InstallSource::Registry { .. });
    let mut installed_binaries = Vec::new();
    match source {
        InstallSource::Local(path) => root = path.to_path_buf(),
        InstallSource::Registry { name, version } => {
            let mut command = tokio::process::Command::new("cargo");
            command
                .args([
                    "install",
                    name,
                    "--locked",
                    "--force",
                    "--message-format=json",
                    "--root",
                ])
                .arg(generation.join("cargo"));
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
        let mut metadata = tokio::process::Command::new("cargo");
        metadata
            .args([
                "metadata",
                "--no-deps",
                "--format-version",
                "1",
                "--manifest-path",
            ])
            .arg(root.join("Cargo.toml"));
        if runner.is_sdk() {
            metadata.arg("--locked");
            if offline {
                metadata.arg("--offline");
            }
        }
        let metadata: Value = serde_json::from_slice(&runner.run(metadata).await?)?;
        let expected_manifest = root.join("Cargo.toml").canonicalize()?;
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
            let mut build = tokio::process::Command::new("cargo");
            build
                .args([
                    "build",
                    "--release",
                    "--message-format=json",
                    "--manifest-path",
                ])
                .arg(root.join("Cargo.toml"))
                .arg("--target-dir")
                .arg(&target);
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
                if !relative
                    .components()
                    .all(|part| matches!(part, Component::Normal(_) | Component::CurDir))
                {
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

/// Apply explicit-home manifest overrides to a copy of the receipt candidates.
pub(crate) fn apply_local_home_extension_overrides(
    root: &Path,
    filter_root: &Path,
    home: &Path,
    candidates: &mut Vec<PathBuf>,
) -> Result<()> {
    let scope = open_package_directory(root)?;
    let manifest =
        local_startup_manifest_with(root, |name| read_scoped_manifest(&scope, root, name))?;
    let patterns = resource_patterns(manifest_pi(&manifest.manifest)?, "extensions")?;

    let exact_overrides = |prefix| {
        let mut home_paths = HashSet::new();
        let mut other = Vec::new();
        for target in patterns.iter().filter_map(|rule| rule.strip_prefix(prefix)) {
            let unprefixed = target
                .strip_prefix("./")
                .or_else(|| target.strip_prefix(".\\"))
                .unwrap_or(target);
            if let Some(suffix) = home_filter_suffix(unprefixed) {
                let path = normalize_filter_home(home, suffix);
                home_paths.insert(comparable_path(&path).into_owned());
            } else {
                let (resolved, _) = resolve_filter_pattern(target, true, || None)
                    .unwrap_or_else(|_| (target.to_owned(), false));
                other.push((target, resolved));
            }
        }
        (home_paths, other)
    };
    let (home_includes, other_includes) = exact_overrides('+');
    let (home_force_excludes, other_force_excludes) = exact_overrides('-');
    let exclusions = patterns
        .iter()
        .filter_map(|rule| rule.strip_prefix('!'))
        .filter(|target| home_filter_suffix(target).is_some())
        .map(|target| {
            resolve_filter_pattern(target, false, || Some(home.to_owned()))
                .map(|(resolved, _)| resolved)
        })
        .collect::<Result<Vec<_>>>()?;
    if home_includes.is_empty() && home_force_excludes.is_empty() && exclusions.is_empty() {
        return Ok(());
    }
    let exclusions: Vec<_> = exclusions
        .iter()
        .map(|pattern| ResourceMatcher::new(pattern, false, false))
        .collect();

    let comparison_root = comparable_path(root);
    let selected = |path: &Path, in_receipt: bool| {
        let comparison = comparable_path(path);
        // The declared spelling is an alias for matching only. Follow the
        // installed root for all manifest and executable reads.
        let alias = relative_path(path, root, &comparison, &comparison_root)
            .map(|relative| normalize_filter_path(&filter_root.join(relative)));
        let matches_home = |paths: &HashSet<PathBuf>| {
            paths.contains(comparison.as_ref())
                || alias
                    .as_deref()
                    .is_some_and(|alias| paths.contains(comparable_path(alias).as_ref()))
        };
        let matches = |matcher: &ResourceMatcher<'_>| {
            matcher.matches(path, root)
                || alias
                    .as_deref()
                    .is_some_and(|alias| matcher.matches(alias, filter_root))
        };
        let matches_exact = |rules: &[(&str, String)]| {
            rules.iter().any(|(target, resolved)| {
                matches(&ResourceMatcher::new(resolved, true, true))
                    || matches(&ResourceMatcher::new(target, true, true))
                    || extension_stem_matches(path, target)
            })
        };
        // The receipt has already applied the native manifest rules.
        // Only exact home inclusions can add files to that baseline.
        let home_included = matches_home(&home_includes);
        let receipt_included =
            in_receipt && (!exclusions.iter().any(&matches) || matches_exact(&other_includes));
        (home_included || receipt_included)
            && !matches_home(&home_force_excludes)
            && (!home_included || !matches_exact(&other_force_excludes))
    };
    candidates.retain(|path| selected(path, true));
    if home_includes.is_empty() {
        return Ok(());
    }

    let mut seen: HashSet<_> = candidates.iter().cloned().collect();
    for source in patterns
        .iter()
        .filter(|name| is_literal_executable_source(name))
    {
        let relative = Path::new(source);
        if !relative
            .components()
            .all(|part| matches!(part, Component::Normal(_) | Component::CurDir))
        {
            continue;
        }
        let path = root.join(relative);
        if !seen.contains(&path)
            && selected(&path, false)
            && scoped_executable_at(&scope, relative)?
        {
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
