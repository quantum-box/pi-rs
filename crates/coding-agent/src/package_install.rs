//! Explicit native package acquisition for embedding hosts.

#[doc(hidden)]
#[path = "package_install_cli.rs"]
pub mod cli;

use crate::package_manifest::{
    extension_stem_matches, has_resource_fields, manifest_pi, select_resource_with,
};
use crate::package_pattern::ResourceMatcher;
use cap_std::fs::Dir;
use cli::{InstallSource, Runner};
use pi_rs::{Error, Result};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// One package source selected and approved by the host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PackageSource {
    /// An absolute directory selected by the host after resolving symlinks.
    Local(PathBuf),
    /// A Git URL without embedded credentials or a `git@host:path` SSH source,
    /// with a full commit object ID.
    Git { url: String, commit: String },
    /// An exact version from Cargo's crates.io source.
    Registry { name: String, version: String },
}

/// A host-approved tool and its explicitly supplied environment.
pub struct PackageTool {
    pub program: PathBuf,
    pub environment: BTreeMap<OsString, OsString>,
}

/// Additional effects the host approves for this call. The default only
/// reads an installed receipt or prepares a local directory without Cargo.
#[derive(Default)]
pub struct PackageInstallPermissions {
    /// Allow Git clone/fetch and Cargo registry or dependency acquisition.
    pub allow_fetch: bool,
    pub git: Option<PackageTool>,
    /// Approves Cargo, including compilation-time execution of package code.
    pub cargo: Option<PackageTool>,
    /// Exact absolute paths of trusted Cargo configuration files discovered
    /// in the cache or source ancestors. Other ancestor configs are refused.
    /// Keep these files and their ancestor paths stable while Cargo runs.
    pub cargo_ancestor_configs: Vec<PathBuf>,
}

/// The resource root and executable paths selected during preparation.
/// The host separately authorizes discovery and executable loading.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstalledPackage {
    pub source: PackageSource,
    pub root: PathBuf,
    pub version: Option<String>,
    pub commit: Option<String>,
    pub executable_candidates: Vec<PathBuf>,
}

#[derive(Serialize, Deserialize)]
struct Receipt {
    installation: InstalledPackage,
    generation: PathBuf,
}

/// Prepare one approved source in an existing, private cache directory.
///
/// A valid receipt is reusable without Git, Cargo, or fetch permission.
/// Git and registry sources require fetch approval on a miss. Local Cargo
/// builds use a current lockfile and run offline unless fetch is approved.
/// Tools run with a cleared environment plus host overrides and may execute
/// code with the host's OS permissions. The host controls tool configuration
/// and isolation. Cargo opens its inputs after the SDK's approval check.
/// From the start of this call until its Cargo processes have stopped, the
/// host must keep the cache, source and their ancestor paths trusted and
/// stable. Prevent other writers from adding or replacing configuration in
/// those paths, and keep approved configs and their includes unchanged.
/// Supply an isolated environment if that stability cannot be guaranteed.
/// Local resources remain at their source path. Use a new cache for a fresh
/// build of changed local content. This call never loads an extension.
pub async fn install_or_reuse(
    source: PackageSource,
    cache: &Path,
    permissions: &PackageInstallPermissions,
) -> Result<InstalledPackage> {
    install_or_reuse_with_generation(source, cache, permissions)
        .await
        .map(|(installation, _)| installation)
}

pub(crate) async fn install_or_reuse_with_generation(
    source: PackageSource,
    cache: &Path,
    permissions: &PackageInstallPermissions,
) -> Result<(InstalledPackage, PathBuf)> {
    let source = validate_source(source)?;
    if !cache.is_absolute() {
        return Err(Error::Config("package cache path must be absolute".into()));
    }
    let cache = dunce::canonicalize(cache)?;
    if !cache.is_dir() {
        return Err(Error::Config("package cache must be a directory".into()));
    }
    let directory = cache.join(cli::key(&serde_json::to_string(&source)?));
    match fs::create_dir(&directory) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    if !directory.symlink_metadata()?.is_dir() {
        return Err(Error::Config(
            "package cache entry must be a directory".into(),
        ));
    }
    let lock_path = directory.join("install.lock");
    match lock_path.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
        Ok(metadata) if metadata.is_file() => {}
        Ok(_) => {
            return Err(Error::Config(
                "package cache lock must be a regular file".into(),
            ));
        }
    }
    let _lock = cli::lock_source(&directory).await?;
    let receipt_path = directory.join("receipt.json");
    if let Some(receipt) = read_receipt(&receipt_path)?
        && receipt.installation.source == source
        && validate_receipt(&receipt, &directory).is_ok()
    {
        return Ok((receipt.installation, receipt.generation));
    }

    let exact_version;
    let git_transport;
    let install_source = match &source {
        PackageSource::Local(path) => {
            git_transport = None;
            InstallSource::Local(path)
        }
        PackageSource::Git { url, commit } => {
            require_fetch(permissions)?;
            let transport = if scp_git_source(url).is_some() {
                "ssh".to_owned()
            } else {
                Url::parse(url)
                    .expect("validated Git URL")
                    .scheme()
                    .to_owned()
            };
            if transport == "ssh"
                && !permissions.git.as_ref().is_some_and(|tool| {
                    tool.environment
                        .contains_key(std::ffi::OsStr::new("GIT_SSH_COMMAND"))
                })
            {
                return Err(Error::Config(
                    "SSH package installation requires a host-configured GIT_SSH_COMMAND".into(),
                ));
            }
            git_transport = Some(transport);
            InstallSource::Git {
                url,
                reference: commit,
            }
        }
        PackageSource::Registry { name, version } => {
            require_fetch(permissions)?;
            git_transport = None;
            exact_version = format!("={version}");
            InstallSource::Registry {
                name,
                version: Some(&exact_version),
            }
        }
    };

    let generation = cli::new_generation(&directory)?;
    let work = tempfile::tempdir_in(generation.path())?;
    let prepared = cli::prepare(
        install_source,
        &directory,
        generation.path(),
        !permissions.allow_fetch,
        &Runner::Sdk {
            permissions,
            work: work.path(),
            git_transport: git_transport.as_deref(),
        },
    )
    .await?;
    let pi = manifest_pi(&prepared.manifest)?;
    let explicit = has_resource_fields(pi);
    let resource_root = open_package_directory(&prepared.root)?;
    let executable_candidates = cli::collect_executables(
        &prepared.root,
        pi,
        explicit,
        prepared.installed_binaries,
        Some(&resource_root),
        |path, root, filters| {
            if matches!(&source, PackageSource::Local(_)) {
                return cli::local_extension_selected(path, root, filters, None, None);
            }
            select_resource_with(filters, |pattern, exact| {
                ResourceMatcher::new(pattern, exact, true).matches(path, root)
                    || extension_stem_matches(path, pattern)
            })
        },
    )?;
    let receipt = Receipt {
        installation: InstalledPackage {
            source,
            root: prepared.root,
            version: prepared.version,
            commit: prepared.commit,
            executable_candidates,
        },
        generation: generation.path().to_path_buf(),
    };
    drop(work);
    validate_receipt(&receipt, &directory)?;
    publish_receipt(&receipt_path, &directory, &receipt)?;
    // No await or fallible work between publication and retaining its files.
    let _ = generation.keep();
    Ok((receipt.installation, receipt.generation))
}

fn require_fetch(permissions: &PackageInstallPermissions) -> Result<()> {
    if !permissions.allow_fetch {
        return Err(Error::Config(
            "package cache miss requires host fetch approval".into(),
        ));
    }
    Ok(())
}

/// Recognize the native Pi SSH shorthand without changing the repository path.
/// Git treats the portion after the colon as relative to the remote home
/// unless it begins with a slash. That distinction also stays in the cache key.
pub(crate) fn scp_git_source(raw: &str) -> Option<(&str, &str)> {
    let address = raw.strip_prefix("git@")?;
    if raw.contains(char::is_control) || raw.contains("://") {
        return None;
    }
    let (host, path) = if address.starts_with('[') {
        let end = address.find(']')?;
        let (host, tail) = address.split_at(end + 1);
        host[1..end].parse::<std::net::Ipv6Addr>().ok()?;
        (host, tail.strip_prefix(':')?)
    } else {
        let (host, path) = address.split_once(':')?;
        if !host.starts_with(|ch: char| ch.is_ascii_alphanumeric() || ch == '_')
            || !host
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        {
            return None;
        }
        (host, path)
    };
    (!path.trim_matches('/').trim().is_empty() && !path.starts_with('-')).then_some((host, path))
}

pub(crate) fn validate_source(source: PackageSource) -> Result<PackageSource> {
    match source {
        PackageSource::Local(path) => {
            if !path.is_absolute() {
                return Err(Error::Config(
                    "local package directory must be absolute".into(),
                ));
            }
            let path = dunce::canonicalize(path)?;
            if !path.is_dir() {
                return Err(Error::Config(
                    "local package source must be a directory".into(),
                ));
            }
            if path.to_str().is_none() {
                return Err(Error::Config(
                    "local package source path must be UTF-8 for the cache receipt".into(),
                ));
            }
            Ok(PackageSource::Local(path))
        }
        PackageSource::Git { url, commit } => {
            let url = if scp_git_source(&url).is_some() {
                url
            } else {
                let url = Url::parse(&url)
                    .map_err(|_| Error::Config("invalid package Git URL".into()))?;
                let supported = matches!(url.scheme(), "https" | "http" | "file" | "ssh" | "git");
                if !supported
                    || url.fragment().is_some()
                    || url.query().is_some()
                    || url.password().is_some()
                    || (url.scheme() != "ssh" && !url.username().is_empty())
                    || (url.scheme() == "file" && url.to_file_path().is_err())
                    || (url.scheme() != "file" && url.host().is_none())
                {
                    return Err(Error::Config(
                        "package Git URL must use an approved transport without embedded credentials"
                            .into(),
                    ));
                }
                url.to_string()
            };
            if !matches!(commit.len(), 40 | 64) || !cli::is_git_commit_prefix(&commit) {
                return Err(Error::Config(
                    "package Git source requires a full commit ID".into(),
                ));
            }
            Ok(PackageSource::Git {
                url,
                commit: commit.to_ascii_lowercase(),
            })
        }
        PackageSource::Registry {
            ref name,
            ref version,
        } => {
            let identifier = |s: &str| {
                !s.is_empty()
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                    && s.as_bytes()[0].is_ascii_alphanumeric()
            };
            let core = version.split(['-', '+']).next().unwrap_or_default();
            if !identifier(name)
                || core.split('.').count() != 3
                || !core
                    .split('.')
                    .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
                || !version
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+'))
            {
                return Err(Error::Config(
                    "package Cargo source requires a crate name and an exact version".into(),
                ));
            }
            Ok(source)
        }
    }
}

fn read_receipt(path: &Path) -> Result<Option<Receipt>> {
    match path.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
        Ok(metadata) if metadata.is_file() => {
            Ok(Some(serde_json::from_reader(fs::File::open(path)?)?))
        }
        Ok(_) => Err(Error::Config(
            "package cache receipt must be a regular file".into(),
        )),
    }
}

fn validate_receipt(receipt: &Receipt, directory: &Path) -> Result<()> {
    let installed = &receipt.installation;
    let generation = dunce::canonicalize(&receipt.generation)?;
    let root = dunce::canonicalize(&installed.root)?;
    if !generation.is_dir()
        || generation.parent() != Some(directory)
        || !root.is_dir()
        || match &installed.source {
            PackageSource::Local(path) => &root != path,
            PackageSource::Git { commit, .. } => {
                root != generation.join("source") || installed.commit.as_ref() != Some(commit)
            }
            PackageSource::Registry { version, .. } => {
                root.parent() != Some(generation.join("sources").as_path())
                    || installed.version.as_ref() != Some(version)
            }
        }
    {
        return Err(Error::Config(
            "package cache receipt does not match its source".into(),
        ));
    }
    let generated = open_package_directory(&generation)?;
    let resources = open_package_directory(&root)?;
    for path in &installed.executable_candidates {
        let (dir, relative) = if let Ok(relative) = path.strip_prefix(&generation) {
            (&generated, relative)
        } else if let Ok(relative) = path.strip_prefix(&root) {
            (&resources, relative)
        } else {
            return Err(Error::Config(
                "package executable is outside its approved source or generation".into(),
            ));
        };
        if !dir.metadata(relative)?.is_file() {
            return Err(Error::Config(
                "package executable must be a regular file".into(),
            ));
        }
    }
    Ok(())
}

fn open_package_directory(path: &Path) -> Result<Dir> {
    Ok(Dir::open_ambient_dir(path, cap_std::ambient_authority())?)
}

fn contained_file(path: &Path, directory: &Path) -> Result<()> {
    let path = dunce::canonicalize(path)?;
    let directory = dunce::canonicalize(directory)?;
    if !path.is_file() || !path.starts_with(directory) {
        return Err(Error::Config(
            "package file is outside its approved directory".into(),
        ));
    }
    Ok(())
}

fn publish_receipt(path: &Path, directory: &Path, receipt: &Receipt) -> Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(directory)?;
    serde_json::to_writer(&mut file, receipt)?;
    writeln!(file)?;
    file.as_file().sync_all()?;
    file.persist(path).map_err(|error| Error::Io(error.error))?;
    Ok(())
}
