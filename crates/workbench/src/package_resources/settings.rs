//! Lexical plans for explicitly authorized package settings.
use std::borrow::Cow;
use std::collections::{BTreeMap, btree_map::Entry};
use std::path::{Path, PathBuf};

use pi_rs::{Error, Result, trim_ecmascript_whitespace};
use serde_json::Value;

use super::{MAX_PATHS, PackageReadGrant, PackageResourceFilters, validate_directory_path};
use crate::package_filter::{normalize_filter_home, normalize_filter_path};
use crate::package_pattern::comparable_path;

mod configured;
pub use configured::{
    ConfiguredPackageApproval, ConfiguredPackagePlan, ConfiguredPackageSlot,
    ConfiguredPackageTarget, plan_configured_packages,
};

/// One host-supplied settings layer. For Pi layouts, use the agent directory
/// for the user base and the workspace's `.pi` directory for the project base.
#[derive(Clone, Copy, Debug)]
pub struct PackageSettingsLayer<'a> {
    pub base: &'a Path,
    pub packages: &'a [Value],
}

/// Identifies a declaration's position in the caller's inputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PackageSettingsScope {
    Project,
    User,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackageSourceExclusion {
    /// Remote, built-in, or otherwise outside portable local path resolution.
    UnsupportedSource,
    /// A home-relative source requires an explicit home directory.
    HomeRequired,
    /// The resolved lexical path has no matching approved root.
    UnapprovedRoot,
    /// The retained remote declaration has no exact approval for its scope and spelling.
    UnapprovedInstall,
    /// A scoped install approval disagrees with the declared source or exact selector.
    InstallApprovalMismatch,
    /// The remote declaration could not be parsed as an install source.
    InvalidInstallSource,
    /// The first matching user target is unavailable for the project delta.
    DeltaBaseUnavailable,
}

/// A declaration excluded before any package can be inspected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExcludedPackageSource {
    pub scope: PackageSettingsScope,
    /// Zero-based index in that settings layer.
    pub index: usize,
    pub reason: PackageSourceExclusion,
}

/// The ordered grants and the unsupported or unapproved declarations.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackageSettingsPlan {
    pub grants: Vec<PackageReadGrant>,
    /// In input order, with the project layer first.
    pub excluded: Vec<ExcludedPackageSource>,
}

/// Resolve configured local directory sources into grants for package discovery.
///
/// Inputs are in memory. Bases, the optional home, and approved directories
/// must be absolute without parent components. Passing a project layer admits
/// that layer explicitly. This planner neither inspects paths nor looks up
/// settings, home, or installations.
///
/// Paths compare lexically with case preserved, including on Windows. Windows
/// namespace paths without a safe ordinary spelling require an exact match.
/// They cannot serve as bases for relative source resolution. Equal approvals
/// use the first spelling supplied by the host. Project grants come first,
/// with the last project declaration for an identity keeping its first
/// position. User duplicates keep the first occurrence, except that a project
/// delta keeps all matching user declarations as fallbacks in user order.
///
/// Unsupported sources, missing home, and unapproved roots are reported in
/// `excluded`. Missing, non-string, and blank sources, malformed local file
/// URLs, and invalid filters in retained declarations return an error. An
/// approval declares a directory grant. Existence and type are checked only
/// by later discovery, which leaves executable authorization to the host.
pub fn resolve_local_package_grants(
    user: PackageSettingsLayer<'_>,
    project: Option<PackageSettingsLayer<'_>>,
    home: Option<&Path>,
    approved_roots: &[PathBuf],
) -> Result<PackageSettingsPlan> {
    let layers = checked_layers(user, project, home)?;
    let approved = approved_root_lookup(approved_roots)?;

    let mut excluded = Vec::new();
    let mut selected: Vec<(&PathBuf, &Value)> = Vec::new();
    let mut seen = BTreeMap::new();
    for (scope, layer) in layers {
        for (index, declaration) in layer.packages.iter().enumerate() {
            let source = declaration_source(scope, index, declaration)?;
            let identity = match local_source_path(source, layer.base, home)? {
                SourcePath::Local(path) => package_identity(&path),
                SourcePath::Excluded(reason) => {
                    excluded.push(ExcludedPackageSource {
                        scope,
                        index,
                        reason,
                    });
                    continue;
                }
            };
            let Some((identity, &root)) = approved.get_key_value(&identity) else {
                excluded.push(ExcludedPackageSource {
                    scope,
                    index,
                    reason: PackageSourceExclusion::UnapprovedRoot,
                });
                continue;
            };
            match seen.entry(identity) {
                Entry::Vacant(entry) => {
                    entry.insert((selected.len(), scope));
                    selected.push((root, declaration));
                }
                Entry::Occupied(entry) => {
                    let &(position, first_scope) = entry.get();
                    if scope == PackageSettingsScope::Project {
                        selected[position] = (root, declaration);
                    } else if first_scope == PackageSettingsScope::Project
                        && selected[position].1.get("autoload") == Some(&Value::Bool(false))
                    {
                        selected.push((root, declaration));
                    }
                }
            }
        }
    }
    if selected.len() > MAX_PATHS {
        return Err(Error::Config("too many package directories".into()));
    }
    let grants = selected
        .into_iter()
        .map(|(directory, declaration)| {
            Ok(PackageReadGrant {
                directory: directory.clone(),
                filters: PackageResourceFilters::from_settings(declaration)?,
            })
        })
        .collect::<Result<_>>()?;
    Ok(PackageSettingsPlan { grants, excluded })
}

fn checked_layers<'a>(
    user: PackageSettingsLayer<'a>,
    project: Option<PackageSettingsLayer<'a>>,
    home: Option<&Path>,
) -> Result<impl Iterator<Item = (PackageSettingsScope, PackageSettingsLayer<'a>)> + Clone + use<'a>>
{
    let layers = project
        .map(|layer| (PackageSettingsScope::Project, layer))
        .into_iter()
        .chain(std::iter::once((PackageSettingsScope::User, user)));
    for (_, layer) in layers.clone() {
        validate_directory_path(layer.base, "package settings base")?;
    }
    if let Some(home) = home {
        validate_directory_path(home, "package settings home")?;
    }
    Ok(layers)
}

fn approved_root_lookup(roots: &[PathBuf]) -> Result<BTreeMap<PackageIdentity, &PathBuf>> {
    let mut approved = BTreeMap::new();
    for root in roots {
        validate_directory_path(root, "approved package root")?;
        approved.entry(package_identity(root)).or_insert(root);
    }
    Ok(approved)
}

pub(crate) fn declaration_source(
    scope: PackageSettingsScope,
    index: usize,
    declaration: &Value,
) -> Result<&str> {
    declaration
        .as_str()
        .or_else(|| declaration.get("source").and_then(Value::as_str))
        .filter(|source| !trim_ecmascript_whitespace(source).is_empty())
        .ok_or_else(|| Error::Config(format!("{scope:?} package {index} needs a source")))
}

enum SourcePath {
    Local(PathBuf),
    Excluded(PackageSourceExclusion),
}

fn local_source_path(source: &str, base: &Path, home: Option<&Path>) -> Result<SourcePath> {
    let trimmed = trim_ecmascript_whitespace(source);
    #[cfg(windows)]
    let trimmed = {
        let leading_trimmed = source.trim_start_matches(|character: char| {
            trim_ecmascript_whitespace(character.encode_utf8(&mut [0; 4])).is_empty()
        });
        if windows_namespace(Path::new(leading_trimmed)) {
            // Trailing spaces can be part of a verbatim name.
            leading_trimmed
        } else {
            trimmed
        }
    };
    #[cfg(windows)]
    let windows_source = crate::coding_paths::windows_shell_path(trimmed);
    #[cfg(windows)]
    let source = windows_source.as_str();
    #[cfg(not(windows))]
    let source = trimmed;

    let path = if source.starts_with("file://") {
        pi_rs_file_url::to_file_path(source).map_err(Error::Config)?
    } else if [
        "npm:", "cargo:", "git:", "git@", "github:", "builtin:", "http:", "https:", "ssh:",
    ]
    .iter()
    .any(|prefix| source.starts_with(prefix))
        || source.split_once("://").is_some_and(|(scheme, _)| {
            !(cfg!(windows) && scheme.len() == 1)
                && scheme.starts_with(|character: char| character.is_ascii_alphabetic())
                && scheme
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"+.-".contains(&byte))
        })
    {
        return Ok(SourcePath::Excluded(
            PackageSourceExclusion::UnsupportedSource,
        ));
    } else if source == "~"
        || source.starts_with("~/")
        || (cfg!(windows) && source.starts_with("~\\"))
    {
        let Some(home) = home else {
            return Ok(SourcePath::Excluded(PackageSourceExclusion::HomeRequired));
        };
        if source == "~" {
            home.to_path_buf()
        } else if let Some(home) = lexical_path(home) {
            normalize_filter_home(&home, &source[2..])
        } else {
            return Ok(SourcePath::Excluded(
                PackageSourceExclusion::UnsupportedSource,
            ));
        }
    } else if Path::new(source).is_absolute() {
        // Keep raw namespace spelling before any push or lexical normalization.
        PathBuf::from(source)
    } else if let Some(base) = lexical_path(base) {
        base.join(source)
    } else {
        return Ok(SourcePath::Excluded(
            PackageSourceExclusion::UnsupportedSource,
        ));
    };
    if !path.is_absolute() {
        // Windows drive-relative sources can depend on per-drive cwd.
        return Ok(SourcePath::Excluded(
            PackageSourceExclusion::UnsupportedSource,
        ));
    }
    Ok(SourcePath::Local(path))
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
enum PackageIdentity {
    Lexical(PathBuf),
    Exact(std::ffi::OsString),
}

fn package_identity(path: &Path) -> PackageIdentity {
    match lexical_path(path) {
        Some(ordinary) => PackageIdentity::Lexical(normalize_filter_path(&ordinary)),
        None => PackageIdentity::Exact(path.as_os_str().to_owned()),
    }
}

pub(super) fn lexical_path(path: &Path) -> Option<Cow<'_, Path>> {
    let comparable = comparable_path(path);
    #[cfg(windows)]
    if windows_namespace(path) {
        // Verify that component parsing did not hide raw separator differences.
        let body = path.to_str()?.strip_prefix(r"\\?\")?;
        if body.contains('/') || body.contains(r"\\") || comparable.as_os_str() == path.as_os_str()
        {
            return None;
        }
    }
    Some(comparable)
}

#[cfg(windows)]
fn windows_namespace(path: &Path) -> bool {
    use std::path::{Component, Prefix};

    matches!(
        path.components().next(),
        Some(Component::Prefix(prefix))
            if prefix.kind().is_verbatim() || matches!(prefix.kind(), Prefix::DeviceNS(_))
    )
}
