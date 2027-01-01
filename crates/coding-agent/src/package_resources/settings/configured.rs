use std::collections::{BTreeMap, btree_map::Entry};
use std::path::{Path, PathBuf};

use pi_rs::{Error, Result, trim_ecmascript_whitespace};
use reqwest::Url;
use serde_json::Value;

use crate::package_install::{PackageSource, cli::is_git_commit_prefix, scp_git_source};

use super::{
    ExcludedPackageSource, MAX_PATHS, PackageIdentity, PackageResourceFilters,
    PackageSettingsLayer, PackageSettingsScope, PackageSourceExclusion, SourcePath,
    approved_root_lookup, checked_layers, declaration_source, local_source_path, package_identity,
    validate_directory_path,
};

/// A host-approved exact install source for one scope and declaration spelling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfiguredPackageApproval {
    pub scope: PackageSettingsScope,
    pub configured_source: String,
    pub source: PackageSource,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfiguredPackageTarget {
    /// Inspect an explicitly approved local directory, retaining its original spelling.
    LocalRoot(PathBuf),
    /// Prepare or reuse the exact source in a separately approved installation step.
    Install(PackageSource),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfiguredPackageSlot {
    pub scope: PackageSettingsScope,
    /// Zero-based index in the input settings layer.
    pub index: usize,
    /// Plan-local identity for combining votes across roots. IDs can have gaps.
    pub group: usize,
    pub target: ConfiguredPackageTarget,
    pub filters: PackageResourceFilters,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConfiguredPackagePlan {
    /// Resource precedence order, with project slots before user slots.
    pub slots: Vec<ConfiguredPackageSlot>,
    /// Exclusions in input order, with the project layer first. Shadowed
    /// declarations do not produce slots or exclusions.
    pub excluded: Vec<ExcludedPackageSource>,
}

/// Plan configured local, Git and Cargo packages using only the caller's inputs.
///
/// Passing a project layer explicitly admits its settings. Within a logical
/// package identity, the last project declaration keeps the first project's
/// position. The first user declaration wins unless there is a project delta,
/// in which case all matching user declarations are retained in user order.
/// The project delta targets the first matching user's approved source. When
/// that target is unavailable, other retained slots in the group are excluded
/// so they cannot contribute resources without the project delta.
///
/// Install approvals use the exact configured string and scope, including for
/// aliases in the same logical group. A local approval must name a path with
/// the same lexical identity as the declaration. Without an install approval,
/// local sources use the same approved-root lookup as the local planner. Git
/// approvals must use the configured URL after URL parsing or the exact
/// SCP-style clone spelling, and satisfy any commit pin. Cargo approvals
/// must name the same crate and satisfy any exact version pin. An approval
/// supplies the host's resolution for symbolic Git
/// refs and Cargo ranges. It does not approve tools, network access, resource
/// reads from the installation, or execution.
///
/// Malformed remote sources and missing or mismatched approvals are reported
/// per declaration. Invalid layer paths, missing sources, conflicting approvals
/// for the same key, and invalid filters on authorized slots return an error.
pub fn plan_configured_packages(
    user: PackageSettingsLayer<'_>,
    project: Option<PackageSettingsLayer<'_>>,
    home: Option<&Path>,
    approved_roots: &[PathBuf],
    approved_installs: &[ConfiguredPackageApproval],
) -> Result<ConfiguredPackagePlan> {
    use PackageSettingsScope::Project;
    use PackageSourceExclusion::DeltaBaseUnavailable;

    let layers = checked_layers(user, project, home)?;
    let roots = approved_root_lookup(approved_roots)?;
    let approvals = install_approval_lookup(approved_installs)?;
    let mut plan = ConfiguredPackagePlan::default();
    let mut selected: Vec<(usize, Declaration<'_>)> = Vec::new();
    let mut groups = BTreeMap::new();
    let mut bases = BTreeMap::new();

    for (scope, layer) in layers {
        for (index, value) in layer.packages.iter().enumerate() {
            let raw = declaration_source(scope, index, value)?;
            let source = match parse_source(raw, layer.base, home)? {
                Ok(source) => source,
                Err(reason) => {
                    plan.excluded.push(ExcludedPackageSource {
                        scope,
                        index,
                        reason,
                    });
                    continue;
                }
            };
            let identity = source.identity();
            let declaration = Declaration {
                scope,
                index,
                raw,
                source,
                value,
            };
            match groups.entry(identity) {
                Entry::Vacant(entry) => {
                    let group = selected.len();
                    entry.insert(group);
                    selected.push((group, declaration));
                }
                Entry::Occupied(entry) => {
                    let group = *entry.get();
                    let first = &selected[group].1;
                    if scope == Project {
                        selected[group].1 = declaration;
                    } else if first.scope == Project && first.is_delta() {
                        bases.entry(group).or_insert(selected.len());
                        selected.push((group, declaration));
                    }
                }
            }
        }
    }
    if selected.len() > MAX_PATHS {
        return Err(Error::Config("too many configured packages".into()));
    }

    let targets: Vec<_> = selected
        .iter()
        .map(|(_, declaration)| declaration.target(&roots, &approvals))
        .collect();
    for (position, (group, declaration)) in selected.iter().enumerate() {
        let target = match bases.get(group) {
            Some(&base) if targets[base].is_err() && position != base => Err(DeltaBaseUnavailable),
            Some(&base) if declaration.scope == Project => targets[base].as_ref().map_err(|e| *e),
            _ => targets[position].as_ref().map_err(|e| *e),
        };
        match target {
            Ok(target) => plan.slots.push(ConfiguredPackageSlot {
                scope: declaration.scope,
                index: declaration.index,
                group: *group,
                target: target.to_owned(),
                filters: PackageResourceFilters::from_settings(declaration.value)?,
            }),
            Err(reason) => plan.excluded.push(ExcludedPackageSource {
                scope: declaration.scope,
                index: declaration.index,
                reason,
            }),
        }
    }
    plan.excluded
        .sort_by_key(|entry| (entry.scope, entry.index));
    Ok(plan)
}

type ApprovalLookup<'a> = BTreeMap<(PackageSettingsScope, &'a str), &'a PackageSource>;

fn install_approval_lookup(approvals: &[ConfiguredPackageApproval]) -> Result<ApprovalLookup<'_>> {
    let mut lookup = BTreeMap::new();
    for approval in approvals {
        let key = (approval.scope, approval.configured_source.as_str());
        match lookup.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(&approval.source);
            }
            Entry::Occupied(entry) if *entry.get() != &approval.source => {
                return Err(Error::Config(
                    "conflicting package install approvals".into(),
                ));
            }
            Entry::Occupied(_) => {}
        }
    }
    Ok(lookup)
}

struct Declaration<'a> {
    scope: PackageSettingsScope,
    index: usize,
    raw: &'a str,
    source: ConfiguredSource<'a>,
    value: &'a Value,
}

impl Declaration<'_> {
    fn is_delta(&self) -> bool {
        self.value.get("autoload") == Some(&Value::Bool(false))
    }

    fn target(
        &self,
        roots: &BTreeMap<PackageIdentity, &PathBuf>,
        approvals: &ApprovalLookup<'_>,
    ) -> std::result::Result<ConfiguredPackageTarget, PackageSourceExclusion> {
        use PackageSourceExclusion::{InstallApprovalMismatch, UnapprovedInstall, UnapprovedRoot};

        match (approvals.get(&(self.scope, self.raw)), &self.source) {
            (Some(approval), source) => source
                .approved_source(approval)
                .map(ConfiguredPackageTarget::Install)
                .ok_or(InstallApprovalMismatch),
            (None, ConfiguredSource::Local(identity)) => roots
                .get(identity)
                .map(|&root| ConfiguredPackageTarget::LocalRoot(root.clone()))
                .ok_or(UnapprovedRoot),
            (None, _) => Err(UnapprovedInstall),
        }
    }
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
enum Identity<'a> {
    Local(PackageIdentity),
    Git(String, Option<u16>, String),
    GitAbsoluteScp(String, String),
    GitFile(String),
    Cargo(&'a str),
}

impl Identity<'_> {
    fn git(host: &str, port: Option<u16>, path: &str) -> Self {
        let path = path.trim_matches('/');
        let path = path.strip_suffix(".git").unwrap_or(path);
        Self::Git(host.to_ascii_lowercase(), port, path.to_owned())
    }
}

enum ConfiguredSource<'a> {
    Local(PackageIdentity),
    Git {
        url: Url,
        reference: Option<&'a str>,
    },
    GitScp {
        repository: &'a str,
        host: &'a str,
        path: &'a str,
        reference: Option<&'a str>,
    },
    Cargo {
        name: &'a str,
        selector: Option<&'a str>,
    },
}

impl<'a> ConfiguredSource<'a> {
    fn identity(&self) -> Identity<'a> {
        match self {
            Self::Local(path) => Identity::Local(path.clone()),
            Self::Git { url, .. } => match url.host_str() {
                Some(host) if url.scheme() != "file" => {
                    let port = url.port().filter(|port| {
                        !matches!((url.scheme(), port), ("ssh", 22) | ("git", 9418))
                    });
                    Identity::git(host, port, url.path())
                }
                _ => Identity::GitFile(url.to_string()),
            },
            Self::GitScp { host, path, .. } if path.starts_with('/') => {
                // An absolute SSH path can name a different checkout from the
                // same path relative to the remote user's home.
                Identity::GitAbsoluteScp(host.to_ascii_lowercase(), (*path).to_owned())
            }
            Self::GitScp { host, path, .. } => Identity::git(host, None, path),
            Self::Cargo { name, .. } => Identity::Cargo(name),
        }
    }

    fn approved_source(&self, approval: &PackageSource) -> Option<PackageSource> {
        match (self, approval) {
            (Self::Local(identity), PackageSource::Local(path))
                if validate_directory_path(path, "approved local install source").is_ok()
                    && package_identity(path) == *identity =>
            {
                Some(approval.clone())
            }
            (
                Self::Git { url, reference },
                PackageSource::Git {
                    url: approved,
                    commit,
                },
            ) if valid_git_url(approved).as_ref() == Some(url) => {
                approved_git_source(url.as_str(), *reference, commit)
            }
            (
                Self::GitScp {
                    repository,
                    reference,
                    ..
                },
                PackageSource::Git {
                    url: approved,
                    commit,
                },
            ) if *repository == approved.as_str() => {
                approved_git_source(repository, *reference, commit)
            }
            (
                Self::Cargo { name, selector },
                PackageSource::Registry {
                    name: approved,
                    version,
                },
            ) if *name == approved && is_exact_cargo_version(version) => {
                let pin = selector
                    .map(|selector| selector.strip_prefix('=').unwrap_or(selector).trim())
                    .filter(|selector| is_exact_cargo_version(selector));
                pin.is_none_or(|pin| pin == version)
                    .then(|| approval.clone())
            }
            _ => None,
        }
    }
}

fn approved_git_source(url: &str, reference: Option<&str>, commit: &str) -> Option<PackageSource> {
    if !matches!(commit.len(), 40 | 64) || !is_git_commit_prefix(commit) {
        return None;
    }
    let commit = commit.to_ascii_lowercase();
    if let Some(pin) = reference.filter(|pin| is_git_commit_prefix(pin)) {
        let pin = pin.to_ascii_lowercase();
        let matches = match pin.len() {
            40 | 64 => commit == pin,
            _ => commit.starts_with(&pin),
        };
        if !matches {
            return None;
        }
    }
    Some(PackageSource::Git {
        url: url.to_owned(),
        commit,
    })
}

fn parse_source<'a>(
    raw: &'a str,
    base: &Path,
    home: Option<&Path>,
) -> Result<std::result::Result<ConfiguredSource<'a>, PackageSourceExclusion>> {
    use PackageSourceExclusion::InvalidInstallSource;
    let trimmed = trim_ecmascript_whitespace(raw);
    if let Some(specification) = trimmed.strip_prefix("cargo:") {
        let specification = specification.trim();
        let (name, selector) = match specification.split_once('@') {
            Some((name, selector)) => (name, Some(selector.trim())),
            None => (specification, None),
        };
        let valid = name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            && selector.is_none_or(|selector| {
                !selector.is_empty()
                    && !selector.contains('@')
                    && !selector.contains(char::is_control)
            });
        return Ok(valid
            .then_some(ConfiguredSource::Cargo { name, selector })
            .ok_or(InvalidInstallSource));
    }
    if let Some(git) = trimmed.strip_prefix("git:").map(str::trim).or_else(|| {
        ["https://", "http://", "ssh://", "git://", "git@"]
            .iter()
            .any(|prefix| trimmed.starts_with(prefix))
            .then_some(trimmed)
    }) {
        return Ok(parse_git(git).ok_or(InvalidInstallSource));
    }
    Ok(match local_source_path(raw, base, home)? {
        SourcePath::Local(path) => Ok(ConfiguredSource::Local(package_identity(&path))),
        SourcePath::Excluded(reason) => Err(reason),
    })
}

fn parse_git(source: &str) -> Option<ConfiguredSource<'_>> {
    let scp = source.strip_prefix("git@");
    let (repository, reference) = match source.split_once('#') {
        Some((repository, reference)) => (repository, Some(reference)),
        None => {
            let path_start = if let Some(scp) = scp {
                // Locate the repository before validating its spelling without the ref.
                let separator = if scp.starts_with('[') {
                    scp.find("]:")? + 1
                } else {
                    scp.find(':')?
                };
                "git@".len() + separator + 1
            } else if let Some((scheme, rest)) = source.split_once("://") {
                scheme.len() + 3 + rest.find('/').unwrap_or(rest.len())
            } else {
                source.find('/')?
            };
            let path = &source[path_start..];
            match path.split_once('@') {
                Some((repository_path, reference)) => {
                    if scp.is_none() && reference.contains('@') {
                        return None;
                    }
                    (
                        &source[..path_start + repository_path.len()],
                        Some(reference),
                    )
                }
                None => (source, None),
            }
        }
    };
    if reference.is_some_and(|reference| {
        reference.is_empty() || reference.contains(|ch: char| ch.is_whitespace() || ch.is_control())
    }) {
        return None;
    }
    if scp.is_some() {
        let (host, path) = scp_git_source(repository)?;
        return Some(ConfiguredSource::GitScp {
            repository,
            host,
            path,
            reference,
        });
    }
    let url = if repository.contains("://") {
        valid_git_url(repository)?
    } else {
        valid_git_url(&format!("https://{repository}"))?
    };
    Some(ConfiguredSource::Git { url, reference })
}

fn valid_git_url(raw: &str) -> Option<Url> {
    if raw.contains(|ch: char| ch.is_control() || ch.is_whitespace()) {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    if !matches!(url.scheme(), "https" | "http" | "file" | "ssh" | "git")
        || url.fragment().is_some()
        || url.query().is_some()
        || url.password().is_some()
        || (url.scheme() != "ssh" && !url.username().is_empty())
        || url.path().trim_matches('/').is_empty()
        || if url.scheme() == "file" {
            url.to_file_path().is_err()
        } else {
            url.host_str().is_none()
        }
    {
        return None;
    }
    Some(url)
}

fn is_exact_cargo_version(version: &str) -> bool {
    let (version, build) = version
        .split_once('+')
        .map_or((version, None), |(version, build)| (version, Some(build)));
    let (core, pre) = version
        .split_once('-')
        .map_or((version, None), |(core, pre)| (core, Some(pre)));
    let numeric = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    let leading_zero = |part: &str| part.len() > 1 && part.starts_with('0');
    let identifier = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    };
    core.split('.').count() == 3
        && core
            .split('.')
            .all(|part| numeric(part) && !leading_zero(part) && part.parse::<u64>().is_ok())
        && pre.is_none_or(|pre| {
            pre.split('.')
                .all(|part| identifier(part) && (!numeric(part) || !leading_zero(part)))
        })
        && build.is_none_or(|build| build.split('.').all(identifier))
}

#[cfg(test)]
mod tests {
    use super::*;
    use PackageSettingsScope::{Project, User};
    use PackageSourceExclusion::{
        DeltaBaseUnavailable, HomeRequired, InstallApprovalMismatch, InvalidInstallSource,
        UnapprovedInstall, UnapprovedRoot, UnsupportedSource,
    };
    use serde_json::json;

    const COMMIT_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const COMMIT_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const HTTPS: &str = "https://example.invalid/Team/pkg.git";
    const SSH: &str = "ssh://git@example.invalid/Team/pkg";

    fn git(url: &str, commit: &str) -> PackageSource {
        PackageSource::Git {
            url: url.into(),
            commit: commit.into(),
        }
    }

    fn cargo(name: &str, version: &str) -> PackageSource {
        PackageSource::Registry {
            name: name.into(),
            version: version.into(),
        }
    }

    fn approval(
        scope: PackageSettingsScope,
        configured: &str,
        source: PackageSource,
    ) -> ConfiguredPackageApproval {
        ConfiguredPackageApproval {
            scope,
            configured_source: configured.into(),
            source,
        }
    }

    fn plan(
        user: &[Value],
        project: Option<&[Value]>,
        roots: &[PathBuf],
        installs: &[ConfiguredPackageApproval],
    ) -> ConfiguredPackagePlan {
        let base = if cfg!(windows) {
            "C:/fixture"
        } else {
            "/fixture"
        };
        plan_configured_packages(
            PackageSettingsLayer {
                base: &Path::new(base).join("user"),
                packages: user,
            },
            project.map(|packages| PackageSettingsLayer {
                base: Path::new(base),
                packages,
            }),
            None,
            roots,
            installs,
        )
        .unwrap()
    }

    #[test]
    fn mixed_plan_binds_delta_to_first_user_target_and_preserves_precedence() {
        let first_git = format!("git:{HTTPS}#{COMMIT_A}");
        let later_git = format!("{HTTPS}@{COMMIT_B}");
        let delta_git = format!("{SSH}#ignored-project-ref");
        let user = [
            json!(first_git),
            json!("cargo:tool@1.0.0"),
            json!(later_git),
            json!("../local"),
        ];
        let project = [
            json!({"source":"cargo:tool@1.0.0","prompts":false}),
            json!({"source":delta_git,"autoload":false,"prompts":["-prompts/drop.md"]}),
            json!("cargo:tool@2.0.0"),
        ];
        let root = if cfg!(windows) {
            "C:/fixture/./local"
        } else {
            "/fixture/./local"
        };
        let approvals = [
            approval(User, &first_git, git(HTTPS, COMMIT_A)),
            approval(User, &later_git, git(HTTPS, COMMIT_B)),
            approval(Project, "cargo:tool@2.0.0", cargo("tool", "2.0.0")),
        ];
        let plan = plan(&user, Some(&project), &[root.into()], &approvals);
        assert!(plan.excluded.is_empty());
        let actual: Vec<_> = plan
            .slots
            .iter()
            .map(|slot| (slot.scope, slot.index, &slot.target))
            .collect();
        assert_eq!(
            actual,
            [
                (
                    Project,
                    2,
                    &ConfiguredPackageTarget::Install(cargo("tool", "2.0.0"))
                ),
                (
                    Project,
                    1,
                    &ConfiguredPackageTarget::Install(git(HTTPS, COMMIT_A))
                ),
                (
                    User,
                    0,
                    &ConfiguredPackageTarget::Install(git(HTTPS, COMMIT_A))
                ),
                (
                    User,
                    2,
                    &ConfiguredPackageTarget::Install(git(HTTPS, COMMIT_B))
                ),
                (User, 3, &ConfiguredPackageTarget::LocalRoot(root.into())),
            ]
        );
        assert_eq!(plan.slots[1].group, plan.slots[2].group);
        assert_eq!(plan.slots[1].group, plan.slots[3].group);
        assert_ne!(plan.slots[0].group, plan.slots[1].group);
        assert_ne!(plan.slots[3].group, plan.slots[4].group);
        assert!(!plan.slots[1].filters.autoload);
        assert_eq!(
            plan.slots[1].filters.prompts,
            Some(vec!["-prompts/drop.md".into()])
        );
        let ConfiguredPackageTarget::LocalRoot(path) = &plan.slots[4].target else {
            panic!("expected a local root");
        };
        assert_eq!(path.as_os_str(), std::ffi::OsStr::new(root));
    }

    #[test]
    fn shadowing_and_denied_delta_base_do_not_adopt_a_different_target() {
        let user = [
            json!("cargo:shadowed@1.0.0"),
            json!("cargo:delta@1.0.0"),
            json!("cargo:delta@2.0.0"),
            json!("cargo:independent"),
        ];
        let project = [
            json!("cargo:shadowed@2.0.0"),
            json!({"source":"cargo:delta@3.0.0","autoload":false,"skills":["-skills/drop"]}),
        ];
        let approvals = [
            approval(User, "cargo:shadowed@1.0.0", cargo("shadowed", "1.0.0")),
            approval(User, "cargo:delta@2.0.0", cargo("delta", "2.0.0")),
            approval(Project, "cargo:delta@3.0.0", cargo("delta", "3.0.0")),
            approval(User, "cargo:independent", cargo("independent", "3.1.0")),
        ];
        let with_project = plan(&user, Some(&project), &[], &approvals);
        assert_eq!(with_project.slots.len(), 1);
        assert_eq!(with_project.slots[0].index, 3);
        let actual: Vec<_> = with_project
            .excluded
            .iter()
            .map(|e| (e.scope, e.index, e.reason))
            .collect();
        assert_eq!(
            actual,
            [
                (Project, 0, UnapprovedInstall),
                (Project, 1, DeltaBaseUnavailable),
                (User, 1, UnapprovedInstall),
                (User, 2, DeltaBaseUnavailable),
            ]
        );

        let user_only = plan(&user, None, &[], &approvals);
        assert_eq!(
            user_only
                .slots
                .iter()
                .map(|slot| slot.index)
                .collect::<Vec<_>>(),
            [0, 3]
        );
        assert_eq!(user_only.excluded.len(), 1);
        assert_eq!(user_only.excluded[0].index, 1);
    }

    #[test]
    fn approvals_are_exact_across_scopes_transports_and_pins() {
        let git_pin = format!("{HTTPS}#{COMMIT_A}");
        let different_pin = format!("https://example.invalid/Team/other@{COMMIT_A}");
        let short_pin = "git:example.invalid/Team/short@BBBBBBB";
        let user = [
            json!(git_pin),
            json!(different_pin),
            json!(short_pin),
            json!("cargo:exact@=1.0.0"),
            json!("cargo:scope"),
            json!("cargo:wrong-crate"),
            json!("cargo:range@^2"),
            json!("cargo:bad-version"),
            json!("git:https://user:pass@example.invalid/Team/unsafe"),
            json!(format!(" {HTTPS} ")),
        ];
        let approvals = [
            approval(User, &git_pin, git(SSH, COMMIT_A)),
            approval(
                User,
                &different_pin,
                git("https://example.invalid/Team/other", COMMIT_B),
            ),
            approval(
                User,
                short_pin,
                git("https://example.invalid/Team/short", COMMIT_B),
            ),
            approval(User, "cargo:exact@=1.0.0", cargo("exact", "2.0.0")),
            approval(Project, "cargo:scope", cargo("scope", "1.0.0")),
            approval(User, "cargo:wrong-crate", cargo("another-crate", "1.0.0")),
            approval(User, "cargo:range@^2", cargo("range", "2.1.0")),
            approval(User, "cargo:bad-version", cargo("bad-version", "1.0.0-")),
            approval(User, HTTPS, git(HTTPS, COMMIT_A)),
        ];
        let result = plan(&user, None, &[], &approvals);
        assert_eq!(
            result
                .slots
                .iter()
                .map(|slot| slot.index)
                .collect::<Vec<_>>(),
            [2, 6]
        );
        assert_eq!(
            result.slots[0].target,
            ConfiguredPackageTarget::Install(git("https://example.invalid/Team/short", COMMIT_B)),
        );
        let actual: Vec<_> = result
            .excluded
            .iter()
            .map(|e| (e.index, e.reason))
            .collect();
        assert_eq!(
            actual,
            [
                (0, InstallApprovalMismatch),
                (1, InstallApprovalMismatch),
                (3, InstallApprovalMismatch),
                (4, UnapprovedInstall),
                (5, InstallApprovalMismatch),
                (7, InstallApprovalMismatch),
                (8, InvalidInstallSource),
                // Index 9 is shadowed by the first Git declaration. Its approval is never borrowed.
            ]
        );
    }

    #[test]
    fn scp_git_approvals_preserve_clone_spelling_and_require_the_approved_pin() {
        const REPOSITORY: &str = "git@Example.invalid:team/pkg.git";
        for declared in [
            format!("git:{REPOSITORY}"),
            format!("git:{REPOSITORY}@main"),
            format!("git:{REPOSITORY}@release@next"),
            format!("git:{REPOSITORY}@AAAAAAA"),
            format!("git:{REPOSITORY}#{COMMIT_A}"),
        ] {
            let result = plan(
                &[json!(declared)],
                None,
                &[],
                &[approval(User, &declared, git(REPOSITORY, COMMIT_A))],
            );
            assert!(result.excluded.is_empty());
            assert_eq!(
                result.slots[0].target,
                ConfiguredPackageTarget::Install(git(REPOSITORY, COMMIT_A))
            );
        }

        let declared = format!("git:{REPOSITORY}@{COMMIT_A}");
        for source in [
            git("ssh://git@Example.invalid/team/pkg.git", COMMIT_A),
            git("git@Example.invalid:/team/pkg.git", COMMIT_A),
            git(REPOSITORY, COMMIT_B),
        ] {
            let result = plan(
                &[json!(declared)],
                None,
                &[],
                &[approval(User, &declared, source)],
            );
            assert!(result.slots.is_empty());
            assert_eq!(result.excluded[0].reason, InstallApprovalMismatch);
        }
    }

    #[test]
    fn absolute_scp_project_delta_does_not_capture_a_home_relative_package() {
        const RELATIVE: &str = "git@example.invalid:srv/git/tools.git";
        const ABSOLUTE: &str = "git@example.invalid:/srv/git/tools.git";
        let relative = format!("git:{RELATIVE}");
        let absolute = format!("git:{ABSOLUTE}");
        let approvals = [
            approval(User, &relative, git(RELATIVE, COMMIT_A)),
            approval(Project, &absolute, git(ABSOLUTE, COMMIT_B)),
        ];
        let result = plan(
            &[json!(relative)],
            Some(&[json!({
                "source": absolute,
                "autoload": false,
                "prompts": ["-prompts/example.md"],
            })]),
            &[],
            &approvals,
        );
        assert!(result.excluded.is_empty());
        assert_eq!(result.slots.len(), 2);
        assert_ne!(result.slots[0].group, result.slots[1].group);
        assert_eq!(
            result.slots[0].target,
            ConfiguredPackageTarget::Install(git(ABSOLUTE, COMMIT_B))
        );
        assert_eq!(
            result.slots[1].target,
            ConfiguredPackageTarget::Install(git(RELATIVE, COMMIT_A))
        );
    }

    #[test]
    fn scp_git_shadows_a_user_url_and_shares_its_identity_for_project_deltas() {
        const SCP: &str = "git:git@example.invalid:team/pkg@main";
        const REPOSITORY: &str = "git@example.invalid:team/pkg";
        const URL: &str = "https://example.invalid/team/pkg.git";
        let user_url = approval(User, URL, git(URL, COMMIT_B));
        let project = [json!(SCP)];
        let user = [json!(URL)];
        let unapproved = plan(&user, Some(&project), &[], std::slice::from_ref(&user_url));
        assert!(unapproved.slots.is_empty());
        assert_eq!(
            unapproved.excluded,
            [ExcludedPackageSource {
                scope: Project,
                index: 0,
                reason: UnapprovedInstall,
            }]
        );

        let approved = plan(
            &user,
            Some(&project),
            &[],
            &[
                user_url.clone(),
                approval(Project, SCP, git(REPOSITORY, COMMIT_A)),
            ],
        );
        assert!(approved.excluded.is_empty());
        assert_eq!(approved.slots.len(), 1);
        assert_eq!(approved.slots[0].scope, Project);
        assert_eq!(
            approved.slots[0].target,
            ConfiguredPackageTarget::Install(git(REPOSITORY, COMMIT_A))
        );

        for (project_source, user_source, user_approval) in [
            (SCP, URL, user_url),
            (URL, SCP, approval(User, SCP, git(REPOSITORY, COMMIT_A))),
        ] {
            let target = ConfiguredPackageTarget::Install(user_approval.source.clone());
            let result = plan(
                &[json!(user_source)],
                Some(&[json!({
                    "source": project_source,
                    "autoload": false,
                    "extensions": ["-demo"]
                })]),
                &[],
                &[user_approval],
            );
            assert!(result.excluded.is_empty());
            assert_eq!(result.slots.len(), 2);
            assert_eq!(result.slots[0].scope, Project);
            assert_eq!(result.slots[1].scope, User);
            assert_eq!(result.slots[0].group, result.slots[1].group);
            assert_eq!(result.slots[0].target, target);
            assert_eq!(result.slots[1].target, target);
            assert!(!result.slots[0].filters.autoload);
            assert_eq!(
                result.slots[0].filters.extensions,
                Some(vec!["-demo".into()])
            );
        }
    }

    #[test]
    fn standalone_delta_and_mixed_exclusions_remain_usable() {
        let user = [
            json!("~/private"),
            json!("npm:example"),
            json!("unapproved"),
        ];
        let project = [
            json!({"source":"cargo:standalone","autoload":false,"extensions":["+demo"]}),
            json!(" cargo:spelling "),
            json!("cargo:malformed@"),
        ];
        let approvals = [
            approval(Project, "cargo:standalone", cargo("standalone", "1.2.3")),
            approval(Project, "cargo:spelling", cargo("spelling", "1.2.3")),
        ];
        let result = plan(&user, Some(&project), &[], &approvals);
        assert_eq!(result.slots.len(), 1);
        assert_eq!(result.slots[0].index, 0);
        assert_eq!(
            result.slots[0].filters.extensions,
            Some(vec!["+demo".into()])
        );
        assert!(!result.slots[0].filters.autoload);
        let actual: Vec<_> = result
            .excluded
            .iter()
            .map(|e| (e.scope, e.index, e.reason))
            .collect();
        assert_eq!(
            actual,
            [
                (Project, 1, UnapprovedInstall),
                (Project, 2, InvalidInstallSource),
                (User, 0, HomeRequired),
                (User, 1, UnsupportedSource),
                (User, 2, UnapprovedRoot),
            ]
        );
    }

    #[test]
    fn local_install_requires_exact_scoped_opt_in_and_preserves_approved_path() {
        let user = [json!("../local")];
        let approved = if cfg!(windows) {
            "C:/fixture/./local"
        } else {
            "/fixture/./local"
        };
        let wrong_case = if cfg!(windows) {
            "C:/fixture/Local"
        } else {
            "/fixture/Local"
        };
        let install = PackageSource::Local(approved.into());
        let roots = [PathBuf::from(approved)];

        let result = plan(
            &user,
            None,
            &roots,
            &[approval(Project, "../local", install.clone())],
        );
        assert_eq!(
            result.slots[0].target,
            ConfiguredPackageTarget::LocalRoot(approved.into())
        );

        let result = plan(
            &user,
            None,
            &[],
            &[approval(User, "../local", install.clone())],
        );
        let ConfiguredPackageTarget::Install(PackageSource::Local(path)) = &result.slots[0].target
        else {
            panic!("expected an approved local install");
        };
        assert_eq!(path.as_os_str(), std::ffi::OsStr::new(approved));

        for mismatched in [
            PackageSource::Local(wrong_case.into()),
            PackageSource::Local(PathBuf::from(approved).join("../local")),
            cargo("local", "1.0.0"),
        ] {
            let result = plan(
                &user,
                None,
                &roots,
                &[approval(User, "../local", mismatched)],
            );
            assert!(result.slots.is_empty());
            assert_eq!(result.excluded[0].reason, InstallApprovalMismatch);
        }
    }
}
