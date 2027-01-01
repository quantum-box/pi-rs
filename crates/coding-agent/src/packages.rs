//! Native Rust package installation and resource discovery.
use pi_rs_coding_agent::package_filter::{
    self, ResourceLocation, normalize_filter_home, normalize_filter_path,
};
use pi_rs_coding_agent::package_install::cli::{
    self as package_install, InstallSource, PreparedPackage, Runner, display_configured_source,
    display_source, is_git_commit_prefix, key, resolve_git_commit,
};
#[cfg(test)]
use pi_rs_coding_agent::package_install::cli::{
    package_command_failed, run, snapshot_registry_source,
};
use pi_rs_coding_agent::package_manifest::parse_manifest_object;
use pi_rs_coding_agent::package_manifest::read_optional_manifest;
#[cfg(all(test, unix))]
use pi_rs_coding_agent::package_manifest::read_optional_manifest_after_probe;
pub(crate) use pi_rs_coding_agent::package_manifest::validate_patterns;
#[cfg(test)]
use pi_rs_coding_agent::package_manifest::{
    MAX_PACKAGE_MANIFEST_BYTES, read_optional_pi_package_json,
};
use pi_rs_coding_agent::package_manifest::{
    extension_stem_matches, has_resource_fields, literal_theme_path, local_startup_manifest,
    manifest_pi, order_manifest_extensions, resource_patterns, select_resource_with,
    select_resource_with_includes, validate_resource_patterns,
};
use pi_rs_coding_agent::package_pattern::{
    has_extglob, has_path_glob, is_literal_theme_source, strip_theme_prefix,
};
use pi_rs_coding_agent::process_cleanup::Children;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::process::Stdio;
#[cfg(test)]
use std::time::Duration;

use clap::Subcommand;
use pi_rs::{
    Error, ExtensionPackageOrigin, ExtensionPackageScope, Result, trim_ecmascript_whitespace,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Cli, config, output};

#[path = "package_config.rs"]
pub(super) mod package_config;
#[path = "package_diagnostic.rs"]
mod package_diagnostic;

#[path = "package_update_notice.rs"]
pub(crate) mod package_update_notice;

#[derive(Clone, Subcommand)]
pub enum PackageCommand {
    Install {
        source: String,
        #[arg(short = 'l', long)]
        local: bool,
    },
    #[command(visible_alias = "uninstall")]
    Remove {
        source: String,
        #[arg(short = 'l', long)]
        local: bool,
    },
    Update {
        source: Option<String>,
        /// Reconcile every configured native package.
        #[arg(long = "extensions", conflicts_with = "source")]
        update_extensions: bool,
        /// Refresh the OpenRouter model catalog only.
        #[arg(
            long = "update-models",
            hide = true,
            conflicts_with_all = ["source", "update_extensions", "extensions"],
            overrides_with = "update_models"
        )]
        update_models: bool,
        #[arg(
            long,
            hide = true,
            requires = "update_models",
            overrides_with = "force"
        )]
        force: bool,
    },
    List,
    InitExtension {
        path: PathBuf,
        #[arg(long)]
        dev_path: Option<PathBuf>,
    },
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct PackageResources {
    #[serde(default)]
    pub extensions: Vec<PathBuf>,
    #[serde(skip)]
    pub extension_packages: Vec<(Vec<PathBuf>, ExtensionPackage)>,
    #[serde(skip)]
    pub(super) extension_command_origins: BTreeMap<PathBuf, PackageCommandOrigin>,
    #[serde(default)]
    pub skills: Vec<PathBuf>,
    #[serde(default)]
    pub prompts: Vec<PathBuf>,
    #[serde(default)]
    pub themes: Vec<PathBuf>,
}
/// Source spelling of an enabled executable, before resolving package symlinks.
#[derive(Clone)]
pub(super) struct PackageCommandOrigin {
    pub spelling: PathBuf,
    pub origin: ExtensionPackageOrigin,
}

/// Package provenance for extensions selected by the native package resolver.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ExtensionPackage {
    pub key: String,
    pub root: PathBuf,
    pub source: String,
    pub version: String,
}

impl ExtensionPackage {
    pub fn changelog(&self) -> Option<(String, String)> {
        let root = self.root.canonicalize().ok()?;
        let (manifest, _) = local_startup_manifest(&root).ok()?;
        let pi = manifest_pi(&manifest).ok()?;
        let relative = Path::new(pi["changelogPath"].as_str().unwrap_or("CHANGELOG.md"));
        if relative.as_os_str().is_empty() || relative.is_absolute() {
            return None;
        }
        let path = root.join(relative).canonicalize().ok()?;
        let relative = path.strip_prefix(&root).ok()?.to_str()?;
        if relative.is_empty() {
            return None;
        }
        let bytes = read_optional_manifest(&root, relative).ok()??;
        let notes = String::from_utf8(bytes).ok()?;
        let name = manifest["name"]
            .as_str()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .unwrap_or(&self.source);
        // A display name occupies one line in either rendering mode.
        let name = name.split_whitespace().collect::<Vec<_>>().join(" ");
        Some((name, notes))
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Installed {
    source: String,
    root: PathBuf,
    version: Option<String>,
    resources: PackageResources,
}
struct Declaration {
    source: String,
    local_spelling: Option<PathBuf>,
    value: Value,
    inherited: Option<Value>,
    transient: bool,
    scope_order: u8,
}

pub async fn command(args: &Cli, command: PackageCommand) -> Result<()> {
    match command {
        PackageCommand::Install { source, local } => {
            let source = normalize(&source, &args.workspace)?;
            install(&source, args.offline, None).await?;
            let settings = if local {
                args.project_directory().join(".pi/settings.json")
            } else {
                config::agent_dir().join("settings.json")
            };
            config::update_object(&settings, |document| {
                let packages = document
                    .entry("packages")
                    .or_insert_with(|| json!([]))
                    .as_array_mut()
                    .ok_or_else(|| Error::Config("packages must be an array".into()))?;
                let base = settings.parent().expect("settings directory");
                let mut entry = packages
                    .iter()
                    .rev()
                    .find(|entry| matches_source(entry, &source, base))
                    .cloned()
                    .unwrap_or_else(|| json!(source));
                if entry.is_object() {
                    entry["source"] = json!(source);
                } else {
                    entry = json!(source);
                }
                let mut replacement = Some(entry);
                packages.retain_mut(|entry| {
                    if !matches_source(entry, &source, base) {
                        return true;
                    }
                    // Keep the first position and the last declaration's filters
                    // when collapsing duplicate sources.
                    if let Some(updated) = replacement.take() {
                        *entry = updated;
                        true
                    } else {
                        false
                    }
                });
                if let Some(entry) = replacement {
                    packages.push(entry);
                }
                Ok(())
            })?;
            output(json!({"type":"package_installed","source":display_source(&source)}));
        }
        PackageCommand::Remove { source, local } => {
            let target = normalize(&source, &args.workspace)?;
            let settings = if local {
                args.project_directory().join(".pi/settings.json")
            } else {
                config::agent_dir().join("settings.json")
            };
            config::update_object(&settings, |document| {
                let Some(packages) = document.get_mut("packages").and_then(Value::as_array_mut)
                else {
                    return Err(Error::Config("package is not configured".into()));
                };
                let previous = packages.len();
                let base = settings.parent().expect("settings directory");
                packages.retain(|entry| !matches_source(entry, &target, base));
                if packages.len() == previous {
                    return Err(Error::Config(
                        "package is not configured in this scope".into(),
                    ));
                }
                Ok(())
            })?;
            output(json!({"type":"package_removed","source":display_source(&target)}));
        }
        PackageCommand::Update {
            update_models: true,
            ..
        } => {
            if !args.offline {
                super::openrouter_catalog::update(args).await?;
                output(json!({"type":"model_catalogs_refreshed"}));
            }
        }
        PackageCommand::Update { source, .. } => {
            let requested = source
                .map(|source| normalize(&source, &args.workspace))
                .transpose()?;
            let sources = configured_update_sources(args)?;
            if let Some(source) = &requested
                && !sources
                    .iter()
                    .any(|entry| source_identity(entry) == source_identity(source))
            {
                return Err(Error::Config("package is not configured".into()));
            }
            // Like Pi, offline update validates the requested source but performs no work.
            if args.offline {
                return Ok(());
            }
            for source in sources {
                if requested
                    .as_ref()
                    .is_none_or(|requested| source_identity(requested) == source_identity(&source))
                {
                    install(&source, args.offline, None).await?;
                    output(json!({"type":"package_updated","source":display_source(&source)}));
                }
            }
        }
        PackageCommand::List => {
            let index = index()?;
            for (declaration, filtered) in configured_packages(args)? {
                let installed = index
                    .get(&key(&declaration.source))
                    .cloned()
                    .map(serde_json::from_value::<Installed>)
                    .transpose()?;
                output(
                    json!({"type":"package","source":display_source(&declaration.source),"scope":if declaration.scope_order == 1 { "user" } else { "project" },"filtered":filtered,"installed":installed.is_some(),"version":installed.as_ref().and_then(|package| package.version.as_ref()),"root":installed.map(|package| package.root)}),
                );
            }
        }
        PackageCommand::InitExtension { path, dev_path } => scaffold(&path, dev_path.as_deref())?,
    }
    Ok(())
}

pub async fn prepare(args: &Cli) -> Result<()> {
    prepare_packages(args, None, Preparation::Terminal).await
}

pub(super) async fn prepare_with_cleanup(args: &Cli, cleanup: Option<&Children>) -> Result<()> {
    let mode = if args.terminal_managed_worker {
        Preparation::Terminal
    } else {
        Preparation::NonInteractive
    };
    prepare_packages(args, cleanup, mode).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Preparation {
    Terminal,
    NonInteractive,
    TrustGranted,
}

pub(super) async fn prepare_packages(
    args: &Cli,
    cleanup: Option<&Children>,
    mode: Preparation,
) -> Result<()> {
    args.verify_project_workspace()?;
    let mut installed = index()?;
    let mut plan = resource_declarations(args, false)?;
    // A transition to a trusted project releases configured packages.
    // Explicit -e inputs were already prepared and must not be installed twice.
    if mode != Preparation::TrustGranted {
        plan.extend(resource_declarations(args, true)?);
    }
    for declaration in plan {
        args.verify_project_workspace()?;
        let is_remote = remote(&declaration.source);
        let cached = if is_remote {
            installed.contains_key(&key(&declaration.source))
        } else {
            installed
                .get(&key(&declaration.source))
                .is_some_and(|value| {
                    serde_json::from_value::<Installed>(value.clone())
                        .map(|package| local_source_matches_cache(&package))
                        .unwrap_or(true)
                })
        };
        if args.offline && is_remote {
            if !cached {
                eprintln!(
                    "Package {}: skipped in offline mode",
                    display_source(&declaration.source)
                );
            }
            continue;
        }
        if declaration.transient
            && cached
            && let Some(value) = installed.get(&key(&declaration.source))
            && cached_git_pin_matches(&declaration.source, value, cleanup).await
        {
            continue;
        }
        if declaration.transient || !cached {
            let restricted = declaration.scope_order == 1 && !args.trusted;
            let restrict_builds = restricted && mode != Preparation::NonInteractive;
            // Cargo can read ambient workspace config and transitively build
            // local dependencies. The terminal trust gate defers automatic builds.
            if is_remote && restrict_builds {
                continue;
            }
            eprintln!(
                "Preparing native package {}",
                display_source(&declaration.source)
            );
            match install_with_registrations(
                &declaration.source,
                args.offline,
                cleanup,
                Some(args),
                restricted,
                restrict_builds,
            )
            .await
            {
                Ok(Some(package)) => {
                    installed.insert(key(&declaration.source), serde_json::to_value(package)?);
                }
                Ok(None) => {
                    let error = deferred_preflight_package();
                    if cleanup.is_some() {
                        return Err(error);
                    }
                    eprintln!("Package {}: {error}", display_source(&declaration.source));
                }
                // Standalone share requires a complete runtime. Keep strict
                // validation for explicitly requested native files and directories.
                Err(error)
                    if cleanup.is_some() || (!is_remote && declaration.transient && !cached) =>
                {
                    return Err(error);
                }
                Err(error) => eprintln!("Package {}: {error}", display_source(&declaration.source)),
            }
        }
    }
    args.verify_project_workspace()?;
    Ok(())
}

pub fn resources(args: &Cli) -> Result<PackageResources> {
    resources_for(args, false)
}
pub fn transient_resources(args: &Cli) -> Result<PackageResources> {
    resources_for(args, true)
}
fn resources_for(args: &Cli, transient: bool) -> Result<PackageResources> {
    resolve_package_resources(args, transient, false)
}

#[derive(Clone)]
struct ResourceVote {
    path: PathBuf,
    path_key: PathBuf,
    enabled: bool,
    identity: String,
    location: ResourceLocation,
}

impl ResourceVote {
    fn new(path: &Path, enabled: bool, identity: &str, root: &Path, extension: bool) -> Self {
        Self {
            path: path.to_path_buf(),
            path_key: super::resource_paths::path_key(path),
            enabled,
            identity: identity.to_owned(),
            location: ResourceLocation::from_path(path, path.strip_prefix(root).ok(), extension),
        }
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.path_key == other.path_key
            || (self.identity == other.identity && self.location == other.location)
    }
}

#[derive(Default)]
struct ResourceSelections {
    entries: Vec<ResourceVote>,
}
impl ResourceSelections {
    fn insert(
        &mut self,
        path: &Path,
        enabled: bool,
        identity: &str,
        root: &Path,
        extension: bool,
    ) -> bool {
        self.insert_vote(ResourceVote::new(path, enabled, identity, root, extension))
    }

    fn insert_vote(&mut self, vote: ResourceVote) -> bool {
        if self.entries.iter().any(|prior| prior.overlaps(&vote)) {
            return false;
        }
        self.entries.push(vote);
        true
    }

    fn enabled(self) -> Vec<PathBuf> {
        self.entries
            .into_iter()
            .filter_map(|vote| vote.enabled.then_some(vote.path))
            .collect()
    }
}

fn resolve_package_resources(
    args: &Cli,
    transient: bool,
    startup: bool,
) -> Result<PackageResources> {
    let installed = index()?;
    let mut extensions = ResourceSelections::default();
    let mut extension_packages = Vec::new();
    let mut extension_command_origins = BTreeMap::new();
    let mut skills = ResourceSelections::default();
    let mut prompts = ResourceSelections::default();
    let mut themes = ResourceSelections::default();
    for declaration in resource_declarations(args, transient)? {
        if declaration.scope_order == 1
            && !args.trusted
            && let Some(value) = installed.get(&key(&declaration.source))
        {
            let package: Installed = serde_json::from_value(value.clone())?;
            if !super::project_trust::outside_untrusted_workspace(args, &package.root)? {
                continue;
            }
        }
        let package = if startup {
            startup_package(&declaration, &installed)?
        } else {
            installed
                .get(&key(&declaration.source))
                .map(|value| serde_json::from_value::<Installed>(value.clone()))
                .transpose()?
                .and_then(revalidate_cached_package)
        };
        let Some(package) = package else { continue };
        let local = !remote(&declaration.source);
        let command_origin = source_field(&declaration.value)
            .filter(|_| !declaration.transient)
            .map(|source| ExtensionPackageOrigin {
                source: display_configured_source(source),
                scope: if declaration.scope_order == 0 {
                    ExtensionPackageScope::Project
                } else {
                    ExtensionPackageScope::User
                },
            });
        // Single-file native sources retain their existing handling; Pi loads
        // such files directly and does not apply directory package filters.
        if local && Path::new(&declaration.source).is_file() {
            let identity = source_identity(&declaration.source);
            let path = Path::new(&declaration.source);
            if extensions.insert(path, true, &identity, &package.root, true)
                && let Some(origin) = command_origin
            {
                let spelling = declaration
                    .local_spelling
                    .clone()
                    .unwrap_or_else(|| path.to_owned());
                extension_command_origins
                    .insert(path.to_owned(), PackageCommandOrigin { spelling, origin });
            }
            continue;
        }
        let manifest = local_startup_manifest(&package.root);
        let pi_package = manifest.as_ref().is_ok_and(|(_, upstream)| *upstream);
        let identity = source_identity(&declaration.source);
        let autoload = declaration.value["autoload"] != false;
        let extension_start = extensions.entries.len();
        let mut selected_executables = Vec::new();
        for (name, paths, target) in [
            ("extensions", &package.resources.extensions, &mut extensions),
            ("skills", &package.resources.skills, &mut skills),
            ("prompts", &package.resources.prompts, &mut prompts),
            ("themes", &package.resources.themes, &mut themes),
        ] {
            if startup && name != "themes" && paths.is_empty() && !pi_package {
                continue;
            }
            let requested = declaration.value.get(name).and_then(Value::as_array);
            let diagnostic = if pi_package
                && name != "themes"
                && (autoload || requested.is_some_and(|patterns| !patterns.is_empty()))
            {
                let kind = match name {
                    "extensions" => package_diagnostic::Kind::Extension,
                    "skills" => package_diagnostic::Kind::Skill,
                    "prompts" => package_diagnostic::Kind::Prompt,
                    _ => unreachable!(),
                };
                match package_diagnostic::candidates(&package.root, kind) {
                    Ok(candidates) => candidates,
                    Err(_) if local => break,
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            if name != "themes"
                && paths.is_empty()
                && (diagnostic.as_ref().is_some_and(Vec::is_empty)
                    || (startup && diagnostic.is_none()))
            {
                continue;
            }
            let filter = match ResourceFilter::for_package(&declaration.value, name, &declaration.source)
            {
                Ok(filter) => filter,
                Err(_) if local && pi_package => break,
                Err(error) => return Err(error),
            };
            if let Some(candidates) = diagnostic {
                match filter.states(&candidates, &package.root) {
                    Ok(_) => {}
                    Err(_) if local => break,
                    Err(error) => return Err(error),
                }
            }
            if startup && name != "themes" && paths.is_empty() {
                continue;
            }
            let states = match filter.states(paths, &package.root) {
                Ok(states) => states,
                Err(_) if local => break,
                Err(error) => return Err(error),
            };
            for (index, enabled) in states {
                let path = &paths[index];
                let inserted = target.insert(
                    path,
                    enabled,
                    &identity,
                    &package.root,
                    name == "extensions",
                );
                if inserted && enabled && name == "extensions" {
                    selected_executables.push(path.clone());
                    if let Some(origin) = &command_origin {
                        let spelling = declaration
                            .local_spelling
                            .as_ref()
                            .zip(path.strip_prefix(&package.root).ok())
                            .map(|(base, relative)| base.join(relative))
                            .unwrap_or_else(|| path.clone());
                        extension_command_origins.insert(
                            path.clone(),
                            PackageCommandOrigin {
                                spelling: normalize_filter_path(&spelling),
                                origin: origin.clone(),
                            },
                        );
                    }
                }
            }
        }
        // Order the package's accepted votes after the existing filters and
        // path collision checks. Delta entries keep their settings rule order.
        if autoload
            && selected_executables.len() > 1
            && let Ok((manifest, _)) = manifest
        {
            let patterns = resource_patterns(manifest_pi(&manifest)?, "extensions")?;
            order_manifest_extensions(
                &mut extensions.entries[extension_start..],
                &package.root,
                &patterns,
                declaration.value["extensions"].is_array(),
                filter_home_dir,
                |vote| &vote.path,
            );
        }
        if !selected_executables.is_empty()
            && let Some(version) = package.version
        {
            let scope = declaration.scope_order;
            // Project installations can resolve different versions of the same
            // source in different workspaces.
            let project = (scope == 0).then_some(args.project_directory());
            let package_key = key(&format!("{scope}:{project:?}:{identity}"));
            extension_packages.push((
                selected_executables,
                ExtensionPackage {
                    key: package_key,
                    root: package.root,
                    source: display_source(&declaration.source),
                    version,
                },
            ));
        }
    }
    Ok(PackageResources {
        extensions: extensions.enabled(),
        extension_packages,
        extension_command_origins,
        skills: skills.enabled(),
        prompts: prompts.enabled(),
        themes: themes.enabled(),
    })
}

fn local_source_matches_cache(package: &Installed) -> bool {
    let source = Path::new(&package.source);
    if source.is_file() {
        source.parent().is_some_and(|parent| {
            dunce::simplified(&package.root) == dunce::simplified(parent)
                && package
                    .resources
                    .extensions
                    .iter()
                    .any(|path| dunce::simplified(path) == dunce::simplified(source))
        })
    } else {
        source.is_dir() && dunce::simplified(&package.root) == dunce::simplified(source)
    }
}

fn revalidate_cached_package(mut package: Installed) -> Option<Installed> {
    if !remote(&package.source) {
        if !local_source_matches_cache(&package) {
            return None;
        }
        let source = Path::new(&package.source);
        if source.is_file() {
            package.root = source.parent()?.to_path_buf();
            package.resources = PackageResources {
                extensions: vec![source.to_path_buf()],
                ..PackageResources::default()
            };
            return Some(package);
        }
    }
    if !package.root.is_dir() {
        return None;
    }
    let (manifest, pi_package) = local_startup_manifest(&package.root).ok()?;
    let pi = manifest_pi(&manifest).ok()?;
    package.resources.themes = collect_package_themes(&package.root, pi).ok()?;
    if has_resource_fields(pi) {
        if pi_package {
            package.resources.extensions.clear();
            package.resources.skills.clear();
            package.resources.prompts.clear();
        } else {
            let extensions = resource_patterns(pi, "extensions").ok()?;
            package
                .resources
                .extensions
                .retain(|path| extension_selected(path, &package.root, &extensions));
            let skills = resource_patterns(pi, "skills").ok()?;
            package
                .resources
                .skills
                .retain(|path| manifest_selected(path, &package.root, &skills));
            let prompts = resource_patterns(pi, "prompts").ok()?;
            let selected = collect_package_prompts(&package.root, &prompts);
            package
                .resources
                .prompts
                .retain(|path| selected.contains(path));
        }
    }
    Some(package)
}
/// Resolve themes for the startup picker without preparing packages or executing
/// their extensions. Unindexed local sources can be inspected directly; missing
/// remote packages remain unavailable until normal package preparation.
pub(super) fn startup_themes(args: &Cli, transient: bool) -> Result<Vec<PathBuf>> {
    Ok(resolve_package_resources(args, transient, true)?.themes)
}

fn startup_package(
    declaration: &Declaration,
    installed: &serde_json::Map<String, Value>,
) -> Result<Option<Installed>> {
    let local = !remote(&declaration.source);
    let inspect_prior = local
        && declaration.inherited.is_none()
        && ["extensions", "skills", "prompts"].iter().any(|name| {
            declaration
                .value
                .get(name)
                .and_then(Value::as_array)
                .is_some_and(|patterns| {
                    patterns.iter().any(|pattern| {
                        pattern.as_str().is_some_and(|pattern| {
                            let pattern = pattern.strip_prefix(['!', '+', '-']).unwrap_or(pattern);
                            let pattern = pattern
                                .strip_prefix("./")
                                .or_else(|| pattern.strip_prefix(".\\"))
                                .unwrap_or(pattern);
                            pattern.starts_with("file://")
                                && pi_rs_file_url::to_file_path(pattern).is_err()
                        })
                    })
                })
        });
    let package = if !remote(&declaration.source) && !Path::new(&declaration.source).is_file() {
        let root = PathBuf::from(&declaration.source);
        if !root.is_dir() {
            return Ok(None);
        }
        let manifest = match local_startup_manifest(&root) {
            Ok((manifest, _)) => manifest,
            Err(_) => return Ok(None),
        };
        let Ok(pi) = manifest_pi(&manifest) else {
            return Ok(None);
        };
        let themes = match collect_package_themes(&root, pi) {
            Ok(themes) => themes,
            Err(_) => return Ok(None),
        };
        let resources = if inspect_prior {
            let cached = installed
                .get(&key(&declaration.source))
                .and_then(|value| serde_json::from_value::<Installed>(value.clone()).ok())
                .and_then(revalidate_cached_package);
            let mut resources = match cached {
                Some(package) => package.resources,
                None => collect_package_resources(&root, pi, Vec::new()).unwrap_or_default(),
            };
            resources.themes = themes;
            resources
        } else {
            PackageResources {
                themes,
                ..PackageResources::default()
            }
        };
        Installed {
            source: declaration.source.clone(),
            root,
            version: None,
            resources,
        }
    } else if let Some(value) = installed.get(&key(&declaration.source)) {
        let package = serde_json::from_value::<Installed>(value.clone())?;
        let Some(package) = revalidate_cached_package(package) else {
            return Ok(None);
        };
        package
    } else {
        return Ok(None);
    };
    Ok(Some(package))
}

fn collect_package_themes(root: &Path, pi: &Value) -> Result<Vec<PathBuf>> {
    collect_package_themes_with_home(root, pi, filter_home_dir)
}

fn collect_package_themes_with_home(
    root: &Path,
    pi: &Value,
    home: impl Fn() -> Option<PathBuf>,
) -> Result<Vec<PathBuf>> {
    let mut patterns = if has_resource_fields(pi) {
        resource_patterns(pi, "themes")?
    } else {
        vec!["themes".into()]
    };
    if patterns.is_empty() {
        return Ok(Vec::new());
    }
    // Keep positive globs for a literal tilde directory relative through filter matching.
    if root
        .join("~")
        .symlink_metadata()
        .is_ok_and(|metadata| metadata.is_dir())
    {
        for pattern in &mut patterns {
            if (pattern.starts_with("~/") || (cfg!(windows) && pattern.starts_with("~\\")))
                && is_package_theme_glob(pattern)
            {
                pattern.insert_str(0, "./");
            }
        }
    }
    let matches_theme = |path: &Path, pattern: &str, exact| {
        package_filter::matches_package_theme(path, root, pattern, exact, true, &home)
            .unwrap_or(false)
    };
    let mut themes = Vec::new();
    let mut named_directories = BTreeMap::new();
    let package_root = normalize_filter_path(root);
    #[cfg(windows)]
    let canonical_root = std::cell::OnceCell::new();
    // Resolve named sources before applying manifest overrides. Enumerating a
    // literal directory from its own spelling preserves filesystem lookup rules.
    for pattern in &patterns {
        let candidate = pattern.strip_prefix('+').unwrap_or(pattern);
        // A real file named by the manifest wins over braces, brackets or
        // extglob punctuation. Pi only expands entries containing * or ?.
        if pattern.starts_with(['!', '-']) || is_package_theme_glob(candidate) {
            continue;
        }
        let source = if candidate.starts_with("file://") {
            let Ok(path) = pi_rs_file_url::to_file_path(candidate) else {
                continue;
            };
            path
        } else {
            literal_theme_path(root, candidate)
        };
        let mut add = |path: PathBuf| {
            if path
                .file_name()
                .is_some_and(|name| name.as_encoded_bytes().ends_with(b".json"))
                && select_resource_with_includes(
                    &patterns,
                    |entry| entry == pattern,
                    |filter, exact| matches_theme(&path, filter, exact),
                )
            {
                themes.push(path);
            }
        };
        if source.is_file() {
            add(source);
        } else if !pattern.starts_with('+')
            && strip_theme_prefix(&source, &package_root).is_some()
            && source.is_dir()
        {
            if !pattern.starts_with("file://") && is_literal_theme_source(pattern) {
                for entry in walk_package_theme_tree(&source, true).flatten() {
                    if entry.depth() != 0 && entry.path().is_file() {
                        add(entry.into_path());
                    }
                }
            } else {
                #[cfg(windows)]
                let source = {
                    // Bind the entry to the directory that filesystem lookup opened.
                    // Keep the package walk's spelling and ignore rules.
                    let on_disk = source.canonicalize().ok().and_then(|resolved| {
                        let canonical_root = canonical_root
                            .get_or_init(|| package_root.canonicalize().ok())
                            .as_deref()?;
                        let relative = resolved.strip_prefix(canonical_root).ok()?;
                        let on_disk = package_root.join(relative);
                        // Do not redirect a name to a different symlink target.
                        let suffix = strip_theme_prefix(&on_disk, &source)?;
                        suffix.as_os_str().is_empty().then_some(on_disk)
                    });
                    on_disk.unwrap_or(source)
                };
                named_directories.insert(pattern.as_str(), source);
            }
        }
    }
    let globs: BTreeMap<_, _> = patterns
        .iter()
        .filter(|pattern| !pattern.starts_with(['!', '+', '-']) && is_package_theme_glob(pattern))
        .map(|pattern| {
            (
                pattern.as_str(),
                normalize_package_theme_glob(root, pattern),
            )
        })
        .collect();
    let override_only = patterns
        .iter()
        .all(|pattern| pattern.starts_with(['!', '+', '-']));
    for entry in walk_package_theme_tree(root, false).flatten() {
        if !entry.file_type().is_some_and(|kind| kind.is_file())
            || !entry.file_name().as_encoded_bytes().ends_with(b".json")
        {
            continue;
        }
        let path = entry.path();
        let visible_below = |base: &Path| {
            path.strip_prefix(base).is_ok_and(|relative| {
                relative
                    .components()
                    .all(|part| !part.as_os_str().as_encoded_bytes().starts_with(b"."))
            })
        };
        let visible = visible_below(root);
        let matches = |pattern: &str, exact| matches_theme(path, pattern, exact);
        if override_only
            && !visible
            && !patterns
                .iter()
                .filter_map(|pattern| pattern.strip_prefix('+'))
                .any(|pattern| matches(pattern, true))
        {
            continue;
        }
        if select_resource_with_includes(
            &patterns,
            |pattern| {
                if let Some(glob) = globs.get(pattern) {
                    return visible && glob.as_deref().is_some_and(|glob| matches(glob, false));
                }
                let named_directory = named_directories.get(pattern);
                #[cfg(windows)]
                if let Some(source) = named_directory {
                    return visible_below(source);
                }
                // Ordinary manifest names also retain native basename matching.
                named_directory.is_some_and(|source| visible_below(source))
                    || (!pattern.starts_with("file://")
                        && !is_literal_theme_source(pattern)
                        && matches(pattern, false)
                        && (visible
                            || path
                                .ancestors()
                                .take_while(|ancestor| visible_below(ancestor))
                                .any(|ancestor| matches_theme(ancestor, pattern, true))))
            },
            matches,
        ) {
            themes.push(entry.into_path());
        }
    }
    let mut seen = std::collections::HashSet::new();
    themes.retain(|path| seen.insert(dunce::simplified(path).to_path_buf()));
    Ok(themes)
}

fn walk_package_theme_tree(root: &Path, explicit_directory: bool) -> ignore::Walk {
    ignore::WalkBuilder::new(root)
        .hidden(explicit_directory)
        // Ignore rules for an explicit directory start at the named root.
        .parents(!explicit_directory)
        .git_ignore(false)
        .filter_entry(move |entry| {
            if entry.depth() == 0 {
                return true;
            }
            let name = entry.file_name();
            // Ignore negations can override the walker's hidden filter.
            !(matches!(name.to_str(), Some(".git" | "target" | "node_modules"))
                || explicit_directory && name.as_encoded_bytes().starts_with(b"."))
        })
        .build()
}

struct ResourceFilter {
    patterns: Option<Vec<String>>,
    autoload: bool,
    is_theme: bool,
    cargo_directory: Option<PathBuf>,
}
impl ResourceFilter {
    fn new(value: &Value, resource: &str) -> Result<Self> {
        let patterns = value
            .get(resource)
            .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
            .transpose()?;
        if let Some(patterns) = &patterns {
            validate_resource_patterns(patterns, true)?;
        }
        Ok(Self {
            patterns,
            autoload: value["autoload"] != false,
            is_theme: resource == "themes",
            cargo_directory: None,
        })
    }

    fn for_package(value: &Value, resource: &str, source: &str) -> Result<Self> {
        let mut filter = Self::new(value, resource)?;
        if resource == "extensions" {
            filter.cargo_directory = Some(package_cache_directory(source));
        }
        Ok(filter)
    }

    #[cfg(test)]
    fn includes(&self, path: &Path, root: &Path, inherited: bool) -> Result<bool> {
        Ok(self
            .states(&[path.to_path_buf()], root)?
            .first()
            .map_or(inherited, |&(_, enabled)| enabled))
    }

    fn states(&self, paths: &[PathBuf], root: &Path) -> Result<Vec<(usize, bool)>> {
        self.states_with_patterns(paths, root, self.patterns.as_deref())
    }

    fn states_with_patterns(
        &self,
        paths: &[PathBuf],
        root: &Path,
        patterns: Option<&[String]>,
    ) -> Result<Vec<(usize, bool)>> {
        package_filter::states(paths, patterns, self.autoload, |path, pattern, exact| {
            self.matches(path, root, pattern, exact)
        })
    }

    fn votes(
        &self,
        paths: &[PathBuf],
        root: &Path,
    ) -> Result<Vec<(usize, package_filter::FilterVote)>> {
        package_filter::votes(
            paths,
            self.patterns.as_deref(),
            self.autoload,
            |path, pattern, exact| self.matches(path, root, pattern, exact),
        )
    }

    fn matches(&self, path: &Path, root: &Path, pattern: &str, exact: bool) -> Result<bool> {
        if exact
            && let Some(directory) = &self.cargo_directory
            && let Some(name) = pattern.strip_prefix(CARGO_BINARY_PATTERN)
        {
            return Ok(cargo_binary_name(path, directory)
                .is_some_and(|file| file == std::ffi::OsStr::new(name)));
        }
        if self.is_theme {
            return package_filter::matches_package_theme(
                path,
                root,
                pattern,
                exact,
                false,
                filter_home_dir,
            );
        }
        package_filter::matches_setting(path, root, pattern, exact, filter_home_dir)
    }
}

const CARGO_BINARY_PATTERN: &str = "cargo-bin:";

fn cargo_binary_name<'a>(path: &'a Path, directory: &Path) -> Option<&'a std::ffi::OsStr> {
    let bin = path.parent()?;
    let mut generation = bin.parent()?;
    if generation.file_name()? == "cargo" {
        generation = generation.parent()?;
    }
    // Cargo registry installs use install-*/cargo/bin; local and Git builds
    // use install-*/bin. A local package can contain its own package cache.
    if bin.file_name()? != "bin" || !generation.file_name()?.to_str()?.starts_with("install-") {
        return None;
    }
    let parent = generation.parent()?;
    // A profile can also be opened through another spelling of its directory.
    let managed = dunce::simplified(parent) == dunce::simplified(directory)
        || (parent.file_name() == directory.file_name()
            && parent.canonicalize().ok().zip(directory.canonicalize().ok())
                .is_some_and(|(parent, directory)| parent == directory));
    managed.then(|| path.file_name()).flatten()
}

pub(crate) fn selected(path: &Path, root: &Path, filters: &[String]) -> bool {
    select_resource(path, root, filters, false)
}
fn manifest_selected(path: &Path, root: &Path, filters: &[String]) -> bool {
    select_resource(path, root, filters, true)
}
fn select_resource(path: &Path, root: &Path, filters: &[String], directory_roots: bool) -> bool {
    select_resource_with(filters, |pattern, exact| {
        resource_matches(path, root, pattern, exact, directory_roots)
    })
}
fn extension_selected(path: &Path, root: &Path, filters: &[String]) -> bool {
    select_resource_with(filters, |pattern, exact| {
        resource_matches(path, root, pattern, exact, true) || extension_stem_matches(path, pattern)
    })
}
// Match Node's os.homedir(): the platform-specific environment variable takes
// precedence even when empty; otherwise query the current account.
pub(super) fn filter_home_dir() -> Option<PathBuf> {
    #[cfg(unix)]
    {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .or_else(pi_rs_coding_agent::unix_account_home)
    }
    #[cfg(windows)]
    {
        if let Some(home) = std::env::var_os("USERPROFILE") {
            return Some(home.into());
        }
        // On Windows std uses GetUserProfileDirectoryW as its fallback.
        #[allow(deprecated)]
        std::env::home_dir()
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}

pub(crate) fn resource_matches(
    path: &Path,
    root: &Path,
    pattern: &str,
    exact: bool,
    directory_roots: bool,
) -> bool {
    package_filter::matches_resource(path, root, pattern, exact, directory_roots, filter_home_dir)
        .unwrap_or(false)
}

fn source_field(value: &Value) -> Option<&str> {
    value.as_str().or_else(|| value.get("source")?.as_str())
}

// Updates reconcile each configured revision, including a user declaration
// shadowed by a project declaration. Project filtering deltas use the user
// install. Transient CLI packages are not persisted
// and are refreshed by prepare instead.
fn configured_update_sources(args: &Cli) -> Result<Vec<String>> {
    let mut files = vec![(
        config::agent_dir().join("settings.json"),
        config::agent_dir(),
        false,
    )];
    if args.trusted {
        files.push((
            args.project_directory().join(".pi/settings.json"),
            args.project_directory().join(".pi"),
            true,
        ));
    }
    update_sources_with_settings(&files, Some(&args.settings))
}

#[cfg(test)]
fn update_sources(files: &[(PathBuf, PathBuf, bool)]) -> Result<Vec<String>> {
    update_sources_with_settings(files, None)
}

fn update_sources_with_settings(
    files: &[(PathBuf, PathBuf, bool)],
    settings: Option<&config::Settings>,
) -> Result<Vec<String>> {
    let mut sources = Vec::new();
    let mut user_identities = BTreeSet::new();
    for (file, base, project) in files {
        let document = match settings.and_then(|settings| settings.stored_layer(base)) {
            Some(snapshot) => snapshot.clone(),
            None => config::read_object(file)?,
        };
        if let Some(packages) = document.get("packages") {
            for value in packages
                .as_array()
                .ok_or_else(|| Error::Config("packages must be an array".into()))?
            {
                let source = source_field(value)
                    .ok_or_else(|| Error::Config("package needs a source".into()))?;
                let source = normalize(source, base)?;
                if !project {
                    user_identities.insert(source_identity(&source));
                } else if value["autoload"] == false
                    && user_identities.contains(&source_identity(&source))
                {
                    continue;
                }
                if !sources.contains(&source) {
                    sources.push(source);
                }
            }
        }
    }
    Ok(sources)
}
fn configured_packages(args: &Cli) -> Result<Vec<(Declaration, bool)>> {
    let mut files = vec![(
        config::agent_dir().join("settings.json"),
        config::agent_dir(),
        1,
    )];
    if args.trusted {
        files.push((
            args.project_directory().join(".pi/settings.json"),
            args.project_directory().join(".pi"),
            0,
        ));
    }
    let mut result = Vec::new();
    for (file, base, scope_order) in files {
        let document = match args.settings.stored_layer(&base) {
            Some(snapshot) => snapshot.clone(),
            None => config::read_object(&file)?,
        };
        if let Some(packages) = document.get("packages") {
            for value in packages
                .as_array()
                .ok_or_else(|| Error::Config("packages must be an array".into()))?
            {
                let source = source_field(value)
                    .ok_or_else(|| Error::Config("package needs a source".into()))?;
                result.push((
                    Declaration {
                        source: normalize(source, &base)?,
                        local_spelling: None,
                        value: value.clone(),
                        inherited: None,
                        transient: false,
                        scope_order,
                    },
                    value.is_object(),
                ));
            }
        }
    }
    Ok(result)
}

fn declarations(args: &Cli) -> Result<Vec<Declaration>> {
    declarations_with_extensions(args, &args.extensions)
}

fn declarations_with_extensions(args: &Cli, extensions: &[String]) -> Result<Vec<Declaration>> {
    let mut result = BTreeMap::new();
    let mut global = BTreeMap::new();
    let mut order = BTreeMap::new();
    let mut files = vec![(
        config::agent_dir().join("settings.json"),
        config::agent_dir(),
        false,
    )];
    if args.trusted {
        files.push((
            args.project_directory().join(".pi/settings.json"),
            args.project_directory().join(".pi"),
            true,
        ));
    }
    for (file, base, project) in files {
        let document = match args.settings.stored_layer(&base) {
            Some(snapshot) => snapshot.clone(),
            None => config::read_object(&file)?,
        };
        if let Some(packages) = document.get("packages") {
            for (position, value) in packages
                .as_array()
                .ok_or_else(|| Error::Config("packages must be an array".into()))?
                .iter()
                .enumerate()
            {
                let source = source_field(value)
                    .ok_or_else(|| Error::Config("package needs a source".into()))?;
                let source = normalize(source, &base)?;
                let identity = source_identity(&source);
                let scope = if project { 0 } else { 1 };
                // User duplicates keep the first value; project duplicates replace
                // that value while retaining its original position.
                let same_scope = order
                    .get(&identity)
                    .is_some_and(|(seen_scope, _)| *seen_scope == scope);
                if same_scope && !project {
                    continue;
                }
                if !project {
                    global.insert(identity.clone(), value.clone());
                }
                let inherited = if project && value["autoload"] == false {
                    global.get(&identity).cloned()
                } else {
                    None
                };
                if !same_scope {
                    order.insert(identity.clone(), (scope, position));
                }
                result.insert(
                    identity,
                    Declaration {
                        source,
                        local_spelling: None,
                        value: value.clone(),
                        inherited,
                        transient: false,
                        scope_order: scope,
                    },
                );
            }
        }
    }
    for (position, source) in extensions
        .iter()
        .enumerate()
        .filter_map(|(position, entry)| {
            cli_package_source(entry, &args.workspace).map(|source| (position, source))
        })
    {
        let identity = source_identity(&source);
        if order.get(&identity).is_some_and(|(scope, _)| *scope == 2) {
            continue;
        }
        order.insert(identity.clone(), (2, position));
        result.insert(
            identity,
            Declaration {
                value: json!(source),
                source,
                local_spelling: None,
                inherited: None,
                transient: true,
                scope_order: 2,
            },
        );
    }
    let mut entries: Vec<_> = result.into_iter().collect();
    entries.sort_by_key(|(identity, _)| order[identity]);
    Ok(entries
        .into_iter()
        .map(|(_, declaration)| declaration)
        .collect())
}
// Resource resolution retains project deltas and each corresponding user
// declaration separately. Other package commands continue to use declarations().
fn resource_declarations(args: &Cli, transient: bool) -> Result<Vec<Declaration>> {
    if transient {
        return Ok(declarations(args)?
            .into_iter()
            .filter(|entry| entry.transient)
            .collect());
    }
    let transient_identities = declarations(args)?
        .into_iter()
        .filter(|entry| entry.transient)
        .map(|entry| source_identity(&entry.source))
        .collect();
    let cached = index()?;
    let available = |source: &str| {
        cached
            .get(&key(source))
            .and_then(|value| serde_json::from_value::<Installed>(value.clone()).ok())
            .and_then(revalidate_cached_package)
            .is_some()
    };
    let plan =
        configured_resource_declarations(args, args.trusted, &transient_identities, available)?;
    if args.trusted {
        return Ok(plan);
    }
    // The config picker still needs to show the original declarations. Only
    // activation filters user packages that resolve into the current project.
    let mut admitted = Vec::new();
    for entry in plan {
        if remote(&entry.source)
            || super::project_trust::outside_untrusted_workspace(args, Path::new(&entry.source))?
        {
            admitted.push(entry);
        }
    }
    Ok(admitted)
}

fn configured_resource_declarations(
    args: &Cli,
    trusted: bool,
    transient_identities: &BTreeSet<String>,
    available: impl Fn(&str) -> bool,
) -> Result<Vec<Declaration>> {
    let agent = config::agent_dir();
    let project = args.project_directory().join(".pi");
    let read = |base: &Path| -> Result<Vec<Declaration>> {
        let settings = match args.settings.stored_layer(base) {
            Some(snapshot) => snapshot.clone(),
            None => config::read_object(&base.join("settings.json"))?,
        };
        let Some(packages) = settings.get("packages") else {
            return Ok(Vec::new());
        };
        packages
            .as_array()
            .ok_or_else(|| Error::Config("packages must be an array".into()))?
            .iter()
            .map(|value| {
                let source = source_field(value)
                    .ok_or_else(|| Error::Config("package needs a source".into()))?;
                let (source, local_spelling) = normalize_with_spelling(source, base)?;
                Ok(Declaration {
                    source,
                    local_spelling,
                    value: value.clone(),
                    inherited: None,
                    transient: false,
                    scope_order: 0,
                })
            })
            .collect()
    };
    let users: Vec<_> = read(&agent)?
        .into_iter()
        .filter(|entry| !transient_identities.contains(&source_identity(&entry.source)))
        .collect();
    let projects = if trusted {
        read(&project)?
            .into_iter()
            .filter(|entry| !transient_identities.contains(&source_identity(&entry.source)))
            .collect()
    } else {
        Vec::new()
    };
    let mut plan: Vec<Declaration> = Vec::new();
    let mut projects_by_identity = BTreeMap::new();
    for mut entry in projects {
        let identity = source_identity(&entry.source);
        if entry.value["autoload"] == false {
            let first = users
                .iter()
                .find(|user| source_identity(&user.source) == identity);
            let installed = users.iter().find(|user| {
                source_identity(&user.source) == identity && available(&user.source)
            });
            if let Some(user) = installed.or(first) {
                entry.source = user.source.clone();
                entry.local_spelling = user.local_spelling.clone();
            }
        }
        if let Some(index) = projects_by_identity.get(&identity) {
            plan[*index] = entry;
        } else {
            projects_by_identity.insert(identity, plan.len());
            plan.push(entry);
        }
    }
    let mut user_only = std::collections::BTreeSet::new();
    for mut entry in users {
        let identity = source_identity(&entry.source);
        if let Some(index) = projects_by_identity.get(&identity) {
            if plan[*index].value["autoload"] != false {
                continue;
            }
        } else if !user_only.insert(identity) {
            continue;
        }
        entry.scope_order = 1;
        plan.push(entry);
    }
    Ok(plan)
}

pub fn is_package_source(source: &str, workspace: &Path) -> bool {
    cli_package_source(source, workspace).is_some()
}

fn cli_package_source(source: &str, workspace: &Path) -> Option<String> {
    if super::resource_paths::named_extension(source) {
        return None;
    }
    let trimmed = trim_ecmascript_whitespace(source);
    if remote(trimmed) || git_transport(trimmed) || trimmed.starts_with("npm:") {
        return normalize(source, workspace).ok();
    }
    let (path, allow_glob) = super::resource_paths::cli_path(
        workspace,
        Path::new(source),
        super::resource_paths::Kind::Extension,
    )
    .ok()?;
    if allow_glob || !path.is_dir() {
        return None;
    }
    resolve_source_path(&path)
        .ok()
        .map(|path| path.to_string_lossy().into_owned())
}

fn git_transport(source: &str) -> bool {
    ["https://", "http://", "ssh://", "git://", "git@"]
        .iter()
        .any(|prefix| source.starts_with(prefix))
}

fn normalize(source: &str, base: &Path) -> Result<String> {
    Ok(normalize_with_spelling(source, base)?.0)
}

fn normalize_with_spelling(source: &str, base: &Path) -> Result<(String, Option<PathBuf>)> {
    let trimmed = trim_ecmascript_whitespace(source);
    if trimmed.is_empty() {
        return Err(Error::Config("package source is empty".into()));
    }
    if git_transport(trimmed) {
        return Ok((format!("git:{trimmed}"), None));
    }
    if let Some(source) = trimmed.strip_prefix("git:") {
        let source = source.trim();
        if source.is_empty() {
            return Err(Error::Config("git package source is empty".into()));
        }
        let source = if source.contains("://") || git_transport(source) {
            source.to_owned()
        } else {
            format!("https://{source}")
        };
        return Ok((format!("git:{source}"), None));
    }
    if trimmed.starts_with("cargo:") {
        return Ok((trimmed.into(), None));
    }
    if trimmed.starts_with("npm:") {
        return Err(Error::Config(
            "native packages use Cargo, git, or local paths".into(),
        ));
    }
    #[cfg(windows)]
    let windows_path = pi_rs_coding_agent::windows_shell_path(trimmed);
    #[cfg(windows)]
    let trimmed = windows_path.as_str();
    let path = if trimmed.starts_with("file://") {
        pi_rs_file_url::to_file_path(trimmed).map_err(Error::Config)?
    } else if trimmed == "~"
        || trimmed.starts_with("~/")
        || (cfg!(windows) && trimmed.starts_with("~\\"))
    {
        // Package source resolution uses HOME when nonempty, then os.homedir().
        let home = std::env::var_os("HOME")
            .filter(|home| !home.is_empty())
            .map(PathBuf::from)
            .or_else(filter_home_dir)
            .ok_or_else(|| Error::Config("home directory unavailable".into()))?;
        let suffix = if trimmed == "~" { "" } else { &trimmed[2..] };
        let expanded = normalize_filter_home(&home, suffix);
        if expanded.is_absolute() {
            expanded
        } else {
            base.join(expanded)
        }
    } else {
        base.join(trimmed)
    };
    let spelling = normalize_filter_path(&std::path::absolute(path)?);
    let resolved = resolve_source_path(&spelling)?
        .to_string_lossy()
        .into_owned();
    Ok((resolved, Some(spelling)))
}
fn resolve_source_path(path: &Path) -> Result<PathBuf> {
    // Pi resolves dot segments before asking the filesystem to compare
    // package paths. A symlink followed by ".." therefore never redirects
    // the package to the parent of the symlink target.
    let mut prefix = normalize_filter_path(&std::path::absolute(path)?);
    let mut suffix = Vec::new();
    loop {
        match prefix.canonicalize() {
            Ok(mut resolved) => {
                resolved.extend(suffix.into_iter().rev());
                return Ok(resolved);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let component = prefix
                    .components()
                    .next_back()
                    .ok_or(Error::Io(error))?
                    .as_os_str()
                    .to_os_string();
                suffix.push(component);
                if !prefix.pop() {
                    return Err(Error::Config(
                        "package source has no existing parent".into(),
                    ));
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
}
fn source_identity(source: &str) -> String {
    if let Some(package) = source.strip_prefix("cargo:") {
        return format!("cargo:{}", package.split('@').next().unwrap_or(package));
    }
    if let Some(source) = source.strip_prefix("git:") {
        let (url, _) = git_reference(source);
        let repository = if url.contains("://") {
            reqwest::Url::parse(url).ok()
        } else {
            url.strip_prefix("git@")
                .and_then(|source| source.split_once(':'))
                .and_then(|(host, path)| {
                    reqwest::Url::parse(&format!("ssh://git@{host}/{path}")).ok()
                })
        };
        if let Some(repository) = repository
            && let Some(host) = repository.host_str()
        {
            let path = repository.path().trim_matches('/');
            let path = path.strip_suffix(".git").unwrap_or(path);
            let port = repository.port().filter(|port| {
                !matches!(
                    (repository.scheme(), port),
                    ("ssh", 22) | ("http", 80) | ("https", 443) | ("git", 9418)
                )
            });
            let authority = port.map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
            return format!("git:{authority}/{path}");
        }
        let url = url.trim_end_matches('/');
        return format!("git:{}", url.strip_suffix(".git").unwrap_or(url));
    }
    source.into()
}
fn matches_source(entry: &Value, source: &str, base: &Path) -> bool {
    source_field(entry)
        .and_then(|entry| normalize(entry, base).ok())
        .is_some_and(|entry| source_identity(&entry) == source_identity(source))
}
fn git_path_start(source: &str) -> usize {
    if let Some((scheme, rest)) = source.split_once("://") {
        scheme.len() + 3 + rest.find('/').unwrap_or(rest.len())
    } else {
        source.find(':').map_or(0, |index| index + 1)
    }
}
fn ambiguous_git_reference(source: &str) -> bool {
    !source.contains('#')
        && source[git_path_start(source)..]
            .bytes()
            .filter(|byte| *byte == b'@')
            .count()
            > 1
}
fn git_reference(source: &str) -> (&str, &str) {
    if let Some(parts) = source.split_once('#') {
        return parts;
    }
    // Keep the established native interpretation for ambiguous sources.
    // `#ref` disambiguates repositories and refs containing `@`.
    match source
        .rfind('@')
        .filter(|index| *index >= git_path_start(source))
    {
        Some(index) => (&source[..index], &source[index + 1..]),
        None => (source, "HEAD"),
    }
}
async fn cached_git_pin_matches(source: &str, cache: &Value, cleanup: Option<&Children>) -> bool {
    let Some(specification) = source.strip_prefix("git:") else {
        return false;
    };
    let (_, reference) = git_reference(specification);
    if !is_git_commit_prefix(reference) {
        return false;
    }
    let Ok(package) = serde_json::from_value::<Installed>(cache.clone()) else {
        return false;
    };
    if package.source != source || !package.root.join(".git").is_dir() {
        return false;
    }
    resolve_git_commit(&package.root, "HEAD", source, cleanup)
        .await
        .is_some_and(|commit| commit.starts_with(&reference.to_ascii_lowercase()))
}

fn index() -> Result<serde_json::Map<String, Value>> {
    Ok(
        config::read_object(&config::agent_dir().join("packages/index.json"))?
            .as_object()
            .expect("object")
            .clone(),
    )
}

fn remote(source: &str) -> bool {
    source.starts_with("cargo:") || source.starts_with("git:")
}

fn package_cache_directory(source: &str) -> PathBuf {
    config::agent_dir().join("packages").join(key(source))
}

async fn install(source: &str, offline: bool, cleanup: Option<&Children>) -> Result<Installed> {
    install_with_registrations(source, offline, cleanup, None, false, false)
        .await?
        .ok_or_else(deferred_preflight_package)
}

fn deferred_preflight_package() -> Error {
    Error::Config(
        "native package deferred for this launch after project_trust preflight failed".into(),
    )
}

async fn validate_package_executable(
    executable: &Path,
    activation: Option<&Cli>,
    restricted: bool,
) -> Result<bool> {
    if let Some(args) = activation {
        args.verify_project_workspace()?;
        if restricted && !super::project_trust::outside_untrusted_workspace(args, executable)? {
            return Err(Error::Config(
                "package executable is inside the untrusted workspace".into(),
            ));
        }
    }
    if let Some(registration) = activation.and_then(|args| {
        args.trust_registrations
            .load(executable, args.trusted.then_some(args.workspace.as_path()))
    }) {
        Ok(registration?.is_some())
    } else {
        pi_rs_extensions::ExecutableExtension::load_async(executable).await?;
        Ok(true)
    }
}

fn admit_user_package_preparation(args: &Cli, path: &Path) -> Result<()> {
    if !super::project_trust::outside_untrusted_workspace(args, path)? {
        return Err(Error::Config(
            "package preparation requires a trusted source".into(),
        ));
    }
    Ok(())
}

struct Activation<'a> {
    args: &'a Cli,
    restricted: bool,
    restrict_builds: bool,
    cargo_home: Option<tempfile::TempDir>,
}

impl package_install::CliPreparation for Activation<'_> {
    fn requires_dependency_check(&self) -> bool {
        self.restricted
    }

    fn check_root(&self, root: &Path) -> Result<()> {
        self.args.verify_project_workspace()?;
        if self.restricted {
            admit_user_package_preparation(self.args, root)?;
        }
        Ok(())
    }

    fn cargo(
        &mut self,
        registry_install: bool,
        generation: &Path,
    ) -> Result<tokio::process::Command> {
        self.args.verify_project_workspace()?;
        if self.restrict_builds {
            return Err(Error::Config(
                "automatic Cargo preparation requires project trust".into(),
            ));
        }
        let mut command = tokio::process::Command::new("cargo");
        if self.args.trusted {
            // /resume changes the admitted workspace, not the host process cwd.
            command.current_dir(self.args.project_directory());
        } else {
            if self.cargo_home.is_none() {
                admit_user_package_preparation(self.args, generation)?;
                let home = tempfile::Builder::new()
                    .prefix("cargo-home-")
                    .tempdir_in(generation)?;
                if self.args.offline {
                    let cache = std::env::var_os("CARGO_HOME")
                        .filter(|path| !path.is_empty())
                        .map(PathBuf::from)
                        .or_else(|| std::env::home_dir().map(|home| home.join(".cargo")));
                    if let Some(cache) = cache {
                        offline_cargo_cache(self.args, &cache, home.path())?;
                    }
                }
                self.cargo_home = Some(home);
            }
            let home = self.cargo_home.as_ref().expect("temporary Cargo home");
            isolated_cargo(&mut command, self.args, home.path(), registry_install)?;
        }
        Ok(command)
    }
}

// Only reuse downloaded inputs, never the ambient Cargo home, its config,
// credentials, extracted sources or build output. Cargo unpacks dependencies
// in the private home. Do not share these directories with online fetches.
fn offline_cargo_cache(args: &Cli, cache: &Path, home: &Path) -> Result<()> {
    if !super::project_trust::outside_untrusted_workspace(args, cache)? {
        return Ok(());
    }
    for (group, entry) in [("registry", "index"), ("registry", "cache"), ("git", "db")] {
        let source = cache.join(group).join(entry);
        let Ok(source) = dunce::canonicalize(source) else {
            continue;
        };
        if !source.is_dir() || !super::project_trust::outside_untrusted_workspace(args, &source)? {
            continue;
        }
        let destination = home.join(group);
        std::fs::create_dir_all(&destination)?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(source, destination.join(entry))?;
        #[cfg(windows)]
        if let Err(error) = std::os::windows::fs::symlink_dir(&source, destination.join(entry)) {
            // Directory symlinks may require a privilege unavailable to
            // ordinary Windows users. A local NTFS junction works without it.
            use windows_sys::Win32::Foundation::ERROR_PRIVILEGE_NOT_HELD;
            if error.raw_os_error() != Some(ERROR_PRIVILEGE_NOT_HELD as i32) {
                return Err(error.into());
            }
            junction::create(source, destination.join(entry))?;
        }
    }
    Ok(())
}

// Never ask Cargo to reopen a config that was inspected by the trust gate.
// Use an empty, private Cargo home shared by the commands of this install.
// The filesystem root has no launch/project ancestors. Registry installs
// ignore local configuration; metadata and builds must also exclude /.cargo.
fn isolated_cargo(
    command: &mut tokio::process::Command,
    args: &Cli,
    home: &Path,
    registry_install: bool,
) -> Result<()> {
    let home = dunce::canonicalize(home)?;
    admit_user_package_preparation(args, &home)?;
    let root = home.ancestors().last().expect("absolute Cargo home");
    admit_user_package_preparation(args, root)?;
    // rustup chooses a toolchain before Cargo handles even an install.
    let config_paths = ["rust-toolchain", "rust-toolchain.toml"]
        .into_iter()
        .chain((!registry_install).then_some(".cargo"));
    for name in config_paths {
        match root.join(name).symlink_metadata() {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => {
                return Err(Error::Config(
                    "automatic Cargo preparation requires a configuration-free filesystem root"
                        .into(),
                ));
            }
        }
    }
    command.current_dir(root).env("CARGO_HOME", &home);
    Ok(())
}

async fn install_with_registrations(
    source: &str,
    offline: bool,
    cleanup: Option<&Children>,
    activation: Option<&Cli>,
    restricted: bool,
    restrict_builds: bool,
) -> Result<Option<Installed>> {
    let check_workspace = || activation.map_or(Ok(()), Cli::verify_project_workspace);
    check_workspace()?;
    if restricted && !remote(source) {
        admit_user_package_preparation(
            activation.expect("automatic preparation"),
            Path::new(source),
        )?;
    }
    if offline && remote(source) {
        return Err(Error::Config(format!(
            "cannot install package in offline mode: {}",
            display_source(source)
        )));
    }
    if !remote(source) && !Path::new(source).exists() {
        return Err(Error::Config(format!(
            "local package source does not exist: {source}"
        )));
    }
    let directory = package_cache_directory(source);
    let _lock = package_install::lock_source(&directory).await?;
    check_workspace()?;
    if !remote(source) && Path::new(source).is_file() {
        let executable = PathBuf::from(source);
        if !validate_package_executable(&executable, activation, restricted).await? {
            return Ok(None);
        }
        let root = executable.parent().unwrap_or(Path::new(".")).to_path_buf();
        let package = Installed {
            source: source.into(),
            root,
            version: None,
            resources: PackageResources {
                extensions: vec![executable],
                ..PackageResources::default()
            },
        };
        config::update_object(&config::agent_dir().join("packages/index.json"), |index| {
            index.insert(key(source), serde_json::to_value(&package)?);
            Ok(())
        })?;
        return Ok(Some(package));
    }
    let generation = package_install::new_generation(&directory)?;
    let install_source = if let Some(specification) = source.strip_prefix("cargo:") {
        let (name, version) = specification
            .rsplit_once('@')
            .map_or((specification, None), |(name, version)| {
                (name, Some(version))
            });
        InstallSource::Registry { name, version }
    } else if let Some(specification) = source.strip_prefix("git:") {
        check_workspace()?;
        if ambiguous_git_reference(specification) {
            eprintln!(
                "Ambiguous Git package source: using the last @ as the ref separator for compatibility; use #ref to disambiguate"
            );
        }
        let (url, reference) = git_reference(specification);
        InstallSource::Git { url, reference }
    } else {
        InstallSource::Local(Path::new(source))
    };
    let mut policy = activation.map(|args| Activation {
        args,
        restricted,
        restrict_builds,
        cargo_home: None,
    });
    let PreparedPackage {
        root,
        version,
        manifest,
        installed_binaries,
        ..
    } = package_install::prepare_with_policy(
        install_source,
        &directory,
        generation.path(),
        offline,
        &Runner::Cli { source, cleanup },
        policy
            .as_mut()
            .map(|p| p as &mut dyn package_install::CliPreparation),
    )
    .await?;
    check_workspace()?;
    let pi = manifest_pi(&manifest)?;
    let resources = collect_package_resources(&root, pi, installed_binaries)?;
    for executable in &resources.extensions {
        if !validate_package_executable(executable, activation, restricted).await? {
            // Every executable must pass validation before this package is cached.
            return Ok(None);
        }
    }
    check_workspace()?;
    let retain_generation = root.starts_with(generation.path())
        || resources
            .extensions
            .iter()
            .any(|path| path.starts_with(generation.path()));
    let package = Installed {
        source: source.into(),
        root,
        version,
        resources,
    };
    if retain_generation {
        let _ = generation.keep();
    }
    config::update_object(&config::agent_dir().join("packages/index.json"), |index| {
        index.insert(key(source), serde_json::to_value(&package)?);
        Ok(())
    })?;
    Ok(Some(package))
}

fn collect_package_resources(
    root: &Path,
    pi: &Value,
    installed_binaries: Vec<PathBuf>,
) -> Result<PackageResources> {
    let explicit = ["extensions", "skills", "prompts", "themes"]
        .iter()
        .any(|name| pi.get(name).is_some());
    let extensions = package_install::collect_executables(
        root,
        pi,
        explicit,
        installed_binaries,
        None,
        extension_selected,
    )?;
    let mut resources = PackageResources {
        extensions,
        ..PackageResources::default()
    };
    for (name, target, suffix) in [
        ("skills", &mut resources.skills, "SKILL.md"),
        ("prompts", &mut resources.prompts, ".md"),
    ] {
        let patterns = pi
            .get(name)
            .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
            .transpose()?
            .unwrap_or_else(|| {
                if explicit {
                    Vec::new()
                } else {
                    vec![name.into()]
                }
            });
        validate_patterns(&patterns)?;
        if name == "prompts" {
            *target = collect_package_prompts(root, &patterns);
            continue;
        }
        for entry in ignore::WalkBuilder::new(root)
            .hidden(false)
            .git_ignore(false)
            .filter_entry(|entry| {
                !matches!(
                    entry.file_name().to_str(),
                    Some(".git" | "target" | "node_modules")
                )
            })
            .build()
            .flatten()
        {
            if entry.file_type().is_some_and(|kind| kind.is_file())
                && entry.file_name().to_string_lossy().ends_with(suffix)
                && manifest_selected(entry.path(), root, &patterns)
            {
                target.push(entry.into_path());
            }
        }
    }
    resources.themes = collect_package_themes(root, pi)?;
    Ok(resources)
}

fn collect_package_prompts(root: &Path, patterns: &[String]) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    let overrides: Vec<String> = patterns
        .iter()
        .filter(|p| p.starts_with(['!', '+', '-']))
        .cloned()
        .collect();
    let plain: Vec<_> = patterns
        .iter()
        .filter(|p| !p.starts_with(['!', '+', '-']))
        .collect();
    // Override-only manifests historically selected from the package contents.
    // Do not follow symlinks while gathering that implicit candidate set.
    let implicit = plain.is_empty() && !overrides.is_empty();
    let sources: Vec<PathBuf> = if implicit {
        paths.extend(legacy_prompt_candidates(root, None, false));
        Vec::new()
    } else {
        plain
            .iter()
            .flat_map(|pattern| {
                let pattern = pattern.replace('\\', "/");
                if has_path_glob(&pattern) {
                    if !pattern.trim_start_matches("./").contains('/') {
                        let mut legacy = legacy_prompt_candidates(root, None, true);
                        legacy.retain(|path| resource_matches(path, root, &pattern, false, true));
                        legacy.sort();
                        legacy
                    } else {
                        expand_prompt_glob(root, &pattern)
                    }
                } else {
                    let mut sources = vec![root.join(&pattern)];
                    if pattern.ends_with(".md") && !pattern.trim_start_matches("./").contains('/') {
                        let mut legacy = legacy_prompt_candidates(root, None, true);
                        legacy.retain(|path| resource_matches(path, root, &pattern, false, true));
                        legacy.sort();
                        sources.extend(legacy);
                    }
                    sources
                }
            })
            .collect()
    };
    for source in sources {
        if source.is_file() {
            paths.push(source);
        } else if source.is_dir() {
            // A selected directory is the ignore root, including when it is a symlink.
            for entry in ignore::WalkBuilder::new(&source)
                .hidden(true)
                .parents(false)
                .git_ignore(true)
                .require_git(false)
                .git_global(false)
                .git_exclude(false)
                .add_custom_ignore_filename(".fdignore")
                .follow_links(true)
                .filter_entry(|entry| entry.file_name() != "node_modules")
                .build()
                .flatten()
            {
                if entry.file_type().is_some_and(|kind| kind.is_file())
                    && entry.file_name().to_string_lossy().ends_with(".md")
                {
                    paths.push(entry.into_path());
                }
            }
        }
    }
    // Exact force-includes may select a file outside the plain source entries.
    for path in overrides.iter().filter_map(|p| p.strip_prefix('+')) {
        let path = root.join(path.replace('\\', "/"));
        paths.extend(legacy_prompt_candidates(root, Some(&path), false));
    }
    if !overrides.is_empty() {
        paths.retain(|path| manifest_selected(path, root, &overrides));
    }
    let mut seen = std::collections::HashSet::new();
    paths.retain(|path| seen.insert(dunce::simplified(path).to_path_buf()));
    paths
}

// Match package-wide candidate rules without traversing directory links.
// An exact target prunes traversal to its ancestors and cannot escape the root.
fn legacy_prompt_candidates(
    root: &Path,
    target: Option<&Path>,
    include_file_links: bool,
) -> Vec<PathBuf> {
    if let Some(target) = target {
        let Ok(relative) = target.strip_prefix(root) else {
            return Vec::new();
        };
        if relative
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Vec::new();
        }
    }
    let target_for_filter = target.map(Path::to_path_buf);
    ignore::WalkBuilder::new(root)
        .hidden(false)
        .git_ignore(false)
        .follow_links(false)
        .filter_entry(move |entry| {
            !matches!(
                entry.file_name().to_str(),
                Some(".git" | "target" | "node_modules")
            ) && target_for_filter
                .as_ref()
                .is_none_or(|target| target.starts_with(entry.path()))
        })
        .build()
        .flatten()
        .filter(|entry| {
            entry.file_type().is_some_and(|kind| {
                kind.is_file()
                    || (include_file_links && kind.is_symlink() && entry.path().is_file())
            }) && entry.file_name().to_string_lossy().ends_with(".md")
                && target.is_none_or(|target| entry.path() == target)
        })
        .map(|entry| entry.into_path())
        .collect()
}

fn expand_prompt_glob(root: &Path, pattern: &str) -> Vec<PathBuf> {
    let Some(patterns) = expand_prompt_braces(pattern) else {
        return Vec::new();
    };
    let mut paths: Vec<_> = patterns
        .iter()
        .flat_map(|pattern| expand_prompt_glob_variant(root, pattern))
        .collect();
    paths.sort();
    paths.dedup();
    paths
}

// Expand alternatives before splitting into path components for traversal pruning.
fn expand_prompt_braces(pattern: &str) -> Option<Vec<String>> {
    let mut start = None;
    let mut depth = 0;
    let mut in_class = false;
    let mut separators = Vec::new();
    for (index, ch) in pattern.char_indices() {
        match ch {
            '[' if !in_class => in_class = true,
            ']' if in_class => in_class = false,
            '{' if !in_class => {
                if depth == 0 {
                    start = Some(index);
                }
                depth += 1;
            }
            ',' if !in_class && depth == 1 => separators.push(index),
            '}' if !in_class && depth > 0 => {
                depth -= 1;
                if depth == 0 {
                    let start = start?;
                    let mut variants = Vec::new();
                    let mut begin = start + 1;
                    for end in separators.into_iter().chain(std::iter::once(index)) {
                        let next = format!(
                            "{}{}{}",
                            &pattern[..start],
                            &pattern[begin..end],
                            &pattern[index + 1..]
                        );
                        variants.extend(expand_prompt_braces(&next)?);
                        if variants.len() > 256 {
                            return None;
                        }
                        begin = end + 1;
                    }
                    return Some(variants);
                }
            }
            _ => {}
        }
    }
    Some(vec![pattern.to_owned()])
}

fn package_glob_path(pattern: &str) -> PathBuf {
    PathBuf::from(pattern.replace(['/', '\\'], std::path::MAIN_SEPARATOR_STR))
}

fn split_package_glob<'a>(
    root: &Path,
    input: &'a Path,
    is_pattern: impl Fn(&str) -> bool,
) -> Option<(PathBuf, &'a Path)> {
    use std::path::Component;

    let mut literal = root.to_path_buf();
    let mut components = input.components();
    loop {
        let suffix = components.as_path();
        match components.next() {
            Some(Component::Normal(name)) if is_pattern(&name.to_string_lossy()) => {
                // A parent after a pattern component would widen the search.
                if components.any(|part| part == Component::ParentDir) {
                    return None;
                }
                return Some((literal, suffix));
            }
            Some(Component::CurDir) => {}
            Some(Component::ParentDir) => {
                if matches!(literal.components().next_back(), Some(Component::Normal(_))) {
                    literal.pop();
                } else if !literal.has_root() {
                    return None;
                }
            }
            // On Windows a root without a prefix replaces the directories and
            // keeps the package's drive or share.
            Some(part) => literal.push(part),
            None => return Some((literal, suffix)),
        }
    }
}

fn package_glob_spelling(literal: &Path, suffix: &Path) -> String {
    let mut pattern = globset::escape(&literal.to_string_lossy().replace('\\', "/"));
    if !suffix.as_os_str().is_empty() {
        if (literal.has_root() || literal.parent().is_some()) && !pattern.ends_with('/') {
            pattern.push('/');
        }
        pattern.push_str(&suffix.to_string_lossy().replace('\\', "/"));
    }
    pattern
}

fn is_package_theme_glob(pattern: &str) -> bool {
    if pattern.starts_with("file://") {
        pi_rs_file_url::written_file_url_segments(pattern)
            .iter()
            .any(|part| part.contains(['*', '?']))
    } else {
        pattern.contains(['*', '?'])
    }
}

fn normalize_package_theme_glob(root: &Path, pattern: &str) -> Option<String> {
    use std::path::Component;

    // Once the entry is a glob, brackets, braces and extglobs also mark
    // pattern components. Resolving a parent across one widens the search.
    let is_pattern = |part: &str| has_path_glob(part) || has_extglob(part);
    if pattern.starts_with("file://") {
        let segments = pi_rs_file_url::written_file_url_segments(pattern);
        if segments
            .iter()
            .skip_while(|part| !is_pattern(part))
            .any(|part| part == "..")
        {
            return None;
        }
        let path = pi_rs_file_url::to_file_path(pattern).ok()?;
        let spelling = path.to_str()?.replace('\\', "/");
        pi_rs_coding_agent::package_manifest::resource_glob(&spelling, false).ok()?;
        return Some(spelling);
    }
    #[cfg(windows)]
    let windows_pattern = pi_rs_coding_agent::windows_shell_path(pattern);
    #[cfg(windows)]
    let pattern = windows_pattern.as_str();
    let input = package_glob_path(pattern);
    if pattern.starts_with("~/") || (cfg!(windows) && pattern.starts_with("~\\")) {
        // Validate before resource matching expands and normalizes the home path.
        split_package_glob(root, &input, is_pattern)?;
        return Some(pattern.to_owned());
    }
    let rooted_on_package_volume = input.has_root() && !input.is_absolute();
    let mut normalized = if rooted_on_package_volume
        || input.components().any(|part| part == Component::ParentDir)
    {
        let (literal, suffix) = split_package_glob(dunce::simplified(root), &input, is_pattern)?;
        let suffix: PathBuf = suffix.components().collect();
        package_glob_spelling(dunce::simplified(&literal), &suffix)
    } else {
        // Components remove interior dots and repeated separators. A leading
        // dot keeps a literal tilde relative during resource matching.
        let path: PathBuf = input.components().collect();
        let mut normalized = path.to_string_lossy().replace('\\', "/");
        if normalized.starts_with("~/") {
            normalized.insert_str(0, "./");
        }
        normalized
    };
    let directory_only = matches!(pattern.rsplit(['/', '\\']).next(), Some("" | "."));
    if directory_only && !normalized.ends_with('/') {
        normalized.push('/');
    }
    Some(normalized)
}

fn expand_prompt_glob_variant(root: &Path, pattern: &str) -> Vec<PathBuf> {
    let root = dunce::simplified(root);
    let input = package_glob_path(pattern);
    let Some((literal, suffix)) = split_package_glob(root, &input, has_path_glob) else {
        return Vec::new();
    };
    let literal_count = literal
        .components()
        .filter(|c| matches!(c, std::path::Component::Normal(_)))
        .count();
    let suffix: PathBuf = suffix.components().collect();
    let pattern_path = literal.join(&suffix);
    let Ok(glob) = pi_rs_coding_agent::package_manifest::resource_glob(
        &package_glob_spelling(&literal, &suffix),
        false,
    ) else {
        return Vec::new();
    };
    let matcher = glob.compile_matcher();
    let mut base = literal;
    // A wildcard directly under a filesystem root must not cause a root-wide scan.
    if base.parent().is_none() {
        if root.starts_with(&base) {
            base = root.to_path_buf();
        } else {
            return Vec::new();
        }
    }
    let Some(prefix) = PromptGlobPrefix::new(&pattern_path, literal_count) else {
        return Vec::new();
    };
    let depth = prefix.max_depth(&base);
    let mut matches: Vec<_> = ignore::WalkBuilder::new(base)
        .max_depth(depth)
        .hidden(true)
        .parents(false)
        .ignore(false)
        .git_ignore(false)
        .git_global(false)
        .git_exclude(false)
        .follow_links(false)
        .filter_entry(move |entry| entry.depth() == 0 || prefix.can_match(entry.path()))
        .build()
        .flatten()
        .filter(|entry| {
            let entry_components: Vec<_> = entry.path().components().collect();
            let root_components: Vec<_> = root.components().collect();
            let common = entry_components.iter().zip(&root_components).take_while(|(a, b)| a == b).count();
            entry_components[common..].iter().all(|c| {
                !matches!(c, std::path::Component::Normal(name) if name.to_string_lossy().starts_with('.'))
            }) && matcher.is_match(entry.path())
        })
        .map(|entry| entry.into_path())
        .collect();
    matches.sort();
    matches
}

// A component NFA lets the walker discard subtrees that cannot match, including
// patterns with **, without traversing every descendant of the fixed prefix.
struct PromptGlobPrefix {
    components: Vec<Option<globset::GlobMatcher>>,
}

impl PromptGlobPrefix {
    fn new(pattern: &Path, literal_count: usize) -> Option<Self> {
        let mut components = Vec::new();
        for component in pattern.components() {
            if let std::path::Component::Normal(name) = component {
                let name = name.to_string_lossy();
                if components.len() >= literal_count && name == "**" {
                    components.push(None);
                } else {
                    let escaped;
                    let name = if components.len() < literal_count {
                        escaped = globset::escape(&name);
                        escaped.as_str()
                    } else {
                        name.as_ref()
                    };
                    let glob = globset::GlobBuilder::new(name)
                        .literal_separator(true)
                        .backslash_escape(false)
                        .build()
                        .ok()?;
                    components.push(Some(glob.compile_matcher()));
                }
            }
        }
        Some(Self { components })
    }

    fn max_depth(&self, base: &Path) -> Option<usize> {
        if self.components.iter().any(Option::is_none) {
            None
        } else {
            let count = base
                .components()
                .filter(|c| matches!(c, std::path::Component::Normal(_)))
                .count();
            Some(self.components.len().saturating_sub(count))
        }
    }

    fn can_match(&self, path: &Path) -> bool {
        let mut states = vec![false; self.components.len() + 1];
        states[0] = true;
        for component in path.components().filter_map(|c| match c {
            std::path::Component::Normal(name) => Some(name),
            _ => None,
        }) {
            self.expand_globstars(&mut states);
            let mut next = vec![false; states.len()];
            for (index, matcher) in self.components.iter().enumerate() {
                if states[index] {
                    match matcher {
                        None => next[index] = true,
                        Some(matcher) if matcher.is_match(component) => next[index + 1] = true,
                        _ => {}
                    }
                }
            }
            states = next;
        }
        self.expand_globstars(&mut states);
        states.iter().any(|state| *state)
    }

    fn expand_globstars(&self, states: &mut [bool]) {
        for (index, matcher) in self.components.iter().enumerate() {
            if states[index] && matcher.is_none() {
                states[index + 1] = true;
            }
        }
    }
}
fn scaffold(path: &Path, dev_path: Option<&Path>) -> Result<()> {
    if path.exists() {
        return Err(Error::Config("extension destination already exists".into()));
    }
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| {
            !name.is_empty()
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
        })
        .ok_or_else(|| Error::Config("extension directory needs a Cargo-compatible name".into()))?;
    let dependency = |crate_name: &str| -> Result<String> {
        if let Some(root) = dev_path {
            let directory = if crate_name == "pi-rs-core" {
                "core"
            } else {
                "extensions"
            };
            Ok(format!(
                "{{ path = {} }}",
                serde_json::to_string(&root.canonicalize()?.join("crates").join(directory))?
            ))
        } else {
            Ok("{ git = \"https://github.com/quantum-box/pi-rs\", branch = \"main\" }".into())
        }
    };
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let staging = tempfile::tempdir_in(parent)?;
    std::fs::create_dir(staging.path().join("src"))?;
    std::fs::write(
        staging.path().join("Cargo.toml"),
        format!(
            "[package]\nname = {name:?}\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.pi]\nextensions = [{name:?}]\n\n[dependencies]\npi-rs-core = {}\npi-rs-extensions = {}\n",
            dependency("pi-rs-core")?,
            dependency("pi-rs-extensions")?
        ),
    )?;
    let source = include_str!("../../extensions/examples/project_notes.rs")
        .lines()
        .filter(|line| !line.starts_with("//! "))
        .collect::<Vec<_>>()
        .join("\n")
        .replace("ProjectNotes", "NativeExtension")
        .replace("project-notes", name);
    std::fs::write(staging.path().join("src/main.rs"), source)?;
    std::fs::rename(staging.path(), path)?;
    output(json!({"type":"extension_created","path":path}));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn project_trust_keeps_cargo_invocations_independent_of_changed_config() {
        use clap::Parser;
        use package_install::CliPreparation;

        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("project");
        let generation = root.path().join("installation");
        let configs = workspace.join(".cargo");
        std::fs::create_dir_all(&configs).unwrap();
        std::fs::create_dir(&generation).unwrap();
        let mut args = Cli::parse_from(["pi", "--no-trust"]);
        args.workspace = workspace;
        let mut policy = Activation {
            args: &args,
            restricted: true,
            restrict_builds: false,
            cargo_home: None,
        };
        let install = policy.cargo(true, &generation).unwrap();
        std::fs::write(
            configs.join("config.toml"),
            "[env]\nPI_TRUST_TEST='later'\n",
        )
        .unwrap();
        let metadata = policy.cargo(false, &generation).unwrap();
        let build = policy.cargo(false, &generation).unwrap();
        let home = policy
            .cargo_home
            .as_ref()
            .unwrap()
            .path()
            .canonicalize()
            .unwrap();
        assert!(home.starts_with(generation.canonicalize().unwrap()));
        for command in [install, metadata, build] {
            let command = command.as_std();
            assert_eq!(command.get_current_dir(), Some(Path::new("/")));
            assert_eq!(
                command
                    .get_envs()
                    .find(|(k, _)| *k == "CARGO_HOME")
                    .unwrap()
                    .1,
                Some(home.as_os_str())
            );
        }
        assert_eq!(std::fs::read_dir(&home).unwrap().count(), 0);
        drop(policy);
        assert!(!home.exists());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn project_trust_offline_cache_reuses_only_external_dependency_inputs() {
        use clap::Parser;
        let root = tempfile::tempdir().unwrap();
        let mut args = Cli::parse_from(["pi", "--offline", "--no-trust"]);
        args.workspace = root.path().join("workspace");
        let cache = root.path().join("cache");
        let home = root.path().join("private");
        for dir in ["registry/index", "registry/cache", "registry/src", "git"] {
            std::fs::create_dir_all(cache.join(dir)).unwrap();
        }
        std::fs::create_dir_all(args.workspace.join("git/db")).unwrap();
        std::fs::create_dir(&home).unwrap();
        std::fs::write(cache.join("config.toml"), "[env]\nPI_TEST_MARKER = 'cache'").unwrap();
        std::fs::write(cache.join("registry/cache/example.crate"), "cached").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(args.workspace.join("git/db"), cache.join("git/db")).unwrap();
        #[cfg(windows)]
        junction::create(args.workspace.join("git/db"), cache.join("git/db")).unwrap();
        offline_cargo_cache(&args, &cache, &home).unwrap();
        assert_eq!(std::fs::read(home.join("registry/cache/example.crate")).unwrap(), b"cached");
        assert!(home.join("registry/index").is_dir());
        for dir in ["config.toml", "registry/src", "git/db"] {
            assert!(!home.join(dir).exists(), "{dir}");
        }
        std::fs::remove_dir_all(&home).unwrap();
        assert_eq!(std::fs::read(cache.join("registry/cache/example.crate")).unwrap(), b"cached");
        let other = root.path().join("other");
        std::fs::create_dir(&other).unwrap();
        offline_cargo_cache(&args, &args.workspace, &other).unwrap();
        assert_eq!(std::fs::read_dir(other).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn project_trust_rejects_workspace_package_aliases_before_preparation() {
        use clap::Parser;
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("workspace");
        let user_packages = root.path().join("user-packages");
        std::fs::create_dir(&workspace).unwrap();
        std::fs::create_dir(&user_packages).unwrap();
        let manifest = workspace.join("package");
        std::fs::create_dir(&manifest).unwrap();
        let alias = user_packages.join("alias");
        std::os::unix::fs::symlink(&manifest, &alias).unwrap();
        let mut args = Cli::parse_from(["pi", "--no-trust"]);
        args.workspace = workspace;
        args.project_workspace =
            Some(super::super::project_trust::WorkspaceIdentity::capture(&args.workspace).unwrap());
        assert!(admit_user_package_preparation(&args, &alias).is_err());
        assert!(admit_user_package_preparation(&args, &user_packages).is_ok());
    }

    #[test]
    fn package_update_notice_keeps_configured_source_shadowed_by_transient_pin() {
        use clap::Parser;
        let source = "git:https://example.invalid/team/repo.git";
        let mut args = Cli::parse_from(["pi"]);
        args.trusted = false;
        args.extensions.push(format!("{source}#v1"));
        args.settings = serde_json::from_value(json!({
            "value": {},
            "resource_layers": [[config::agent_dir(), {"packages": [source]}]],
            "diagnostics": [],
            "live_auto_retry": null,
            "live_auto_compaction": null
        })).unwrap();

        let launch = declarations(&args).unwrap();
        assert_eq!(launch.len(), 1);
        assert!(launch[0].transient);
        assert_eq!(launch[0].source, args.extensions[0]);
        let updates =
            configured_resource_declarations(&args, args.trusted, &BTreeSet::new(), |_| false)
                .unwrap();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].source, source);
        assert!(!updates[0].transient);
    }

    #[test]
    fn worker_package_discovery_keeps_recovered_scope_after_disk_repair() {
        use clap::Parser;
        let root = tempfile::tempdir().unwrap();
        let project = root.path().join("project");
        std::fs::create_dir_all(project.join(".pi")).unwrap();
        std::fs::write(
            project.join(".pi/settings.json"),
            json!({"packages":["git:https://example.com/new.git"]}).to_string(),
        )
        .unwrap();
        let mut args = Cli::parse_from(["pi"]);
        args.workspace = project.clone();
        args.trusted = true;
        for (worker, diagnostics) in [
            (true, vec!["previous scope could not be read"]),
            (false, vec![]),
        ] {
            args.worker_settings_stdin = worker;
            args.settings = serde_json::from_value(json!({
            "value":{},
            "resource_layers":[[config::agent_dir(),{}],[project.join(".pi"),{"packages":["git:https://example.com/old.git"]}]],
            "diagnostics":diagnostics,
            "live_auto_retry":null,
            "live_auto_compaction":null
        })).unwrap();
            let entries = declarations(&args).unwrap();
            assert_eq!(entries.len(), 1);
            assert!(
                entries[0].source.contains("old.git"),
                "{}",
                entries[0].source
            );
            let listing = configured_packages(&args).unwrap();
            assert_eq!(listing.len(), 1);
            assert!(
                listing[0].0.source.contains("old.git"),
                "{}",
                listing[0].0.source
            );
            let layered = resource_declarations(&args, false).unwrap();
            assert_eq!(layered.len(), 1);
            assert!(
                layered[0].source.contains("old.git"),
                "{}",
                layered[0].source
            );
            let sources = configured_update_sources(&args).unwrap();
            assert_eq!(sources.len(), 1);
            assert!(sources[0].contains("old.git"), "{sources:?}");
        }
    }

    // A private test subprocess: the child owns a connection until it exits,
    // letting the test observe that exact process without relying on PID reuse.
    #[test]
    fn local_package_filter_error_stops_later_resource_types() {
        const CHILD: &str = "PI_RS_LOCAL_FILTER_TEST_DIR";
        let Some(directory) = std::env::var_os(CHILD) else {
            let temporary = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "packages::tests::local_package_filter_error_stops_later_resource_types",
                    "--nocapture",
                ])
                .env(CHILD, temporary.path())
                .env("PI_RS_HOME", temporary.path().join("agent"))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        };
        use clap::Parser;
        let directory = PathBuf::from(directory);
        let agent = config::agent_dir();
        std::fs::create_dir_all(agent.join("packages")).unwrap();
        let mut index = serde_json::Map::new();
        let mut sources = Vec::new();
        for name in ["first", "second"] {
            let root = directory.join(name);
            for subdir in ["skills/demo", "prompts", "themes"] {
                std::fs::create_dir_all(root.join(subdir)).unwrap();
            }
            std::fs::write(root.join("skills/demo/SKILL.md"), "skill").unwrap();
            std::fs::write(root.join("prompts/demo.md"), "prompt").unwrap();
            std::fs::write(root.join("themes/demo.json"), "{}").unwrap();
            let source = normalize(&root.to_string_lossy(), &directory).unwrap();
            let installed = Installed {
                source: source.clone(),
                root: PathBuf::from(&source),
                version: None,
                resources: collect_package_resources(Path::new(&source), &json!({}), Vec::new())
                    .unwrap(),
            };
            index.insert(key(&source), serde_json::to_value(installed).unwrap());
            sources.push(source);
        }
        let settings = json!({"packages": [
            {"source": sources[0], "prompts": ["file:///bad%2Fpath"]},
            {"source": sources[1]}
        ]});
        std::fs::write(agent.join("settings.json"), settings.to_string()).unwrap();
        let mut args = Cli::parse_from(["pi", "--no-trust"]);
        // Exercise user-package filters with eligible sources outside the workspace.
        args.workspace = directory.join("workspace");
        std::fs::create_dir(&args.workspace).unwrap();
        let project_settings = args.project_directory().join(".pi/settings.json");
        // Before package preparation, theme discovery still honors earlier failures.
        let themes = startup_themes(&args, false).unwrap();
        assert_eq!(themes.len(), 1);
        assert!(themes[0].starts_with(&sources[1]));
        std::fs::write(directory.join("first/package.json"), "{}").unwrap();
        assert_eq!(startup_themes(&args, false).unwrap().len(), 1);
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(index.clone()).to_string(),
        )
        .unwrap();
        let resources = resources_for(&args, false).unwrap();
        assert_eq!(resources.skills.len(), 2);
        assert_eq!(resources.prompts.len(), 1);
        assert_eq!(resources.themes.len(), 1);
        assert!(resources.themes[0].starts_with(&sources[1]));
        assert_eq!(startup_themes(&args, false).unwrap(), themes);
        // Pi-only prompts affect diagnostics without becoming native resources.
        std::fs::write(
            directory.join("first/package.json"),
            json!({"pi":{
                "prompts":["./prompts/*.md"], "themes":["themes"]
            }})
            .to_string(),
        )
        .unwrap();
        let resources = resources_for(&args, false).unwrap();
        assert_eq!(resources.prompts.len(), 1);
        assert_eq!(resources.themes.len(), 1);
        assert_eq!(startup_themes(&args, false).unwrap().len(), 1);
        std::fs::remove_file(agent.join("packages/index.json")).unwrap();
        assert_eq!(startup_themes(&args, false).unwrap().len(), 1);
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(index.clone()).to_string(),
        )
        .unwrap();
        // Empty Pi candidates do not evaluate an unrelated invalid settings glob.
        std::fs::remove_file(directory.join("first/prompts/demo.md")).unwrap();
        std::fs::write(
            directory.join("first/package.json"),
            json!({"pi":{"prompts":[],"themes":["themes"]}}).to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[
                {"source":sources[0],"prompts":["["]}, {"source":sources[1]}
            ]})
            .to_string(),
        )
        .unwrap();
        assert_eq!(startup_themes(&args, false).unwrap().len(), 2);
        assert_eq!(resources_for(&args, false).unwrap().themes.len(), 2);
        let empty_remote = "git:https://example.com/empty/pkg#rev";
        let mut empty_index = index.clone();
        let mut empty_package: Installed =
            serde_json::from_value(empty_index[&key(&sources[0])].clone()).unwrap();
        empty_package.source = empty_remote.into();
        empty_index.insert(
            key(empty_remote),
            serde_json::to_value(empty_package).unwrap(),
        );
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(empty_index).to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[{"source":empty_remote,"prompts":["["]}]}).to_string(),
        )
        .unwrap();
        assert_eq!(resources_for(&args, false).unwrap().themes.len(), 1);
        std::fs::write(directory.join("first/prompts/demo.md"), "prompt").unwrap();
        // Manifest overrides are evaluated before settings filters. Remote
        // errors propagate, while local package errors stop only that package.
        std::fs::write(
            directory.join("first/package.json"),
            json!({"pi":{
                "prompts":["prompts/demo.md","!**","+file:///bad%2Fpath"], "themes":["themes"]
            }})
            .to_string(),
        )
        .unwrap();
        let remote = "git:https://example.com/diagnostic/pkg#rev";
        let mut remote_index = index.clone();
        let mut remote_package: Installed =
            serde_json::from_value(remote_index[&key(&sources[0])].clone()).unwrap();
        remote_package.source = remote.into();
        remote_index.insert(key(remote), serde_json::to_value(remote_package).unwrap());
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(remote_index).to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[{"source":remote,"prompts":["["]}]}).to_string(),
        )
        .unwrap();
        assert!(
            resources_for(&args, false)
                .err()
                .unwrap()
                .to_string()
                .contains("encoded")
        );
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[{"source":sources[0],"prompts":["["]}, {"source":sources[1]}]})
                .to_string(),
        )
        .unwrap();
        assert_eq!(resources_for(&args, false).unwrap().themes.len(), 1);
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(index.clone()).to_string(),
        )
        .unwrap();
        std::fs::remove_file(directory.join("first/package.json")).unwrap();
        // An error while evaluating themes preserves earlier prompt resources.
        let settings = json!({"packages": [
            {"source": sources[0], "themes": ["file:///bad%2Fpath"]},
            {"source": sources[1]}
        ]});
        std::fs::write(agent.join("settings.json"), settings.to_string()).unwrap();
        let resources = resources_for(&args, false).unwrap();
        assert_eq!(resources.prompts.len(), 2);
        assert_eq!(resources.themes.len(), 1);
        assert_eq!(startup_themes(&args, false).unwrap().len(), 1);
        // Startup must not validate unrelated filters when no file URL is involved.
        let settings = json!({"packages": [
            {"source": sources[0], "prompts": ["["]}, {"source": sources[1]}
        ]});
        std::fs::write(agent.join("settings.json"), settings.to_string()).unwrap();
        assert_eq!(startup_themes(&args, false).unwrap().len(), 2);
        // Project deltas run before separate user declarations and reserve
        // explicitly disabled paths while leaving others to user defaults.
        std::fs::create_dir_all(project_settings.parent().unwrap()).unwrap();
        std::fs::write(
            &project_settings,
            json!({"packages":[
                {"source":sources[0],"autoload":false,"prompts":["-prompts/demo.md"]}
            ]})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[
                {"source":sources[0]}, {"source":sources[1]}
            ]})
            .to_string(),
        )
        .unwrap();
        args.trusted = true;
        assert_eq!(resources_for(&args, false).unwrap().prompts.len(), 1);
        assert_eq!(startup_themes(&args, false).unwrap().len(), 2);
        // An error stops only the project declaration. The user declaration
        // still contributes prompts and themes, after prior project skills.
        std::fs::write(&project_settings, json!({"packages":[
            {"source":sources[0],"autoload":false,"skills":["+skills/demo"],"prompts":["file:///bad%2Fpath"]}
        ]}).to_string()).unwrap();
        let resources = resources_for(&args, false).unwrap();
        assert_eq!(resources.skills.len(), 2);
        assert_eq!(resources.prompts.len(), 2);
        assert_eq!(resources.themes.len(), 2);
        assert_eq!(startup_themes(&args, false).unwrap().len(), 2);
        // Both user declarations survive a project delta. The first user
        // decision, including an explicit disable, takes precedence.
        std::fs::write(
            &project_settings,
            json!({"packages":[
                {"source":sources[0],"autoload":false}
            ]})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[
                {"source":sources[0],"prompts":["!prompts/*.md"]},
                {"source":sources[0],"prompts":["+prompts/demo.md"]},
                {"source":sources[1]}
            ]})
            .to_string(),
        )
        .unwrap();
        assert_eq!(resources_for(&args, false).unwrap().prompts.len(), 1);
        // The first matching delta fixes the position, even if it initially
        // disables a resource. A later delta can enable it in that same position.
        let ordered = directory.join("ordered");
        std::fs::create_dir_all(ordered.join("themes")).unwrap();
        for name in ["alpha.json", "zeta.json", "untouched.json"] {
            std::fs::write(ordered.join("themes").join(name), "{}").unwrap();
        }
        std::fs::write(
            ordered.join("package.json"),
            json!({"pi":{"themes":["themes/alpha.json", "themes/zeta.json", "themes/untouched.json"]}})
                .to_string(),
        )
        .unwrap();
        std::fs::write(
            &project_settings,
            json!({"packages":[{
                "source":ordered,
                "autoload":false,
                "themes":["-themes/zeta.json","themes/alpha.json","+themes/zeta.json"]
            }]})
            .to_string(),
        )
        .unwrap();
        std::fs::write(agent.join("settings.json"), "{}").unwrap();
        let names: Vec<_> = startup_themes(&args, false)
            .unwrap()
            .iter()
            .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["zeta.json", "alpha.json"]);

        // A project delta resolves against the first user source even when
        // its own revision differs.
        std::fs::write(
            &project_settings,
            json!({"packages":[
                {"source":"git:https://example.com/org/repo#project","autoload":false}
            ]})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[
                {"source":"git:https://example.com/org/repo#user"},
                {"source":"git:https://example.com/org/repo#other"}
            ]})
            .to_string(),
        )
        .unwrap();
        let plan = resource_declarations(&args, false).unwrap();
        assert_eq!(plan.len(), 3);
        assert!(plan[0].source.ends_with("#user"));
        assert!(plan[1].source.ends_with("#user"));
        assert!(plan[2].source.ends_with("#other"));
        // Different cached checkouts must not bypass the first checkout's
        // project exclusion when Pi resolves them to one managed Git path.
        let saved_index = std::fs::read(agent.join("packages/index.json")).unwrap();
        let mut revision_index: serde_json::Map<String, Value> =
            serde_json::from_slice(&saved_index).unwrap();
        for (source, root) in [
            ("git:https://example.com/org/repo#user", &sources[0]),
            ("git:https://example.com/org/repo#other", &sources[1]),
        ] {
            let resources =
                collect_package_resources(Path::new(root), &json!({}), Vec::new()).unwrap();
            revision_index.insert(
                key(source),
                serde_json::to_value(Installed {
                    source: source.into(),
                    root: PathBuf::from(root),
                    version: None,
                    resources,
                })
                .unwrap(),
            );
        }
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(revision_index).to_string(),
        )
        .unwrap();
        std::fs::write(&project_settings, json!({"packages":[
            {"source":"git:https://example.com/org/repo#project","autoload":false,"prompts":["-prompts/demo.md"]}
        ]}).to_string()).unwrap();
        assert!(resources_for(&args, false).unwrap().prompts.is_empty());
        // If the first source is unavailable, the later source still works.
        let mut later_only: serde_json::Map<String, Value> =
            serde_json::from_slice(&std::fs::read(agent.join("packages/index.json")).unwrap())
                .unwrap();
        later_only.remove(&key("git:https://example.com/org/repo#user"));
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(later_only).to_string(),
        )
        .unwrap();
        assert!(resources_for(&args, false).unwrap().prompts.is_empty());
        args.offline = true;
        assert!(resources_for(&args, false).unwrap().prompts.is_empty());
        args.offline = false;
        let mut broken: serde_json::Map<String, Value> =
            serde_json::from_slice(&std::fs::read(agent.join("packages/index.json")).unwrap())
                .unwrap();
        let unavailable = Installed {
            source: "git:https://example.com/org/repo#user".into(),
            root: directory.join("deleted-checkout"),
            version: None,
            resources: PackageResources::default(),
        };
        broken.insert(
            key(&unavailable.source),
            serde_json::to_value(unavailable).unwrap(),
        );
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(broken).to_string(),
        )
        .unwrap();
        assert!(resources_for(&args, false).unwrap().prompts.is_empty());
        assert_eq!(startup_themes(&args, false).unwrap().len(), 1);
        std::fs::write(agent.join("packages/index.json"), saved_index).unwrap();
        // Temporary sources replace configured declarations with the same
        // identity, including when their revisions differ.
        args.extensions
            .push("git:https://example.com/org/repo#cli".into());
        assert!(resource_declarations(&args, false).unwrap().is_empty());
        let transient = resource_declarations(&args, true).unwrap();
        assert_eq!(transient.len(), 1);
        assert!(transient[0].source.ends_with("#cli"));
        args.extensions.clear();
        args.trusted = false;
        args.extensions.push(sources[0].clone());
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[{"source":sources[0]}]}).to_string(),
        )
        .unwrap();
        assert!(resource_declarations(&args, false).unwrap().is_empty());
        assert_eq!(resource_declarations(&args, true).unwrap().len(), 1);
        args.extensions.clear();
        args.trusted = false;
        // A prior matching pattern short-circuits the invalid URL.
        let settings = json!({"packages": [
            {"source": sources[0], "prompts": ["**", "file:///bad%2Fpath"]},
            {"source": sources[1]}
        ]});
        std::fs::write(agent.join("settings.json"), settings.to_string()).unwrap();
        assert_eq!(resources_for(&args, false).unwrap().themes.len(), 2);
        assert_eq!(startup_themes(&args, false).unwrap().len(), 2);
        let settings = json!({"packages": [
            {"source": sources[0], "prompts": ["file:///bad%2Fpath"]},
            {"source": sources[1]}
        ]});
        std::fs::write(agent.join("settings.json"), settings.to_string()).unwrap();
        // Both paths use cached candidates, even when a file has been deleted.
        std::fs::remove_file(directory.join("first/prompts/demo.md")).unwrap();
        assert_eq!(resources_for(&args, false).unwrap().themes.len(), 1);
        assert_eq!(startup_themes(&args, false).unwrap().len(), 1);
        // A file added after installation is not a candidate until preparation.
        index.get_mut(&key(&sources[0])).unwrap()["resources"]["prompts"] = json!([]);
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(index).to_string(),
        )
        .unwrap();
        std::fs::write(directory.join("first/prompts/demo.md"), "prompt").unwrap();
        assert_eq!(resources_for(&args, false).unwrap().themes.len(), 2);
        assert_eq!(startup_themes(&args, false).unwrap().len(), 2);
        // A file source ignores its parent's manifest, resources and filters.
        let file_root = directory.join("file-source");
        std::fs::create_dir_all(file_root.join("themes")).unwrap();
        std::fs::write(file_root.join("themes/demo.json"), "{}").unwrap();
        std::fs::write(
            file_root.join("package.json"),
            json!({"pi":{"themes":["themes"]}}).to_string(),
        )
        .unwrap();
        let file = file_root.join("extension");
        std::fs::write(&file, "fixture").unwrap();
        let source = normalize(&file.to_string_lossy(), &directory).unwrap();
        let root = normalize(&file_root.to_string_lossy(), &directory).unwrap();
        let installed = Installed {
            source: source.clone(),
            root: PathBuf::from(&root),
            version: None,
            resources: PackageResources {
                themes: vec![PathBuf::from(&root).join("themes/demo.json")],
                ..PackageResources::default()
            },
        };
        let mut file_index = serde_json::Map::new();
        file_index.insert(key(&source), serde_json::to_value(installed).unwrap());
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(file_index).to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"packages":[{"source":source,"autoload":false,"extensions":["file:///bad%2Fpath"],"themes":["-file:///bad%2Fpath"]}]}).to_string(),
        )
        .unwrap();
        // Old caches may contain only the parent's theme and never validated
        // the selected file; they cannot activate it until re-prepared.
        assert!(resources_for(&args, false).unwrap().extensions.is_empty());
        assert!(startup_themes(&args, false).unwrap().is_empty());
        let validated = Installed {
            source: source.clone(),
            root: PathBuf::from(&root),
            version: None,
            resources: PackageResources {
                extensions: vec![PathBuf::from(&source)],
                ..PackageResources::default()
            },
        };
        let mut file_index = serde_json::Map::new();
        file_index.insert(key(&source), serde_json::to_value(validated).unwrap());
        std::fs::write(
            agent.join("packages/index.json"),
            Value::Object(file_index).to_string(),
        )
        .unwrap();
        let file_resources = resources_for(&args, false).unwrap();
        assert_eq!(file_resources.extensions, vec![PathBuf::from(&source)]);
        assert!(file_resources.themes.is_empty());
        assert!(startup_themes(&args, false).unwrap().is_empty());
        // Replacing the file with a directory does not load the old parent.
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();
        assert!(resources_for(&args, false).unwrap().extensions.is_empty());
        std::fs::write(agent.join("settings.json"), settings.to_string()).unwrap();
        // Without a cache and without candidates the URL is never evaluated.
        std::fs::remove_file(agent.join("packages/index.json")).unwrap();
        std::fs::remove_file(directory.join("first/prompts/demo.md")).unwrap();
        assert_eq!(startup_themes(&args, false).unwrap().len(), 2);
    }

    #[test]
    fn selection_deduplicates_external_binaries_by_package_identity() {
        let mut entries = ResourceSelections::default();
        let first = Path::new("/cache/one/bin/tool");
        let second = Path::new("/cache/two/bin/tool");
        entries.insert(first, false, "cargo:example", Path::new("/src/one"), true);
        entries.insert(second, true, "cargo:example", Path::new("/src/two"), true);
        assert!(entries.enabled().is_empty());
    }

    #[test]
    fn local_package_cache_requires_matching_source_kind_and_validated_file() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("source");
        std::fs::write(&file, "fixture").unwrap();
        let source = normalize(&file.to_string_lossy(), directory.path()).unwrap();
        let mut package = Installed {
            source: source.clone(),
            root: Path::new(&source).parent().unwrap().to_path_buf(),
            version: None,
            resources: PackageResources::default(),
        };
        assert!(!local_source_matches_cache(&package));
        package.resources.extensions.push(PathBuf::from(&source));
        assert!(local_source_matches_cache(&package));
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();
        assert!(!local_source_matches_cache(&package));
        package.root = PathBuf::from(&source);
        assert!(local_source_matches_cache(&package));
        std::fs::remove_dir(&file).unwrap();
        std::fs::write(&file, "fixture").unwrap();
        assert!(!local_source_matches_cache(&package));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn project_trust_failed_voter_defers_explicit_local_package() {
        const CHILD: &str = "PI_RS_TEST_DEFERRED_PREFLIGHT_PACKAGE";
        let Some(directory) = std::env::var_os(CHILD) else {
            let temporary = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "packages::tests::project_trust_failed_voter_defers_explicit_local_package",
                    "--nocapture",
                ])
                .env_clear()
                .env(CHILD, temporary.path())
                .env("HOME", temporary.path())
                .env("PI_RS_HOME", temporary.path().join("agent"))
                .env("TMPDIR", temporary.path())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            assert!(
                String::from_utf8_lossy(&output.stderr)
                    .contains("native package deferred for this launch")
            );
            return;
        };

        use clap::Parser;
        let directory = PathBuf::from(directory).canonicalize().unwrap();
        let workspace = directory.join("workspace");
        std::fs::create_dir_all(workspace.join(".pi/extensions")).unwrap();
        let package = config::agent_dir();
        let voter = package.join("extensions/voter");
        std::fs::create_dir_all(voter.parent().unwrap()).unwrap();
        // A manifest can select a regular file. This fixture has no executable code.
        std::fs::write(&voter, "inert fixture").unwrap();
        std::fs::write(
            package.join("pi-package.json"),
            json!({"pi":{"extensions":["extensions/voter"]}}).to_string(),
        )
        .unwrap();

        let mut args = Cli::parse_from([
            "pi",
            "--workspace",
            workspace.to_str().unwrap(),
            "--extension",
            package.to_str().unwrap(),
            "--offline",
        ]);
        args.trust_pending = config::project_trust(&workspace, None).unwrap().is_none();
        assert!(args.trust_pending);
        args.trust_registrations = serde_json::from_value(json!({
            (voter.to_str().unwrap()): {
                "sha256": "0".repeat(64),
                "identity": null,
                "description": null
            }
        }))
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(prepare(&args)).unwrap();
        assert!(args.trust_pending);
        assert!(matches!(
            args.trust_registrations.load(&voter, None),
            Some(Ok(None))
        ));
        assert!(index().unwrap().is_empty());
        assert!(transient_resources(&args).unwrap().extensions.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn single_file_install_ignores_parent_manifests_and_resources() {
        use std::os::unix::fs::PermissionsExt;
        const CHILD: &str = "PI_RS_SINGLE_FILE_TEST_DIR";
        let Some(directory) = std::env::var_os(CHILD) else {
            let temporary = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "packages::tests::single_file_install_ignores_parent_manifests_and_resources",
                    "--nocapture",
                ])
                .env(CHILD, temporary.path())
                .env("PI_RS_HOME", temporary.path().join("agent"))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        };
        let directory = PathBuf::from(directory);
        let root = directory.join("package");
        std::fs::create_dir_all(root.join("themes")).unwrap();
        std::fs::write(root.join("themes/sibling.json"), "{}").unwrap();
        std::fs::write(root.join("pi-package.json"), "not json").unwrap();
        std::fs::write(root.join("Cargo.toml"), "not toml").unwrap();
        let file = root.join("extension");
        std::fs::write(&file, r#"#!/bin/sh
cat >/dev/null
touch "$PI_RS_HOME/validated"
printf '%s\n' '{"version":1,"response":{"Ok":{"id":"single","dependencies":[],"commands":[],"tools":[]}}}'
"#).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        let source = normalize(&file.to_string_lossy(), &directory).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let package = runtime.block_on(install(&source, false, None)).unwrap();
        assert_eq!(package.resources.extensions, vec![PathBuf::from(&source)]);
        assert!(package.resources.themes.is_empty());
        assert!(package.resources.prompts.is_empty());
        assert!(package.resources.skills.is_empty());
        let mut old_cache = package.clone();
        old_cache.resources.extensions.clear();
        old_cache
            .resources
            .themes
            .push(root.join("themes/sibling.json"));
        let restored = revalidate_cached_package(package).unwrap();
        assert_eq!(restored.resources.extensions, vec![PathBuf::from(&source)]);
        assert!(restored.resources.themes.is_empty());

        use clap::Parser;
        std::fs::write(
            config::agent_dir().join("settings.json"),
            json!({"packages":[source]}).to_string(),
        )
        .unwrap();
        let mut args = Cli::parse_from(["pi", "--no-trust"]);
        // Keep the user package outside the untrusted project workspace.
        args.workspace = directory.join("workspace");
        std::fs::create_dir(&args.workspace).unwrap();
        std::fs::remove_file(config::agent_dir().join("validated")).unwrap();
        config::update_object(&config::agent_dir().join("packages/index.json"), |index| {
            index.insert(key(&source), serde_json::to_value(old_cache).unwrap());
            Ok(())
        })
        .unwrap();
        runtime.block_on(prepare(&args)).unwrap();
        assert!(config::agent_dir().join("validated").exists());
        assert_eq!(
            resources_for(&args, false).unwrap().extensions,
            vec![PathBuf::from(&source)]
        );
        std::fs::remove_file(config::agent_dir().join("validated")).unwrap();
        // A file replaced by a directory must be prepared as a new package.
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir_all(file.join("themes")).unwrap();
        std::fs::write(file.join("themes/new.json"), "{}").unwrap();
        runtime.block_on(prepare(&args)).unwrap();
        let resources = resources_for(&args, false).unwrap();
        assert!(resources.extensions.is_empty());
        assert_eq!(resources.themes.len(), 1);
        // A directory replaced by an invalid executable cannot reuse its cache.
        std::fs::remove_dir_all(&file).unwrap();
        std::fs::write(&file, "#!/bin/sh\nexit 1\n").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        runtime.block_on(prepare(&args)).unwrap();
        assert!(resources_for(&args, false).unwrap().extensions.is_empty());
        // The next valid executable is revalidated before becoming available.
        std::fs::write(&file, r#"#!/bin/sh
cat >/dev/null
touch "$PI_RS_HOME/validated"
printf '%s\n' '{"version":1,"response":{"Ok":{"id":"single","dependencies":[],"commands":[],"tools":[]}}}'
"#).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        runtime.block_on(prepare(&args)).unwrap();
        assert!(config::agent_dir().join("validated").exists());
        let resources = resources_for(&args, false).unwrap();
        assert_eq!(resources.extensions, vec![PathBuf::from(&source)]);
        assert!(resources.themes.is_empty());
    }

    #[test]
    fn package_process_fixture() {
        use std::io::{Read, Write};
        let Ok(role) = std::env::var("PI_PACKAGE_TEST_ROLE") else {
            return;
        };
        let address = std::env::var("PI_PACKAGE_TEST_ADDRESS").unwrap();
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(90)))
            .unwrap();
        writeln!(stream, "{role} {}", std::process::id()).unwrap();
        if role == "parent" {
            let mut descendant = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "packages::tests::package_process_fixture",
                    "--nocapture",
                ])
                .env("PI_PACKAGE_TEST_ROLE", "child")
                .stdin(Stdio::null())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
            // Reap the descendant if it finishes while this parent is alive.
            // The parent-exits-first case deliberately ends this waiter early.
            std::thread::spawn(move || {
                let _ = descendant.wait();
            });
        }
        let mut byte = [0];
        // The test releases the parent, or closes the connection on cleanup.
        let _ = stream.read(&mut byte);
    }

    #[cfg(any(unix, windows))]
    async fn check_package_process_tree(parent_exits: bool) {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        struct AbortOnDrop(tokio::task::AbortHandle);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "packages::tests::package_process_fixture",
                "--nocapture",
            ])
            .env("PI_PACKAGE_TEST_ROLE", "parent")
            .env(
                "PI_PACKAGE_TEST_ADDRESS",
                listener.local_addr().unwrap().to_string(),
            );
        let task = tokio::spawn(run(command, "test", None));
        let _cleanup = AbortOnDrop(task.abort_handle());
        let (mut parent, parent_pid, mut child, child_pid) =
            tokio::time::timeout(Duration::from_secs(45), async {
                let mut parent = None;
                let mut child = None;
                for _ in 0..2 {
                    let (stream, _) = listener.accept().await.unwrap();
                    let mut reader = BufReader::new(stream);
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    let (role, pid) = line.split_once(' ').unwrap();
                    let pid: u32 = pid.trim().parse().unwrap();
                    match role {
                        "parent" => parent = Some((reader.into_inner(), pid)),
                        "child" => child = Some((reader.into_inner(), pid)),
                        _ => panic!("unexpected fixture role"),
                    }
                }
                let (child, pid) = child.unwrap();
                let (parent, parent_pid) = parent.unwrap();
                (parent, parent_pid, child, pid)
            })
            .await
            .expect("package process tree did not become ready");

        #[cfg(windows)]
        let (child_handle, parent_handle) = {
            use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, WAIT_TIMEOUT};
            use windows_sys::Win32::System::Threading::{
                OpenProcess, PROCESS_SYNCHRONIZE, PROCESS_TERMINATE, TerminateProcess,
                WaitForSingleObject,
            };
            struct Handle(HANDLE);
            impl Drop for Handle {
                fn drop(&mut self) {
                    // SAFETY: this handle refers to the original child, even if its PID is reused.
                    unsafe {
                        if WaitForSingleObject(self.0, 0) == WAIT_TIMEOUT {
                            TerminateProcess(self.0, 1);
                        }
                        CloseHandle(self.0);
                    }
                }
            }
            // SAFETY: open the PID reported through the child's own connection.
            let handle =
                unsafe { OpenProcess(PROCESS_SYNCHRONIZE | PROCESS_TERMINATE, 0, child_pid) };
            assert!(
                !handle.is_null(),
                "cannot open child: {}",
                std::io::Error::last_os_error()
            );
            let handle = Handle(handle);
            // SAFETY: handle remains owned until the end of this test.
            assert_eq!(unsafe { WaitForSingleObject(handle.0, 0) }, WAIT_TIMEOUT);
            // SAFETY: parent reported its own PID while blocked on its connection.
            let parent =
                unsafe { OpenProcess(PROCESS_SYNCHRONIZE | PROCESS_TERMINATE, 0, parent_pid) };
            assert!(
                !parent.is_null(),
                "cannot open parent: {}",
                std::io::Error::last_os_error()
            );
            let parent = Handle(parent);
            assert_eq!(unsafe { WaitForSingleObject(parent.0, 0) }, WAIT_TIMEOUT);
            (handle, parent)
        };
        #[cfg(unix)]
        {
            // SAFETY: signal zero only checks that the reporting process exists.
            assert_eq!(unsafe { libc::kill(child_pid as i32, 0) }, 0);
        }
        if parent_exits {
            parent.write_all(&[1]).await.unwrap();
            let mut byte = [0];
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(15), parent.read(&mut byte))
                    .await
                    .expect("parent did not exit")
                    .unwrap(),
                0
            );
            #[cfg(unix)]
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    // WNOWAIT observes the original direct child without releasing its PID.
                    // SAFETY: zeroed siginfo is valid for waitid and the pointer is writable.
                    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                    let result = unsafe {
                        libc::waitid(
                            libc::P_PID,
                            parent_pid as libc::id_t,
                            &mut info,
                            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                        )
                    };
                    assert_eq!(
                        result,
                        0,
                        "parent was reaped while its descendant held a pipe: {}",
                        std::io::Error::last_os_error()
                    );
                    // SAFETY: waitid initialized siginfo; zero means the child has not exited yet.
                    if unsafe { info.si_pid() } == parent_pid as libc::pid_t {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("parent process did not exit");
            #[cfg(windows)]
            {
                use windows_sys::Win32::Foundation::WAIT_OBJECT_0;
                use windows_sys::Win32::System::Threading::WaitForSingleObject;
                // SAFETY: retained handle identifies the original parent process.
                assert_eq!(
                    unsafe { WaitForSingleObject(parent_handle.0, 15000) },
                    WAIT_OBJECT_0,
                    "original parent did not exit"
                );
            }
            // Give an erroneously concurrent wait a chance to reap before cancellation.
            tokio::time::sleep(Duration::from_millis(250)).await;
            #[cfg(unix)]
            {
                // SAFETY: observe the still-owned child without reaping it.
                let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                let result = unsafe {
                    libc::waitid(
                        libc::P_PID,
                        parent_pid as libc::id_t,
                        &mut info,
                        libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                    )
                };
                assert_eq!(result, 0, "parent ownership was lost before cancellation");
                // SAFETY: successful waitid initialized siginfo.
                assert_eq!(unsafe { info.si_pid() }, parent_pid as libc::pid_t);
            }
        }
        task.abort();
        assert!(
            tokio::time::timeout(Duration::from_secs(10), task)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        let mut byte = [0];
        let connection = tokio::time::timeout(Duration::from_secs(15), child.read(&mut byte))
            .await
            .expect("child connection remained open after cancellation");
        match connection {
            Ok(0) => {}
            // Windows can reset a socket when TerminateJobObject kills its owner.
            // The original process handle below must still signal termination.
            #[cfg(windows)]
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("unexpected child connection result: {other:?}"),
        }
        #[cfg(windows)]
        {
            use windows_sys::Win32::Foundation::WAIT_OBJECT_0;
            use windows_sys::Win32::System::Threading::WaitForSingleObject;
            // SAFETY: the original child handle remains valid and is not PID-based.
            assert_eq!(
                unsafe { WaitForSingleObject(child_handle.0, 5000) },
                WAIT_OBJECT_0,
                "the original child process survived cancellation"
            );
        }
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn cancelling_package_command_terminates_its_running_process_group() {
        check_package_process_tree(false).await;
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn cancelling_package_command_after_parent_exit_terminates_pipe_holder() {
        check_package_process_tree(true).await;
    }
    #[test]
    fn resource_filters_expand_home_and_file_urls() {
        let root = std::env::temp_dir().join("pi filter root");
        let path = root.join("prompts").join("sample prompt.md");
        let url = reqwest::Url::from_file_path(&path).unwrap().to_string();
        assert!(resource_matches(&path, &root, &url, true, false));
        assert!(!selected(&path, &root, &[format!("-{url}")]));
        let filter =
            ResourceFilter::new(&json!({"prompts": [format!("-{url}")]}), "prompts").unwrap();
        assert!(!filter.includes(&path, &root, true).unwrap());
        let filter = ResourceFilter::new(
            &json!({"autoload": false, "prompts": [format!("+{url}")]}),
            "prompts",
        )
        .unwrap();
        assert!(filter.includes(&path, &root, false).unwrap());

        if let Some(home) = filter_home_dir() {
            let path = home.join("pi-filter-test").join("prompt.md");
            assert!(resource_matches(
                &path,
                &root,
                "~/pi-filter-test/prompt.md",
                true,
                false
            ));
            assert!(resource_matches(
                &path,
                &root,
                "~/pi-filter-test/*.md",
                false,
                false
            ));
            assert!(!selected(
                &path,
                &root,
                &["-~/pi-filter-test/prompt.md".into()]
            ));
        }
    }

    #[test]
    fn resource_filter_home_paths_normalize_components() {
        let home = filter_home_dir().expect("account home");
        let path = normalize_filter_home(&home, "prompts/review.md");
        let root = path.parent().unwrap();
        for pattern in [
            "~/prompts/../prompts/./review.md",
            "~/prompts/../prompts/*.md",
        ] {
            assert!(
                resource_matches(&path, root, pattern, false, false),
                "{pattern}"
            );
        }
        assert!(!selected(
            &path,
            root,
            &["-~/prompts/../prompts/./review.md".into()]
        ));
        assert!(selected(
            &path,
            root,
            &["!*.md".into(), "+~/prompts/../prompts/review.md".into()]
        ));
        assert_eq!(
            normalize_filter_home(Path::new(""), "a/../b"),
            PathBuf::from("b")
        );
    }

    #[test]
    fn exact_resource_overrides_expand_after_one_relative_prefix() {
        let home = filter_home_dir().expect("account home");
        let home_path = normalize_filter_home(&home, "pi-filter-test/prompt.md");
        let root = std::env::temp_dir();
        let url_path = root.join("pi-filter-test").join("prompt space.md");
        let url = reqwest::Url::from_file_path(&url_path).unwrap().to_string();

        for (path, pattern) in [
            (&home_path, "~/pi-filter-test/prompt.md".to_owned()),
            (&url_path, url),
        ] {
            for prefix in ["./", ".\\"] {
                let target = format!("{prefix}{pattern}");
                assert!(!selected(path, &root, &[format!("-{target}")]));
                assert!(selected(
                    path,
                    &root,
                    &["!*.md".into(), format!("+{target}")]
                ));
                let filter = ResourceFilter::new(
                    &json!({"autoload": false, "prompts": [format!("+{target}")]}),
                    "prompts",
                )
                .unwrap();
                assert!(filter.includes(path, &root, false).unwrap());
            }
            // Upstream removes exactly one prefix, not an arbitrary number.
            assert!(selected(path, &root, &[format!("-././{pattern}")]));
        }
    }

    #[test]
    fn resource_filter_home_uses_platform_environment_and_account_fallback() {
        const CHILD: &str = "PI_RS_FILTER_HOME_CHILD";
        if let Ok(mode) = std::env::var(CHILD) {
            let home = filter_home_dir().expect("account home");
            let decoy = PathBuf::from("pi-filter-wrong-platform-home");
            if mode == "fallback" {
                assert_ne!(home, decoy);
                assert!(!home.as_os_str().is_empty());
            } else if mode == "empty" {
                assert!(home.as_os_str().is_empty());
            } else {
                assert_eq!(home, PathBuf::from("pi-filter-home"));
            }
            let path = normalize_filter_home(&home, "prompts/review.md");
            assert!(!selected(&path, &home, &["-~/prompts/review.md".into()]));
            return;
        }
        for mode in ["fallback", "environment", "empty"] {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command.args(["--exact", "packages::tests::resource_filter_home_uses_platform_environment_and_account_fallback", "--nocapture"])
                .env(CHILD, mode);
            #[cfg(unix)]
            {
                command.env("USERPROFILE", "pi-filter-wrong-platform-home");
                if mode == "fallback" {
                    command.env_remove("HOME");
                } else {
                    command.env(
                        "HOME",
                        if mode == "empty" {
                            ""
                        } else {
                            "pi-filter-home"
                        },
                    );
                }
            }
            #[cfg(windows)]
            {
                command.env("HOME", "pi-filter-wrong-platform-home");
                if mode == "fallback" {
                    command.env_remove("USERPROFILE");
                } else {
                    command.env(
                        "USERPROFILE",
                        if mode == "empty" {
                            ""
                        } else {
                            "pi-filter-home"
                        },
                    );
                }
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        }
    }

    #[test]
    fn resource_filter_file_urls_validate_before_matching() {
        let root = std::env::temp_dir();
        let path = root.join("prompts").join("review.md");
        let base = reqwest::Url::from_directory_path(&root).unwrap();
        let invalid = format!("{base}prompts%2Freview.md");
        assert!(!resource_matches(&path, &root, &invalid, true, false));
        assert!(!resource_matches(&path, &root, &invalid, false, false));
        assert!(selected(&path, &root, &[format!("-{invalid}")]));
    }

    #[test]
    fn package_filters_match_bounded_positive_extglobs() {
        let root = Path::new("package");
        let candidates = [
            "review",
            "triage",
            "audit",
            "review-quick",
            "@(review|triage)",
        ]
        .map(|name| root.join(format!("prompts/{name}.md")));
        let filter = ResourceFilter::new(
            &json!({"prompts":["prompts/@(review|triage).md", "!@(triage|audit).md", "+prompts/audit.md"]}),
            "prompts",
        ).unwrap();

        assert_eq!(
            filter.states(&candidates, root).unwrap(),
            [(0, true), (1, false), (2, true), (3, false), (4, false)]
        );

        let delta = ResourceFilter::new(
            &json!({"autoload":false,"prompts":["prompts/review?(-quick).md"]}),
            "prompts",
        )
        .unwrap();
        assert_eq!(
            delta.states(&candidates, root).unwrap(),
            [(0, true), (3, true)]
        );
    }

    #[test]
    fn package_settings_filters_match_a_bounded_negative_extglob() {
        let root = Path::new("package");
        let candidates = ["review", "triage", "audit", "review-quick", ".hidden"]
            .map(|name| root.join(format!("prompts/{name}.md")));

        for (patterns, expected) in [
            (
                vec!["prompts/!(review|triage).md"],
                [false, false, true, true, false],
            ),
            (
                vec!["!prompts/!(review|triage).md"],
                [true, true, false, false, true],
            ),
            (
                vec!["prompts/!(review|triage).md", "+prompts/review.md"],
                [true, false, true, true, false],
            ),
            (vec!["!!prompts/!(review|triage).md"], [false; 5]),
        ] {
            let filter = ResourceFilter::new(&json!({"prompts": patterns}), "prompts").unwrap();
            assert_eq!(
                filter.states(&candidates, root).unwrap(),
                expected.into_iter().enumerate().collect::<Vec<_>>(),
                "{patterns:?}"
            );
        }
    }

    #[test]
    fn package_filter_reports_invalid_file_urls_when_evaluated() {
        let root = std::env::temp_dir();
        let path = root.join("prompts/review.md");
        let invalid = format!(
            "{}prompts%2Freview.md",
            reqwest::Url::from_directory_path(&root).unwrap()
        );
        for prefix in ["", "!", "+", "-", "+./", "-./"] {
            let filters = if prefix.starts_with('+') {
                vec!["no-match".to_owned(), format!("{prefix}{invalid}")]
            } else {
                vec![format!("{prefix}{invalid}")]
            };
            let filter = ResourceFilter::new(&json!({"prompts": filters}), "prompts").unwrap();
            assert!(
                filter
                    .includes(&path, &root, false)
                    .unwrap_err()
                    .to_string()
                    .contains("encoded"),
                "{prefix}"
            );
        }
        let filter = ResourceFilter::new(
            &json!({"autoload": false, "prompts": [format!("-{invalid}")]}),
            "prompts",
        )
        .unwrap();
        assert!(filter.includes(&path, &root, true).is_err());
        let filter = ResourceFilter::new(&json!({"prompts": ["**", invalid]}), "prompts").unwrap();
        assert!(filter.includes(&path, &root, false).unwrap());
    }

    #[test]
    fn package_filters_evaluate_all_candidates_per_stage() {
        let root = std::env::temp_dir();
        let base = reqwest::Url::from_directory_path(&root).unwrap();
        let paths = vec![root.join("a.md"), root.join("b.md")];
        let filter = ResourceFilter::new(
            &json!({"prompts": ["a.md", format!("{base}bad%ZZ"), format!("-{base}bad%2Fpath")]}),
            "prompts",
        )
        .unwrap();
        let error = filter.states(&paths, &root).unwrap_err();
        assert!(error.to_string().contains("URI malformed"));
    }

    #[cfg(windows)]
    #[test]
    fn resource_filters_accept_windows_home_and_unicode_unc() {
        let home = filter_home_dir().unwrap();
        let path = normalize_filter_home(&home, r"prompts\review.md");
        assert!(resource_matches(
            &path,
            &home,
            r"~\prompts\*.md",
            false,
            false
        ));
        assert!(!selected(&path, &home, &[r"-~\prompts\review.md".into()]));
        let unc = Path::new(r"\\☃\share\review.md");
        let url = "file://xn--n3h/share/review.md";
        assert!(resource_matches(
            unc,
            Path::new(r"\\☃\share"),
            url,
            true,
            false
        ));
        assert!(!selected(
            unc,
            Path::new(r"\\☃\share"),
            &[format!("-{url}")]
        ));
    }

    #[test]
    fn extension_manifest_applies_includes_and_exclusions_together() {
        let root = Path::new("/package");
        let excluded = root.join("extensions/unexpected");
        let allowed = root.join("extensions/allowed");
        let filters = vec!["extensions".into(), "!extensions/unexpected".into()];
        assert!(!extension_selected(&excluded, root, &filters));
        assert!(extension_selected(&allowed, root, &filters));
        let outside_binary = Path::new("/cache/bin/demo.exe");
        assert!(extension_selected(outside_binary, root, &["demo".into()]));
        assert!(!extension_selected(
            outside_binary,
            root,
            &["demo".into(), "!demo".into()]
        ));
        assert!(extension_selected(
            &excluded,
            root,
            &[
                "extensions".into(),
                "!extensions/unexpected".into(),
                "+extensions/unexpected".into()
            ]
        ));
        assert!(!extension_selected(
            &excluded,
            root,
            &["extensions".into(), "-extensions/unexpected".into()]
        ));
    }
    #[cfg(any(unix, windows))]
    #[test]
    fn sdk_and_cli_agree_on_native_manifest_selection() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let manifest = root.join("pi-package.json");
        for relative in [
            "extensions/helper.exe",
            "extensions/runner.exe",
            "extensions/skip.exe",
            "tools/explicit.exe",
            "skills/public/SKILL.md",
            "skills/public-guide/SKILL.md",
            "skills/public-guide/internal/SKILL.md",
            "skills/private/SKILL.md",
            "prompts/guide/example.md",
            "prompts/guide/excluded.md",
            "themes/nested/example.json",
            "themes/other.json",
        ] {
            let path = root.join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "").unwrap();
            #[cfg(unix)]
            if relative.ends_with(".exe") {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
        }
        std::fs::create_dir(root.join("public")).unwrap();

        for pi in [
            json!({"extensions":["extensions/@(helper|runner).exe"], "skills":["public"]}),
            json!({"extensions":["helper","tools/explicit.exe"], "skills":["skills/public-*"]}),
            json!({"extensions":["!helper","+helper","-runner"], "skills":["skills","!public-*","+skills/public-guide","-skills/private"]}),
            json!({"prompts":["example.md","!excluded.md"], "themes":["example.json"]}),
            json!({"prompts":["prompts/guid*","!excluded.md"], "themes":["themes/**/*.json","!other.json"]}),
            json!({"extensions":[],"skills":[],"prompts":[],"themes":[]}),
        ] {
            std::fs::write(&manifest, json!({"pi": &pi}).to_string()).unwrap();
            let mut cli = collect_package_resources(root, &pi, Vec::new()).unwrap();
            let sdk = pi_rs_coding_agent::package_resources::PackageResourcePaths::discover(&[
                root.to_path_buf()
            ])
            .unwrap();
            for (actual, expected) in [
                (&mut cli.extensions, sdk.extension_candidates),
                (&mut cli.skills, sdk.skills),
                (&mut cli.prompts, sdk.prompts),
                (&mut cli.themes, sdk.themes),
            ] {
                actual.sort();
                assert_eq!(*actual, expected, "{pi}");
            }
        }
    }

    #[test]
    fn sdk_prompt_and_theme_extglob_sources_follow_native_selection() {
        let temp = tempfile::tempdir().unwrap();
        let package = temp.path().join("RUNNER~1/.package");
        let root = package.as_path();
        for relative in [
            "@(one).md",
            "prompts/one.md",
            "prompts/two.md",
            "prompts/@(one).md",
            "prompts/+(one).md",
            "themes/one.json",
            "themes/two.json",
            "themes/@(one).json",
            "themes/+(one).json",
            ".themes/@(fallback(inner)).json",
            "assets/[ab].json",
            "assets/a.json",
            "assets/brand[.json",
            "assets/brand].json",
            "assets/brand]/.json",
            "assets/{one,two}/.draft.json",
            "assets/brand{.json",
            "assets/brand}.json",
            "assets/{one,two}/named.json",
            "assets/one/other.json",
        ] {
            let path = root.join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "").unwrap();
        }

        for (kind, patterns, expected) in [
            (
                "prompts",
                &["prompts/@(one).md"][..],
                &["prompts/@(one).md"][..],
            ),
            ("prompts", &["prompts/@(one)*.md"], &["prompts/@(one).md"]),
            ("prompts", &["@(one).md"], &["@(one).md", "prompts/one.md"]),
            (
                "prompts",
                &[
                    "prompts/one.md",
                    "+prompts/@(one).md",
                    "+prompts/+(one).md",
                    "-prompts/@(one).md",
                ],
                &["prompts/+(one).md", "prompts/one.md"],
            ),
            (
                "prompts",
                &[
                    "prompts",
                    "!prompts/@(one).md",
                    "+prompts/one.md",
                    "-prompts/+(one).md",
                ],
                &["prompts/@(one).md", "prompts/one.md", "prompts/two.md"],
            ),
            ("themes", &["themes/@(one).json"], &["themes/@(one).json"]),
            ("themes", &[r"themes\@(one).json"], &["themes/@(one).json"]),
            ("themes", &["themes/@(two).json"], &[]),
            (
                "themes",
                &["themes/@(one).json", "-themes/@(one).json"],
                &[],
            ),
            ("themes", &["themes/@(one)*.json"], &["themes/one.json"]),
            ("themes", &["assets/[ab].json"], &["assets/[ab].json"]),
            ("themes", &["assets/brand[.json"], &["assets/brand[.json"]),
            ("themes", &["assets/brand].json"], &["assets/brand].json"]),
            ("themes", &["assets/brand]/.json"], &["assets/brand]/.json"]),
            (
                "themes",
                &["assets/brand]/.json", "-assets/brand]/.json"],
                &[],
            ),
            ("themes", &["assets/{one,two}/.draft.json"], &["assets/{one,two}/.draft.json"]),
            ("themes", &["assets/brand{.json"], &["assets/brand{.json"]),
            ("themes", &["assets/brand}.json"], &["assets/brand}.json"]),
            (
                "themes",
                &["assets/brand[.json", "-assets/brand[.json"],
                &[],
            ),
            (
                "themes",
                &["assets/a.json", "assets/[ab].json", "!assets/[ab].json"],
                &["assets/[ab].json"],
            ),
            (
                "themes",
                &["assets/{one,two}"],
                &["assets/{one,two}/named.json"],
            ),
            (
                "themes",
                &[".themes/@(fallback(inner)).json"],
                &[".themes/@(fallback(inner)).json"],
            ),
            (
                "themes",
                &[
                    "themes/one.json",
                    "+themes/@(one).json",
                    "+themes/+(one).json",
                    "-themes/@(one).json",
                ],
                &["themes/+(one).json", "themes/one.json"],
            ),
            (
                "themes",
                &["themes", "!themes/@(one).json", "-themes/+(one).json"],
                &["themes/@(one).json", "themes/two.json"],
            ),
        ] {
            let pi = json!({(kind): patterns});
            std::fs::write(root.join("pi-package.json"), json!({"pi": pi}).to_string()).unwrap();
            let native = collect_package_resources(root, &pi, Vec::new()).unwrap();
            let sdk = pi_rs_coding_agent::package_resources::PackageResourcePaths::discover(&[
                root.to_path_buf()
            ])
            .unwrap();
            let (mut native, sdk) = if kind == "prompts" {
                (native.prompts, sdk.prompts)
            } else {
                (native.themes, sdk.themes)
            };
            native.sort();
            let expected: Vec<_> = expected.iter().map(|path| root.join(path)).collect();
            assert_eq!(native, expected, "native {pi}");
            assert_eq!(sdk, expected, "SDK {pi}");
        }
    }

    #[test]
    fn literal_theme_directory_skips_unignored_hidden_descendants() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let source = root.join("themes/.brand]");
        std::fs::create_dir_all(source.join(".nested")).unwrap();
        std::fs::write(source.join("named.json"), "{}").unwrap();
        std::fs::write(source.join(".draft.json"), "{}").unwrap();
        std::fs::write(source.join(".nested/nested.json"), "{}").unwrap();
        std::fs::write(
            root.join(".ignore"),
            "/themes/.brand]/\n/themes/.brand]/named.json\n",
        )
        .unwrap();
        let ignore = source.join(".ignore");
        std::fs::write(&ignore, "!.draft.json\n!.nested/\n").unwrap();

        let pi = json!({ "themes": ["themes/.brand]"] });
        std::fs::write(
            root.join("pi-package.json"),
            json!({ "pi": pi }).to_string(),
        )
        .unwrap();
        let native = collect_package_resources(root, &pi, Vec::new()).unwrap();
        let sdk = pi_rs_coding_agent::package_resources::PackageResourcePaths::discover(&[
            root.to_path_buf()
        ])
        .unwrap();
        let expected = [source.join("named.json")];
        assert_eq!(native.themes, expected);
        assert_eq!(sdk.themes, expected);

        std::fs::write(ignore, "named.json\n!.draft.json\n!.nested/\n").unwrap();
        assert!(collect_package_themes(root, &pi).unwrap().is_empty());
    }

    #[test]
    fn package_theme_directory_discovery_skips_hidden_descendants() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let themes = root.join("themes");
        let visible = themes.join("visible.json");
        let hidden = themes.join(".draft.json");
        let hidden_tree_theme = themes.join(".nested/visible.json");
        std::fs::create_dir_all(hidden_tree_theme.parent().unwrap()).unwrap();
        for path in [
            &visible,
            &hidden,
            &hidden_tree_theme,
            &themes.join("ignored-from-root.json"),
            &themes.join("ignored-in-themes.json"),
            &themes.join(".nested/.draft.json"),
        ] {
            std::fs::write(path, "{}").unwrap();
        }
        std::fs::write(root.join(".ignore"), "/themes/ignored-from-root.json\n").unwrap();
        std::fs::write(
            themes.join(".ignore"),
            "ignored-in-themes.json\n!.draft.json\n!.nested/\n",
        )
        .unwrap();

        for pi in [
            json!({}),
            json!({"themes": ["themes"]}),
            json!({"themes": ["!themes/missing.json"]}),
        ] {
            assert_eq!(
                collect_package_themes(root, &pi).unwrap().as_slice(),
                std::slice::from_ref(&visible),
                "{pi}"
            );
        }
        for source in ["themes/.nested", "themes/absent/../.nested"] {
            let nested = json!({"themes": [source]});
            assert_eq!(
                collect_package_themes(root, &nested).unwrap(),
                std::slice::from_ref(&hidden_tree_theme),
                "{nested}"
            );
        }
        let direct = json!({"themes": ["themes", "themes/.draft.json"]});
        let mut selected = collect_package_themes(root, &direct).unwrap();
        selected.sort();
        assert_eq!(selected, [hidden, visible]);
    }

    #[test]
    fn malformed_theme_globs_still_fail_manifest_validation() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        for pattern in ["themes/draft[*.json", "!themes/draft[.json"] {
            let pi = json!({ "themes": [pattern] });
            std::fs::write(
                root.join("pi-package.json"),
                json!({ "pi": pi }).to_string(),
            )
            .unwrap();
            let native = collect_package_resources(root, &pi, Vec::new())
                .err()
                .expect("native discovery must reject malformed theme globs");
            let sdk = pi_rs_coding_agent::package_resources::PackageResourcePaths::discover(&[
                root.to_path_buf()
            ])
            .unwrap_err();
            assert!(
                native.to_string().contains("invalid resource pattern"),
                "{native}"
            );
            assert!(
                sdk.to_string().contains("invalid resource pattern"),
                "{sdk}"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn literal_theme_directory_uses_windows_lookup_spelling() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let disk_directory = root.join("themes/@(one)");
        let source = root.join("themes/@(ONE)");
        std::fs::create_dir_all(&disk_directory).unwrap();
        if !source.is_dir() {
            // NTFS can enable case-sensitive lookup per directory.
            return;
        }
        std::fs::write(disk_directory.join("named.json"), "{}").unwrap();
        std::fs::write(disk_directory.join(".draft.json"), "{}").unwrap();
        let sibling = root.join("themes/ONE");
        std::fs::create_dir(&sibling).unwrap();
        std::fs::write(sibling.join("other.json"), "{}").unwrap();

        let pi = json!({ "themes": ["themes/@(ONE)"] });
        std::fs::write(
            root.join("pi-package.json"),
            json!({ "pi": pi }).to_string(),
        )
        .unwrap();
        let native = collect_package_resources(root, &pi, Vec::new()).unwrap();
        let sdk = pi_rs_coding_agent::package_resources::PackageResourcePaths::discover(&[
            root.to_path_buf()
        ])
        .unwrap();
        let expected = [source.join("named.json")];
        assert_eq!(native.themes, expected);
        assert_eq!(sdk.themes, expected);
    }

    #[cfg(windows)]
    #[test]
    fn literal_closing_bracket_directory_uses_windows_lookup_spelling() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let disk_directory = root.join("themes/Brand]");
        let source = root.join("themes/brand]");
        std::fs::create_dir_all(&disk_directory).unwrap();
        if !source.is_dir() {
            // NTFS can enable case-sensitive lookup per directory.
            return;
        }
        std::fs::write(disk_directory.join("named.json"), "{}").unwrap();
        std::fs::write(disk_directory.join(".draft.json"), "{}").unwrap();
        let sibling = root.join("themes/ONE");
        std::fs::create_dir(&sibling).unwrap();
        std::fs::write(sibling.join("other.json"), "{}").unwrap();

        let pi = json!({ "themes": ["themes/brand]"] });
        std::fs::write(
            root.join("pi-package.json"),
            json!({ "pi": pi }).to_string(),
        )
        .unwrap();
        let native = collect_package_resources(root, &pi, Vec::new()).unwrap();
        let sdk = pi_rs_coding_agent::package_resources::PackageResourcePaths::discover(&[
            root.to_path_buf()
        ])
        .unwrap();
        let expected = [source.join("named.json")];
        assert_eq!(native.themes, expected);
        assert_eq!(sdk.themes, expected);
    }

    #[test]
    fn absent_manifest_keeps_default_discovery_and_oversized_manifests_fail() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::create_dir_all(root.join("themes")).unwrap();
        let theme = root.join("themes/default.json");
        std::fs::write(&theme, "{}").unwrap();
        assert!(read_optional_pi_package_json(root).unwrap().is_none());
        assert_eq!(
            collect_package_themes(root, &local_startup_manifest(root).unwrap().0).unwrap(),
            [theme]
        );
        for name in ["package.json", "pi-package.json", "Cargo.toml"] {
            let path = root.join(name);
            std::fs::write(&path, vec![b'x'; MAX_PACKAGE_MANIFEST_BYTES as usize + 1]).unwrap();
            let error = local_startup_manifest(root).unwrap_err().to_string();
            assert!(error.contains("size limit"), "{name}: {error}");
            std::fs::remove_file(path).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn fifo_manifests_are_rejected_before_a_deadline() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::OpenOptionsExt;
        for name in ["package.json", "pi-package.json", "Cargo.toml"] {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().to_path_buf();
            let path = root.join(name);
            let name_bytes = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
            assert_eq!(unsafe { libc::mkfifo(name_bytes.as_ptr(), 0o600) }, 0);
            let (sender, receiver) = std::sync::mpsc::channel();
            let worker = std::thread::spawn(move || {
                let _ = sender.send(local_startup_manifest(&root));
            });
            let result = receiver.recv_timeout(Duration::from_secs(5));
            if result.is_err() {
                // Release a regressed blocking FIFO open so the test fails cleanly.
                let _writer = std::fs::OpenOptions::new()
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&path);
            }
            let result = result.expect("manifest inspection blocked on FIFO");
            assert!(result.is_err(), "FIFO {name} must be rejected");
            worker.join().unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn manifest_replaced_with_fifo_after_probe_is_rejected() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::OpenOptionsExt;
        for manifest_name in ["package.json", "pi-package.json", "Cargo.toml"] {
            let directory = tempfile::tempdir().unwrap();
            let root = directory.path().to_path_buf();
            let path = root.join(manifest_name);
            std::fs::write(&path, "{}").unwrap();
            let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
            let (sender, receiver) = std::sync::mpsc::channel();
            let worker = std::thread::spawn(move || {
                let result = read_optional_manifest_after_probe(&root, manifest_name, || {
                    std::fs::remove_file(root.join(manifest_name)).unwrap();
                    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
                });
                let _ = sender.send(result);
            });
            let result = receiver.recv_timeout(Duration::from_secs(5));
            if result.is_err() {
                let _writer = std::fs::OpenOptions::new()
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&path);
            }
            let error = result
                .expect("replacement FIFO blocked manifest inspection")
                .unwrap_err();
            assert!(error.to_string().contains("regular file"), "{error}");
            worker.join().unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn broken_pi_manifest_symlink_is_not_treated_as_absent() {
        let directory = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(
            directory.path().join("missing"),
            directory.path().join("package.json"),
        )
        .unwrap();
        assert!(read_optional_pi_package_json(directory.path()).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn pi_manifest_does_not_hide_unusable_cargo_manifest() {
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::OpenOptionsExt;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("pi-package.json"), r#"{"pi":{"themes":[]}}"#).unwrap();
        let cargo = root.join("Cargo.toml");
        std::os::unix::fs::symlink(root.join("missing"), &cargo).unwrap();
        assert!(local_startup_manifest(root).is_err());
        std::fs::remove_file(&cargo).unwrap();
        let name = std::ffi::CString::new(cargo.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        let root = root.to_path_buf();
        let (sender, receiver) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let _ = sender.send(local_startup_manifest(&root));
        });
        let result = receiver.recv_timeout(Duration::from_secs(5));
        if result.is_err() {
            let _writer = std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&cargo);
        }
        assert!(
            result
                .expect("Cargo FIFO blocked manifest inspection")
                .is_err()
        );
        worker.join().unwrap();
    }

    #[test]
    fn explicitly_named_theme_file_bypasses_ignore_rules() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::create_dir_all(root.join("assets")).unwrap();
        let theme = root.join("assets/ignored.json");
        std::fs::write(&theme, "{}").unwrap();
        std::fs::write(root.join(".ignore"), "assets/\n").unwrap();
        let manifest = json!({"themes":["assets/ignored.json"]});
        assert_eq!(
            collect_package_themes(root, &manifest).unwrap().as_slice(),
            std::slice::from_ref(&theme)
        );
        assert_eq!(
            collect_package_resources(root, &manifest, Vec::new())
                .unwrap()
                .themes,
            [theme]
        );
        let excluded = json!({"themes":["assets/ignored.json", "!assets/ignored.json"]});
        assert!(collect_package_themes(root, &excluded).unwrap().is_empty());
    }

    #[test]
    fn explicitly_named_themes_resolve_parent_components_before_overrides() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let assets = root.join("assets");
        std::fs::create_dir_all(assets.join("sub")).unwrap();
        let theme = assets.join(".theme@(dark).json");
        std::fs::write(&theme, "{}").unwrap();

        let select = |patterns: &[&str]| {
            collect_package_themes(root, &json!({"themes": patterns})).unwrap()
        };
        let entry = "assets/sub/../.theme@(dark).json";
        let exclude = "!assets/.theme*.json";
        let force_include = "+assets/.theme@(dark).json";
        let force_exclude = "-assets/.theme@(dark).json";
        assert_eq!(select(&[entry]), std::slice::from_ref(&theme));
        assert!(select(&[entry, force_exclude]).is_empty());
        assert!(select(&[entry, exclude]).is_empty());
        assert_eq!(
            select(&[entry, exclude, force_include]),
            std::slice::from_ref(&theme)
        );
        assert!(select(&[entry, exclude, force_include, force_exclude]).is_empty());
    }

    #[test]
    fn explicitly_named_external_themes_can_be_excluded_by_relative_path() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("package");
        std::fs::create_dir(&root).unwrap();
        let theme = directory.path().join(".theme@(dark).json");
        std::fs::write(&theme, "{}").unwrap();

        let entry = "../.theme@(dark).json";
        let manifest = json!({"themes": [entry]});
        assert_eq!(collect_package_themes(&root, &manifest).unwrap(), [theme]);

        let manifest = json!({"themes": [entry, "-../.theme@(dark).json"]});
        assert!(collect_package_themes(&root, &manifest).unwrap().is_empty());
    }

    #[test]
    fn external_hidden_theme_requires_the_matching_alternative_to_start_with_dot() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("package");
        let shared = directory.path().join(".shared");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&shared).unwrap();
        let theme = shared.join("theme.json");
        std::fs::write(&theme, "{}").unwrap();
        let paths = [theme];
        for (exclude, enabled) in [
            ("!../{..,*}/[t]heme.json", true),
            ("!../{..,.shared}/[t]heme.json", false),
            ("!../{..,.other,*}/theme.json", true),
            ("!../{..,.sh*}/theme.json", false),
            ("!{..,themes}/.shared/theme{,s}.[j]son", false),
        ] {
            let declaration = json!({"themes":["../.shared/theme.json", exclude]});
            let selected = collect_package_themes(&root, &declaration).unwrap();
            let expected = if enabled { paths.as_slice() } else { &[] };
            assert_eq!(selected.as_slice(), expected, "{exclude}");
            let filter = ResourceFilter::new(&declaration, "themes").unwrap();
            assert_eq!(filter.states(&paths, &root).unwrap(), [(0, enabled)], "{exclude}");
        }
    }

    #[test]
    fn external_theme_globs_use_the_same_rules_for_every_candidate() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("package");
        let shared = directory.path().join("shared");
        let hidden = directory.path().join(".shared");
        for folder in [&root, &shared, &hidden] {
            std::fs::create_dir(folder).unwrap();
        }
        let base = directory
            .path()
            .to_string_lossy()
            .replace('\\', "/");
        let cases = [
            ("../shared/theme.json", "*/{..,*}/theme.json", true),
            ("../shared/one.json", "../shared/@(one).json", true),
            ("../shared/one.json", "../shared/@(one|two).json", true),
            ("../shared/one.json", "../shared/!(two).json", true),
            ("../shared/two.json", "../shared/!(two).json", false),
            (
                "../.shared/one.json",
                "@(..|themes)/@(.shared|shared)/missing/../@(one|two).json",
                true,
            ),
            (
                "../.shared/one.json",
                "@(.?|themes)/@(.shared|shared)/@(one|two).json",
                false,
            ),
            (
                "../.shared/one.json",
                "../@(.*shared|shared)/@({one,two}|three).json",
                true,
            ),
            ("../shared/.one.json", "../shared/@(.one|two).json", true),
            ("../shared/.one.json", "../shared/@(*.one|two).json", false),
            ("../shared/.one.json", "../shared/.@(one|two).json", true),
            (
                "../.shared/theme.json",
                "{*,themes}/{..,.other,*}/theme{,s}.[j]son",
                true,
            ),
            ("../.shared/theme.json", "*/{..,*}/.theme.json", false),
            (
                "../.shared/theme.json",
                "{[.][.],themes}/.shared/[t]heme.json",
                true,
            ),
            ("../.shared/theme.json", ".[.]/.shared/theme.json", true),
            ("../.shared/theme.json", "[.]./.shared/theme.json", true),
            ("../.shared/theme.json", "../[.][s]hared/theme.json", true),
            ("../.shared/theme.json", "../[.]sh*/theme.json", false),
            ("../.shared/theme.json", ".*{,s}/.shared/theme.json", false),
            ("../.shared/theme.json", "**/{..,*}/[t]heme.json", false),
            ("../.shared/theme.json", "@BASE@/**/*/the{,me}.json", false),
            (
                "../.shared/theme.json",
                "@BASE@/**/{.shared,other}/theme{,s}.[j]son",
                true,
            ),
            (
                "../shared/theme.json",
                "@BASE@/**/shared/theme{,s}.[j]son",
                true,
            ),
            (
                "../shared/theme.json",
                "@BASE@/{missing/..,other}/shared/theme.json",
                true,
            ),
            (
                "../.shared/$theme.json",
                "../.shared/${legacy,}theme.[j]son",
                false,
            ),
            (
                "../.shared/${legacy,}theme.json",
                "../.shared/${legacy,}theme.[j]son",
                true,
            ),
            (
                "../.shared/${legacy,}themes.json",
                "../.shared/{${legacy,},old}theme{,s}.[j]son",
                true,
            ),
            (
                "../.shared/${legacy,}themes.json",
                "${legacy,}theme{,s}.[j]son",
                true,
            ),
            (
                "../.shared/${legacy,}themes.json",
                "@BASE@/.shared/${legacy,}theme{,s}.[j]son",
                true,
            ),
            (
                "../.shared/.theme1.json",
                "../.shared/.{theme[1,2],legacy}.json",
                false,
            ),
            (
                "../.shared/.legacy.json",
                "../.shared/.{theme[1,2],legacy}.json",
                true,
            ),
            (
                "../.shared/.theme2.json",
                "../.shared/.{theme[12],legacy}.json",
                true,
            ),
            (
                "../.shared/theme2.json",
                "../.shared/theme{1..3}.json",
                true,
            ),
            (
                "../.shared/aaaaaaa.json",
                "../{..,.shared}/{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}{a,b}.json",
                true,
            ),
        ];
        for (entry, pattern, excluded) in cases {
            let path = directory.path().join(entry.strip_prefix("../").unwrap());
            std::fs::write(&path, "{}").unwrap();
            let paths = [path];
            let exclude = format!("!{}", pattern.replace("@BASE@", &base));
            let declaration = json!({ "themes": [entry, exclude] });
            let selected = collect_package_themes(&root, &declaration).unwrap();
            let expected = if excluded { &[] } else { paths.as_slice() };
            assert_eq!(selected.as_slice(), expected, "{entry} against {pattern}");
            let filter = ResourceFilter::new(&declaration, "themes").unwrap();
            assert_eq!(
                filter.states(&paths, &root).unwrap(),
                [(0, !excluded)],
                "{entry} against {pattern}"
            );
        }
    }

    #[test]
    fn external_theme_manifest_and_settings_match_relative_paths() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("package");
        let shared = directory.path().join("shared");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&shared).unwrap();
        let theme = shared.join("theme.json");
        std::fs::write(&theme, "{}").unwrap();

        let entry = "../shared/theme.json";
        let exact_exclude = "!../shared/theme.json";
        let glob_exclude = "!../shared/*.json";
        let force_include = "+../shared/theme.json";
        let force_exclude = "-../shared/theme.json";

        let paths = collect_package_themes(&root, &json!({"themes": [entry]})).unwrap();
        assert_eq!(paths, [theme]);
        let cases: &[(&[&str], bool)] = &[
            (&[entry], true),
            (&[entry, exact_exclude], false),
            (&[entry, "!*/shared/*.json"], true),
            (&[entry, "!.*/shared/*.json"], true),
            (&[entry, "!*/shared/the{,me}.json"], true),
            (&[entry, "!../shared/the{,me}.json"], false),
            (&[entry, "!{..,themes}/shared/the{,me}.json"], false),
            (&[entry, "!{..,themes}/shared/theme{,s}.json"], false),
            (&[entry, "!{..,themes}/shared/[t]heme.json"], false),
            (&[entry, "!{*,themes}/shared/the{,me}.json"], true),
            (&[entry, "!{../missing,*/shared}/theme.json"], true),
            (&[entry, glob_exclude], false),
            (&[entry, force_exclude], false),
            (&[entry, glob_exclude, force_include], true),
            (&[entry, glob_exclude, force_include, force_exclude], false),
        ];
        for &(patterns, enabled) in cases {
            let declaration = json!({"themes": patterns});
            let selected = collect_package_themes(&root, &declaration).unwrap();
            let expected = if enabled { paths.as_slice() } else { &[] };
            assert_eq!(selected.as_slice(), expected, "{patterns:?}");

            let filter = ResourceFilter::new(&declaration, "themes").unwrap();
            assert_eq!(
                filter.states(&paths, &root).unwrap(),
                [(0, enabled)],
                "{patterns:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn explicitly_named_theme_files_follow_file_and_directory_symlinks() {
        use std::os::unix::fs::symlink;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("package");
        let external = directory.path().join("external");
        std::fs::create_dir_all(root.join("assets")).unwrap();
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(external.join("theme.json"), "{}").unwrap();
        symlink(
            external.join("theme.json"),
            root.join("assets/file-link.json"),
        )
        .unwrap();
        symlink(&external, root.join("assets/dir-link")).unwrap();

        let theme = root.join("assets/.theme@(dark).json");
        std::fs::write(&theme, "{}").unwrap();
        std::fs::write(directory.path().join(".theme@(dark).json"), "{}").unwrap();
        let manifest = json!({"themes": ["assets/dir-link/../.theme@(dark).json"]});
        assert_eq!(collect_package_themes(&root, &manifest).unwrap(), [theme]);

        let files = vec![
            root.join("assets/file-link.json"),
            root.join("assets/dir-link/theme.json"),
        ];
        let manifest = json!({"themes":["assets/file-link.json", "assets/dir-link/theme.json"]});
        assert_eq!(collect_package_themes(&root, &manifest).unwrap(), files);
        assert_eq!(
            collect_package_resources(&root, &manifest, Vec::new())
                .unwrap()
                .themes,
            files
        );
    }

    #[test]
    fn package_prompt_and_theme_globs_resolve_only_literal_parents() {
        let directory = tempfile::tempdir().unwrap();
        let root = dunce::canonicalize(directory.path()).unwrap();
        std::fs::create_dir_all(root.join("assets/group-a")).unwrap();
        let theme = root.join("assets/review-a.json");
        let prompt = root.join("assets/review-a.md");
        std::fs::write(&theme, "{}").unwrap();
        std::fs::write(&prompt, "fixture").unwrap();
        std::fs::write(root.join("assets/review-ignored.json"), "{}").unwrap();
        std::fs::write(root.join(".ignore"), "assets/review-ignored.json\n").unwrap();

        for base in [
            "assets".to_owned(),
            root.join("assets").display().to_string(),
        ] {
            let manifest = json!({
                "themes": [format!("{base}/missing/../review*.json")],
                "prompts": [format!("{base}/missing/../review*.md")],
            });
            let resources = collect_package_resources(&root, &manifest, Vec::new()).unwrap();
            assert_eq!(resources.themes.as_slice(), std::slice::from_ref(&theme));
            assert_eq!(resources.prompts.as_slice(), std::slice::from_ref(&prompt));

            let manifest = json!({
                "themes": [format!("{base}/group-*/../review*.json")],
                "prompts": [format!("{base}/group-*/../review*.md")],
            });
            let resources = collect_package_resources(&root, &manifest, Vec::new()).unwrap();
            assert!(resources.themes.is_empty());
            assert!(resources.prompts.is_empty());
        }

        let manifest = json!({
            "themes": ["assets/missing/../review*.json", "-assets/review-a.json"],
        });
        assert!(collect_package_themes(&root, &manifest).unwrap().is_empty());
    }

    #[test]
    fn package_theme_globs_preserve_pattern_components_when_resolving_parents() {
        let directory = tempfile::tempdir().unwrap();
        let root = dunce::canonicalize(directory.path()).unwrap();
        let nested = root.join("assets/a/nested.json");
        let unrelated = root.join("assets/unrelated.json");
        std::fs::create_dir_all(nested.parent().unwrap()).unwrap();
        for file in [&nested, &unrelated] {
            std::fs::write(file, "{}").unwrap();
        }

        for component in ["*", "?", "[ab]", "{a,b}", "@(a|b)"] {
            let pattern = format!("assets/{component}/../*.json");
            let pi = json!({"themes": [&pattern]});
            assert!(
                collect_package_themes(&root, &pi).unwrap().is_empty(),
                "{pi}"
            );
            let mixed = json!({"themes": [pattern, "assets/a/nested.json"]});
            assert_eq!(
                collect_package_themes(&root, &mixed).unwrap(),
                std::slice::from_ref(&nested),
                "{mixed}"
            );
        }

        let glob = json!({"themes": ["assets/missing/../[ab]/*.json"]});
        assert_eq!(collect_package_themes(&root, &glob).unwrap(), [nested]);
        let literal = json!({"themes": ["assets/[ab]/../unrelated.json"]});
        assert_eq!(
            collect_package_themes(&root, &literal).unwrap(),
            [unrelated]
        );
    }

    #[test]
    fn package_theme_globs_keep_home_expansion_and_override_precedence() {
        let directory = tempfile::tempdir().unwrap();
        let home = dunce::canonicalize(directory.path()).unwrap();
        let root = home.join("package");
        for base in [&home, &root] {
            std::fs::create_dir_all(base.join("assets")).unwrap();
            std::fs::write(base.join("assets/review-a.json"), "{}").unwrap();
        }
        let theme = root.join("assets/review-a.json");
        let select = |patterns: &[&str]| {
            collect_package_themes_with_home(&root, &json!({"themes": patterns}), || {
                Some(home.clone())
            })
            .unwrap()
        };

        let include = "~/package/assets/missing/../review*.json";
        let exclude = "!~/package/assets/missing/../review*.json";
        let force_include = "+~/package/assets/review-a.json";
        let force_exclude = "-assets/review-a.json";
        assert_eq!(select(&[include]), std::slice::from_ref(&theme));
        assert!(select(&["~/package/assets/[ab]/../review*.json"]).is_empty());
        #[cfg(windows)]
        assert_eq!(
            select(&[r"~\package\assets\missing\..\review*.json"]),
            std::slice::from_ref(&theme)
        );
        assert!(select(&[include, exclude]).is_empty());
        assert_eq!(select(&[include, exclude, force_include]), [theme]);
        assert!(select(&[include, exclude, force_include, force_exclude]).is_empty());

        for outside in [
            "~/assets/missing/../review*.json",
            "../assets/missing/../review*.json",
        ] {
            assert!(select(&[outside]).is_empty(), "{outside}");
        }
    }

    #[test]
    fn package_theme_globs_prefer_the_literal_tilde_directory() {
        let directory = tempfile::tempdir().unwrap();
        let home = dunce::canonicalize(directory.path()).unwrap();
        let root = home.join("package");
        let literal = root.join("~/package/assets");
        std::fs::create_dir_all(&literal).unwrap();
        std::fs::create_dir_all(root.join("assets")).unwrap();
        let theme = literal.join("review-literal.json");
        std::fs::write(&theme, "{}").unwrap();
        std::fs::write(root.join("assets/review-home.json"), "{}").unwrap();
        std::fs::write(literal.join("review-ignored.json"), "{}").unwrap();
        std::fs::write(root.join(".ignore"), "review-ignored.json\n").unwrap();
        let select = |patterns: &[&str]| {
            collect_package_themes_with_home(&root, &json!({"themes": patterns}), || {
                Some(home.clone())
            })
            .unwrap()
        };

        let include = "~/package/assets/missing/../review*.json";
        assert_eq!(select(&[include]), std::slice::from_ref(&theme));
        for include in [
            "~/package/assets/review*.json",
            "~/./package//assets/review*.json",
            "~/package/assets/missing/.././review*.json",
            "~/package/**/./review*.json",
        ] {
            assert_eq!(
                select(&[include]),
                std::slice::from_ref(&theme),
                "{include}"
            );
        }
        #[cfg(windows)]
        assert_eq!(
            select(&[r"~\package\assets\missing\..\review*.json"]),
            std::slice::from_ref(&theme)
        );
        assert!(select(&["~/package/assets/review-home*.json"]).is_empty());
        assert!(select(&[include, "!./~/package/assets/review*.json"]).is_empty());
    }

    #[test]
    fn package_theme_globs_skip_hidden_paths_relative_to_the_package() {
        let directory = tempfile::tempdir().unwrap();
        let home = dunce::canonicalize(directory.path()).unwrap();
        let root = home.join(".package");
        let assets = root.join("~/assets");
        let visible = assets.join("visible.json");
        let hidden_file = assets.join(".draft.json");
        let hidden_dir_file = assets.join(".drafts/theme.json");
        std::fs::create_dir_all(hidden_dir_file.parent().unwrap()).unwrap();
        for file in [&visible, &hidden_file, &hidden_dir_file] {
            std::fs::write(file, "{}").unwrap();
        }
        let select = |patterns: &[&str]| {
            collect_package_themes_with_home(&root, &json!({"themes": patterns}), || {
                Some(home.clone())
            })
            .unwrap()
        };

        let glob = "~/./assets/**/*.json";
        assert_eq!(select(&[glob]), std::slice::from_ref(&visible));
        assert_eq!(select(&["**/./*.json"]), std::slice::from_ref(&visible));
        assert!(select(&["~/assets/.*.json", "~/assets/.drafts/*.json"]).is_empty());

        for literal in [".theme@(dark).json", ".theme[dark].json", ".theme{a,b}.json"] {
            let path = root.join(literal);
            std::fs::write(&path, "{}").unwrap();
            assert_eq!(select(&[literal]), [path]);
            assert!(select(&[literal, &format!("-{literal}")]).is_empty());
        }
        assert_eq!(select(&["*.json"]), std::slice::from_ref(&visible));

        let file = "./~/assets/.draft.json";
        let dir = "./~/assets/.drafts";
        assert_eq!(select(&[file]), std::slice::from_ref(&hidden_file));
        assert_eq!(select(&[dir]), std::slice::from_ref(&hidden_dir_file));
        let exclude = "!./~/assets/**/*.json";
        let force_include = format!("+{}", hidden_file.display());
        let force_exclude = format!("-{}", hidden_file.display());
        assert!(select(&[glob, dir, exclude]).is_empty());
        assert_eq!(
            select(&[glob, exclude, &force_include]),
            std::slice::from_ref(&hidden_file)
        );
        assert!(select(&[glob, exclude, &force_include, &force_exclude]).is_empty());
    }

    #[test]
    fn package_theme_glob_preserves_file_url_expansion() {
        let directory = tempfile::tempdir().unwrap();
        let root = dunce::canonicalize(directory.path()).unwrap();
        let theme = root.join("review-a.json");
        std::fs::write(&theme, "{}").unwrap();
        let url = reqwest::Url::from_directory_path(&root).unwrap();
        for pattern in [
            "missing/../review*.json",
            "missing/%2e./review%2A.json?query=%2A#fragment",
            "missing/.%2E/review-%3F.json",
        ] {
            let manifest = json!({"themes": [format!("{url}{pattern}")]});
            assert_eq!(
                collect_package_themes(&root, &manifest).unwrap(),
                std::slice::from_ref(&theme),
                "{pattern}"
            );
        }
        for pattern in [
            "[ab]/../review*.json",
            "%5b%61b%5D/%2E./review%2A.json",
            "%7Ba,b%7D/.%2e/review-%3F.json",
            "%40%28a%7Cb%29/%2e%2E/review*.json",
            "%2A/%2e%2e/review-a.json",
        ] {
            let manifest = json!({"themes": [format!("{url}{pattern}")]});
            assert!(
                collect_package_themes(&root, &manifest).unwrap().is_empty(),
                "{pattern}"
            );
        }

        let literal = root.join(".review[1].json");
        std::fs::write(&literal, "{}").unwrap();
        let manifest = json!({
            "themes": [format!("{url}%5Bab%5D/%2e%2E/.review%5B1%5D.json?query=[*/..#?")]
        });
        assert_eq!(collect_package_themes(&root, &manifest).unwrap(), [literal]);
    }

    #[test]
    fn unusable_file_url_theme_globs_leave_other_manifest_sources_available() {
        let directory = tempfile::tempdir().unwrap();
        let root = dunce::canonicalize(directory.path()).unwrap();
        let fallback = root.join("fallback.json");
        for file in [
            &fallback,
            &root.join("review-a.json"),
            &root.join("review[a.json"),
        ] {
            std::fs::write(file, "{}").unwrap();
        }

        let url = reqwest::Url::from_directory_path(&root).unwrap();
        for suffix in [
            "%5B/%2e%2e/review*.json",
            "%5Bab%5D/%2e%2e/review*.json",
            "review%5B*.json",
        ] {
            let pi = json!({"themes": [format!("{url}{suffix}"), "fallback.json"]});
            std::fs::write(root.join("package.json"), json!({"pi": pi}).to_string()).unwrap();
            let (manifest, _) = local_startup_manifest(&root).unwrap();
            assert_eq!(
                collect_package_themes(&root, manifest_pi(&manifest).unwrap()).unwrap(),
                std::slice::from_ref(&fallback),
                "{suffix}"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn named_theme_directories_select_only_the_directory_opened_on_windows() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let named = root.join("review.json");
        let elsewhere = root.join("elsewhere");
        std::fs::create_dir(&named).unwrap();
        std::fs::create_dir(&elsewhere).unwrap();
        std::fs::write(named.join("selected.json"), "{}").unwrap();
        std::fs::write(elsewhere.join("review.json"), "{}").unwrap();
        let pi = json!({"themes": ["review.json"]});
        assert_eq!(
            collect_package_themes(root, &pi).unwrap(),
            [named.join("selected.json")]
        );

        let hidden = root.join("themes/.dark");
        std::fs::create_dir_all(&hidden).unwrap();
        for name in ["selected.json", "excluded.json", ".draft.json"] {
            std::fs::write(hidden.join(name), "{}").unwrap();
        }
        let sibling = root.join("themes/.Dark");
        let source = match std::fs::create_dir(&sibling) {
            Ok(()) => {
                // Case-sensitive directories can have a distinct case variant.
                std::fs::write(sibling.join("other.json"), "{}").unwrap();
                "themes/.dark"
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => "themes/.Dark",
            Err(error) => panic!("could not create case-variant directory: {error}"),
        };
        let pi = json!({"themes": [source, "-themes/.dark/excluded.json"]});
        assert_eq!(
            collect_package_themes(root, &pi).unwrap(),
            [hidden.join("selected.json")]
        );
    }

    #[cfg(windows)]
    #[test]
    fn package_theme_globs_distinguish_shell_drives_from_volume_relative_paths() {
        for (root, pattern) in [
            (r"C:\package", "/c/package/assets/review*.json"),
            (r"C:\package", "/mnt/c/package/assets/missing/../review*.json"),
            (r"C:\package", "/cygdrive/C/package/assets/review*.json"),
            (r"D:\package", r"D:\package\assets\missing\..\review*.json"),
            (r"D:\package", r"\package\assets\missing\..\review*.json"),
            (r"D:\package", "/package/assets/missing/../review*.json"),
            (
                r"\\server\share\package",
                "//server/share/package/assets/missing/../review*.json",
            ),
            (
                r"\\server\share\package",
                r"\package\assets\missing\..\review*.json",
            ),
            (
                r"\\?\UNC\server\share\package",
                r"\package\assets\missing\..\review*.json",
            ),
        ] {
            let root = Path::new(root);
            let patterns = [normalize_package_theme_glob(root, pattern).unwrap()];
            let theme = root.join(r"assets\review-a.json");
            assert!(manifest_selected(&theme, root, &patterns), "{pattern}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn package_globs_rooted_on_the_volume_use_the_package_drive() {
        fn volume_relative(path: &Path) -> &Path {
            let mut components = path.components();
            assert!(matches!(
                components.next(),
                Some(std::path::Component::Prefix(_))
            ));
            let path = components.as_path();
            assert!(path.has_root() && !path.is_absolute());
            path
        }

        let directory = tempfile::tempdir().unwrap();
        let package = directory.path().join("package");
        let shared = directory.path().join("shared");
        std::fs::create_dir_all(package.join("themes")).unwrap();
        std::fs::create_dir(&shared).unwrap();
        let theme = package.join("themes/review-a.json");
        let prompt = shared.join("review-a.md");
        std::fs::write(&theme, "{}").unwrap();
        std::fs::write(&prompt, "fixture").unwrap();

        let package = package.canonicalize().unwrap();
        let theme_dir = theme.parent().unwrap().canonicalize().unwrap();
        let shared = shared.canonicalize().unwrap();
        let manifest = json!({
            "themes": [format!(r"{}\missing\..\review*.json", volume_relative(&theme_dir).display())],
            "prompts": [format!(r"{}\missing\..\review*.md", volume_relative(&shared).display())],
        });
        let resources = collect_package_resources(&package, &manifest, Vec::new()).unwrap();
        assert_eq!(resources.themes.len(), 1);
        assert_eq!(resources.prompts.len(), 1);
        assert_eq!(
            resources.themes[0].canonicalize().unwrap(),
            theme.canonicalize().unwrap()
        );
        assert_eq!(
            resources.prompts[0].canonicalize().unwrap(),
            prompt.canonicalize().unwrap()
        );
    }

    #[cfg(windows)]
    #[test]
    fn package_glob_parents_stop_at_drive_and_unc_share_roots() {
        let input = package_glob_path(r"\missing\..\..\assets\review*.md");
        for (package, expected) in [
            (r"C:\pkg", r"C:\assets"),
            (r"\\server\share\pkg", r"\\server\share\assets"),
            (r"\\?\C:\pkg", r"\\?\C:\assets"),
            (r"\\?\UNC\server\share\pkg", r"\\?\UNC\server\share\assets"),
        ] {
            let (literal, suffix) =
                split_package_glob(Path::new(package), &input, has_path_glob).unwrap();
            assert_eq!(literal, Path::new(expected));
            assert_eq!(suffix, Path::new("review*.md"));
        }
    }

    #[test]
    fn local_package_sources_trim_surrounding_whitespace() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(directory.path().join("native package")).unwrap();
        let expected = normalize("native package", directory.path()).unwrap();
        assert_eq!(
            normalize(" \tnative package\n", directory.path()).unwrap(),
            expected
        );
        assert!(matches_source(
            &json!("\u{feff}native package "),
            &expected,
            directory.path()
        ));
        assert!(!is_package_source("\u{0085}native package", directory.path()));
        assert_eq!(
            normalize(" ~/pi-package ", directory.path()).unwrap(),
            normalize("~/pi-package", directory.path()).unwrap()
        );
    }

    #[test]
    fn cli_package_sources_resolve_parents_before_glob_selection() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path();
        std::fs::create_dir(workspace.join("pkg1")).unwrap();
        for name in ["pkg", "pkg[1]"] {
            let package = workspace.join(name);
            std::fs::create_dir(&package).unwrap();
            let source = format!("missing[1]/../{name}");
            let selected = cli_package_source(&source, workspace).unwrap();
            assert_eq!(Path::new(&selected), package.canonicalize().unwrap());
        }
        assert!(!is_package_source("missing[1]/../p*", workspace));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cli_package_sources_keep_leading_bom_in_relative_names() {
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path();
        let plain = workspace.join("native package");
        let with_bom = workspace.join("\u{feff}native package");
        let source = "\u{feff}native package ";
        std::fs::create_dir(&plain).unwrap();
        assert!(!is_package_source(source, workspace));

        std::fs::create_dir(&with_bom).unwrap();
        assert!(is_package_source(source, workspace));
        let selected = cli_package_source(source, workspace).unwrap();
        assert_eq!(Path::new(&selected), with_bom.canonicalize().unwrap());
        let configured = normalize(source, workspace).unwrap();
        assert_eq!(Path::new(&configured), plain.canonicalize().unwrap());
    }

    #[test]
    fn package_source_home_fallback_and_relative_base() {
        const CHILD: &str = "PI_RS_PACKAGE_HOME_CHILD";
        if let Some(case) = std::env::var_os(CHILD) {
            let root = std::env::current_dir()
                .unwrap()
                .join("package-home-test-base");
            let actual = normalize("~/child", &root).unwrap();
            let expected_home = if case == "relative" {
                root.join("relative-home")
            } else if (case == "empty" && cfg!(unix)) || (case != "relative" && cfg!(windows)) {
                root.clone()
            } else {
                filter_home_dir().unwrap()
            };
            assert_eq!(
                actual,
                resolve_source_path(&expected_home.join("child"))
                    .unwrap()
                    .to_string_lossy()
            );
            assert_eq!(
                normalize("~", &root).unwrap(),
                resolve_source_path(&expected_home)
                    .unwrap()
                    .to_string_lossy()
            );
            let doubled = normalize("~//child", &root).unwrap();
            let expected_doubled = if case == "empty" && cfg!(unix) {
                resolve_source_path(Path::new("/child"))
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            } else {
                actual.clone()
            };
            assert_eq!(doubled, expected_doubled);
            #[cfg(windows)]
            {
                assert_eq!(normalize(r"~\child", &root).unwrap(), actual);
                assert_eq!(normalize(r"~\\child", &root).unwrap(), actual);
            }
            return;
        }
        for case in ["relative", "empty", "missing"] {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "packages::tests::package_source_home_fallback_and_relative_base",
                    "--nocapture",
                ])
                .env(CHILD, case);
            #[cfg(windows)]
            command.env(
                "USERPROFILE",
                std::env::current_dir()
                    .unwrap()
                    .join("package-home-test-base"),
            );
            match case {
                "relative" => {
                    command.env("HOME", "relative-home");
                }
                "empty" => {
                    command.env("HOME", "");
                }
                _ => {
                    command.env_remove("HOME");
                }
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        }
    }

    #[cfg(unix)]
    #[test]
    fn package_prompts_follow_file_and_directory_symlinks() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("package");
        let external = directory.path().join("external");
        std::fs::create_dir_all(root.join("prompts")).unwrap();
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(external.join("file.md"), "file").unwrap();
        std::fs::write(external.join("ignored.md"), "ignored").unwrap();
        std::fs::write(external.join(".ignore"), "ignored.md\n").unwrap();
        symlink(external.join("file.md"), root.join("prompts/linked.md")).unwrap();
        symlink(&external, root.join("prompts/linked-dir")).unwrap();
        symlink(external.join("missing"), root.join("prompts/broken.md")).unwrap();
        symlink(root.join("prompts"), external.join("cycle")).unwrap();

        let mut prompts = collect_package_resources(&root, &json!({}), Vec::new())
            .unwrap()
            .prompts;
        prompts.sort();
        assert_eq!(
            prompts,
            vec![
                root.join("prompts/linked-dir/file.md"),
                root.join("prompts/linked.md"),
            ]
        );
        let selected = collect_package_resources(
            &root,
            &json!({"prompts": ["prompts/linked.md"]}),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(selected.prompts, vec![root.join("prompts/linked.md")]);
    }
    #[cfg(unix)]
    #[test]
    fn package_prompt_selection_bounds_symlink_traversal_and_globs() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("package");
        let external = temp.path().join("external");
        std::fs::create_dir_all(root.join("prompts")).unwrap();
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(root.join("prompts/visible.md"), "visible").unwrap();
        std::fs::write(external.join("linked.md"), "linked").unwrap();
        symlink(&external, root.join("prompts/link")).unwrap();
        symlink("/", root.join("unrelated")).unwrap();

        let discover = |patterns: serde_json::Value| {
            collect_package_resources(&root, &json!({"prompts": patterns}), Vec::new())
                .unwrap()
                .prompts
        };
        assert!(discover(json!([])).is_empty());
        assert_eq!(
            discover(json!(["!prompts/missing.md"])),
            vec![root.join("prompts/visible.md")]
        );
        assert_eq!(
            discover(json!(["prompts/visible.md"])),
            vec![root.join("prompts/visible.md")]
        );
        assert_eq!(
            discover(json!(["prompts/**/*.md"])),
            vec![root.join("prompts/visible.md")]
        );
        assert_eq!(
            discover(json!(["prompts/link/*.md"])),
            vec![root.join("prompts/link/linked.md")]
        );
        assert_eq!(
            discover(json!(["./prompts/link/*.md"])),
            vec![root.join("prompts/link/linked.md")]
        );
        assert_eq!(
            discover(json!(["prompts/link"])),
            vec![root.join("prompts/link/linked.md")]
        );
    }

    #[test]
    fn package_prompt_manifest_preserves_source_order_and_sorts_each_glob() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        for directory in ["z", "a"] {
            std::fs::create_dir(root.join(directory)).unwrap();
            std::fs::write(root.join(directory).join("review.md"), "review").unwrap();
        }
        std::fs::write(root.join("z/another.md"), "another").unwrap();
        let prompts = collect_package_resources(
            root,
            &json!({"prompts": ["z/review.md", "a/review.md", "z/*.md"]}),
            Vec::new(),
        )
        .unwrap()
        .prompts;
        assert_eq!(
            prompts,
            vec![
                root.join("z/review.md"),
                root.join("a/review.md"),
                root.join("z/another.md")
            ]
        );
        let globbed =
            collect_package_resources(root, &json!({"prompts": ["./z/*.md"]}), Vec::new())
                .unwrap()
                .prompts;
        assert_eq!(
            globbed,
            vec![root.join("z/another.md"), root.join("z/review.md")]
        );
    }

    #[test]
    fn package_prompt_manifest_override_only_and_force_include() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        std::fs::create_dir(root.join("prompts")).unwrap();
        for name in ["public.md", "private.md", "extra.md"] {
            std::fs::write(root.join("prompts").join(name), "fixture").unwrap();
        }
        let discover = |patterns| {
            collect_package_resources(root, &json!({"prompts": patterns}), Vec::new())
                .unwrap()
                .prompts
        };
        let mut excluded = discover(json!(["!prompts/private.md"]));
        excluded.sort();
        assert_eq!(
            excluded,
            vec![
                root.join("prompts/extra.md"),
                root.join("prompts/public.md")
            ]
        );
        assert_eq!(
            discover(json!(["prompts/public.md", "+prompts/extra.md"])),
            vec![
                root.join("prompts/public.md"),
                root.join("prompts/extra.md")
            ]
        );
        assert_eq!(
            discover(json!([
                "prompts/public.md",
                "+prompts/extra.md",
                "-prompts/extra.md"
            ])),
            vec![root.join("prompts/public.md")]
        );
    }

    #[test]
    fn package_prompt_overrides_respect_legacy_candidates_and_markdown_type() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        for directory in ["prompts", "prompts/pruned", "node_modules"] {
            std::fs::create_dir(root.join(directory)).unwrap();
        }
        for file in [
            "prompts/visible.md",
            "prompts/.hidden.md",
            "prompts/git.md",
            "prompts/private.md",
            "prompts/pruned/secret.md",
            "prompts/not-prompt.txt",
            "node_modules/module.md",
        ] {
            std::fs::write(root.join(file), "fixture").unwrap();
        }
        std::fs::write(root.join(".gitignore"), "prompts/git.md\n").unwrap();
        std::fs::write(
            root.join(".ignore"),
            "prompts/private.md\nprompts/pruned/\n",
        )
        .unwrap();
        let discover = |patterns| {
            collect_package_resources(root, &json!({"prompts": patterns}), Vec::new())
                .unwrap()
                .prompts
        };
        let mut implicit = discover(json!(["!prompts/visible.md"]));
        implicit.sort();
        assert_eq!(
            implicit,
            vec![root.join("prompts/.hidden.md"), root.join("prompts/git.md")]
        );
        assert_eq!(
            discover(json!([
                "prompts/visible.md",
                "+prompts/private.md",
                "+prompts/pruned/secret.md",
                "+node_modules/module.md",
                "+prompts/not-prompt.txt"
            ])),
            vec![root.join("prompts/visible.md")]
        );
        assert_eq!(
            discover(json!(["prompts/not-prompt.txt"])),
            vec![root.join("prompts/not-prompt.txt")]
        );
        assert_eq!(
            discover(json!(["prompts/*.txt"])),
            vec![root.join("prompts/not-prompt.txt")]
        );
        assert!(!discover(json!(["prompts"])).contains(&root.join("prompts/not-prompt.txt")));
    }

    #[test]
    fn package_prompt_globs_expand_brackets_and_braces() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        std::fs::create_dir(root.join("prompts")).unwrap();
        for name in ["a.md", "b.md", "review.md", "deploy.md"] {
            std::fs::write(root.join("prompts").join(name), "fixture").unwrap();
        }
        std::fs::create_dir(root.join("prompts/a")).unwrap();
        std::fs::write(root.join("prompts/a/nested.md"), "fixture").unwrap();
        let discover = |pattern| {
            collect_package_resources(root, &json!({"prompts": [pattern]}), Vec::new())
                .unwrap()
                .prompts
        };
        assert_eq!(
            discover("./prompts/[ab].md"),
            vec![root.join("prompts/a.md"), root.join("prompts/b.md")]
        );
        assert_eq!(
            discover("prompts/{review,deploy}.md"),
            vec![
                root.join("prompts/deploy.md"),
                root.join("prompts/review.md")
            ]
        );
        assert_eq!(
            discover("./prompts/[ab]/*.md"),
            vec![root.join("prompts/a/nested.md")]
        );
    }

    #[test]
    fn package_prompt_glob_expands_cross_component_braces_under_literal_root() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("pkg[1]");
        for directory in ["prompts/team/a", "prompts/team/b/nested", "prompts/team/c"] {
            std::fs::create_dir_all(root.join(directory)).unwrap();
        }
        std::fs::write(root.join("prompts/team/a/review.md"), "a").unwrap();
        std::fs::write(root.join("prompts/team/b/nested/review.md"), "b").unwrap();
        std::fs::write(root.join("prompts/team/c/review.md"), "c").unwrap();
        let prompts = collect_package_resources(
            &root,
            &json!({"prompts": ["prompts/{team/a,team/b}/**/*.md"]}),
            Vec::new(),
        )
        .unwrap()
        .prompts;
        assert_eq!(
            prompts,
            vec![
                root.join("prompts/team/a/review.md"),
                root.join("prompts/team/b/nested/review.md")
            ]
        );
        let simple = collect_package_resources(
            &root,
            &json!({"prompts": ["prompts/team/a/*.md"]}),
            Vec::new(),
        )
        .unwrap()
        .prompts;
        assert_eq!(simple, vec![root.join("prompts/team/a/review.md")]);
    }

    #[test]
    fn package_prompt_globs_match_explicit_external_paths() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("package");
        let outside = temp.path().join("outside");
        std::fs::create_dir_all(root.join("prompts")).unwrap();
        std::fs::create_dir_all(outside.join("prompts")).unwrap();
        std::fs::write(root.join("prompts/review.md"), "fixture").unwrap();
        std::fs::write(root.join("prompts/.hidden.md"), "hidden").unwrap();
        std::fs::write(outside.join("prompts/outside.md"), "outside").unwrap();
        std::fs::write(outside.join("prompts/.hidden.md"), "hidden").unwrap();
        let discover = |pattern: String| {
            collect_package_resources(&root, &json!({"prompts": [pattern]}), Vec::new())
                .unwrap()
                .prompts
        };
        let absolute = format!("{}/prompts/*.md", root.display());
        assert_eq!(
            discover(absolute.clone()),
            vec![root.join("prompts/review.md")]
        );
        assert_eq!(
            discover(absolute.replace('/', "\\")),
            vec![root.join("prompts/review.md")]
        );
        assert_eq!(
            discover(format!("{}/*/prompts/*.md", temp.path().display())),
            vec![
                outside.join("prompts/outside.md"),
                root.join("prompts/review.md")
            ]
        );
        assert_eq!(
            discover(format!("{}/prompts/*.md", outside.display())),
            vec![outside.join("prompts/outside.md")]
        );
        assert_eq!(
            discover("../outside/prompts/*.md".into()),
            vec![outside.join("prompts/outside.md")]
        );
        assert!(discover("*/../outside/prompts/*.md".into()).is_empty());
    }

    #[test]
    fn package_prompt_glob_prunes_unrelated_subtrees_and_limits_depth() {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().join("users");
        let root = base.join("owner");
        std::fs::create_dir_all(root.join("prompts")).unwrap();
        let deep = base.join("other/unrelated/a/b/c/prompts");
        std::fs::create_dir_all(&deep).unwrap();
        std::fs::write(deep.join("unexpected.md"), "fixture").unwrap();
        std::fs::write(root.join("prompts/visible.md"), "fixture").unwrap();
        let pattern = base.join("*/prompts/*.md");
        let prefix = PromptGlobPrefix::new(&pattern, 0).unwrap();
        assert_eq!(prefix.max_depth(&base), Some(3));
        assert!(prefix.can_match(&base.join("other")));
        assert!(!prefix.can_match(&base.join("other/unrelated")));
        assert!(!prefix.can_match(&deep));
        let prompts = collect_package_resources(
            &root,
            &json!({"prompts": [pattern.to_string_lossy()]}),
            Vec::new(),
        )
        .unwrap()
        .prompts;
        assert_eq!(prompts, vec![root.join("prompts/visible.md")]);
        let recursive = PromptGlobPrefix::new(&base.join("*/**/prompts/*.md"), 0).unwrap();
        assert_eq!(recursive.max_depth(&base), None);
        assert!(recursive.can_match(&deep));
    }

    #[cfg(windows)]
    #[test]
    fn package_prompt_absolute_glob_matches_verbatim_package_root() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("package");
        std::fs::create_dir_all(root.join("prompts")).unwrap();
        std::fs::write(root.join("prompts/review.md"), "fixture").unwrap();
        let canonical = root.canonicalize().unwrap();
        let ordinary = dunce::simplified(&canonical);
        let pattern = format!("{}/prompts/*.md", ordinary.display());
        let prompts =
            collect_package_resources(&canonical, &json!({"prompts": [pattern]}), Vec::new())
                .unwrap()
                .prompts;
        assert_eq!(prompts.len(), 1);
        assert_eq!(
            prompts[0].canonicalize().unwrap(),
            canonical.join("prompts/review.md")
        );
        let excluded = collect_package_resources(
            &canonical,
            &json!({"prompts": [pattern, "!prompts/review.md"]}),
            Vec::new(),
        )
        .unwrap()
        .prompts;
        assert!(excluded.is_empty());
        let pattern = format!("{}/prompts/*.md", ordinary.display());
        let excluded = collect_package_resources(
            &canonical,
            &json!({"prompts": [pattern, "-prompts/review.md"]}),
            Vec::new(),
        )
        .unwrap()
        .prompts;
        assert!(excluded.is_empty());
        let pattern = format!("{}/prompts/*.md", ordinary.display());
        let included = collect_package_resources(
            &canonical,
            &json!({"prompts": [pattern, "!prompts/review.md", "+prompts/review.md"]}),
            Vec::new(),
        )
        .unwrap()
        .prompts;
        assert_eq!(included.len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn package_prompt_legacy_basename_and_backslash_patterns_are_bounded() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("package");
        let outside = temp.path().join("outside");
        std::fs::create_dir_all(root.join("prompts/nested")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        for file in [
            "root.md",
            "prompts/nested/review.md",
            "prompts/nested/.hidden.md",
            "prompts/nested/ignored.md",
        ] {
            std::fs::write(root.join(file), "fixture").unwrap();
        }
        std::fs::write(root.join(".ignore"), "ignored.md\n").unwrap();
        std::fs::write(outside.join("external.md"), "outside").unwrap();
        symlink(&outside, root.join("prompts/link")).unwrap();
        symlink("/", root.join("unrelated.md")).unwrap();
        let discover = |patterns| {
            collect_package_resources(&root, &json!({"prompts": patterns}), Vec::new())
                .unwrap()
                .prompts
        };
        let mut basename = discover(json!(["*.md"]));
        basename.sort();
        assert_eq!(
            basename,
            vec![
                root.join("prompts/nested/.hidden.md"),
                root.join("prompts/nested/review.md"),
                root.join("root.md")
            ]
        );
        assert_eq!(
            discover(json!([r"prompts\nested\*.md"])),
            vec![
                root.join("prompts/nested/ignored.md"),
                root.join("prompts/nested/review.md")
            ]
        );
        assert_eq!(
            discover(json!([r"prompts\nested\review.md"])),
            vec![root.join("prompts/nested/review.md")]
        );
        assert_eq!(
            discover(json!(["root.md", r"+prompts\nested\review.md"])),
            vec![root.join("root.md"), root.join("prompts/nested/review.md")]
        );
    }

    #[cfg(unix)]
    #[test]
    fn package_prompt_literal_basename_matches_nested_legacy_candidates() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        std::fs::create_dir(root.join("prompts")).unwrap();
        std::fs::create_dir(root.join("private")).unwrap();
        std::fs::write(root.join("review.md"), "root").unwrap();
        std::fs::write(root.join("prompts/review.md"), "nested").unwrap();
        std::fs::write(root.join("private/review.md"), "ignored").unwrap();
        std::fs::write(root.join(".ignore"), "private/\n").unwrap();
        symlink("/", root.join("escape")).unwrap();
        let discover = || {
            collect_package_resources(root, &json!({"prompts": ["review.md"]}), Vec::new())
                .unwrap()
                .prompts
        };
        assert_eq!(
            discover(),
            vec![root.join("review.md"), root.join("prompts/review.md")]
        );
        std::fs::remove_file(root.join("review.md")).unwrap();
        assert_eq!(discover(), vec![root.join("prompts/review.md")]);
    }

    #[cfg(unix)]
    #[test]
    fn package_prompt_basename_glob_uses_only_unignored_files() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        std::fs::create_dir(root.join("archive.md")).unwrap();
        std::fs::write(root.join("archive.md/inside.md"), "inside").unwrap();
        symlink("/", root.join("archive.md/escape")).unwrap();
        std::fs::write(root.join("private.md"), "private").unwrap();
        std::fs::write(root.join("visible.md"), "visible").unwrap();
        std::fs::write(root.join(".ignore"), "private.md\n").unwrap();
        let prompts = collect_package_resources(root, &json!({"prompts": ["*.md"]}), Vec::new())
            .unwrap()
            .prompts;
        assert_eq!(
            prompts,
            vec![root.join("archive.md/inside.md"), root.join("visible.md")]
        );
    }

    #[cfg(unix)]
    #[test]
    fn package_prompt_basename_glob_includes_unignored_symlink_files() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        std::fs::write(root.join("content.txt"), "prompt content").unwrap();
        std::fs::write(root.join(".ignore"), "ignored.md\n").unwrap();
        symlink("content.txt", root.join("alias.md")).unwrap();
        symlink("content.txt", root.join("ignored.md")).unwrap();
        symlink("missing", root.join("broken.md")).unwrap();
        symlink("/", root.join("directory.md")).unwrap();
        let prompts = collect_package_resources(root, &json!({"prompts": ["*.md"]}), Vec::new())
            .unwrap()
            .prompts;
        assert_eq!(prompts, vec![root.join("alias.md")]);
        assert_eq!(
            std::fs::read_to_string(&prompts[0]).unwrap(),
            "prompt content"
        );
    }

    #[cfg(unix)]
    #[test]
    fn package_prompt_path_glob_collects_selected_symlink_directory() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("package");
        let external = temp.path().join("external");
        std::fs::create_dir_all(root.join("prompts")).unwrap();
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(external.join("review.md"), "fixture").unwrap();
        symlink(&external, root.join("prompts/linked")).unwrap();
        let prompts =
            collect_package_resources(&root, &json!({"prompts": ["prompts/*"]}), Vec::new())
                .unwrap()
                .prompts;
        assert_eq!(prompts, vec![root.join("prompts/linked/review.md")]);
    }

    #[cfg(unix)]
    #[test]
    fn package_prompt_symlink_targets_respect_local_ignores_and_hidden_entries() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("package");
        let external = temp.path().join("external");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(external.join(".hidden-dir")).unwrap();
        for name in [
            "visible.md",
            "git.md",
            "fd.md",
            ".hidden.md",
            ".hidden-dir/nested.md",
        ] {
            std::fs::write(external.join(name), "fixture").unwrap();
        }
        std::fs::write(external.join(".gitignore"), "git.md\n").unwrap();
        std::fs::write(external.join(".fdignore"), "fd.md\n").unwrap();
        symlink(&external, root.join("prompts")).unwrap();
        for manifest in [json!({}), json!({"prompts": ["prompts"]})] {
            let prompts = collect_package_resources(&root, &manifest, Vec::new())
                .unwrap()
                .prompts;
            assert_eq!(prompts, vec![root.join("prompts/visible.md")]);
        }
        let explicit = collect_package_resources(
            &root,
            &json!({"prompts": ["prompts/.hidden.md", "prompts/git.md"]}),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(
            explicit.prompts,
            vec![root.join("prompts/.hidden.md"), root.join("prompts/git.md")]
        );
    }
    #[test]
    fn extension_changelog_discovery_honors_package_manifest_paths() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("package");
        std::fs::create_dir(&root).unwrap();
        let package = ExtensionPackage {
            key: "fixture".into(),
            root: root.clone(),
            source: "fallback".into(),
            version: "1.2.0".into(),
        };
        assert!(package.changelog().is_none());
        std::fs::write(root.join("CHANGELOG.md"), "default").unwrap();
        std::fs::write(root.join("NEWS.md"), "custom").unwrap();
        assert_eq!(
            package.changelog(),
            Some(("fallback".into(), "default".into()))
        );

        let pi_manifest = root.join("package.json");
        std::fs::write(
            &pi_manifest,
            r#"{"name":"from-package-json","pi":{"changelogPath":"NEWS.md"}}"#,
        )
        .unwrap();
        assert_eq!(
            package.changelog(),
            Some(("from-package-json".into(), "custom".into()))
        );
        std::fs::remove_file(pi_manifest).unwrap();
        std::fs::write(
            root.join("Cargo.toml"),
            "[package]\nname = \"from-cargo\"\n[package.metadata.pi]\nchangelogPath = \"NEWS.md\"",
        )
        .unwrap();
        assert_eq!(
            package.changelog(),
            Some(("from-cargo".into(), "custom".into()))
        );

        let native_manifest = root.join("pi-package.json");
        std::fs::write(directory.path().join("outside.md"), "outside").unwrap();
        std::fs::create_dir(root.join("subdir")).unwrap();
        std::fs::write(root.join("invalid.md"), [0xff]).unwrap();
        for path in ["", "../outside.md", "missing.md", "subdir", "invalid.md"] {
            std::fs::write(
                &native_manifest,
                json!({"pi":{"changelogPath":path}}).to_string(),
            )
            .unwrap();
            assert!(package.changelog().is_none(), "{path}");
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(directory.path().join("outside.md"), root.join("link.md"))
                .unwrap();
            std::fs::write(&native_manifest, r#"{"pi":{"changelogPath":"link.md"}}"#).unwrap();
            assert!(package.changelog().is_none());
        }
    }

    #[test]
    fn explicit_manifest_excludes_undeclared_resource_types() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        for name in ["prompts", "themes", "skills/demo"] {
            std::fs::create_dir_all(root.join(name)).unwrap();
        }
        for name in [
            "prompts/example.md",
            "themes/example.json",
            "skills/demo/SKILL.md",
        ] {
            std::fs::write(root.join(name), "fixture").unwrap();
        }
        let binary = root.join("native-extension");
        std::fs::write(&binary, "fixture").unwrap();
        let discover =
            |manifest| collect_package_resources(root, &manifest, vec![binary.clone()]).unwrap();

        let explicit = discover(json!({"prompts": ["prompts"]}));
        assert_eq!(explicit.prompts, vec![root.join("prompts/example.md")]);
        assert!(explicit.extensions.is_empty());
        assert!(explicit.skills.is_empty());
        assert!(explicit.themes.is_empty());

        let empty = discover(json!({"prompts": []}));
        assert!(empty.prompts.is_empty() && empty.skills.is_empty() && empty.extensions.is_empty());
        let metadata_only = discover(json!({"changelogPath": "NEWS.md"}));
        assert_eq!(metadata_only.extensions, vec![binary]);
        assert_eq!(metadata_only.skills.len(), 1);
        assert_eq!(metadata_only.prompts.len(), 1);
        assert_eq!(metadata_only.themes.len(), 1);
    }
    #[test]
    fn update_reconciles_shadowed_revisions_without_transient_sources() {
        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("user.json");
        let project = root.path().join("project.json");
        std::fs::write(
            &user,
            json!({"packages":["git:https://example.com/team/pkg.git#v1", "cargo:other@1"]})
                .to_string(),
        )
        .unwrap();
        std::fs::write(&project, json!({"packages":[{"source":"git:https://example.com/team/pkg.git#v2"}, "cargo:other@1"]}).to_string()).unwrap();
        let files = vec![
            (user, root.path().into(), false),
            (project, root.path().into(), true),
        ];
        let sources = update_sources(&files).unwrap();
        assert_eq!(sources.len(), 3);
        let package = sources
            .iter()
            .filter(|source| source_identity(source) == "git:example.com/team/pkg")
            .collect::<Vec<_>>();
        assert_eq!(package.len(), 2);
        assert!(package.iter().any(|source| source.ends_with("#v1")));
        assert!(package.iter().any(|source| source.ends_with("#v2")));
    }
    #[test]
    fn update_skips_project_filtering_deltas_over_user_packages() {
        let root = tempfile::tempdir().unwrap();
        let user = root.path().join("user.json");
        let project = root.path().join("project.json");
        let user_source = "git:https://example.com/team/pkg.git#user";
        let project_only = "git:https://example.com/team/standalone.git#project";
        std::fs::write(&user, json!({"packages":[user_source]}).to_string()).unwrap();
        std::fs::write(
            &project,
            json!({"packages":[
                {"source":"git:https://example.com/team/pkg.git#delta","autoload":false,"prompts":["+demo.md"]},
                {"source":project_only,"autoload":false}
            ]})
            .to_string(),
        )
        .unwrap();
        let files = vec![
            (user, root.path().into(), false),
            (project, root.path().into(), true),
        ];
        assert_eq!(update_sources(&files).unwrap(), [user_source, project_only]);
    }

    #[cfg(windows)]
    #[test]
    fn package_sources_and_filters_accept_windows_shell_drive_paths() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("native package");
        let prompts = root.join("prompts");
        std::fs::create_dir_all(&prompts).unwrap();
        let prompt = prompts.join("review.md");
        std::fs::write(&prompt, "review").unwrap();
        let root = dunce::simplified(&root);
        let mut components = root.components();
        let Some(std::path::Component::Prefix(prefix)) = components.next() else {
            panic!("fixture must have a drive prefix: {root:?}");
        };
        let std::path::Prefix::Disk(drive) = prefix.kind() else {
            panic!("fixture must use a disk: {root:?}");
        };
        let suffix = components
            .as_path()
            .display()
            .to_string()
            .replace('\\', "/");
        let drive = char::from(drive).to_ascii_lowercase();
        let expected = normalize(root.to_str().unwrap(), directory.path()).unwrap();
        for prefix in ["", "mnt/", "CYGDRIVE/"] {
            let source = format!("/{prefix}{drive}{suffix}");
            assert_eq!(normalize(&source, directory.path()).unwrap(), expected);
            assert!(resource_matches(
                &prompt,
                root,
                &format!("{source}/prompts/*.md"),
                false,
                false
            ));
            assert!(resource_matches(
                &prompt,
                root,
                &format!("{source}/prompts/review.md"),
                true,
                false
            ));
        }
    }

    #[test]
    fn package_sources_normalize_file_urls_and_git_transports() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join("native package");
        std::fs::create_dir(&package).unwrap();
        let url = reqwest::Url::from_file_path(&package).unwrap();
        assert!(url.as_str().contains("%20"));
        assert_eq!(
            normalize(url.as_str(), root.path()).unwrap(),
            normalize("native package", root.path()).unwrap()
        );
        assert!(is_package_source(url.as_str(), root.path()));
        let git = [
            " https://github.com/example/demo.git#v1 ",
            "http://github.com:80/example/demo.git",
            "git://github.com:9418/example/demo.git",
            "git: ssh://git@github.com:22/example/demo@main ",
            "git@github.com:example/demo",
        ];
        for source in git {
            assert_eq!(
                source_identity(&normalize(source, root.path()).unwrap()),
                "git:github.com/example/demo"
            );
        }
    }

    #[test]
    fn local_package_file_urls_match_node_path_validation() {
        let root = tempfile::tempdir().unwrap();
        let package = root.path().join("native package");
        std::fs::create_dir(&package).unwrap();
        let url = reqwest::Url::from_directory_path(&package).unwrap();
        let expected = normalize("native package", root.path()).unwrap();
        assert_eq!(
            normalize(&format!("{url}?ignored=%2F#%FF"), root.path()).unwrap(),
            expected
        );
        assert!(matches_source(
            &json!(format!("{url}?ignored#fragment")),
            &expected,
            root.path()
        ));
        for (tail, error) in [
            ("a%2Fb", "encoded"),
            ("a%ZZ", "URI malformed"),
            ("a%FF", "URI malformed"),
        ] {
            assert!(
                normalize(&format!("{url}{tail}"), root.path())
                    .unwrap_err()
                    .to_string()
                    .contains(error)
            );
        }
        #[cfg(windows)]
        assert!(normalize(&format!("{url}a%5Cb"), root.path()).is_err());
        #[cfg(unix)]
        assert_eq!(
            normalize("file:local", root.path()).unwrap(),
            resolve_source_path(&root.path().join("file:local"))
                .unwrap()
                .to_string_lossy()
        );
    }

    #[test]
    fn git_revisions_preserve_transport_credentials_and_branch_slashes() {
        for (source, url, reference) in [
            (
                "https://github.com/org/repo@v1",
                "https://github.com/org/repo",
                "v1",
            ),
            (
                "https://host/repo@feature/new",
                "https://host/repo",
                "feature/new",
            ),
            ("ssh://git@host/repo", "ssh://git@host/repo", "HEAD"),
            ("git@host:org/repo@v1", "git@host:org/repo", "v1"),
            (
                "git@host:org/repo@feature@v2",
                "git@host:org/repo@feature",
                "v2",
            ),
            (
                "ssh://git@host/org/repo#feature@v2",
                "ssh://git@host/org/repo",
                "feature@v2",
            ),
            (
                "https://host/org/repo#feature@v2",
                "https://host/org/repo",
                "feature@v2",
            ),
            (
                "https://user:secret@host/org/repo#feature@v2",
                "https://user:secret@host/org/repo",
                "feature@v2",
            ),
            (
                "https://host/org@team/repo@stable",
                "https://host/org@team/repo",
                "stable",
            ),
            (
                "https://host/org@team/repo#stable",
                "https://host/org@team/repo",
                "stable",
            ),
            ("git@host:org/repo", "git@host:org/repo", "HEAD"),
            (
                "https://user@host/repo#old",
                "https://user@host/repo",
                "old",
            ),
        ] {
            assert_eq!(git_reference(source), (url, reference));
        }
        assert_eq!(
            source_identity("git:ssh://git@host/org/repo#feature@v2"),
            source_identity("git:https://host/org/repo@main")
        );
        assert!(matches_source(
            &json!({"source":"git:https://host/org/repo#feature@v2", "prompts":["+prompts/keep.md"]}),
            "git:ssh://git@host/org/repo@main",
            Path::new("."),
        ));
        assert!(!matches_source(
            &json!({"source":"git:https://host/org/repo#feature@v2"}),
            "git:https://host/org/other@main",
            Path::new("."),
        ));
        assert_eq!(
            source_identity("git:https://host/org@team/repo@stable"),
            source_identity("git:https://host/org@team/repo#stable")
        );
        assert!(matches_source(
            &json!({"source":"git:https://host/org@team/repo@stable", "prompts":["+prompts/keep.md"]}),
            "git:https://host/org@team/repo#stable",
            Path::new(".")
        ));
        assert!(ambiguous_git_reference("https://host/org@team/repo@stable"));
        assert!(!ambiguous_git_reference(
            "https://host/org@team/repo#stable"
        ));
        assert!(!ambiguous_git_reference("ssh://git@host/org/repo@stable"));
    }

    #[test]
    fn git_source_display_redacts_url_userinfo_without_changing_identity() {
        for source in [
            "git:https://private-user:topsecret@example.invalid/org/repo@stable",
            "git:ssh://private-user@example.invalid/org/repo#feature@v2",
            "git:https://private-user:topsecret@example.invalid?query@value",
        ] {
            let displayed = display_source(source);
            assert!(!displayed.contains("private-user"), "{displayed}");
            assert!(!displayed.contains("topsecret"), "{displayed}");
            assert!(
                displayed.contains("[redacted]@example.invalid"),
                "{displayed}"
            );
        }
        assert_eq!(
            display_source("git:https://example.invalid/org/repo@stable"),
            "git:https://example.invalid/org/repo@stable"
        );
        assert_eq!(
            source_identity("git:https://private-user:topsecret@example.invalid/org/repo@stable"),
            source_identity("git:https://example.invalid/org/repo#feature")
        );
        let error = package_command_failed(
            "git:ssh://private-user@example.invalid/org/repo",
            "exit status: 1",
            b"private-user@example.invalid: Permission denied (publickey).",
            true,
        )
        .to_string();
        assert!(!error.contains("private-user"), "{error}");
        assert!(
            error.contains("exit status: 1") && error.contains("redacted"),
            "{error}"
        );
        assert!(
            error.contains("credential helper or an SSH agent"),
            "{error}"
        );
        let error = package_command_failed(
            "git:https://example.invalid/org/repo",
            "exit status: 1",
            b"useful error",
            true,
        )
        .to_string();
        assert!(error.contains("useful error"), "{error}");
        assert!(!error.contains("credential helper"), "{error}");
    }

    #[tokio::test]
    async fn git_userinfo_keeps_safe_offline_diagnostic() {
        let source = "git:ssh://git@example.invalid/org/repo@stable";
        let error = match install(source, true, None).await {
            Ok(_) => panic!("offline install unexpectedly succeeded"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("cannot install package in offline mode"),
            "{error}"
        );
        assert!(error.contains("[redacted]@example.invalid"), "{error}");
        assert!(!error.contains("ssh://git@"), "{error}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn captured_git_package_commands_disable_prompts() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let git = root.path().join("git");
        std::fs::write(
            &git,
            "#!/bin/sh\nprintf '%s\\n%s' \"$GIT_TERMINAL_PROMPT\" \"$GIT_SSH_COMMAND\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&git, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut command = tokio::process::Command::new("git");
        command
            .current_dir(root.path())
            .env("PATH", root.path())
            .env("GIT_TERMINAL_PROMPT", "1");
        let output = run(command, "git:https://example.invalid/org/repo", None)
            .await
            .unwrap();
        let expected_ssh =
            std::env::var_os("GIT_SSH_COMMAND").unwrap_or_else(|| "ssh -o BatchMode=yes".into());
        let mut expected = b"0\n".to_vec();
        expected.extend_from_slice(expected_ssh.as_encoded_bytes());
        assert_eq!(output, expected);
    }

    #[tokio::test]
    async fn git_userinfo_hides_real_subprocess_stderr() {
        let mut command = if cfg!(windows) {
            let mut command = tokio::process::Command::new("cmd");
            command.args(["/C", "echo private-user 1>&2 & exit /b 7"]);
            command
        } else {
            let mut command = tokio::process::Command::new("sh");
            command.args(["-c", "printf private-user >&2; exit 7"]);
            command
        };
        command.current_dir(std::env::temp_dir());
        let error = run(
            command,
            "git:ssh://private-user@example.invalid/org/repo",
            None,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("subprocess output redacted"), "{error}");
        assert!(!error.contains("private-user"), "{error}");
    }
    #[test]
    fn registry_bundles_survive_source_removal_and_keep_previous_versions() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("registry");
        let cache = root.path().join("cache");
        std::fs::create_dir_all(source.join("prompts")).unwrap();
        std::fs::write(source.join("prompts/check.md"), "first").unwrap();
        std::fs::write(source.join(".metadata"), "included").unwrap();
        let first = snapshot_registry_source(&source, &cache).unwrap();
        assert_eq!(first, snapshot_registry_source(&source, &cache).unwrap());
        std::fs::write(source.join("prompts/check.md"), "second").unwrap();
        let second = snapshot_registry_source(&source, &cache).unwrap();
        assert_ne!(first, second);
        std::fs::remove_dir_all(source).unwrap();
        assert_eq!(
            std::fs::read_to_string(first.join("prompts/check.md")).unwrap(),
            "first"
        );
        assert_eq!(
            std::fs::read_to_string(second.join("prompts/check.md")).unwrap(),
            "second"
        );
        assert_eq!(
            std::fs::read_to_string(second.join(".metadata")).unwrap(),
            "included"
        );
    }

    #[test]
    fn identities_ignore_revisions_and_missing_paths_keep_their_identity() {
        assert_eq!(
            source_identity("cargo:example@1.2.3"),
            source_identity("cargo:example@2")
        );
        assert_eq!(
            source_identity("git:https://user@host/repo.git@main"),
            source_identity("git:https://user@host/repo#feature/next")
        );
        let github = source_identity("git:https://github.com/team/repo.git@main");
        for source in [
            "git:git@github.com:team/repo.git#feature/next",
            "git:ssh://git@github.com:22/team/repo@stable",
            "git:https://user@GITHUB.COM:443/team/repo/",
        ] {
            assert_eq!(source_identity(source), github);
        }
        assert_ne!(
            source_identity("git:ssh://git@github.com:2222/team/repo"),
            github
        );
        assert_ne!(source_identity("git:https://github.com/Team/repo"), github);
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let missing = root.join("deleted");
        assert_eq!(
            normalize("deleted/../deleted", &root).unwrap(),
            missing.to_string_lossy()
        );
        assert!(matches_source(
            &json!({"source":"./deleted", "prompts":[]}),
            &missing.to_string_lossy(),
            &root
        ));
    }

    #[test]
    fn disabled_autoload_applies_only_explicit_ordered_deltas() {
        let root = Path::new("/package");
        let path = root.join("prompts/keep.md");
        let empty = ResourceFilter::new(&json!({"autoload":false}), "prompts").unwrap();
        assert!(!empty.includes(&path, root, false).unwrap());
        assert!(empty.includes(&path, root, true).unwrap());
        let filter = ResourceFilter::new(&json!({"autoload":false,"prompts":["prompts/*.md","-prompts/keep.md","+prompts/keep.md"]}), "prompts").unwrap();
        assert!(filter.includes(&path, root, false).unwrap());
        assert!(
            !filter
                .includes(&root.join("other.md"), root, false)
                .unwrap()
        );
        let filter = ResourceFilter::new(
            &json!({"autoload":false,"prompts":["!prompts/*.md"]}),
            "prompts",
        )
        .unwrap();
        assert!(!filter.includes(&path, root, true).unwrap());
        assert!(filter.includes(&root.join("other.md"), root, true).unwrap());
        let normal = ResourceFilter::new(&json!({"prompts":[]}), "prompts").unwrap();
        assert!(!normal.includes(&path, root, true).unwrap());
    }

    #[test]
    fn filters_include_exclude_and_empty() {
        let root = Path::new("/package");
        let path = root.join("skills/demo/SKILL.md");
        let filters = |items: &[&str]| {
            items
                .iter()
                .map(|item| (*item).to_owned())
                .collect::<Vec<_>>()
        };
        assert!(manifest_selected(&path, root, &filters(&["skills"])));
        assert!(selected(&path, root, &filters(&["!skills/other"])));
        assert!(!selected(&path, root, &[]));
        assert!(!selected(
            &path,
            root,
            &filters(&["skills/**", "!skills/demo"])
        ));
        assert!(selected(
            &path,
            root,
            &filters(&["skills/**", "!skills/demo", "+skills/demo"])
        ));
    }

    #[test]
    fn package_filter_globs_require_explicit_hidden_components() {
        let root = Path::new("/package");
        for (path, pattern, expected) in [
            (".hidden.md", "*.md", false),
            (".hidden.md", "?hidden.md", false),
            (".hidden.md", "[a.]hidden.md", false),
            (".hidden.md", "[.]hidden.md", true),
            (".hidden.md", "{.hidden,visible}.md", true),
            (".hidden.md", ".*.md", true),
            (".hidden.md", "+./.hidden.md", true),
            ("visible.md", "*.md", true),
            ("prompts/open/sub.md", "prompts/**/*.md", true),
            ("prompts/.nested/buried.md", "prompts/**/*.md", false),
            ("prompts/.nested/buried.md", "prompts/.*/buried.md", true),
            ("prompts/.nested/buried.md", "**/buried.md", true),
            ("prompts/.nested/buried.md", "prompts/**/.nested/*.md", true),
            ("prompts/.nested/buried.md", "prompts/**/.other/*.md", false),
            (".hidden.md", "!*.md", true),
            ("skills/.hidden/SKILL.md", "skills/*", false),
            ("skills/.hidden/SKILL.md", "skills/.*", true),
            ("skills/.hidden/SKILL.md", "+skills/.hidden", true),
        ] {
            let filter = ResourceFilter::new(&json!({"prompts": [pattern]}), "prompts").unwrap();
            assert_eq!(
                filter.includes(&root.join(path), root, false).unwrap(),
                expected,
                "{pattern} against {path}"
            );
        }
    }

    #[test]
    fn hidden_package_candidate_reaches_later_filter_diagnostics() {
        let root = std::env::temp_dir();
        let path = root.join(".hidden.md");
        let base = reqwest::Url::from_directory_path(&root).unwrap();
        let invalid = format!("{base}bad%2Fpath");
        let ordinary =
            ResourceFilter::new(&json!({"prompts": ["*.md", invalid]}), "prompts").unwrap();
        assert!(ordinary.includes(&path, &root, false).is_err());
        let explicit =
            ResourceFilter::new(&json!({"prompts": [".*.md", invalid]}), "prompts").unwrap();
        assert!(explicit.includes(&path, &root, false).unwrap());
    }

    #[test]
    fn settings_filters_accept_literal_brackets_and_ignore_comments() {
        let root = Path::new("/package");
        for (name, patterns, expected) in [
            ("draft[.md", json!(["draft[.md"]), true),
            (".draft[.md", json!([".draft[.md"]), true),
            ("draft[.md", json!(["draft?.md"]), true),
            ("#literal.md", json!(["#literal.md"]), false),
            (
                "#literal.md",
                json!(["no-match", "+prompts/#literal.md"]),
                true,
            ),
            ("visible.md", json!(["#ignore {", "*.md"]), true),
        ] {
            let filter = ResourceFilter::new(&json!({"prompts": patterns}), "prompts").unwrap();
            assert_eq!(
                filter
                    .includes(&root.join("prompts").join(name), root, false)
                    .unwrap(),
                expected,
                "{name} with {patterns}"
            );
        }
        assert!(validate_patterns(&["draft[.md".into()]).is_err());
    }

    #[test]
    fn package_filters_apply_negated_globs_to_each_candidate_spelling() {
        let root = Path::new("/package");
        let paths =
            ["visible.md", "draft[.md", "#literal.md"].map(|name| root.join("prompts").join(name));
        for (pattern, expected) in [
            ("!!visible.md", [false, false, false]),
            ("!!@(visible|other).md", [false, false, false]),
            ("!!!@(visible|other).md", [false, true, true]),
            ("!!**/visible.md", [true, false, false]),
            ("!!!**/visible.md", [false, true, true]),
            ("!!!!**/visible.md", [true, false, false]),
            ("!!**/draft[.md", [false, true, false]),
            ("!!", [false, false, false]),
            ("!!!", [true, true, true]),
        ] {
            let filter = ResourceFilter::new(&json!({"prompts": [pattern]}), "prompts").unwrap();
            assert_eq!(
                filter.states(&paths, root).unwrap(),
                expected.into_iter().enumerate().collect::<Vec<_>>(),
                "{pattern}"
            );
        }
    }

    #[test]
    fn exact_filter_overrides_do_not_expand_globs_or_depend_on_order() {
        let root = Path::new("/package");
        let path = root.join("prompts/nested/demo.md");
        let patterns = |items: &[&str]| {
            items
                .iter()
                .map(|item| (*item).to_owned())
                .collect::<Vec<_>>()
        };
        assert!(selected(&path, root, &patterns(&["+missing.md"])));
        assert!(selected(
            &path,
            root,
            &patterns(&["!**", "+prompts/nested/demo.md"])
        ));
        assert!(!selected(&path, root, &patterns(&["!**", "+demo.md"])));
        assert!(!selected(
            &path,
            root,
            &patterns(&["!**", "+prompts/**/*.md"])
        ));
        assert!(!selected(
            &path,
            root,
            &patterns(&["-prompts/nested/demo.md", "+prompts/nested/demo.md"])
        ));
        assert!(!selected(&path, root, &patterns(&["prompts/*.md"])));
        assert!(selected(&path, root, &patterns(&["prompts/**/*.md"])));
    }
    #[test]
    fn scaffold_is_buildable_shape_and_refuses_overwrite() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("native-demo");
        scaffold(&target, None).unwrap();
        let manifest = std::fs::read_to_string(target.join("Cargo.toml")).unwrap();
        assert!(manifest.contains("[package.metadata.pi]"));
        let source = std::fs::read_to_string(target.join("src/main.rs")).unwrap();
        assert!(source.contains("struct NativeExtension"));
        assert!(source.contains("native-demo"));
        assert!(!source.contains("project_notes"));
        assert!(scaffold(&target, None).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn package_sources_resolve_parent_segments_before_symlinks() {
        let directory = tempfile::tempdir().unwrap();
        let work = directory.path().join("work");
        let package = work.join("package");
        let external = directory.path().join("external");
        let via_symlink = external.join("package");
        let target = external.join("target");
        for path in [&package, &via_symlink, &target] {
            std::fs::create_dir_all(path).unwrap();
        }
        std::os::unix::fs::symlink(&target, work.join("link")).unwrap();

        let resolved = normalize("./link/../package", &work).unwrap();
        assert_eq!(Path::new(&resolved), package.canonicalize().unwrap());
        let resolved = normalize("./link/../missing/package", &work).unwrap();
        assert_eq!(
            Path::new(&resolved),
            work.canonicalize().unwrap().join("missing/package")
        );
        let resolved = normalize("./link", &work).unwrap();
        assert_eq!(Path::new(&resolved), target.canonicalize().unwrap());
    }
}
