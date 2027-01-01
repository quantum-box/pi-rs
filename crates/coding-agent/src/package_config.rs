//! Scoped discovery and persistence for the standalone package resource picker.
use std::collections::BTreeMap;
use std::io::{self, IsTerminal};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_rs_coding_agent::package_filter::FilterVote;
use pi_rs_coding_agent::package_pattern::{has_extglob, has_path_glob};
use serde_json::{Map, Value, json};

use super::{
    BTreeSet, CARGO_BINARY_PATTERN, Cli, Declaration, Error, Installed, ResourceFilter,
    ResourceSelections, ResourceVote, Result, cargo_binary_name, collect_package_resources,
    collect_package_themes, config, configured_resource_declarations, display_source,
    has_resource_fields, index, key, local_startup_manifest, manifest_pi, matches_source, remote,
    revalidate_cached_package, source_field, source_identity, startup_themes,
};
use crate::resource_paths;
use crate::ui::{config_picker, keys::Keys, theme::Theme};

// Like an empty allowlist, this ordinary pattern matches no resource. Keeping
// a positive entry allows exact force-includes without enabling any siblings.
const EMPTY_ALLOWLIST: &str = "# pi-rs: no default resources";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scope {
    User,
    Project,
}

impl Scope {
    fn settings_path(self, args: &Cli) -> PathBuf {
        match self {
            Self::User => config::agent_dir(),
            Self::Project => args.workspace.join(".pi"),
        }
        .join("settings.json")
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Kind {
    Extensions,
    Skills,
    Prompts,
    Themes,
}

impl Kind {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Extensions => "Extensions",
            Self::Skills => "Skills",
            Self::Prompts => "Prompts",
            Self::Themes => "Themes",
        }
    }

    fn key(self) -> &'static str {
        match self {
            Self::Extensions => "extensions",
            Self::Skills => "skills",
            Self::Prompts => "prompts",
            Self::Themes => "themes",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Override {
    Inherit,
    Load,
    Unload,
}

pub(crate) struct Item {
    pub(crate) group: String,
    pub(crate) kind: Kind,
    pub(crate) path: PathBuf,
    pub(crate) name: String,
    pub(crate) enabled: bool,
    pub(crate) inherited: bool,
    pub(crate) project_filtered: bool,
    pub(crate) project_override: Override,
    base_enabled: bool,
    writable: bool,
    source: String,
    settings_source: Option<String>,
    root: PathBuf,
    paths: Arc<[PathBuf]>,
}

impl Item {
    fn next_override(&self) -> Override {
        match (self.project_override, self.base_enabled) {
            (Override::Inherit, false) | (Override::Unload, true) => Override::Load,
            (Override::Inherit, true) | (Override::Load, false) => Override::Unload,
            _ => Override::Inherit,
        }
    }
}

pub(crate) fn run(mut args: Cli, local: bool) -> Result<()> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(Error::Config(
            "pi config requires a terminal on stdin and stdout".into(),
        ));
    }
    args.trusted = args.project_trust()?.unwrap_or(false);
    if local && !args.trusted {
        return Err(Error::Config(
            "Project is not trusted. Use --approve to modify local resource config.".into(),
        ));
    }
    args.settings = config::Settings::load(&args.workspace, args.trusted)?;
    for warning in args.settings.diagnostics() {
        eprintln!("{warning}");
    }
    let (keys, warning) = Keys::load_with_warning()?;
    if let Some(warning) = warning {
        eprintln!("{warning}");
    }
    let scope = if local { Scope::Project } else { Scope::User };
    let items = discover(&args, scope)?;
    let paths = resource_paths::resolve_themes(
        &args,
        &startup_themes(&args, false)?,
        startup_themes(&args, true)?,
        &mut Vec::new(),
    )?;
    let theme = crate::interactive::load_resolved_theme(
        args.theme_setting()
            .or_else(|| args.settings.string("theme"))
            .unwrap_or("system"),
        &paths,
        &args.workspace,
        args.trusted,
    )
    .unwrap_or_else(|_| Theme::system());
    let settings = args.settings.clone();
    let cancel = args.command_cancel.clone();
    let trusted = args.trusted;
    config_picker::run(
        items,
        scope,
        config_picker::Appearance {
            project_available: trusted,
            settings: &settings,
            keys: &keys,
            theme,
        },
        &cancel,
        |scope, item| {
            if let Some(item) = item {
                save(&args, scope, item)?;
            }
            // Reload from disk so other settings writers and scope switches keep
            // the picker in sync. Saving itself reads under the settings lock.
            args.settings = config::Settings::load(&args.workspace, args.trusted)?;
            discover(&args, scope)
        },
    )
}

fn discover(args: &Cli, scope: Scope) -> Result<Vec<Item>> {
    let installed = index()?;
    let excluded = BTreeSet::new();
    let available = |source: &str| {
        installed
            .get(&key(source))
            .and_then(|value| serde_json::from_value::<Installed>(value.clone()).ok())
            .and_then(revalidate_cached_package)
            .is_some()
    };
    let plan =
        configured_resource_declarations(args, scope == Scope::Project, &excluded, available)?;
    let mut votes = BTreeMap::<Kind, Vec<(usize, ResourceVote)>>::new();
    let mut items = Vec::new();
    for (order, entry) in plan.iter().enumerate() {
        let identity = source_identity(&entry.source);
        let source_path = Path::new(&entry.source);
        if !remote(&entry.source) && source_path.is_file() {
            let root = source_path.parent().expect("normalized local file");
            votes.entry(Kind::Extensions).or_default().push((
                order,
                ResourceVote::new(source_path, true, &identity, root, true),
            ));
            continue;
        }

        let inherited = scope == Scope::Project && entry.scope_order == 1;
        let project_delta = if inherited {
            plan.iter().enumerate().find(|(_, project)| {
                project.scope_order == 0
                    && project.value["autoload"] == false
                    && source_identity(&project.source) == identity
            })
        } else {
            None
        };
        // The matching user row represents both votes from the project delta
        // and its base installation.
        let represented_by_user = entry.scope_order == 0
            && entry.value["autoload"] == false
            && plan
                .iter()
                .any(|user| user.scope_order == 1 && user.source == entry.source);
        let Some(package) = inspect(entry, &installed)? else {
            continue;
        };
        let target = if inherited {
            project_delta.map(|(_, entry)| entry)
        } else {
            Some(entry)
        };
        let writable = target.is_none_or(|target| target.source == entry.source);
        let source = source_field(&entry.value).expect("resolved package source");
        let label = if remote(&entry.source) {
            display_source(&entry.source)
        } else {
            source.to_owned()
        };
        let group = format!(
            "{label} ({})",
            if entry.scope_order == 1 {
                "user"
            } else {
                "project"
            }
        );
        for (kind, paths) in [
            (Kind::Extensions, package.resources.extensions),
            (Kind::Skills, package.resources.skills),
            (Kind::Prompts, package.resources.prompts),
            (Kind::Themes, package.resources.themes),
        ] {
            let filter = ResourceFilter::for_package(&entry.value, kind.key(), &entry.source)?;
            let mut states = vec![None; paths.len()];
            let claims = votes.entry(kind).or_default();
            for (index, vote) in filter.votes(&paths, &package.root)? {
                states[index] = Some(vote);
                claims.push((
                    order,
                    ResourceVote::new(
                        &paths[index],
                        vote.enabled,
                        &identity,
                        &package.root,
                        kind == Kind::Extensions,
                    ),
                ));
            }
            if represented_by_user {
                continue;
            }

            let delta = project_delta
                .filter(|(_, delta)| delta.source == entry.source)
                .map(|(order, delta)| {
                    ResourceFilter::for_package(&delta.value, kind.key(), &delta.source)
                        .map(|filter| (order, filter))
                })
                .transpose()?;
            let delta_states = delta
                .as_ref()
                .map(|(_, filter)| filter_votes(&paths, &package.root, filter))
                .transpose()?;
            let override_filter = match scope {
                Scope::User => None,
                Scope::Project if inherited => delta.as_ref().map(|(_, filter)| filter),
                Scope::Project => Some(&filter),
            };
            let paths: Arc<[PathBuf]> = paths.into();
            for (index, path) in paths.iter().enumerate() {
                if !path.is_file() {
                    continue;
                }
                let delta_state = delta_states.as_ref().and_then(|states| states[index]);
                let enabled = delta_state
                    .or(states[index])
                    .is_some_and(|vote| vote.enabled);
                let priority = if delta_state.is_some() {
                    delta.as_ref().expect("delta vote").0
                } else if states[index].is_some() {
                    order
                } else {
                    usize::MAX
                };

                let project_vote = if inherited {
                    delta_state
                } else {
                    states[index]
                };
                let project_override = if let Some(filter) = override_filter {
                    project_override(path, &package.root, &paths, filter, project_vote)?
                } else {
                    Override::Inherit
                };
                let baseline = if project_override == Override::Inherit {
                    Some(enabled)
                } else {
                    let filter = override_filter.expect("individual project override");
                    let targets = override_paths(kind, path, &paths);
                    let patterns = patterns_without_override(
                        &targets,
                        &package.root,
                        &paths,
                        filter,
                        Scope::Project,
                    )?;
                    filter
                        .states_with_patterns(
                            &targets,
                            &package.root,
                            (!patterns.is_empty()).then_some(patterns.as_slice()),
                        )?
                        .first()
                        .map(|(_, enabled)| *enabled)
                };
                items.push((
                    priority,
                    baseline,
                    Item {
                        group: group.clone(),
                        kind,
                        name: display_name(kind, path),
                        path: path.clone(),
                        enabled,
                        inherited,
                        project_filtered: override_filter.is_some_and(|filter| !filter.autoload)
                            && project_vote.is_some(),
                        project_override,
                        base_enabled: false,
                        writable,
                        source: entry.source.clone(),
                        settings_source: target
                            .and_then(|entry| source_field(&entry.value))
                            .map(str::to_owned),
                        root: package.root.clone(),
                        paths: paths.clone(),
                    },
                ));
            }
        }
    }

    // Claim resources in startup order before adding editable candidates that cast no vote.
    let mut selected = BTreeMap::<Kind, ResourceSelections>::new();
    let mut winners = BTreeSet::new();
    for (kind, claims) in &votes {
        let selections = selected.entry(*kind).or_default();
        for (order, claim) in claims {
            if selections.insert_vote(claim.clone()) {
                winners.insert((*kind, *order, claim.path.clone()));
            }
        }
    }
    let mut items: Vec<_> = items
        .into_iter()
        .filter_map(|(order, baseline, mut item)| {
            let claim = ResourceVote::new(
                &item.path,
                item.enabled,
                &source_identity(&item.source),
                &item.root,
                item.kind == Kind::Extensions,
            );
            if order == usize::MAX {
                if !selected.entry(item.kind).or_default().insert_vote(claim) {
                    return None;
                }
            } else {
                if !winners.remove(&(item.kind, order, item.path.clone())) {
                    return None;
                }
                item.base_enabled = baseline.unwrap_or_else(|| {
                    inherited_vote(&votes[&item.kind], order, &claim, item.kind)
                });
            }
            Some(item)
        })
        .collect();
    items.sort_by_cached_key(|item| {
        (
            scope == Scope::Project && !item.inherited,
            item.group.to_lowercase(),
            item.kind,
            item.name.to_lowercase(),
            item.path.clone(),
        )
    });
    Ok(items)
}

// Returning to inherit can expose another project declaration, a global package,
// or a directly registered file. Use the same first accepted vote as startup.
fn inherited_vote(
    claims: &[(usize, ResourceVote)],
    order: usize,
    current: &ResourceVote,
    kind: Kind,
) -> bool {
    let mut selected = ResourceSelections::default();
    claims
        .iter()
        .filter(|(other_order, vote)| {
            let same_path = if kind == Kind::Themes {
                vote.path_key == current.path_key
            } else {
                vote.path == current.path
            };
            *other_order != order || !same_path
        })
        .find(|(_, vote)| selected.insert_vote(vote.clone()) && vote.overlaps(current))
        .is_some_and(|(_, vote)| vote.enabled)
}

fn inspect(entry: &Declaration, installed: &Map<String, Value>) -> Result<Option<Installed>> {
    if let Some(cached) = installed.get(&key(&entry.source)) {
        let package = revalidate_cached_package(serde_json::from_value(cached.clone())?);
        if package.is_some() {
            return Ok(package);
        }
    }
    let root = PathBuf::from(&entry.source);
    if remote(&entry.source) || !root.is_dir() {
        return Ok(None);
    }
    let (manifest, upstream) = local_startup_manifest(&root)?;
    let pi = manifest_pi(&manifest)?;
    let resources = if upstream && has_resource_fields(pi) {
        super::PackageResources {
            themes: collect_package_themes(&root, pi)?,
            ..Default::default()
        }
    } else {
        collect_package_resources(&root, pi, Vec::new())?
    };
    Ok(Some(Installed {
        source: entry.source.clone(),
        root,
        version: None,
        resources,
    }))
}

fn filter_votes(
    paths: &[PathBuf],
    root: &Path,
    filter: &ResourceFilter,
) -> Result<Vec<Option<FilterVote>>> {
    let mut votes = vec![None; paths.len()];
    for (index, vote) in filter.votes(paths, root)? {
        votes[index] = Some(vote);
    }
    Ok(votes)
}

fn project_override(
    path: &Path,
    root: &Path,
    paths: &[PathBuf],
    filter: &ResourceFilter,
    vote: Option<FilterVote>,
) -> Result<Override> {
    let (Some(patterns), Some(vote)) = (&filter.patterns, vote) else {
        return Ok(Override::Inherit);
    };
    // A delta's winning rule can be a broad filter after an individual selector.
    // For autoload, an individual selector can restate the package's default.
    let applicable = vote
        .delta_pattern
        .map_or(patterns.as_slice(), |index| &patterns[index..=index]);
    for pattern in applicable {
        if is_individual_pattern(path, root, paths, filter, pattern, Scope::Project)? {
            return Ok(if vote.enabled {
                Override::Load
            } else {
                Override::Unload
            });
        }
    }
    Ok(Override::Inherit)
}

fn is_individual_pattern(
    path: &Path,
    root: &Path,
    paths: &[PathBuf],
    filter: &ResourceFilter,
    pattern: &str,
    scope: Scope,
) -> Result<bool> {
    let target = pattern.strip_prefix(['+', '-', '!']).unwrap_or(pattern);
    let signed = pattern.starts_with(['+', '-']);
    if !signed
        && (scope == Scope::User
            || target.starts_with(['!', '#'])
            || has_path_glob(target)
            || has_extglob(target))
    {
        return Ok(false);
    }
    if !filter.matches(path, root, target, true)? {
        return Ok(false);
    }
    // An ordinary basename pattern can affect more than one row. Keep it as
    // a package filter even if it also exactly names a file at the root.
    if !signed {
        for other in paths {
            if other != path && filter.matches(other, root, target, false)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn display_name(kind: Kind, path: &Path) -> String {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let parent = path
        .parent()
        .and_then(Path::file_name)
        .unwrap_or_default()
        .to_string_lossy();
    match kind {
        Kind::Extensions if parent != "extensions" && !parent.is_empty() => {
            format!("{parent}/{name}")
        }
        Kind::Skills if name == "SKILL.md" => parent.into_owned(),
        _ => name.into_owned(),
    }
}

fn save(args: &Cli, scope: Scope, item: &Item) -> Result<()> {
    if scope == Scope::Project && !args.trusted {
        return Err(Error::Config("Project is not trusted".into()));
    }
    let path = scope.settings_path(args);
    let base = path.parent().expect("settings directory");
    // A linked project config directory could write a settings file outside
    // the selected workspace, including the profile's global settings.
    let shared_directory = matches!(
        (args.workspace.join(".pi").canonicalize(), config::agent_dir().canonicalize()),
        (Ok(project), Ok(user)) if project == user
    );
    if shared_directory
        || (scope == Scope::Project
            && base
                .symlink_metadata()
                .is_ok_and(|metadata| metadata.is_symlink()))
    {
        return Err(Error::Config(
            "Project settings do not have a separate local directory".into(),
        ));
    }
    if !item.writable {
        return Err(Error::Config(
            "The project override uses a different installation of this package".into(),
        ));
    }
    let state = match scope {
        Scope::Project => item.next_override(),
        Scope::User if item.enabled => Override::Unload,
        Scope::User => Override::Load,
    };
    save_settings(&path, base, scope, item, state)
}

fn save_settings(
    path: &Path,
    base: &Path,
    scope: Scope,
    item: &Item,
    state: Override,
) -> Result<()> {
    reject_linked_settings(path)?;
    reject_linked_settings(&path.with_extension("lock"))?;
    config::update_object(path, |document| {
        // Recheck after taking the settings lock, in case the file changed
        // while another settings writer held it.
        reject_linked_settings(path)?;
        edit_settings(document, base, scope, item, state)
    })
}

fn reject_linked_settings(path: &Path) -> Result<()> {
    match path.symlink_metadata() {
        Ok(metadata) if metadata.is_symlink() => Err(Error::Config(format!(
            "pi config cannot save through a symbolic link: {}",
            path.display()
        ))),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn edit_settings(
    document: &mut Map<String, Value>,
    base: &Path,
    scope: Scope,
    item: &Item,
    state: Override,
) -> Result<()> {
    let packages = document
        .entry("packages")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .ok_or_else(|| Error::Config("packages must be an array".into()))?;
    let mut matching = packages
        .iter()
        .enumerate()
        .filter(|(_, entry)| matches_source(entry, &item.source, base));
    // User resolution takes the first declaration and project resolution the last.
    let position = match scope {
        Scope::User => matching.next(),
        Scope::Project => matching.next_back(),
    };
    let shadows_project_declaration = scope == Scope::Project && matching.next_back().is_some();
    if position.and_then(|(_, value)| source_field(value)) != item.settings_source.as_deref() {
        return Err(Error::Config(
            "Package source changed while selecting resources. Switch scope or reopen pi config."
                .into(),
        ));
    }
    let index = match position {
        Some((index, _)) => index,
        None if scope == Scope::Project && item.inherited => {
            // Store the normalized source so a user-relative path is not
            // accidentally reinterpreted relative to .pi/.
            packages.push(json!({ "source": item.source, "autoload": false }));
            packages.len() - 1
        }
        None => return Err(Error::Config("Package is no longer configured".into())),
    };
    let entry = &mut packages[index];
    if let Some(source) = entry.as_str() {
        *entry = json!({ "source": source });
    }
    let kind = item.kind.key();
    let filter = ResourceFilter::for_package(entry, kind, &item.source)?;
    let targets = override_paths(item.kind, &item.path, &item.paths);
    let mut patterns = patterns_without_override(&targets, &item.root, &item.paths, &filter, scope)?;
    if state != Override::Inherit {
        let prefix = if state == Override::Load { '+' } else { '-' };
        for target in &targets {
            let path = resource_pattern(item, target, &filter)?;
            patterns.push(format!("{prefix}{path}"));
        }
    }
    let object = entry.as_object_mut().expect("package object");
    if patterns.is_empty() {
        object.remove(kind);
        // An empty delta can still shadow an earlier project declaration.
        // Removing it in that case could change unrelated resources.
        if object.len() == 1 {
            *entry = object["source"].clone();
        } else if item.inherited
            && object.len() == 2
            && object["autoload"] == false
            && !shadows_project_declaration
        {
            packages.remove(index);
        }
    } else {
        if patterns == [EMPTY_ALLOWLIST] {
            patterns.clear();
        }
        object.insert(kind.to_owned(), json!(patterns));
    }
    Ok(())
}

// Settings selectors use the manifest spellings. Edit every spelling of the
// selected theme so a glob cannot give another alias the winning vote.
fn override_paths(kind: Kind, path: &Path, paths: &[PathBuf]) -> Vec<PathBuf> {
    if kind != Kind::Themes || paths.is_empty() {
        return vec![path.to_path_buf()];
    }
    let key = resource_paths::path_key(path);
    paths
        .iter()
        .filter(|candidate| resource_paths::path_key(candidate) == key)
        .cloned()
        .collect()
}

fn patterns_without_override(
    targets: &[PathBuf],
    root: &Path,
    paths: &[PathBuf],
    filter: &ResourceFilter,
    scope: Scope,
) -> Result<Vec<String>> {
    let original = filter.patterns.as_deref();
    let had_allowlist = original.is_some_and(|patterns| {
        patterns.is_empty()
            || patterns
                .iter()
                .any(|pattern| !pattern.starts_with(['!', '+', '-']))
    });
    let mut patterns = Vec::new();
    'patterns: for pattern in original.unwrap_or_default() {
        for target in targets {
            if is_individual_pattern(target, root, paths, filter, pattern, scope)? {
                continue 'patterns;
            }
        }
        patterns.push(pattern.clone());
    }
    if filter.autoload && had_allowlist && patterns.iter().all(|p| p.starts_with(['!', '+', '-'])) {
        patterns.insert(0, EMPTY_ALLOWLIST.into());
    }
    Ok(patterns)
}

fn resource_pattern(item: &Item, path: &Path, filter: &ResourceFilter) -> Result<String> {
    let value = |path: &std::ffi::OsStr| {
        path.to_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::Config("Resource path is not valid UTF-8".into()))
    };
    if let Some(directory) = &filter.cargo_directory
        && let Some(name) = cargo_binary_name(path, directory)
    {
        return Ok(format!("{CARGO_BINARY_PATTERN}{}", value(name)?));
    }
    let path = path.strip_prefix(&item.root).unwrap_or(path);
    let pattern = value(path.as_os_str())?;
    #[cfg(windows)]
    let pattern = pattern.replace('\\', "/");
    if item.kind == Kind::Extensions && pattern.starts_with(CARGO_BINARY_PATTERN) {
        return Ok(format!("./{pattern}"));
    }
    Ok(pattern)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::packages::package_cache_directory;

    fn fixture_item(root: &Path, source: &str, kind: Kind, path: PathBuf) -> Item {
        Item {
            group: source.into(),
            path,
            kind,
            name: "fixture".into(),
            enabled: false,
            inherited: false,
            project_filtered: false,
            project_override: Override::Inherit,
            base_enabled: false,
            writable: true,
            source: source.into(),
            settings_source: Some(source.into()),
            root: root.to_path_buf(),
            paths: Arc::new([]),
        }
    }

    fn resource_states(
        paths: &[PathBuf],
        root: &Path,
        filter: &ResourceFilter,
    ) -> Result<Vec<Option<bool>>> {
        let mut states = vec![None; paths.len()];
        for (index, enabled) in filter.states(paths, root)? {
            states[index] = Some(enabled);
        }
        Ok(states)
    }

    #[test]
    fn package_config_saves_project_override_after_cached_pin_disappears() {
        use clap::Parser;

        const CHILD: &str = "PI_RS_PACKAGE_CONFIG_TEST_HOME";
        let Some(home) = std::env::var_os(CHILD) else {
            let tmp = tempfile::tempdir().unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    concat!(
                        "packages::package_config::tests::",
                        "package_config_saves_project_override_after_cached_pin_disappears"
                    ),
                    "--nocapture",
                ])
                .env(CHILD, tmp.path())
                .env("PI_RS_HOME", tmp.path())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        };
        let home = PathBuf::from(home);
        assert_eq!(config::agent_dir(), home);
        let mut args = Cli::parse_from(["pi"]);
        args.trusted = true;
        args.workspace = home.join("project");

        let source = "git:https://example.invalid/team/repo.git";
        let pin = format!("{source}#v1");
        let skill = "skills/shared/SKILL.md";
        let checkout = |source: &str| {
            let root = package_cache_directory(source).join("install-fixture/source");
            let path = root.join(skill);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, "---\nname: shared\ndescription: Fixture skill\n---\n")
                .unwrap();
            std::fs::write(root.join("pi-package.json"), "{}").unwrap();
            Installed {
                source: source.to_owned(),
                root,
                version: None,
                resources: super::super::PackageResources {
                    skills: vec![path],
                    ..Default::default()
                },
            }
        };
        let pinned = checkout(&pin);
        let unpinned = checkout(source);
        let installed: Map<String, Value> = [&pinned, &unpinned]
            .into_iter()
            .map(|package| (key(&package.source), serde_json::to_value(package).unwrap()))
            .collect();
        std::fs::write(
            home.join("packages/index.json"),
            serde_json::to_vec(&installed).unwrap(),
        )
        .unwrap();

        let scope = Scope::Project;
        let user_path = Scope::User.settings_path(&args);
        let project_path = scope.settings_path(&args);
        let user = json!({"packages": [pin, source]});
        let mut project = json!({"packages": [{
            "source": format!("{source}#project"),
            "autoload": false,
            "skills": [format!("-{skill}")],
        }]});
        std::fs::create_dir_all(project_path.parent().unwrap()).unwrap();
        std::fs::write(&user_path, user.to_string()).unwrap();
        std::fs::write(&project_path, project.to_string()).unwrap();
        args.settings = config::Settings::load(&args.workspace, args.trusted).unwrap();

        let preview = |args: &Cli| {
            let mut items = discover(args, scope).unwrap();
            assert_eq!(items.len(), 1);
            items.pop().unwrap()
        };
        assert_eq!(preview(&args).path, pinned.resources.skills[0]);
        // Leave the stale index entry to exercise checkout revalidation.
        std::fs::rename(&pinned.root, home.join("old-pin")).unwrap();

        let item = preview(&args);
        assert_eq!(item.path, unpinned.resources.skills[0]);
        assert_eq!(item.name, "shared");
        assert!(!item.enabled);
        assert_eq!(item.project_override, Override::Unload);

        save(&args, scope, &item).unwrap();
        project["packages"][0]["skills"] = json!([format!("+{skill}")]);
        assert_eq!(config::read_object(&project_path).unwrap(), project);
        assert_eq!(config::read_object(&user_path).unwrap(), user);

        args.settings = config::Settings::load(&args.workspace, args.trusted).unwrap();
        let item = preview(&args);
        assert_eq!(item.path, unpinned.resources.skills[0]);
        assert!(item.enabled);
        assert_eq!(item.project_override, Override::Load);
    }

    #[test]
    fn package_config_retains_empty_filter_for_hidden_and_new_themes() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let source = root.to_str().unwrap();
        std::fs::create_dir(root.join("themes")).unwrap();
        let paths = ["selected.json", "peer.json", ".private.json", ".new.json"]
            .map(|file| root.join("themes").join(file));
        let item = fixture_item(&root, source, Kind::Themes, paths[0].clone());
        for path in &paths[..3] {
            std::fs::write(path, "{}").unwrap();
        }
        let manifest = json!({"themes": [
            "themes/selected.json", "themes/peer.json", "themes/.private.json", "themes/.new.json"
        ]});
        assert_eq!(
            collect_package_themes(&root, &manifest).unwrap(),
            paths[..3]
        );
        let mut document = json!({
            "packages": [{"source": source, "themes": [], "skills": ["!old-*"]}],
            "defaultModel": "unchanged"
        });
        edit_settings(
            document.as_object_mut().unwrap(),
            &root,
            Scope::User,
            &item,
            Override::Load,
        )
        .unwrap();
        std::fs::write(&paths[3], "{}").unwrap();
        let package = &document["packages"][0];
        let filter = ResourceFilter::new(package, "themes").unwrap();
        let paths = collect_package_themes(&root, &manifest).unwrap();
        assert_eq!(
            resource_states(&paths, &root, &filter).unwrap(),
            [Some(true), Some(false), Some(false), Some(false)]
        );
        assert_eq!(package["skills"], json!(["!old-*"]));
        assert_eq!(document["defaultModel"], "unchanged");
    }

    #[test]
    fn package_config_cargo_binary_filter_survives_cache_generation_changes() {
        let source = "cargo:fixture-config";
        let package = package_cache_directory(source);
        let root = package.join("sources/version-one");
        let item = fixture_item(
            &root,
            source,
            Kind::Extensions,
            package.join("install-one/cargo/bin/fixture"),
        );
        let mut document = json!({"packages": [source]});
        edit_settings(
            document.as_object_mut().unwrap(),
            &package,
            Scope::User,
            &item,
            Override::Unload,
        )
        .unwrap();
        assert_eq!(
            document["packages"][0]["extensions"],
            json!(["-cargo-bin:fixture"])
        );
        let filter =
            ResourceFilter::for_package(&document["packages"][0], "extensions", source).unwrap();
        let updated_root = package.join("sources/version-two");
        let candidates = [
            package.join("install-two/cargo/bin/fixture"),
            package.join("install-two/cargo/bin/fixture-helper"),
            updated_root.join("extensions/fixture"),
            package.join("unmanaged/bin/fixture"),
        ];
        assert_eq!(
            resource_states(&candidates, &updated_root, &filter).unwrap(),
            [Some(false), Some(true), Some(true), Some(true)]
        );
        let item = fixture_item(
            &updated_root,
            source,
            Kind::Extensions,
            candidates[0].clone(),
        );
        edit_settings(
            document.as_object_mut().unwrap(),
            &package,
            Scope::User,
            &item,
            Override::Load,
        )
        .unwrap();
        assert_eq!(
            document["packages"][0]["extensions"],
            json!(["+cargo-bin:fixture"])
        );
    }

    #[test]
    fn package_config_cargo_binary_in_package_root_survives_cache_generation_changes() {
        let workspace = tempfile::tempdir().unwrap();
        let root = workspace.path();
        let source = root.to_str().unwrap();
        let directory = root.join("agent/packages").join(key(source));
        let item = fixture_item(
            root,
            source,
            Kind::Extensions,
            directory.join("install-old/bin/fixture"),
        );
        let mut filter = ResourceFilter {
            patterns: None,
            autoload: true,
            is_theme: false,
            cargo_directory: Some(directory.clone()),
        };
        let selector = resource_pattern(&item, &item.path, &filter).unwrap();
        assert_eq!(selector, "cargo-bin:fixture");
        filter.patterns = Some(vec![format!("-{selector}")]);
        let paths = [
            directory.join("install-new/bin/fixture"),
            directory.join("install-new/bin/fixture-helper"),
            root.join("extensions/fixture"),
            root.join("agent/packages/other/install-new/bin/fixture"),
        ];
        assert_eq!(
            resource_states(&paths, root, &filter).unwrap(),
            [Some(false), Some(true), Some(true), Some(true)]
        );
    }

    #[test]
    fn package_config_cycles_legacy_project_overrides_and_keeps_globs() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let source = root.to_str().unwrap();
        for (inherited, initial, expected) in [
            (
                true,
                "!themes/selected.json",
                [Override::Load, Override::Inherit, Override::Unload],
            ),
            (
                false,
                "themes/selected.json",
                [Override::Unload, Override::Inherit, Override::Load],
            ),
        ] {
            let paths = [
                root.join("themes/selected.json"),
                root.join("themes/private-a.json"),
            ];
            let mut item = fixture_item(&root, source, Kind::Themes, paths[0].clone());
            item.inherited = true;
            item.base_enabled = inherited;
            item.paths = Arc::from(paths);
            let mut document = json!({ "packages": [{
                "source": source, "autoload": false, "themes": ["!themes/private-*.json", initial],
                "extra": "keep"
            }]});
            for next in expected {
                let filter = ResourceFilter::new(&document["packages"][0], "themes").unwrap();
                item.project_override = project_override(
                    &item.path,
                    &root,
                    &item.paths,
                    &filter,
                    filter_votes(&item.paths, &root, &filter).unwrap()[0],
                )
                .unwrap();
                assert_eq!(item.next_override(), next);
                edit_settings(
                    document.as_object_mut().unwrap(),
                    &root,
                    Scope::Project,
                    &item,
                    next,
                )
                .unwrap();
                let expected_patterns = match next {
                    Override::Inherit => json!(["!themes/private-*.json"]),
                    Override::Load => json!(["!themes/private-*.json", "+themes/selected.json"]),
                    Override::Unload => json!(["!themes/private-*.json", "-themes/selected.json"]),
                };
                let package = &document["packages"][0];
                assert_eq!(package["themes"], expected_patterns);
                assert_eq!(package["extra"], "keep");
                let filter = ResourceFilter::new(package, "themes").unwrap();
                assert_eq!(
                    resource_states(&item.paths, &root, &filter).unwrap(),
                    [
                        match next {
                            Override::Inherit => None,
                            Override::Load => Some(true),
                            Override::Unload => Some(false),
                        },
                        Some(false)
                    ]
                );
            }
        }

        let path = root.join("themes/selected.json");
        let paths = [path.clone()];
        let filter = ResourceFilter::new(
            &json!({"themes": ["-themes/selected.json", "+themes/selected.json"]}),
            "themes",
        )
        .unwrap();
        assert_eq!(
            resource_states(&paths, &root, &filter).unwrap(),
            [Some(false)]
        );
        assert_eq!(
            project_override(
                &path,
                &root,
                &paths,
                &filter,
                filter_votes(&paths, &root, &filter).unwrap()[0]
            )
            .unwrap(),
            Override::Unload
        );
    }

    #[test]
    fn package_config_project_overrides_follow_winning_filter_rules() {
        let root = Path::new("package");
        let paths = [root.join("themes/a.json"), root.join("themes/b.json")];
        for (autoload, rules, expected, marker) in [
            (
                false,
                ["-themes/a.json", "themes/*.json"],
                [Some(true), Some(true)],
                Override::Inherit,
            ),
            (
                false,
                ["themes/*.json", "-themes/a.json"],
                [Some(false), Some(true)],
                Override::Unload,
            ),
            (
                false,
                ["+themes/a.json", "!themes/*.json"],
                [Some(false), Some(false)],
                Override::Inherit,
            ),
            (
                false,
                ["!themes/*.json", "+themes/a.json"],
                [Some(true), Some(false)],
                Override::Load,
            ),
            (
                false,
                ["-themes/a.json", "+themes/a.json"],
                [Some(true), None],
                Override::Load,
            ),
            (
                false,
                ["+themes/a.json", "-themes/a.json"],
                [Some(false), None],
                Override::Unload,
            ),
            (
                true,
                ["-themes/a.json", "themes/*.json"],
                [Some(false), Some(true)],
                Override::Unload,
            ),
            (
                true,
                ["themes/*.json", "-themes/a.json"],
                [Some(false), Some(true)],
                Override::Unload,
            ),
            (
                true,
                ["-themes/a.json", "+themes/a.json"],
                [Some(false), Some(true)],
                Override::Unload,
            ),
            (
                true,
                ["+themes/a.json", "-themes/a.json"],
                [Some(false), Some(true)],
                Override::Unload,
            ),
            (
                true,
                ["!themes/*.json", "+themes/a.json"],
                [Some(true), Some(false)],
                Override::Load,
            ),
            (
                true,
                ["+themes/a.json", "!themes/*.json"],
                [Some(true), Some(false)],
                Override::Load,
            ),
        ] {
            let filter =
                ResourceFilter::new(&json!({"autoload": autoload, "themes": rules}), "themes")
                    .unwrap();
            let runtime = resource_states(&paths, root, &filter).unwrap();
            let votes = filter_votes(&paths, root, &filter).unwrap();
            assert_eq!(runtime, expected, "{rules:?}");
            assert_eq!(
                votes
                    .iter()
                    .map(|vote| vote.map(|vote| vote.enabled))
                    .collect::<Vec<_>>(),
                runtime,
                "{rules:?}"
            );
            let state = project_override(&paths[0], root, &paths, &filter, votes[0]).unwrap();
            assert_eq!(state, marker, "{rules:?}");
        }
    }

    #[test]
    fn package_config_inheritance_replays_first_remaining_vote() {
        let path = Path::new("outer/inner/themes/shared.json");
        let delta = ResourceVote::new(path, true, "inner", Path::new("outer/inner"), false);
        let other_project = ResourceVote::new(path, false, "other", Path::new("outer"), false);
        let global = ResourceVote::new(path, true, "outer", Path::new("outer"), false);
        assert!(!inherited_vote(
            &[
                (0, delta.clone()),
                (1, other_project.clone()),
                (2, global.clone())
            ],
            0,
            &delta,
            Kind::Themes,
        ));
        assert!(inherited_vote(
            &[(0, delta.clone()), (1, global), (2, other_project)],
            0,
            &delta,
            Kind::Themes,
        ));
    }

    #[cfg(unix)]
    #[test]
    fn package_config_refuses_existing_and_dangling_settings_links() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let source = root.to_str().unwrap();
        let original =
            serde_json::to_string(&json!({"theme": "dark", "packages": [source]})).unwrap();
        let path = root.join("settings.json");
        let existing = root.join("dotfiles-settings.json");
        let missing = root.join("missing-settings.json");
        std::fs::write(&existing, &original).unwrap();
        let item = fixture_item(
            &root,
            source,
            Kind::Themes,
            root.join("themes/selected.json"),
        );
        for target in [&existing, &missing] {
            std::os::unix::fs::symlink(target, &path).unwrap();
            let error =
                save_settings(&path, &root, Scope::User, &item, Override::Load).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("cannot save through a symbolic link")
            );
            assert_eq!(std::fs::read_link(&path).unwrap(), *target);
            assert!(!path.with_extension("lock").exists());
            std::fs::remove_file(&path).unwrap();
        }
        assert_eq!(std::fs::read_to_string(&existing).unwrap(), original);
        assert!(!missing.exists());
    }
}
