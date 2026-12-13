//! Scoped discovery and persistence for the standalone package resource picker.
use std::collections::BTreeMap;
use std::io::{self, IsTerminal};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_rs_workbench::package_pattern::{has_extglob, has_path_glob};
use serde_json::{Map, Value, json};

use super::{
    BTreeSet, CARGO_BINARY_PATTERN, Cli, Declaration, Error, Installed, ResourceFilter, ResourceSelections, Result,
    cargo_binary_name, collect_package_resources, collect_package_themes, config,
    configured_resource_declarations, display_source, has_resource_fields, index, key,
    local_startup_manifest, manifest_pi, matches_source, remote, revalidate_cached_package,
    source_field, source_identity,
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
    let theme_items = (args.trusted && scope == Scope::User)
        .then(|| discover(&args, Scope::Project))
        .transpose()?;
    let paths: Vec<_> = theme_items
        .as_deref()
        .unwrap_or(&items)
        .iter()
        .filter(|item| item.kind == Kind::Themes && item.enabled)
        .map(|item| item.path.clone())
        .collect();
    let paths = resource_paths::resolve(
        &args,
        resource_paths::Kind::Theme,
        &paths,
        &[],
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
    let global_items = if scope == Scope::Project {
        discover(args, Scope::User)?
    } else {
        Vec::new()
    };
    let global_states: BTreeMap<_, _> = global_items
        .iter()
        .map(|item| ((item.kind, item.path.as_path()), item.enabled))
        .collect();
    let installed = index()?;
    let excluded = BTreeSet::new();
    let plan = configured_resource_declarations(args, scope == Scope::Project, &excluded)?;
    let mut direct_extensions = BTreeMap::new();
    let mut items = Vec::new();
    for (order, entry) in plan.iter().enumerate() {
        if !remote(&entry.source) && Path::new(&entry.source).is_file() {
            // A direct executable claims its path before any later package vote.
            direct_extensions.entry(Path::new(&entry.source)).or_insert(order);
            continue;
        }

        let inherited = scope == Scope::Project && entry.scope_order == 1;
        let identity = source_identity(&entry.source);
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
        if entry.scope_order == 0
            && entry.value["autoload"] == false
            && plan.iter().any(|user| user.scope_order == 1 && user.source == entry.source)
        {
            continue;
        }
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
            let states = resource_states(&paths, &package.root, &filter)?;
            let delta = project_delta
                .filter(|(_, delta)| delta.source == entry.source)
                .map(|(order, delta)| {
                    ResourceFilter::for_package(&delta.value, kind.key(), &delta.source)
                        .map(|filter| (order, filter))
                })
                .transpose()?;
            let delta_states = delta
                .as_ref()
                .map(|(_, filter)| resource_states(&paths, &package.root, filter))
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
                let enabled = delta_state.or(states[index]).unwrap_or(false);
                let priority = if delta_state.is_some() {
                    delta.as_ref().expect("delta vote").0
                } else if states[index].is_some() {
                    order
                } else {
                    usize::MAX
                };

                let (project_override, base_enabled) = match override_filter {
                    Some(filter) => {
                        let state = project_override(path, &package.root, &paths, filter)?;
                        let base = if state == Override::Inherit {
                            enabled
                        } else {
                            let patterns = patterns_without_override(
                                path, &package.root, &paths, filter, Scope::Project,
                            )?;
                            let baseline = filter.states_with_patterns(
                                std::slice::from_ref(path),
                                &package.root,
                                (!patterns.is_empty()).then_some(patterns.as_slice()),
                            )?;
                            baseline
                                .first()
                                .map(|(_, enabled)| *enabled)
                                // A project delta can win over a different global package.
                                .or_else(|| global_states.get(&(kind, path.as_path())).copied())
                                .or(if inherited { states[index] } else { None })
                                .unwrap_or(false)
                        };
                        (state, base)
                    }
                    None => (Override::Inherit, enabled),
                };
                items.push((priority, Item {
                    group: group.clone(),
                    kind,
                    name: display_name(kind, path),
                    path: path.clone(),
                    enabled,
                    inherited,
                    project_override,
                    base_enabled,
                    writable,
                    source: entry.source.clone(),
                    settings_source: target
                        .and_then(|entry| source_field(&entry.value))
                        .map(str::to_owned),
                    root: package.root.clone(),
                    paths: paths.clone(),
                }));
            }
        }
    }

    // Use the same first-vote rule as package loading before sorting for display.
    // An autoload-disabled package with no vote can offer an editable candidate
    // only when another declaration has not already claimed the resource.
    items.sort_by_key(|(priority, _)| *priority);
    let mut selected = BTreeMap::<Kind, ResourceSelections>::new();
    let mut items: Vec<_> = items
        .into_iter()
        .filter_map(|(priority, item)| {
            let extension = item.kind == Kind::Extensions;
            if extension && direct_extensions.get(item.path.as_path()).is_some_and(|order| *order < priority) {
                return None;
            }
            selected.entry(item.kind).or_default().insert(
                &item.path,
                item.enabled,
                &source_identity(&item.source),
                &item.root,
                extension,
            ).then_some(item)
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

fn project_override(
    path: &Path,
    root: &Path,
    paths: &[PathBuf],
    filter: &ResourceFilter,
) -> Result<Override> {
    let Some(patterns) = &filter.patterns else {
        return Ok(Override::Inherit);
    };
    let mut state = Override::Inherit;
    let mut priority = 0;
    for pattern in patterns {
        // Keep the autoload resolver's precedence even when the settings file
        // lists conflicting votes. Deltas instead keep the last matching vote.
        let rank = if filter.autoload {
            match pattern.as_bytes().first() {
                Some(b'-') => 4,
                Some(b'+') => 3,
                Some(b'!') => 2,
                _ => 1,
            }
        } else {
            1
        };
        if rank >= priority
            && let Some(vote) =
                override_pattern(path, root, paths, filter, pattern, Scope::Project)?
        {
            state = vote;
            priority = rank;
        }
    }
    Ok(state)
}

fn override_pattern(
    path: &Path,
    root: &Path,
    paths: &[PathBuf],
    filter: &ResourceFilter,
    pattern: &str,
    scope: Scope,
) -> Result<Option<Override>> {
    let (target, vote) = match pattern.as_bytes().first() {
        Some(b'+') => (&pattern[1..], Override::Load),
        Some(b'-') => (&pattern[1..], Override::Unload),
        Some(b'!') => (&pattern[1..], Override::Unload),
        _ => (pattern, Override::Load),
    };
    let signed = pattern.starts_with(['+', '-']);
    if !signed
        && (scope == Scope::User
            || target.starts_with(['!', '#'])
            || has_path_glob(target)
            || has_extglob(target))
    {
        return Ok(None);
    }
    if !filter.matches(path, root, target, true)? {
        return Ok(None);
    }
    // An ordinary basename pattern can affect more than one row. Keep it as
    // a package filter even if it also exactly names a file at the root.
    if !signed {
        for other in paths {
            if other != path && filter.matches(other, root, target, false)? {
                return Ok(None);
            }
        }
    }
    Ok(Some(vote))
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
    let mut patterns = patterns_without_override(&item.path, &item.root, &item.paths, &filter, scope)?;
    if state != Override::Inherit {
        let path = resource_pattern(item, &filter)?;
        let prefix = if state == Override::Load { '+' } else { '-' };
        patterns.push(format!("{prefix}{path}"));
    }
    let object = entry.as_object_mut().expect("package object");
    if patterns.is_empty() {
        object.remove(kind);
        if object.len() == 1 {
            *entry = object["source"].clone();
        } else if item.inherited && object.len() == 2 && object["autoload"] == false {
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

fn patterns_without_override(
    path: &Path,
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
    for pattern in original.unwrap_or_default() {
        if override_pattern(path, root, paths, filter, pattern, scope)?.is_none()
        {
            patterns.push(pattern.clone());
        }
    }
    if filter.autoload && had_allowlist && patterns.iter().all(|p| p.starts_with(['!', '+', '-'])) {
        patterns.insert(0, EMPTY_ALLOWLIST.into());
    }
    Ok(patterns)
}

fn resource_pattern(item: &Item, filter: &ResourceFilter) -> Result<String> {
    let value = |path: &std::ffi::OsStr| {
        path.to_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::Config("Resource path is not valid UTF-8".into()))
    };
    if let Some(directory) = &filter.cargo_directory
        && let Some(name) = cargo_binary_name(&item.path, directory)
    {
        return Ok(format!("{CARGO_BINARY_PATTERN}{}", value(name)?));
    }
    let path = item.path.strip_prefix(&item.root).unwrap_or(&item.path);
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
            project_override: Override::Inherit,
            base_enabled: false,
            writable: true,
            source: source.into(),
            settings_source: Some(source.into()),
            root: root.to_path_buf(),
            paths: Arc::new([]),
        }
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
            cargo_directory: Some(directory.clone()),
        };
        let selector = resource_pattern(&item, &filter).unwrap();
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
                item.project_override =
                    project_override(&item.path, &root, &item.paths, &filter).unwrap();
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
            project_override(&path, &root, &paths, &filter).unwrap(),
            Override::Unload
        );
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
