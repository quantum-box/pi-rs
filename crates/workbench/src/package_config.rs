//! Scoped discovery and persistence for the standalone package resource picker.
use std::io::{self, IsTerminal};
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use super::{
    BTreeSet, Cli, Declaration, Error, Installed, ResourceFilter, Result,
    collect_package_resources, collect_package_themes, config, configured_resource_declarations,
    display_source, filter_home_dir, has_resource_fields, index, key, local_startup_manifest,
    manifest_pi, matches_source, package_filter, remote, revalidate_cached_package, source_field,
};
use crate::resource_paths;
use crate::ui::{config_picker, keys::Keys, theme::Theme};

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

#[derive(Clone, Copy, PartialEq, Eq)]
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
    source: String,
    settings_source: Option<String>,
    root: PathBuf,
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
    let installed = index()?;
    let excluded = BTreeSet::new();
    let plan = configured_resource_declarations(args, scope == Scope::Project, &excluded)?;
    let mut items = Vec::new();
    for entry in &plan {
        let inherited = scope == Scope::Project && entry.scope_order == 1;
        let project_delta = if inherited {
            plan.iter().find(|project| {
                project.scope_order == 0
                    && project.value["autoload"] == false
                    && super::source_identity(&project.source)
                        == super::source_identity(&entry.source)
            })
        } else {
            None
        };
        // The matching user row represents both votes from a project delta
        // and its inherited package. An independent project declaration owns
        // its own rows.
        if entry.scope_order == 0
            && entry.value["autoload"] == false
            && plan.iter().any(|user| {
                user.scope_order == 1
                    && super::source_identity(&user.source) == super::source_identity(&entry.source)
            })
        {
            continue;
        }
        let Some(package) = inspect(entry, &installed)? else {
            continue;
        };
        let target = if inherited {
            project_delta
        } else {
            Some(entry)
        };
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
            let filter = ResourceFilter::new(&entry.value, kind.key())?;
            let states = resource_states(&paths, &package.root, &filter)?;
            let delta_states = project_delta
                .map(|entry| {
                    ResourceFilter::new(&entry.value, kind.key())
                        .and_then(|filter| resource_states(&paths, &package.root, &filter))
                })
                .transpose()?;
            let override_filter = if scope == Scope::Project {
                target
                    .map(|entry| ResourceFilter::new(&entry.value, kind.key()))
                    .transpose()?
            } else {
                None
            };
            let overrides = override_filter
                .as_ref()
                .map(|filter| exact_overrides(&paths, &package.root, filter))
                .transpose()?;
            let base_states = if scope == Scope::Project && !inherited {
                let mut baseline = filter;
                if let Some(patterns) = &mut baseline.patterns
                    && !patterns.is_empty()
                {
                    patterns.retain(|pattern| !pattern.starts_with(['+', '-']));
                    if patterns.is_empty() {
                        baseline.patterns = None;
                    }
                }
                resource_states(&paths, &package.root, &baseline)?
            } else {
                states.clone()
            };
            for (index, path) in paths.into_iter().enumerate() {
                if !path.is_file() {
                    continue;
                }
                let project_override = match overrides.as_ref().and_then(|states| states[index]) {
                    Some(true) => Override::Load,
                    Some(false) => Override::Unload,
                    None => Override::Inherit,
                };
                let enabled = delta_states
                    .as_ref()
                    .and_then(|states| states[index])
                    .or(states[index])
                    .unwrap_or(false);
                items.push(Item {
                    group: group.clone(),
                    kind,
                    name: display_name(kind, &path),
                    path,
                    enabled,
                    inherited,
                    project_override,
                    base_enabled: base_states[index].unwrap_or(false),
                    source: entry.source.clone(),
                    settings_source: target
                        .and_then(|entry| source_field(&entry.value))
                        .map(str::to_owned),
                    root: package.root.clone(),
                });
            }
        }
    }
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
    // Direct executables bypass resource filters in the native resolver.
    if !remote(&entry.source) && Path::new(&entry.source).is_file() {
        return Ok(None);
    }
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

fn exact_overrides(
    paths: &[PathBuf],
    root: &Path,
    filter: &ResourceFilter,
) -> Result<Vec<Option<bool>>> {
    let mut patterns = filter.patterns.clone().unwrap_or_default();
    patterns.retain(|entry| entry.starts_with(['+', '-']));
    if filter.autoload {
        // The normal autoload filter applies exact exclusions after exact
        // inclusions. Deltas instead use the declaration's last vote.
        patterns.sort_by_key(|entry| entry.starts_with('-'));
    }
    resource_states(
        paths,
        root,
        &ResourceFilter {
            patterns: Some(patterns),
            autoload: false,
        },
    )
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
    let state = match scope {
        Scope::Project => item.next_override(),
        Scope::User if item.enabled => Override::Unload,
        Scope::User => Override::Load,
    };
    config::update_object(&path, |document| {
        edit_settings(document, base, scope, item, state)
    })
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
    let filter = ResourceFilter::new(entry, kind)?;
    let explicit_empty = filter.autoload && filter.patterns.as_ref().is_some_and(Vec::is_empty);
    let mut patterns = Vec::new();
    for pattern in filter.patterns.unwrap_or_default() {
        if let Some(target) = pattern.strip_prefix(['+', '-'])
            && package_filter::matches_setting(
                &item.path,
                &item.root,
                target,
                true,
                filter_home_dir,
            )?
        {
            continue;
        }
        patterns.push(pattern);
    }
    if state != Override::Inherit {
        if explicit_empty {
            // An empty autoload filter disables all paths, including future
            // ones. Adding a signed entry alone would enable its siblings.
            patterns.push("!**".into());
        }
        let path = item.path.strip_prefix(&item.root).unwrap_or(&item.path);
        let path = path
            .to_str()
            .ok_or_else(|| Error::Config("Resource path is not valid UTF-8".into()))?;
        #[cfg(windows)]
        let path = path.replace('\\', "/");
        let prefix = if state == Override::Load { '+' } else { '-' };
        patterns.push(format!("{prefix}{path}"));
    }
    let object = entry.as_object_mut().expect("package object");
    if patterns.is_empty() && !explicit_empty {
        object.remove(kind);
        if object.len() == 1 {
            *entry = object["source"].clone();
        } else if item.inherited && object.len() == 2 && object["autoload"] == false {
            packages.remove(index);
        }
    } else {
        object.insert(kind.to_owned(), json!(patterns));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn package_config_retains_empty_filter_for_siblings_and_new_themes() {
        let root = tempfile::tempdir().unwrap();
        let source = root
            .path()
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let root = PathBuf::from(&source);
        let item = Item {
            group: source.clone(),
            path: root.join("themes/selected.json"),
            kind: Kind::Themes,
            name: "selected.json".into(),
            enabled: false,
            inherited: false,
            project_override: Override::Inherit,
            base_enabled: false,
            source: source.clone(),
            settings_source: Some(source.clone()),
            root: root.clone(),
        };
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
        let paths = [
            item.path,
            root.join("themes/peer.json"),
            root.join("new.json"),
        ];
        let package = &document["packages"][0];
        let filter = ResourceFilter::new(package, "themes").unwrap();
        assert_eq!(
            resource_states(&paths, &root, &filter).unwrap(),
            [Some(true), Some(false), Some(false)]
        );
        assert_eq!(package["skills"], json!(["!old-*"]));
        assert_eq!(document["defaultModel"], "unchanged");
    }
}
