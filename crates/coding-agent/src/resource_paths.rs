//! Resource discovery keeps user and trusted-project paths in their own scopes.
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use pi_rs::{Error, Result, trim_ecmascript_whitespace};
use pi_rs_coding_agent::package_filter::{
    join_filter_home, normalize_filter_path as normalize_resource_path,
};

use super::{Cli, packages};

pub(super) enum ExplicitPath {
    Cli(PathBuf),
    Resolved(PathBuf),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Extension,
    Skill,
    Prompt,
    Theme,
}
impl Kind {
    fn key(self) -> &'static str {
        match self {
            Self::Extension => "extensions",
            Self::Skill => "skills",
            Self::Prompt => "prompts",
            Self::Theme => "themes",
        }
    }
    fn disabled(self, args: &Cli) -> bool {
        match self {
            Self::Extension => args.no_extensions,
            Self::Skill => args.no_skills,
            Self::Prompt => args.no_prompt_templates,
            Self::Theme => args.no_themes,
        }
    }
    fn accepts(self, path: &Path) -> bool {
        match self {
            Self::Skill => path.file_name().is_some_and(|name| name == "SKILL.md"),
            Self::Prompt => path.extension().is_some_and(|extension| extension == "md"),
            Self::Theme => path
                .extension()
                .is_some_and(|extension| extension == "json"),
            Self::Extension => executable(path),
        }
    }
}
#[cfg(unix)]
pub(super) fn project_protection_roots(
    settings: &serde_json::Value,
    project: &Path,
) -> Option<Vec<PathBuf>> {
    let mut roots = Vec::new();
    for kind in [Kind::Extension, Kind::Skill, Kind::Prompt, Kind::Theme] {
        let key = kind.key();
        roots.push(project.join(key));
        let Some(entries) = settings.get(key) else {
            continue;
        };
        for entry in entries.as_array()? {
            let entry = entry.as_str()?;
            if entry.starts_with(['+', '-', '!'])
                || (kind == Kind::Extension && named_extension(entry))
            {
                continue;
            }
            let input = configured_input(project, entry).ok()?;
            // A literal can appear or disappear before resources are loaded.
            if let Some((_, pattern)) = input.pattern {
                let mut patterns = Vec::new();
                if matches!(kind, Kind::Skill | Kind::Theme) {
                    let normalized = pattern.normalized();
                    if normalized.has_pattern() {
                        patterns.push(normalized);
                    }
                }
                if kind != Kind::Skill {
                    patterns.push(pattern);
                }
                for pattern in patterns {
                    let (prefix, _, _) = split_glob_path(&pattern, false, false);
                    for path in [prefix, pattern.path] {
                        if !roots.contains(&path) {
                            roots.push(path);
                        }
                    }
                }
            }
            let literal = input.literal;
            if !roots.contains(&literal) {
                roots.push(literal);
            }
        }
    }
    Some(roots)
}

fn executable(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        path.metadata()
            .is_ok_and(|metadata| metadata.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        path.extension().is_some_and(|extension| extension == "exe")
    }
}
fn has_pattern(value: &str) -> bool {
    value.contains(['*', '?', '[', '{'])
}
pub fn skill_path(args: &Cli, value: &str) -> Option<PathBuf> {
    let workspace = args
        .workspace
        .canonicalize()
        .unwrap_or_else(|_| args.workspace.clone());
    let (path, _) = cli_path(&workspace, Path::new(value), Kind::Skill).ok()?;
    is_skill_path(args, value, &path).then_some(path)
}

pub(super) fn skill_source_path(args: &Cli, value: &str) -> Option<PathBuf> {
    let workspace = args
        .workspace
        .canonicalize()
        .unwrap_or_else(|_| args.workspace.clone());
    let path = absolute(&workspace, value);
    is_skill_path(args, value, &path).then_some(path)
}

fn is_skill_path(args: &Cli, value: &str, path: &Path) -> bool {
    args.project.is_none() || path.exists() || has_pattern(value) || value.contains(['/', '\\'])
}
pub fn named_extension(value: &str) -> bool {
    value.starts_with("builtin:")
        || matches!(value, "notes" | "todo")
        || pi_rs_extension_pack::contains(value)
}
pub fn builtin_enabled(args: &Cli, name: &str) -> Result<bool> {
    if args.extensions.iter().any(|entry| entry == name) {
        return Ok(true);
    }
    if args.no_extensions {
        return Ok(false);
    }
    let mut enabled = true;
    for (base, entries) in args.settings.resource_layers("extensions")? {
        for entry in entries {
            let Some((prefix, pattern)) = entry
                .chars()
                .next()
                .map(|prefix| (prefix, &entry[prefix.len_utf8()..]))
            else {
                continue;
            };
            if !matches!(prefix, '+' | '-' | '!') {
                continue;
            }
            if packages::resource_matches(Path::new(name), &base, pattern, prefix != '!', false) {
                enabled = prefix == '+';
            }
        }
    }
    Ok(enabled)
}

// A candidate declared in user settings for the project trust preflight.
#[cfg(target_os = "macos")]
pub(super) struct UserTrustExtension {
    pub path: PathBuf,
    pub id: String,
    pub sha256: String,
}

#[cfg(target_os = "macos")]
pub(super) fn user_trust_root(agent: &Path, workspace: &Path) -> Option<PathBuf> {
    use std::os::unix::fs::MetadataExt;

    let agent = agent.canonicalize().ok()?;
    let metadata = agent.metadata().ok()?;
    if !metadata.is_dir()
        || metadata.mode() & 0o022 != 0
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        return None;
    }
    let agent_key = (metadata.dev(), metadata.ino());
    let workspace_metadata = workspace.metadata().ok()?;
    let workspace_key = (workspace_metadata.dev(), workspace_metadata.ino());
    let disjoint = |path: &Path, target| {
        path.ancestors().all(|ancestor| {
            ancestor
                .metadata()
                .is_ok_and(|metadata| (metadata.dev(), metadata.ino()) != target)
        })
    };
    (disjoint(workspace, agent_key) && disjoint(&agent, workspace_key)).then_some(agent)
}

#[cfg(target_os = "macos")]
pub(super) fn user_trust_extensions(
    agent: &Path,
    settings: &serde_json::Value,
    disabled: &[String],
) -> Result<Vec<UserTrustExtension>> {
    #[derive(serde::Deserialize)]
    struct Admission {
        path: String,
        id: String,
        sha256: String,
    }
    let Some(admissions) = settings.get("projectTrustExtensions") else {
        return Ok(Vec::new());
    };
    use std::os::unix::fs::MetadataExt;
    let extension_dir = agent.join("extensions");
    if !extension_dir.symlink_metadata().is_ok_and(|metadata| {
        metadata.is_dir()
            && metadata.mode() & 0o022 == 0
            && metadata.uid() == unsafe { libc::geteuid() }
    }) {
        return Ok(Vec::new());
    }
    let admissions: Vec<Admission> = serde_json::from_value(admissions.clone())?;
    if admissions.len() > 8 {
        return Err(Error::Config(
            "projectTrustExtensions allows at most eight voters".into(),
        ));
    }
    let mut paths = std::collections::BTreeSet::new();
    let mut ids = std::collections::BTreeSet::new();
    if admissions
        .iter()
        .any(|admission| !paths.insert(&admission.path) || !ids.insert(&admission.id))
    {
        return Err(Error::Config(
            "duplicate projectTrustExtensions path or ID".into(),
        ));
    }
    let extensions: Vec<String> = settings
        .get("extensions")
        .map(|entries| serde_json::from_value(entries.clone()))
        .transpose()?
        .unwrap_or_default();
    let extensions: Vec<_> = extensions
        .into_iter()
        .filter(|entry| !named_extension(entry.trim_start_matches(['+', '-', '!'])))
        .collect();
    packages::validate_patterns(&extensions)?;
    let (entries, patterns): (Vec<_>, Vec<_>) = extensions
        .into_iter()
        .partition(|entry| !entry.starts_with(['+', '-', '!']));
    let mut candidates: Vec<UserTrustExtension> = Vec::new();
    // Match the settings spelling before any path normalization or expansion.
    for entry in entries {
        let Some(name) = entry.strip_prefix("extensions/") else {
            continue;
        };
        if name.is_empty()
            || name.starts_with('.')
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            continue;
        }
        let path = extension_dir.join(name);
        if !patterns.is_empty() && !packages::selected(&path, agent, &patterns) {
            continue;
        }
        if let Some(admission) = admissions.iter().find(|admission| admission.path == entry)
            && !disabled.contains(&admission.id)
            && !candidates.iter().any(|candidate| candidate.path == path)
        {
            candidates.push(UserTrustExtension {
                path,
                id: admission.id.clone(),
                sha256: admission.sha256.clone(),
            });
        }
    }
    Ok(candidates)
}

#[derive(Clone, Copy)]
pub(super) struct TopLevelExtensionOrigin {
    pub source: &'static str,
    pub scope: &'static str,
}

#[derive(Default)]
struct TopLevelExtensions {
    by_spelling: BTreeMap<PathBuf, usize>,
    entries: Vec<(PathBuf, PathBuf, TopLevelExtensionOrigin)>,
}

impl TopLevelExtensions {
    fn record(
        &mut self,
        enabled: &[PathBuf],
        spellings: Vec<(PathBuf, PathBuf)>,
        origin: TopLevelExtensionOrigin,
    ) {
        if spellings.is_empty() {
            return;
        }
        let enabled: HashSet<_> = enabled.iter().map(PathBuf::as_path).collect();
        for (path, spelling) in spellings {
            if enabled.contains(path.as_path()) {
                let index = self.entries.len();
                let prior = self.by_spelling.entry(spelling.clone()).or_insert(index);
                // Settings entries with the same spelling precede discovery in either scope.
                if let Some((_, _, prior_origin)) = self.entries.get(*prior)
                    && (origin.source == "auto", origin.scope == "user")
                        < (prior_origin.source == "auto", prior_origin.scope == "user")
                {
                    *prior = index;
                }
                self.entries.push((path, spelling, origin));
            }
        }
    }

    fn append_winners(
        self,
        paths: &mut Vec<PathBuf>,
        package_spellings: &BTreeMap<PathBuf, &Path>,
    ) -> BTreeMap<PathBuf, (PathBuf, TopLevelExtensionOrigin)> {
        let Self {
            by_spelling,
            entries,
        } = self;
        let mut winners = BTreeMap::new();
        let additions = entries
            .into_iter()
            .enumerate()
            .filter_map(|(index, (path, spelling, origin))| {
                if let Some(&package_spelling) = package_spellings.get(&path) {
                    // A package claims its exact spelling. A surviving alias keeps its
                    // own position in the project settings, project discovery, user
                    // settings, user discovery order.
                    if spelling.as_path() == package_spelling || by_spelling[&spelling] != index {
                        return None;
                    }
                    winners.entry(path.clone()).or_insert((spelling, origin));
                }
                Some(path)
            });
        append_with_selection(paths, additions, |_, _| {});
        winners
    }
}

pub(super) fn resolve(
    args: &Cli,
    kind: Kind,
    packaged: &[PathBuf],
    explicit: &[ExplicitPath],
    warnings: &mut Vec<String>,
) -> Result<Vec<PathBuf>> {
    resolve_with_package_selection(
        args,
        kind,
        (packaged, &BTreeMap::new()),
        explicit,
        warnings,
        |_, _, _| {},
    )
}

pub(super) fn resolve_with_package_selection(
    args: &Cli,
    kind: Kind,
    (packaged, package_origins): (
        &[PathBuf],
        &BTreeMap<PathBuf, packages::PackageCommandOrigin>,
    ),
    explicit: &[ExplicitPath],
    warnings: &mut Vec<String>,
    mut selected_package: impl FnMut(&Path, &Path, Option<TopLevelExtensionOrigin>),
) -> Result<Vec<PathBuf>> {
    let workspace = args.workspace.canonicalize()?;
    let spelling_workspace = extension_spelling_base(kind, &args.workspace, &workspace);
    let mut paths = Vec::new();
    let mut explicit_spellings = BTreeMap::new();
    for input in explicit {
        let selected = match input {
            ExplicitPath::Cli(value) => {
                let selected = cli_input(&workspace, value)?.select(Origin::Cli, kind);
                if kind == Kind::Skill
                    && !is_skill_path(args, &value.to_string_lossy(), selected.path())
                {
                    continue;
                }
                selected
            }
            ExplicitPath::Resolved(path) => {
                let path = absolute_path(&workspace, path);
                let path = if kind == Kind::Prompt
                    && path.components().any(|part| part == std::path::Component::ParentDir)
                {
                    normalize_resource_path(&path)
                } else {
                    path
                };
                SelectedPath::Literal(path)
            }
        };
        let path = selected.path();
        let allow_glob = matches!(&selected, SelectedPath::Glob(_));
        if kind == Kind::Skill && !allow_glob {
            let normalized = normalize_resource_path(path);
            if !normalized.exists() {
                warnings.push(format!(
                    "{}: skill path does not exist",
                    normalized.display()
                ));
                continue;
            }
        }
        if kind == Kind::Prompt && !allow_glob && !path.exists() {
            if matches!(input, ExplicitPath::Cli(_)) {
                let warning = format!("{}: prompt template path does not exist", path.display());
                if !warnings.contains(&warning) {
                    warnings.push(warning);
                }
            }
            continue;
        }
        if !allow_glob && !skill_file_is_markdown(kind, path, warnings) {
            continue;
        }
        if kind == Kind::Prompt && !allow_glob && path.is_dir() {
            append(&mut paths, vec![path.to_owned()]);
            continue;
        }
        let spelling_roots = match (input, &spelling_workspace) {
            (ExplicitPath::Cli(value), Some(base)) => cli_input(base, value)
                .ok()
                .and_then(|spelling| selected.extension_spelling_roots(spelling)),
            _ => None,
        };
        let mut found = match selected {
            SelectedPath::Glob(pattern) => expand_glob(&pattern, kind, Origin::Cli, warnings)?,
            SelectedPath::Literal(path) => collect(&path, kind, true, warnings)?,
        };
        if kind == Kind::Theme {
            for path in &mut found {
                *path = path.canonicalize()?;
            }
            found.sort_unstable();
        }
        for (path, spelling) in canonicalize_extensions(kind, &mut found, spelling_roots)? {
            explicit_spellings.entry(path).or_insert(spelling);
        }
        append(&mut paths, found);
    }
    if kind.disabled(args) {
        return Ok(paths);
    }
    // Pi merges enabled prompt resources before additional CLI prompt paths.
    let additional_prompts = if kind == Kind::Prompt {
        std::mem::take(&mut paths)
    } else {
        Vec::new()
    };
    let restrict_extensions = kind == Kind::Extension && !args.trusted;
    let mut top_level_extensions = TopLevelExtensions::default();
    let mut layers = args.settings.resource_layers(kind.key())?;
    let project = workspace.join(".pi");
    let project = project.canonicalize().unwrap_or(project);
    if args.trusted
        && !layers
            .iter()
            .any(|(base, _)| base.canonicalize().as_ref().unwrap_or(base) == &project)
    {
        let base = if kind == Kind::Extension {
            args.workspace.join(".pi")
        } else {
            project
        };
        layers.push((base, Vec::new()));
    }
    let mut seen_prompts = Vec::new();
    // An excluded theme still wins against aliases from lower-priority sources.
    let mut seen_themes = HashSet::new();
    for (layer_index, (settings_base, entries)) in layers.into_iter().enumerate().rev() {
        let base = settings_base
            .canonicalize()
            .unwrap_or_else(|_| settings_base.clone());
        let spelling_base = extension_spelling_base(kind, &settings_base, &base);
        let entries: Vec<_> = entries
            .into_iter()
            .filter(|entry| {
                kind != Kind::Extension
                    || !named_extension(entry.trim_start_matches(['+', '-', '!']))
            })
            .collect();
        let patterns: Vec<_> = entries
            .iter()
            .filter(|entry| entry.starts_with(['+', '-', '!']))
            .cloned()
            .collect();
        packages::validate_patterns(&patterns)?;
        let mut configured = Vec::new();
        let mut configured_spellings = Vec::new();
        for entry in entries
            .iter()
            .filter(|entry| !entry.starts_with(['+', '-', '!']))
        {
            let selected = configured_input(&base, entry)?.select(Origin::Settings, kind);
            let path = selected.path();
            let mut found = match &selected {
                SelectedPath::Glob(pattern) => {
                    expand_glob(pattern, kind, Origin::Settings, warnings)?
                }
                SelectedPath::Literal(path) => {
                    if !skill_file_is_markdown(kind, path, warnings) {
                        continue;
                    }
                    collect(path, kind, false, warnings)?
                }
            };
            if found.is_empty() && (matches!(&selected, SelectedPath::Glob(_)) || !path.exists()) {
                warnings.push(format!("Resource {} was not found", path.display()));
            }
            let spelling_roots = spelling_base
                .as_deref()
                .and_then(|base| configured_input(base, entry).ok())
                .and_then(|spelling| selected.extension_spelling_roots(spelling));
            configured_spellings.extend(canonicalize_extensions(kind, &mut found, spelling_roots)?);
            if kind == Kind::Theme {
                // Match settings against the discovered spelling. Use the real
                // path for precedence and pass it to the theme loader.
                let mut themes = found
                    .into_iter()
                    .map(|path| Ok((path.canonicalize()?, path)))
                    .collect::<std::io::Result<Vec<_>>>()?;
                themes.sort_unstable();
                for (resolved, path) in themes {
                    if seen_themes.insert(resolved.clone())
                        && (patterns.is_empty() || packages::selected(&path, &base, &patterns))
                    {
                        configured.push(resolved);
                    }
                }
            } else {
                configured.extend(found);
            }
        }
        if kind == Kind::Prompt {
            configured.retain(|path| {
                let previous = seen_prompts.len();
                append(&mut seen_prompts, vec![path.clone()]);
                seen_prompts.len() != previous
                    && (patterns.is_empty() || packages::selected(path, &base, &patterns))
            });
        } else if kind != Kind::Theme && !patterns.is_empty() {
            configured.retain(|path| packages::selected(path, &base, &patterns));
        }
        if restrict_extensions {
            configured = outside_workspace(args, configured)?;
        }
        let scope = if layer_index == 0 { "user" } else { "project" };
        if kind == Kind::Extension {
            top_level_extensions.record(
                &configured,
                configured_spellings,
                TopLevelExtensionOrigin {
                    source: "local",
                    scope,
                },
            );
        } else {
            append(&mut paths, configured);
        }
        let mut roots = vec![(base.join(kind.key()), base.clone())];
        if kind == Kind::Skill {
            if layer_index == 0 {
                if let Some(home) =
                    std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
                {
                    let agents = PathBuf::from(home).join(".agents");
                    roots.push((agents.join("skills"), agents));
                }
            } else if args.trusted {
                roots.extend(project_agent_skills(&workspace));
            }
        }
        let mut overrides = vec!["**".to_owned()];
        overrides.extend(patterns);
        for (root, filter_base) in roots {
            let mut discovered = match kind {
                Kind::Prompt | Kind::Theme => auto_resources(&root, kind, warnings)?,
                _ => collect(&root, kind, false, warnings)?,
            };
            if restrict_extensions {
                discovered = outside_workspace(args, discovered)?;
            }
            let spelling_roots = spelling_base
                .as_ref()
                .map(|base| (root.clone(), base.join(kind.key())));
            let spellings = canonicalize_extensions(kind, &mut discovered, spelling_roots)?;
            discovered.retain(|path| {
                if kind == Kind::Prompt {
                    let previous = seen_prompts.len();
                    append(&mut seen_prompts, vec![path.clone()]);
                    if seen_prompts.len() == previous {
                        return false;
                    }
                }
                (kind != Kind::Theme || seen_themes.insert(path_key(path)))
                    && packages::selected(path, &filter_base, &overrides)
            });
            if kind == Kind::Extension {
                top_level_extensions.record(
                    &discovered,
                    spellings,
                    TopLevelExtensionOrigin {
                        source: "auto",
                        scope,
                    },
                );
            } else {
                append(&mut paths, discovered);
            }
        }
    }
    let packaged = packaged.iter().filter(|path| path.is_file()).cloned();
    let packaged = if restrict_extensions {
        outside_workspace(args, packaged)?
    } else {
        packaged.collect()
    };
    let package_spellings = packaged
        .iter()
        .filter_map(|path| {
            let entry = package_origins.get(path)?;
            Some((path_key(path), dunce::simplified(&entry.spelling)))
        })
        .collect();
    let top_level_winners = top_level_extensions.append_winners(&mut paths, &package_spellings);

    // Exact spelling matches that belong to a package load here, after the
    // top-level winners. Explicit paths already occupy their CLI positions.
    append_with_selection(
        &mut paths,
        packaged
            .into_iter()
            .filter(|path| kind != Kind::Theme || !seen_themes.contains(&path_key(path))),
        |load_path, package_path| {
            let package_spelling = package_origins
                .get(package_path)
                .map(|entry| dunce::simplified(&entry.spelling));
            let top_level = top_level_winners
                .get(load_path)
                .map(|(spelling, origin)| (spelling.as_path(), *origin));
            let settings_spelling = top_level.map(|(path, _)| path).or(package_spelling);
            let origin = match (explicit_spellings.get(load_path), settings_spelling) {
                (Some(explicit), Some(settings)) if explicit.as_path() != settings => {
                    Some(TopLevelExtensionOrigin {
                        source: "cli",
                        scope: "temporary",
                    })
                }
                _ => top_level.map(|(_, origin)| origin),
            };
            selected_package(load_path, package_path, origin);
        },
    );
    append(&mut paths, additional_prompts);
    args.verify_project_workspace()?;
    Ok(paths)
}

pub(super) fn resolve_themes(
    args: &Cli,
    packaged: &[PathBuf],
    transient: Vec<PathBuf>,
    warnings: &mut Vec<String>,
) -> Result<Vec<PathBuf>> {
    let explicit: Vec<_> = args
        .themes
        .iter()
        .cloned()
        .map(ExplicitPath::Cli)
        .chain(transient.into_iter().map(ExplicitPath::Resolved))
        .collect();
    resolve(args, Kind::Theme, packaged, &explicit, warnings)
}

fn outside_workspace(args: &Cli, paths: impl IntoIterator<Item = PathBuf>) -> Result<Vec<PathBuf>> {
    let mut allowed = Vec::new();
    for path in paths {
        if super::project_trust::outside_untrusted_workspace(args, &path)? {
            allowed.push(path);
        }
    }
    Ok(allowed)
}

pub(super) fn project_agent_skills(workspace: &Path) -> Vec<(PathBuf, PathBuf)> {
    let user_agents = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|home| PathBuf::from(home).join(".agents"));
    let mut roots = Vec::new();
    for directory in workspace.ancestors() {
        let agents = directory.join(".agents");
        if user_agents.as_ref() != Some(&agents) {
            roots.push((agents.join("skills"), agents));
        }
        if directory.join(".git").exists() {
            break;
        }
    }
    roots
}

fn skill_file_is_markdown(kind: Kind, path: &Path, warnings: &mut Vec<String>) -> bool {
    if kind != Kind::Skill {
        return true;
    }
    let normalized = normalize_resource_path(path);
    let path = normalized.as_path();
    if path.is_file()
        && !path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().ends_with(".md"))
    {
        warnings.push(format!(
            "{}: skill path is not a markdown file",
            path.display()
        ));
        return false;
    }
    true
}
// Pi's automatic prompt and theme discovery scans visible files directly in
// the resource root, applying local ignore files. Configured paths use collect.
fn auto_resources(root: &Path, kind: Kind, warnings: &mut Vec<String>) -> Result<Vec<PathBuf>> {
    debug_assert!(matches!(kind, Kind::Prompt | Kind::Theme));
    if !root.is_dir() {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    for entry in ignore::WalkBuilder::new(root)
        .max_depth(Some(1))
        .hidden(true)
        .parents(false)
        .git_global(false)
        .git_exclude(false)
        .require_git(false)
        .add_custom_ignore_filename(".fdignore")
        .build()
    {
        match entry {
            Ok(entry)
                if entry.depth() == 1
                    && !entry.file_name().to_string_lossy().starts_with('.')
                    && entry.path().is_file()
                    && kind.accepts(entry.path()) =>
            {
                files.push(entry.into_path());
            }
            Err(error) => warnings.push(error.to_string()),
            _ => {}
        }
    }
    files.sort();
    files.dedup();
    Ok(files)
}
fn append(paths: &mut Vec<PathBuf>, additions: Vec<PathBuf>) {
    append_with_selection(paths, additions, |_, _| {});
}

fn append_with_selection(
    paths: &mut Vec<PathBuf>,
    additions: impl IntoIterator<Item = PathBuf>,
    mut selected: impl FnMut(&Path, &Path),
) {
    for path in additions {
        let key = path_key(&path);
        if let Some(existing) = paths.iter().find(|existing| path_key(existing) == key) {
            selected(existing, &path);
        } else {
            selected(&path, &path);
            paths.push(path);
        }
    }
}

// Package declarations record their base before following symlinks. Keep that
// same base for provenance while continuing to resolve resources from the load base.
fn extension_spelling_base(kind: Kind, base: &Path, load_base: &Path) -> Option<PathBuf> {
    if kind != Kind::Extension || base == load_base {
        return None;
    }
    std::path::absolute(base)
        .ok()
        .filter(|base| base.as_path() != load_base)
}

fn canonicalize_extensions(
    kind: Kind,
    paths: &mut Vec<PathBuf>,
    spelling_roots: Option<(PathBuf, PathBuf)>,
) -> Result<Vec<(PathBuf, PathBuf)>> {
    if kind != Kind::Extension {
        return Ok(Vec::new());
    }
    let mut spellings = paths
        .iter()
        .map(|path| {
            let load_path = path.canonicalize()?;
            let spelling = spelling_roots
                .as_ref()
                .and_then(|(load_root, spelling_root)| {
                    path.strip_prefix(load_root)
                        .ok()
                        .map(|suffix| spelling_root.join(suffix))
                })
                // Resolve dot segments before checking the target, as package declarations do.
                .map(|spelling| normalize_resource_path(dunce::simplified(&spelling)))
                .filter(|spelling| spelling.canonicalize().is_ok_and(|target| target == load_path))
                .unwrap_or_else(|| normalize_resource_path(dunce::simplified(path)));
            Ok((load_path, spelling))
        })
        .collect::<std::io::Result<Vec<_>>>()?;
    // Keep the previous canonical sort order used for filtering and loading.
    spellings.sort_unstable();
    *paths = spellings.iter().map(|(path, _)| path.clone()).collect();
    paths.dedup();
    Ok(spellings)
}

pub(super) fn path_key(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Origin {
    Cli,
    Settings,
}

enum SelectedPath {
    Literal(PathBuf),
    Glob(PathPattern),
}

impl SelectedPath {
    fn path(&self) -> &Path {
        match self {
            Self::Literal(path) => path,
            Self::Glob(pattern) => &pattern.path,
        }
    }

    fn extension_spelling_roots(&self, spelling: InputPaths) -> Option<(PathBuf, PathBuf)> {
        let (load_root, spelling_root) = match self {
            Self::Literal(path) => (path.clone(), spelling.literal),
            Self::Glob(pattern) => {
                let (_, written) = spelling.pattern?;
                if pattern.path == written.path {
                    return None;
                }
                // Extension glob walks use the literal prefix of the selected pattern.
                (
                    split_glob_path(pattern, false, false).0,
                    split_glob_path(&written, false, false).0,
                )
            }
        };
        (load_root != spelling_root).then_some((load_root, spelling_root))
    }
}

struct PathPattern {
    base: PathBuf,
    path: PathBuf,
}

impl PathPattern {
    fn new(base: &Path, path: PathBuf) -> Self {
        let base = if path.starts_with(base) {
            base.to_owned()
        } else {
            PathBuf::new()
        };
        Self { base, path }
    }

    fn user_path(&self) -> &Path {
        self.path
            .strip_prefix(&self.base)
            .expect("literal glob base")
    }

    fn has_pattern(&self) -> bool {
        path_contains_pattern(self.user_path())
    }

    fn normalized(&self) -> Self {
        use std::path::Component;

        // Parents from the user path can shorten the literal base. Keep its
        // remaining components literal, even when they contain glob syntax.
        let mut base = self.base.clone();
        if !base.as_os_str().is_empty() {
            for _ in normalize_resource_path(self.user_path())
                .components()
                .take_while(|part| *part == Component::ParentDir)
            {
                if matches!(base.components().next_back(), Some(Component::Normal(_))) {
                    base.pop();
                }
            }
        }
        Self::new(&base, normalize_resource_path(&self.path))
    }

    fn removes_unresolved_pattern(&self) -> bool {
        use std::path::Component;

        let mut components = self.path.components();
        let mut parents = 0;
        loop {
            let prefix = components.as_path();
            if self.base.starts_with(prefix) {
                return false;
            }
            match components.next_back() {
                Some(Component::ParentDir) => parents += 1,
                Some(Component::Normal(name)) if parents > 0 => {
                    parents -= 1;
                    if has_pattern(&name.to_string_lossy())
                        && !normalize_resource_path(prefix).is_dir()
                    {
                        return true;
                    }
                }
                Some(_) => {}
                None => return false,
            }
        }
    }
}

struct InputPaths {
    literal: PathBuf,
    // The first spelling determines literal precedence. Native expansion uses
    // the second so settings whitespace can still be part of a glob.
    pattern: Option<(PathPattern, PathPattern)>,
}

impl InputPaths {
    fn select(self, origin: Origin, kind: Kind) -> SelectedPath {
        let literal = self.literal;
        let Some((trimmed, pattern)) = self.pattern else {
            return SelectedPath::Literal(literal);
        };

        if kind == Kind::Skill {
            if literal.exists() {
                return SelectedPath::Literal(literal);
            }
            let normalized = pattern.normalized();
            if normalized.has_pattern() {
                return SelectedPath::Glob(normalized);
            }
            if origin == Origin::Settings {
                return SelectedPath::Literal(literal);
            }
        }

        if origin == Origin::Settings && kind == Kind::Theme {
            let wildcard = pattern.user_path().components().any(|part| {
                matches!(part, std::path::Component::Normal(name) if name.to_string_lossy().contains(['*', '?']))
            });
            let glob = wildcard || (trimmed.normalized().has_pattern() && !literal.exists());
            // Themes resolve parent segments before following symlinks when
            // the original pattern can be visited as a literal prefix.
            if unresolved_pattern_before_parent(&trimmed, glob) {
                return SelectedPath::Glob(pattern);
            }
            if literal.exists() {
                return SelectedPath::Literal(literal);
            }
            let pattern = if unresolved_pattern_before_parent(&pattern, true) {
                pattern
            } else {
                pattern.normalized()
            };
            return if pattern.has_pattern() {
                SelectedPath::Glob(pattern)
            } else {
                SelectedPath::Literal(literal)
            };
        }

        if origin == Origin::Cli && kind == Kind::Extension && literal.is_dir() {
            return SelectedPath::Literal(literal);
        }
        if trimmed.removes_unresolved_pattern()
            || (!literal.exists() && trimmed.normalized().has_pattern())
        {
            SelectedPath::Glob(pattern)
        } else {
            SelectedPath::Literal(literal)
        }
    }
}

fn configured_input(base: &Path, entry: &str) -> Result<InputPaths> {
    let trimmed = trim_ecmascript_whitespace(entry);
    let literal = resolve_literal_path(base, Path::new(trimmed))?;
    let pattern = (!trimmed.starts_with("file://"))
        .then(|| input_pattern(base, trimmed, entry))
        .flatten();
    Ok(InputPaths { literal, pattern })
}

fn cli_input(workspace: &Path, value: &Path) -> Result<InputPaths> {
    let workspace = std::path::absolute(workspace)?;
    // The CLI resolves first, including decoding file URLs. The loader trims
    // the resulting absolute path, so leading characters in a relative name
    // are already inside the path.
    let resolved = resolve_literal_path(&workspace, value)?;
    let literal = match resolved.to_str() {
        Some(text) => normalize_resource_path(Path::new(trim_ecmascript_whitespace(text))),
        None => resolved,
    };
    let pattern = value
        .to_str()
        .filter(|text| !text.starts_with("file://"))
        .and_then(|text| {
            let trimmed = text.trim_end_matches(super::resources::is_prompt_space);
            input_pattern(&workspace, trimmed, text)
        });
    Ok(InputPaths { literal, pattern })
}

fn input_pattern(base: &Path, trimmed: &str, written: &str) -> Option<(PathPattern, PathPattern)> {
    if !has_pattern(written) {
        return None;
    }
    let pattern = absolute_pattern(base, written);
    pattern
        .has_pattern()
        .then(|| (absolute_pattern(base, trimmed), pattern))
}

pub(super) fn cli_path(workspace: &Path, value: &Path, kind: Kind) -> Result<(PathBuf, bool)> {
    Ok(
        match cli_input(workspace, value)?.select(Origin::Cli, kind) {
            SelectedPath::Literal(path) => (path, false),
            SelectedPath::Glob(pattern) => (pattern.path, true),
        },
    )
}

pub(super) fn resolve_literal_path(base: &Path, value: &Path) -> Result<PathBuf> {
    Ok(normalize_resource_path(&local_path_spelling(base, value)?))
}

fn local_path_spelling(base: &Path, value: &Path) -> Result<PathBuf> {
    if let Some(url) = value.to_str().filter(|text| text.starts_with("file://")) {
        return pi_rs_file_url::to_file_path(url).map_err(Error::Config);
    }
    Ok(absolute_path(base, value))
}

fn path_contains_pattern(path: &Path) -> bool {
    path.components().any(|component| {
        matches!(component, std::path::Component::Normal(name) if has_pattern(&name.to_string_lossy()))
    })
}

fn absolute_path(base: &Path, path: &Path) -> PathBuf {
    match path.to_str() {
        Some(value) => absolute(base, value),
        None => join_resource_path(base, path),
    }
}
fn absolute(base: &Path, value: &str) -> PathBuf {
    absolute_pattern(base, value).path
}

fn absolute_pattern(base: &Path, value: &str) -> PathPattern {
    #[cfg(windows)]
    let windows_path = pi_rs_coding_agent::windows_shell_path(value).replace('/', "\\");
    #[cfg(windows)]
    let value = windows_path.as_str();
    let home_relative = if value == "~" {
        Some("")
    } else if cfg!(windows) {
        value.strip_prefix("~\\")
    } else {
        value.strip_prefix("~/")
    };
    if let Some(relative) = home_relative
        && let Some(home) = packages::filter_home_dir()
    {
        let home = normalize_resource_path(&join_resource_path(base, &home));
        return PathPattern::new(&home, join_filter_home(&home, relative));
    }
    PathPattern::new(base, join_resource_path(base, Path::new(value)))
}

fn unresolved_pattern_before_parent(pattern: &PathPattern, glob: bool) -> bool {
    use std::path::Component;

    let mut components = pattern.path.components();
    if components
        .rfind(|part| *part == Component::ParentDir)
        .is_none()
    {
        return false;
    }
    // Resolve explicit names lexically, before following symlinks. A
    // wildcard search can only descend through an actual directory.
    components
        .as_path()
        .ancestors()
        .take_while(|prefix| !pattern.base.starts_with(prefix))
        .any(|prefix| {
        if !prefix
            .file_name()
            .is_some_and(|name| has_pattern(&name.to_string_lossy()))
        {
            return false;
        }
        let prefix = normalize_resource_path(prefix);
        if glob {
            !prefix.is_dir()
        } else {
            !prefix.exists()
        }
    })
}

fn join_resource_path(base: &Path, path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::{OsStrExt, OsStringExt};
        use std::path::Component;

        // Joining onto a verbatim base normally collapses parent segments.
        // Preserve them so glob selection can inspect the original components.
        let first = path.components().next();
        if !matches!(first, Some(Component::Prefix(_)))
            && path.components().any(|part| part == Component::ParentDir)
        {
            let mut joined = if first == Some(Component::RootDir) {
                // A root-relative path inherits the volume prefix only.
                match base.components().next() {
                    Some(Component::Prefix(prefix)) if prefix.kind().is_verbatim() => {
                        prefix.as_os_str().to_os_string()
                    }
                    _ => return base.join(path),
                }
            } else {
                let mut joined = base.as_os_str().to_os_string();
                joined.push(std::path::MAIN_SEPARATOR_STR);
                joined
            };
            let units: Vec<_> = path
                .as_os_str()
                .encode_wide()
                .map(|unit| if unit == b'/' as u16 { b'\\' as u16 } else { unit })
                .collect();
            joined.push(std::ffi::OsString::from_wide(&units));
            return PathBuf::from(joined);
        }
    }
    base.join(path)
}

fn expand_glob(
    pattern: &PathPattern,
    kind: Kind,
    origin: Origin,
    warnings: &mut Vec<String>,
) -> Result<Vec<PathBuf>> {
    let path = &pattern.path;
    let explicit = origin == Origin::Cli;
    let expand_literal_dirs = explicit && kind == Kind::Prompt;
    let prefer_literal_dirs = explicit && kind == Kind::Skill;
    let (root, suffix, resolved_prefix) =
        split_glob_path(pattern, expand_literal_dirs, prefer_literal_dirs);
    // Try the longest literal prefix first. A directory name may contain
    // the opening part of a brace glob that continues in another component.
    // Only the complete pattern can give a definitive syntax error.
    let alternatives = root
        .ancestors()
        .take_while(|dir| prefer_literal_dirs && !pattern.base.starts_with(dir))
        .filter_map(|dir| {
            let name = dir.file_name()?;
            let parent = dir.parent()?;
            if !has_pattern(&name.to_string_lossy()) {
                return None;
            }
            Some((parent, path.strip_prefix(parent).ok()?))
        });
    let mut candidates = std::iter::once((root.as_path(), suffix))
        .chain(alternatives)
        .peekable();
    while let Some((prefix, suffix)) = candidates.next() {
        let matcher = match resource_matcher(prefix, suffix, path, resolved_prefix.as_deref()) {
            Ok(matcher) => matcher,
            Err(_) if candidates.peek().is_some() => continue,
            Err(error) => return Err(error),
        };
        let found = collect_matching(prefix, kind, false, warnings, Some(&matcher))?;
        if !explicit || !found.is_empty() {
            return Ok(found);
        }
    }
    Err(Error::Config(format!(
        "Resource pattern {:?} matched no files",
        path.to_string_lossy()
    )))
}

fn resource_matcher(
    root: &Path,
    suffix: &Path,
    path: &Path,
    resolved_prefix: Option<&Path>,
) -> Result<globset::GlobMatcher> {
    let spelling = path.to_string_lossy();
    let suffix = suffix.to_string_lossy();
    // Components can trim trailing separators and dots from the suffix.
    // Keep those bytes in the pattern by splitting the original spelling.
    let split = spelling.rfind(&*suffix).expect("suffix of the glob path");
    let suffix = &spelling[split..];
    // Build the literal portion from the same root the walker uses.
    let mut escaped = globset::escape(&root.to_string_lossy());
    // An empty root or a bare Windows drive (C:) joins without a separator.
    if (root.has_root() || root.parent().is_some()) && !escaped.ends_with(['/', '\\']) {
        escaped.push('/');
    }
    if let Some(resolved_prefix) = resolved_prefix {
        let remaining_prefix = resolved_prefix
            .strip_prefix(root)
            .expect("the walk root is a prefix of the resolved glob");
        escaped.push_str(&remaining_prefix.to_string_lossy());
        escaped.push('/');
    }
    escaped.push_str(suffix);
    // Use the walker's separators while retaining the original glob suffix.
    let mut pattern = String::with_capacity(escaped.len());
    for ch in escaped.chars() {
        let ch = if ch == '\\' { '/' } else { ch };
        if ch != '/' || !pattern.ends_with('/') || (cfg!(windows) && pattern == "/") {
            pattern.push(ch);
        }
    }
    globset::GlobBuilder::new(&pattern)
        .literal_separator(true)
        .backslash_escape(false)
        .build()
        .map(|glob| glob.compile_matcher())
        .map_err(|error| Error::Config(format!("invalid resource pattern {spelling:?}: {error}")))
}

fn split_glob_path(
    pattern: &PathPattern,
    expand_literal_dirs: bool,
    prefer_literal_dirs: bool,
) -> (PathBuf, &Path, Option<PathBuf>) {
    use std::path::Component;

    let mut root = pattern.base.clone();
    let mut components = pattern.user_path().components();
    let mut first_pattern = None;
    let remainder = loop {
        let suffix = components.as_path();
        let Some(component) = components.next() else {
            break suffix;
        };
        if let Component::Normal(name) = component {
            // The last component can match either a file or a directory.
            if components.as_path().as_os_str().is_empty() {
                break suffix;
            }
            if has_pattern(&name.to_string_lossy()) {
                let directory = root.join(name);
                if !(expand_literal_dirs || prefer_literal_dirs) || !directory.is_dir() {
                    break suffix;
                }
                if expand_literal_dirs && first_pattern.is_none() {
                    // If this directory survives "..", walk from its parent
                    // so this component can match as a glob.
                    first_pattern = Some(root.clone());
                }
            }
        }
        // Resolve only the prefix we can walk by name. Keep the suffix from
        // the first unresolved pattern, including any parent segments.
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(root.components().next_back(), Some(Component::Normal(_))) {
                    root.pop();
                } else if !root.has_root() {
                    root.push(component);
                }
                if first_pattern.as_ref() == Some(&root) {
                    first_pattern = None;
                }
            }
            _ => root.push(component),
        }
    };
    match first_pattern {
        Some(walk_root) => (walk_root, remainder, Some(root)),
        None => (root, remainder, None),
    }
}

fn collect(
    path: &Path,
    kind: Kind,
    required: bool,
    warnings: &mut Vec<String>,
) -> Result<Vec<PathBuf>> {
    if kind == Kind::Skill {
        collect_matching(
            &normalize_resource_path(path),
            kind,
            required,
            warnings,
            None,
        )
    } else {
        collect_matching(path, kind, required, warnings, None)
    }
}
fn collect_matching(
    path: &Path,
    kind: Kind,
    required: bool,
    warnings: &mut Vec<String>,
    matcher: Option<&globset::GlobMatcher>,
) -> Result<Vec<PathBuf>> {
    if matcher.is_none() && path.is_file() {
        return Ok(vec![path.to_owned()]);
    }
    if !path.is_dir() {
        return if required {
            Err(Error::Config(format!(
                "Resource {} was not found",
                path.display()
            )))
        } else {
            Ok(Vec::new())
        };
    }
    if kind == Kind::Skill {
        let mut files: Vec<_> = skill_files(path)
            .into_iter()
            .filter(|file| matches_pattern(file, path, matcher))
            .collect();
        files.sort();
        files.dedup();
        return Ok(files);
    }
    let mut files = Vec::new();
    let mut walker = ignore::WalkBuilder::new(path);
    walker
        .hidden(kind == Kind::Prompt)
        .git_ignore(kind == Kind::Prompt);
    if kind == Kind::Prompt {
        walker
            .parents(false)
            .git_global(false)
            .git_exclude(false)
            .require_git(false)
            .add_custom_ignore_filename(".fdignore");
    }
    for entry in walker
        .follow_links(true)
        .filter_entry(move |entry| {
            entry.depth() == 0
                || if kind == Kind::Prompt {
                    entry.file_name() != "node_modules"
                } else {
                    !matches!(
                        entry.file_name().to_str(),
                        Some(".git" | "target" | "node_modules")
                    )
                }
        })
        .build()
    {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                warnings.push(error.to_string());
                continue;
            }
        };
        if entry.file_type().is_some_and(|kind| kind.is_file())
            && kind.accepts(entry.path())
            && matches_pattern(entry.path(), path, matcher)
        {
            files.push(entry.into_path());
        }
    }
    files.sort();
    files.dedup();
    Ok(files)
}

fn matches_pattern(path: &Path, root: &Path, matcher: Option<&globset::GlobMatcher>) -> bool {
    matcher.is_none_or(|matcher| {
        path.ancestors()
            .take_while(|ancestor| ancestor.starts_with(root))
            .any(|candidate| matcher.is_match(candidate.to_string_lossy().replace('\\', "/")))
    })
}

pub(super) fn skill_files(root: &Path) -> Vec<PathBuf> {
    if root.is_file() {
        return vec![root.to_owned()];
    }
    let mut files = Vec::new();
    let mut declared_roots = std::collections::BTreeSet::new();
    for entry in ignore::WalkBuilder::new(root)
        .hidden(true)
        .parents(false)
        .git_global(false)
        .git_exclude(false)
        .require_git(false)
        .add_custom_ignore_filename(".fdignore")
        .follow_links(true)
        .filter_entry(|entry| entry.file_name() != "node_modules")
        .build()
        .flatten()
    {
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        if entry.file_name() == "SKILL.md" {
            let path = entry.into_path();
            declared_roots.insert(path.parent().expect("skill parent directory").to_owned());
            files.push(path);
        } else if entry.depth() == 1 && entry.path().extension().is_some_and(|ext| ext == "md") {
            files.push(entry.into_path());
        }
    }
    files.retain(|path| {
        let mut ancestors = path.ancestors().skip(1);
        if path.file_name().is_some_and(|name| name == "SKILL.md") {
            ancestors.next();
        }
        !ancestors.any(|directory| declared_roots.contains(directory))
    });
    files.sort();
    files
}

#[cfg(test)]
mod glob_tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn denied_workspace_excludes_implicit_extensions_and_keeps_explicit_paths() {
        use clap::Parser;
        use pi_rs::{ExtensionPackageOrigin, ExtensionPackageScope};
        use std::os::unix::fs::{PermissionsExt, symlink};

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let agent = root.join("agent");
        let extension_dir = agent.join("extensions");
        let workspace = root.join("workspace");
        std::fs::create_dir_all(&extension_dir).unwrap();
        std::fs::create_dir(&workspace).unwrap();

        let configured = workspace.join("configured");
        let automatic = workspace.join("automatic");
        let packaged = workspace.join("packaged");
        let global = extension_dir.join("global");
        for path in [&configured, &automatic, &packaged, &global] {
            std::fs::write(path, "fixture").unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        symlink(&configured, agent.join("configured-alias")).unwrap();
        symlink(&automatic, extension_dir.join("automatic-alias")).unwrap();
        let package_alias = agent.join("package-alias");
        symlink(&packaged, &package_alias).unwrap();

        let user_settings = agent.join("settings.json");
        std::fs::write(&user_settings, r#"{"extensions":["configured-alias"]}"#).unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.settings =
            super::super::config::Settings::load_from_paths(&workspace, false, &user_settings)
                .unwrap();
        args.workspace = workspace;
        args.trusted = false;

        let package_origins = BTreeMap::from([(
            package_alias.clone(),
            packages::PackageCommandOrigin {
                spelling: package_alias.clone(),
                origin: ExtensionPackageOrigin {
                    source: "./package-alias".into(),
                    scope: ExtensionPackageScope::User,
                },
            },
        )]);
        let mut selected_packages = Vec::new();
        let paths = resolve_with_package_selection(
            &args,
            Kind::Extension,
            (std::slice::from_ref(&package_alias), &package_origins),
            &[ExplicitPath::Cli(packaged.clone())],
            &mut Vec::new(),
            |_, path, _| selected_packages.push(path.to_owned()),
        )
        .unwrap();
        assert_eq!(paths, [packaged, global]);
        assert!(selected_packages.is_empty());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn trust_candidates_require_the_literal_user_entry_and_keep_settings_order() {
        use serde_json::json;
        use std::os::unix::fs::PermissionsExt;

        let agent = tempfile::tempdir().unwrap();
        let extension_dir = agent.path().join("extensions");
        std::fs::create_dir(&extension_dir).unwrap();
        std::fs::set_permissions(&extension_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        let voters = [
            "first",
            "second",
            "filtered",
            "disabled",
            "alias",
            "glob-only",
            "auto-only",
        ];
        let admissions: Vec<_> = voters
            .iter()
            .map(|id| {
                let path = extension_dir.join(id);
                std::fs::write(&path, "fixture").unwrap();
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
                json!({"path": format!("extensions/{id}"), "id": id, "sha256": "0".repeat(64)})
            })
            .collect();
        let settings = json!({
            "extensions": [
                "extensions/second", "extensions/first", "extensions/first",
                "extensions/filtered", "-extensions/filtered", "extensions/disabled",
                "extensions/./alias", " extensions/alias ", "extensions/glob-*",
                "+extensions/auto-only"
            ],
            "projectTrustExtensions": admissions,
        });
        let candidates =
            user_trust_extensions(agent.path(), &settings, &["disabled".into()]).unwrap();
        let candidates: Vec<_> = candidates
            .into_iter()
            .map(|candidate| (candidate.path, candidate.id))
            .collect();
        assert_eq!(
            candidates,
            [
                (extension_dir.join("second"), "second".to_owned()),
                (extension_dir.join("first"), "first".to_owned()),
            ],
        );
    }

    #[test]
    fn settings_paths_trim_outer_ecmascript_whitespace_in_each_scope() {
        use clap::Parser;
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let user = root.join("agent");
        let workspace = root.join("workspace");
        let project = workspace.join(".pi");
        std::fs::create_dir_all(&user).unwrap();
        std::fs::create_dir_all(project.join("\u{3000}native-glob")).unwrap();
        std::fs::create_dir(project.join("literal[dir]")).unwrap();
        std::fs::create_dir(project.join("review[1]\u{3000}")).unwrap();
        for name in [
            "meeting\u{3000}notes.md",
            "\u{3000}meeting\u{3000}notes.md",
            "meeting notes.md",
            "\u{0085}preserved.md",
            "\u{3000}native-glob/item.md",
            "review[1].md",
            "review1.md",
            "unclosed[.md",
            "direct.md",
            "literal[dir]/nested.md",
            "review[1]\u{3000}/meeting.md",
        ] {
            std::fs::write(project.join(name), "fixture").unwrap();
        }
        std::fs::write(user.join("user.md"), "fixture").unwrap();
        let url_prompt = root.join("review notes.md");
        std::fs::write(&url_prompt, "fixture").unwrap();
        std::fs::write(root.join("missing1.md"), "must not load as a glob match").unwrap();
        let file_url = |path: &Path| {
            reqwest::Url::from_file_path(dunce::simplified(path))
                .unwrap()
                .to_string()
        };
        let review_url = file_url(&url_prompt);
        let alternate_url = review_url.replace("review%20notes.md", "review%C2%A0notes.md");
        let missing_url = file_url(&root.join("missing[1].md"));
        let user_settings = user.join("settings.json");
        std::fs::write(
            &user_settings,
            json!({"prompts": ["\t\u{feff}user.md \u{3000}"]}).to_string(),
        )
        .unwrap();
        std::fs::write(
            project.join("settings.json"),
            json!({"prompts": [
                "\u{3000}meeting\u{3000}notes.md",
                "meeting\u{3000}notes.md ",
                "\u{0085}preserved.md",
                "\u{3000}native-glob/*.md",
                "review[1].md ",
                "review[1]\u{3000}",
                "unclosed[.md ",
                " missing/../direct.md ",
                " literal[dir]/missing/../nested.md ",
                "no-match-*/../direct.md",
                format!(" \u{feff}{alternate_url}?ignored=[%2F#fixture "),
                review_url,
                missing_url,
            ]})
            .to_string(),
        )
        .unwrap();

        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.trusted = true;
        args.settings =
            super::super::config::Settings::load_from_paths(&workspace, true, &user_settings)
                .unwrap();
        args.workspace = workspace;
        let mut warnings = Vec::new();
        let paths = resolve(&args, Kind::Prompt, &[], &[], &mut warnings).unwrap();
        assert_eq!(
            paths,
            [
                project.join("meeting\u{3000}notes.md"),
                project.join("\u{0085}preserved.md"),
                project.join("\u{3000}native-glob/item.md"),
                project.join("review[1].md"),
                project.join("unclosed[.md"),
                project.join("direct.md"),
                project.join("literal[dir]/nested.md"),
                dunce::simplified(&url_prompt).to_owned(),
                user.join("user.md"),
            ]
        );
        assert_eq!(warnings.len(), 4, "{warnings:?}");
        assert!(
            warnings.iter().any(|warning| warning.contains("review[1]")),
            "{warnings:?}"
        );
        assert!(
            warnings.iter().any(|warning| warning.contains("no-match-*")),
            "{warnings:?}"
        );
        assert!(warnings.iter().any(|w|w.contains("missing[1].md")), "{warnings:?}");
        assert!(warnings.iter().any(|w|w.contains("review\u{a0}notes.md")), "{warnings:?}");

        let malformed_url = review_url.replace("review%20notes.md", "review%2Fnotes.md");
        assert_ne!(review_url, malformed_url);
        std::fs::write(
            project.join("settings.json"),
            json!({"prompts": [format!(" {malformed_url} ")]}).to_string(),
        )
        .unwrap();
        args.settings =
            super::super::config::Settings::load_from_paths(&args.workspace, true, &user_settings)
                .unwrap();
        let error = resolve(&args, Kind::Prompt, &[], &[], &mut Vec::new()).unwrap_err();
        assert!(error.to_string().contains("encoded"), "{error}");
    }

    #[cfg(unix)]
    #[test]
    fn project_protection_covers_literal_and_glob_spellings() {
        let project = Path::new("/workspace/.pi");
        let settings = serde_json::json!({
            "extensions": ["notes", "todo", "builtin:mcp", "-builtin:mcp", " notes "],
            "skills": ["literal[1]/../../demo*/SKILL.md"],
            "prompts": [
                "\u{3000}custom/review.md ",
                " missing/../direct.md ",
                "file:///outside/with-trailing-space%20",
                " file:///outside/review%20notes%5B1%5D.md?ignored=%2F ",
                "file:///scope%C2%A0name/review.md",
                "custom[1]/review.md ",
                "!ignored.md"
            ],
        });
        assert_eq!(
            project_protection_roots(&settings, project).unwrap(),
            [
                project.join("extensions"),
                project.join("notes"),
                project.join("skills"),
                PathBuf::from("/workspace"),
                PathBuf::from("/workspace/demo*/SKILL.md"),
                project.join("prompts"),
                project.join("custom/review.md"),
                project.join("direct.md"),
                PathBuf::from("/outside/with-trailing-space "),
                PathBuf::from("/outside/review notes[1].md"),
                PathBuf::from("/scope\u{a0}name/review.md"),
                project.to_owned(),
                project.join("custom[1]/review.md "),
                project.join("custom[1]/review.md"),
                project.join("themes"),
            ]
        );
        let invalid = serde_json::json!({"prompts": [" file:///outside/review%2Fnotes.md "]});
        assert!(project_protection_roots(&invalid, project).is_none());
    }

    #[test]
    fn escaped_verbatim_prefix_matches_disk_and_unc_glob_paths() {
        for (pattern, candidate) in [
            ("//[?]/C:/skills/*", "//?/C:/skills/demo"),
            (
                "//[?]/UNC/server/share/skills/*",
                "//?/UNC/server/share/skills/demo",
            ),
        ] {
            let matcher = globset::GlobBuilder::new(pattern)
                .literal_separator(true)
                .backslash_escape(false)
                .build()
                .unwrap()
                .compile_matcher();
            assert!(matcher.is_match(candidate));
        }
    }
    #[test]
    fn automatic_themes_are_visible_top_level_files_respecting_local_ignores() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("workspace");
        let root = workspace.join(".pi/themes");
        std::fs::create_dir_all(root.join("nested")).unwrap();
        for name in [
            "visible.json",
            ".hidden.json",
            "git-ignored.json",
            "ignore-ignored.json",
            "fd-ignored.json",
            "nested/child.json",
            "not-a-theme.txt",
        ] {
            std::fs::write(root.join(name), "{}").unwrap();
        }
        std::fs::write(root.join(".gitignore"), "git-ignored.json\n").unwrap();
        std::fs::write(root.join(".ignore"), "ignore-ignored.json\n").unwrap();
        std::fs::write(root.join(".fdignore"), "fd-ignored.json\n").unwrap();
        #[cfg(unix)]
        {
            let external = directory.path().join("external.json");
            std::fs::write(&external, "{}").unwrap();
            std::os::unix::fs::symlink(&external, root.join("linked.json")).unwrap();
            std::os::unix::fs::symlink(
                directory.path().join("missing.json"),
                root.join("broken.json"),
            )
            .unwrap();
        }
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = workspace;
        args.trusted = true;
        args.settings = super::super::config::Settings::default();
        let mut warnings = Vec::new();
        let paths = resolve(&args, Kind::Theme, &[], &[], &mut warnings).unwrap();
        let names: Vec<_> = paths
            .iter()
            .map(|p| p.file_name().unwrap().to_str().unwrap())
            .collect();
        #[cfg(unix)]
        assert_eq!(names, ["linked.json", "visible.json"]);
        #[cfg(not(unix))]
        assert_eq!(names, ["visible.json"]);
        assert!(warnings.is_empty(), "{warnings:?}");
        #[cfg(unix)]
        {
            let alias = directory.path().join("linked-themes");
            std::os::unix::fs::symlink(&root, &alias).unwrap();
            let aliased = auto_resources(&alias, Kind::Theme, &mut warnings).unwrap();
            let names: Vec<_> = aliased
                .iter()
                .map(|p| p.file_name().unwrap().to_str().unwrap())
                .collect();
            assert_eq!(names, ["linked.json", "visible.json"]);
            assert!(warnings.is_empty(), "{warnings:?}");
        }

        // Explicit files and packaged paths remain selectable independently of
        // the automatic discovery filter.
        let nested = root.join("nested/child.json");
        let ignored = root.join("fd-ignored.json");
        let paths = resolve(
            &args,
            Kind::Theme,
            std::slice::from_ref(&ignored),
            &[ExplicitPath::Resolved(nested.clone())],
            &mut warnings,
        )
        .unwrap();
        assert!(
            paths
                .iter()
                .any(|path| path.canonicalize().unwrap() == nested.canonicalize().unwrap())
        );
        assert!(
            paths
                .iter()
                .any(|path| path.canonicalize().unwrap() == ignored.canonicalize().unwrap())
        );
    }

    #[test]
    fn automatic_resources_never_include_dot_names_even_when_unignored() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        for name in [".private.json", ".private.md", "visible.json", "visible.md"] {
            std::fs::write(root.join(name), "fixture").unwrap();
        }
        std::fs::write(root.join(".fdignore"), "!.private.json\n!.private.md\n").unwrap();
        let mut warnings = Vec::new();
        for (kind, expected) in [(Kind::Theme, "visible.json"), (Kind::Prompt, "visible.md")] {
            let files = auto_resources(root, kind, &mut warnings).unwrap();
            assert_eq!(files, [root.join(expected)]);
        }
        assert!(warnings.is_empty(), "{warnings:?}");
    }

    #[test]
    fn explicit_skill_paths_distinguish_literal_directories_from_erased_globs() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().canonicalize().unwrap();
        std::fs::create_dir(workspace.join("literal[1]")).unwrap();
        std::fs::create_dir(workspace.join("demo")).unwrap();
        let skill = workspace.join("demo/SKILL.md");
        std::fs::write(&skill, "---\nname: demo\ndescription: Fixture\n---\n").unwrap();
        let mut args = Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;

        for input in [
            "missing/../literal[1]/../demo/SKILL.md",
            "literal[1]/missing/../../demo/SKILL.md",
            "missing/../absent[1]/../demo/SKILL.md",
            "no-match-*/../demo/SKILL.md",
            "no-match-*/../.",
            "missing/../literal[1]/../no-match-*/../demo/SKILL.md",
            "demo*/SKILL.md",
            "missing[1]/../demo*/SKILL.md",
            "missing/../absent[12]/../demo*/SKILL.md",
            "literal[1]/../no-match-*/../demo*/SKILL.md",
            "literal[1]/../demo*/SKILL.md",
            "missing/../literal[1]/../demo*/SKILL.md",
            "literal[1]/missing/../../demo*/SKILL.md",
        ] {
            let mut warnings = Vec::new();
            let paths = resolve(
                &args,
                Kind::Skill,
                &[],
                &[ExplicitPath::Cli(input.into())],
                &mut warnings,
            )
            .unwrap();
            assert_eq!(paths.as_slice(), std::slice::from_ref(&skill), "{input}");
            assert!(warnings.is_empty(), "{input}: {warnings:?}");
        }

        for input in [
            "missing/../absent[1]/../unavailable/SKILL.md",
            "no-match-*/../unavailable/SKILL.md",
            "absent[1]/../no-skill-*/SKILL.md",
            "literal[1]/../no-match-*/../no-skill-*/SKILL.md",
        ] {
            let error = resolve(
                &args,
                Kind::Skill,
                &[],
                &[ExplicitPath::Cli(input.into())],
                &mut Vec::new(),
            )
            .unwrap_err();
            assert!(error.to_string().contains("matched no files"), "{input}: {error}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn explicit_skill_glob_resolves_literal_parent_before_following_symlink() {
        use clap::Parser;
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().canonicalize().unwrap();
        std::fs::create_dir_all(workspace.join("other/target")).unwrap();
        symlink("other/target", workspace.join("link[1]")).unwrap();

        let skill = workspace.join("demo/SKILL.md");
        let other_skill = workspace.join("other/demo/SKILL.md");
        for path in [&skill, &other_skill] {
            std::fs::create_dir(path.parent().unwrap()).unwrap();
            std::fs::write(path, "---\nname: demo\ndescription: Fixture\n---\n").unwrap();
        }
        let mut args = Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;
        let mut warnings = Vec::new();
        let paths = resolve(
            &args,
            Kind::Skill,
            &[],
            &[ExplicitPath::Cli("link[1]/../demo*/SKILL.md".into())],
            &mut warnings,
        )
        .unwrap();
        assert_eq!(paths, [skill]);
        assert!(warnings.is_empty(), "{warnings:?}");
    }

    #[test]
    fn explicit_skill_globs_use_existing_literal_directories() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().canonicalize().unwrap();
        let literal = workspace.join("literal[1]/demo/SKILL.md");
        let alternate = workspace.join("literal1/demo/SKILL.md");
        for skill in [&literal, &alternate] {
            std::fs::create_dir_all(skill.parent().unwrap()).unwrap();
            std::fs::write(skill, "---\nname: demo\ndescription: Fixture\n---\n").unwrap();
        }
        let mut args = Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;

        for (input, expected) in [
            ("literal[1]/demo/missing[1]/../SKILL.md", &literal),
            ("literal[1]/demo*/SKILL.md", &literal),
            ("literal[12]/demo*/SKILL.md", &alternate),
        ] {
            let mut warnings = Vec::new();
            let paths = resolve(
                &args,
                Kind::Skill,
                &[],
                &[ExplicitPath::Cli(input.into())],
                &mut warnings,
            )
            .unwrap();
            assert_eq!(paths.as_slice(), std::slice::from_ref(expected), "{input}");
            assert!(warnings.is_empty(), "{input}: {warnings:?}");
        }
    }

    #[test]
    fn explicit_skill_glob_retries_a_pattern_when_the_literal_directory_has_no_matches() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().canonicalize().unwrap();
        let literal = workspace.join("demo[12]/SKILL.md");
        let alternate = workspace.join("demo1/SKILL.md");
        for file in [&literal, &alternate] {
            std::fs::create_dir(file.parent().unwrap()).unwrap();
        }
        let content = "---\nname: demo\ndescription: Fixture\n---\n";
        std::fs::write(&alternate, content).unwrap();
        let mut args = Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;
        let input = [ExplicitPath::Cli("missing[1]/../demo[12]/SKILL.md".into())];
        let mut warnings = Vec::new();
        let paths = resolve(&args, Kind::Skill, &[], &input, &mut warnings).unwrap();
        assert_eq!(paths, [alternate]);

        std::fs::write(&literal, content).unwrap();
        let paths = resolve(&args, Kind::Skill, &[], &input, &mut warnings).unwrap();
        assert_eq!(paths, [literal]);
        assert!(warnings.is_empty(), "{warnings:?}");
    }

    #[test]
    fn explicit_skill_globs_keep_the_longest_matching_literal_prefix() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().canonicalize().unwrap();
        std::fs::create_dir_all(workspace.join("group[12]/demo[12]")).unwrap();
        let nested = workspace.join("group[12]/demo1/SKILL.md");
        let expanded = workspace.join("group1/demo2/SKILL.md");
        for file in [&nested, &expanded] {
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, "---\nname: demo\ndescription: Fixture\n---\n").unwrap();
        }
        let mut args = Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;
        let pattern = "missing[1]/../group[12]/demo[12]/SKILL.md";
        let input = [ExplicitPath::Cli(pattern.into())];
        let mut warnings = Vec::new();
        let paths = resolve(&args, Kind::Skill, &[], &input, &mut warnings).unwrap();
        assert_eq!(paths.as_slice(), std::slice::from_ref(&nested));

        std::fs::remove_file(nested).unwrap();
        let paths = resolve(&args, Kind::Skill, &[], &input, &mut warnings).unwrap();
        assert_eq!(paths, [expanded]);
        assert!(warnings.is_empty(), "{warnings:?}");
    }

    #[test]
    fn explicit_skill_globs_keep_brace_groups_across_directory_boundaries() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().canonicalize().unwrap();
        let skill = workspace.join("a/SKILL.md");
        std::fs::create_dir_all(workspace.join("{a,b/c[12]}")).unwrap();
        std::fs::create_dir(workspace.join("a")).unwrap();
        std::fs::write(&skill, "---\nname: demo\ndescription: Fixture\n---\n").unwrap();
        let mut args = Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;
        let input = [ExplicitPath::Cli("{a,b/c[12]}/SKILL.md".into())];
        let paths = resolve(&args, Kind::Skill, &[], &input, &mut Vec::new()).unwrap();
        assert_eq!(paths, [skill]);

        let invalid = [ExplicitPath::Cli("{broken/demo*/SKILL.md".into())];
        let error = resolve(&args, Kind::Skill, &[], &invalid, &mut Vec::new()).unwrap_err();
        assert!(error.to_string().contains("invalid resource pattern"), "{error}");
    }

    #[test]
    fn relative_skill_globs_treat_the_workspace_as_literal() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let workspace = root.join("workspace[1]");
        let skill = workspace.join("demo/SKILL.md");
        let sibling_skill = root.join("workspace1/demo/SKILL.md");
        for file in [&skill, &sibling_skill] {
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, "---\nname: demo\ndescription: Fixture\n---\n").unwrap();
        }
        let mut args = Cli::try_parse_from(["pi", "--no-skills"]).unwrap();
        args.workspace = workspace;
        let input = [ExplicitPath::Cli("demo*/SKILL.md".into())];

        let mut warnings = Vec::new();
        let paths = resolve(&args, Kind::Skill, &[], &input, &mut warnings).unwrap();
        assert_eq!(paths.as_slice(), std::slice::from_ref(&skill));
        assert!(warnings.is_empty(), "{warnings:?}");

        std::fs::remove_file(skill).unwrap();
        let error = resolve(&args, Kind::Skill, &[], &input, &mut warnings).unwrap_err();
        assert!(error.to_string().contains("matched no files"), "{error}");
    }

    #[test]
    fn explicit_prompt_glob_resolves_missing_literal_parent() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().canonicalize().unwrap();
        let review = workspace.join("review-a.md");
        std::fs::write(&review, "workspace prompt").unwrap();

        let mut args = Cli::try_parse_from(["pi", "--no-prompt-templates"]).unwrap();
        args.workspace = workspace;
        let mut warnings = Vec::new();
        let paths = resolve(
            &args,
            Kind::Prompt,
            &[],
            &[ExplicitPath::Cli("missing/../review*.md".into())],
            &mut warnings,
        )
        .unwrap();
        assert_eq!(paths, [review]);
        assert!(warnings.is_empty(), "{warnings:?}");

        let error = resolve(
            &args,
            Kind::Prompt,
            &[],
            &[ExplicitPath::Cli(
                "missing/../no-match-*/../review*.md".into(),
            )],
            &mut warnings,
        )
        .unwrap_err();
        assert!(error.to_string().contains("matched no files"), "{error}");
    }

    #[test]
    fn explicit_prompt_glob_resolves_parents_after_a_patterned_literal_directory() {
        use clap::Parser;

        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().canonicalize().unwrap();
        std::fs::create_dir_all(workspace.join("group[12]/sub")).unwrap();
        std::fs::create_dir(workspace.join("group[12]/sub[3]")).unwrap();
        for folder in ["group1", "group3", "group[12]"] {
            let folder = workspace.join(folder);
            std::fs::create_dir_all(&folder).unwrap();
            std::fs::write(folder.join("review-a.md"), "prompt").unwrap();
        }
        std::fs::write(workspace.join("review-a.md"), "outside the glob").unwrap();

        let mut args = Cli::try_parse_from(["pi", "--no-prompt-templates"]).unwrap();
        args.workspace = workspace.clone();
        let expected = workspace.join("group1/review-a.md");
        let mut warnings = Vec::new();
        for pattern in [
            "group[12]/sub/../review*.md",
            "group[12]/missing/../review*.md",
            "group[12]/sub[3]/../review*.md",
        ] {
            let paths = resolve(
                &args,
                Kind::Prompt,
                &[],
                &[ExplicitPath::Cli(pattern.into())],
                &mut warnings,
            )
            .unwrap();
            assert_eq!(paths.as_slice(), std::slice::from_ref(&expected), "{pattern}");
        }
        assert!(warnings.is_empty(), "{warnings:?}");

        for pattern in [
            "group[12]/missing[3]/../review*.md",
            "group[12]/no-match-*/../../review*.md",
        ] {
            let error = resolve(
                &args,
                Kind::Prompt,
                &[],
                &[ExplicitPath::Cli(pattern.into())],
                &mut warnings,
            )
            .unwrap_err();
            assert!(error.to_string().contains("matched no files"), "{error}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn explicit_prompt_glob_resolves_literal_parent_before_following_symlink() {
        use clap::Parser;
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let workspace = root.join("work");
        std::fs::create_dir(&workspace).unwrap();
        std::fs::create_dir_all(root.join("other/sub")).unwrap();
        symlink("../other/sub", workspace.join("link[1]")).unwrap();
        let review = workspace.join("review.md");
        std::fs::write(&review, "workspace prompt").unwrap();
        std::fs::write(root.join("other/review.md"), "symlink parent prompt").unwrap();

        let mut args = Cli::try_parse_from(["pi", "--no-prompt-templates"]).unwrap();
        args.workspace = workspace;
        let mut warnings = Vec::new();
        let paths = resolve(
            &args,
            Kind::Prompt,
            &[],
            &[ExplicitPath::Cli("link[1]/../*.md".into())],
            &mut warnings,
        )
        .unwrap();
        assert_eq!(paths, [review]);
        assert_eq!(
            std::fs::read_to_string(&paths[0]).unwrap(),
            "workspace prompt"
        );
        assert!(warnings.is_empty(), "{warnings:?}");
    }

    #[test]
    fn cli_and_configured_prompts_choose_literal_paths_and_globs_consistently() {
        use clap::Parser;
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let literal = "group[12]/review.md";
        let matched = "group1/review.md";
        std::fs::create_dir(root.join("group[12]")).unwrap();
        std::fs::create_dir(root.join("group1")).unwrap();
        std::fs::write(root.join(literal), "Literal bracketed directory").unwrap();
        std::fs::write(root.join(matched), "Matched by the glob").unwrap();

        let settings = root.join("settings.json");
        for (entry, expected) in [(literal, literal), ("group[12]/*.md", matched)] {
            std::fs::write(&settings, json!({"prompts": [entry]}).to_string()).unwrap();
            let mut args = Cli::try_parse_from(["pi"]).unwrap();
            args.workspace = root.clone();
            args.settings =
                super::super::config::Settings::load_from_paths(&root, false, &settings).unwrap();
            let explicit = [ExplicitPath::Cli(entry.into())];

            for (configured, inputs) in [
                (false, explicit.as_slice()),
                (true, &[]),
                (true, explicit.as_slice()),
            ] {
                args.no_prompt_templates = !configured;
                let mut warnings = Vec::new();
                let paths = resolve(&args, Kind::Prompt, &[], inputs, &mut warnings).unwrap();
                assert_eq!(
                    paths,
                    [root.join(expected)],
                    "{entry}, configured={configured}"
                );
                assert!(warnings.is_empty(), "{entry}: {warnings:?}");
            }
        }
    }

    #[test]
    fn configured_prompt_and_cli_theme_globs_resolve_only_literal_parents() {
        use clap::Parser;
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let workspace = root.join("workspace");
        let shared = root.join("shared");
        std::fs::create_dir(&workspace).unwrap();
        std::fs::create_dir(&shared).unwrap();
        let prompt = shared.join("review-a.md");
        let theme = shared.join("review-a.json");
        std::fs::write(&prompt, "fixture").unwrap();
        std::fs::write(&theme, "{}").unwrap();
        let theme = theme.canonicalize().unwrap();
        let settings = workspace.join("settings.json");

        let roots = [PathBuf::from("../shared"), shared.clone()];
        #[cfg(windows)]
        let roots = {
            use std::path::Component;

            let mut components = shared.components();
            assert!(matches!(components.next(), Some(Component::Prefix(_))));
            let rooted = components.as_path();
            assert!(rooted.has_root() && !rooted.is_absolute());
            roots.into_iter().chain([rooted.to_owned()])
        };

        for base in roots {
            let base = base.display();
            for (stem, should_match) in [
                ("missing/../review*", true),
                ("missing/../no-match-*/../review-a", false),
            ] {
                let prompt_glob = format!("{base}/{stem}.md");
                let theme_glob = format!("{base}/{stem}.json");
                std::fs::write(&settings, json!({"prompts": [prompt_glob]}).to_string()).unwrap();
                let mut args =
                    Cli::try_parse_from(["pi", "--no-themes", "--theme", theme_glob.as_str()])
                        .unwrap();
                args.settings =
                    super::super::config::Settings::load_from_paths(&workspace, false, &settings)
                        .unwrap();
                args.workspace = workspace.clone();

                let mut warnings = Vec::new();
                let prompts = resolve(&args, Kind::Prompt, &[], &[], &mut warnings).unwrap();
                let themes = resolve_themes(&args, &[], Vec::new(), &mut Vec::new());
                if should_match {
                    assert_eq!(
                        prompts.as_slice(),
                        std::slice::from_ref(&prompt),
                        "{base}/{stem}"
                    );
                    assert!(warnings.is_empty(), "{base}/{stem}: {warnings:?}");
                    assert_eq!(
                        themes.unwrap().as_slice(),
                        std::slice::from_ref(&theme),
                        "{theme_glob}"
                    );
                } else {
                    assert!(prompts.is_empty(), "{base}/{stem}: {prompts:?}");
                    assert!(
                        warnings.iter().any(|warning| warning.contains("no-match-*")),
                        "{base}/{stem}: {warnings:?}"
                    );
                    let error = themes.unwrap_err();
                    assert!(
                        error.to_string().contains("matched no files"),
                        "{theme_glob}: {error}"
                    );
                }
            }
        }
    }

    #[test]
    fn resource_globs_expand_files_directories_and_literal_metacharacters() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("a/nested")).unwrap();
        std::fs::create_dir_all(root.path().join("b")).unwrap();
        for path in ["a/one.md", "a/nested/deep.md", "b/two.md", "[literal].md"] {
            std::fs::write(root.path().join(path), "text").unwrap();
        }
        let mut warnings = Vec::new();
        let files = expand_glob(
            &absolute_pattern(root.path(), "{a,b}/*.md"),
            Kind::Prompt,
            Origin::Cli,
            &mut warnings,
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        let files = expand_glob(
            &absolute_pattern(root.path(), "a/*"),
            Kind::Prompt,
            Origin::Cli,
            &mut warnings,
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        assert!(files.iter().any(|path| path.ends_with("deep.md")));
        let input = configured_input(root.path(), "[literal].md").unwrap();
        assert!(matches!(
            input.select(Origin::Settings, Kind::Prompt),
            SelectedPath::Literal(path) if path == root.path().join("[literal].md")
        ));
        assert!(
            expand_glob(
                &absolute_pattern(root.path(), "missing/*.md"),
                Kind::Prompt,
                Origin::Cli,
                &mut warnings
            )
            .is_err()
        );
    }
}

#[cfg(all(test, windows))]
mod windows_path_tests {
    #[test]
    fn absolute_verbatim_globs_match_after_resolving_literal_parents() {
        use super::{absolute_pattern, resource_matcher, split_glob_path};
        use std::path::Path;

        for prefix in [r"\\?\C:\", r"\\?\UNC\server\share\"] {
            let directory = format!(r"{prefix}home[12]\profile[34]");
            let spelling = format!(r"{directory}\missing\..\review*.md");
            let pattern = absolute_pattern(Path::new(&directory), &spelling);
            let (root, suffix, resolved_prefix) = split_glob_path(&pattern, true, false);
            assert_eq!(root, Path::new(&directory));
            let matcher =
                resource_matcher(&root, suffix, &pattern.path, resolved_prefix.as_deref()).unwrap();
            let expected = format!("{prefix}home[12]/profile[34]/review-a.md");
            let decoy = format!("{prefix}home1/profile3/review-a.md");
            assert!(matcher.is_match(expected.replace('\\', "/")), "{spelling}");
            assert!(!matcher.is_match(decoy.replace('\\', "/")), "{spelling}");
        }
    }

    #[test]
    fn verbatim_workspace_join_preserves_glob_before_parent() {
        let base = std::path::Path::new(r"\\?\C:\workspace");
        for relative in [r"no-match-*\..\valid.md", "no-match-*/../valid.md"] {
            let joined = super::join_resource_path(base, std::path::Path::new(relative));
            assert!(joined.to_string_lossy().contains(r"no-match-*\..\valid.md"));
            assert!(
                joined
                    .components()
                    .any(|part| matches!(part, std::path::Component::ParentDir))
            );
        }
    }
}
