//! Resource discovery keeps user and trusted-project paths in their own scopes.
use std::borrow::Cow;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

use pi_rs::{Error, Result, trim_ecmascript_whitespace};
use pi_rs_workbench::package_filter::{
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
            // A literal can appear or disappear between checking a project
            // and loading resources. Check it and the native glob's root.
            if let Some(pattern) = input.pattern {
                let mut patterns = vec![pattern];
                if matches!(kind, Kind::Skill | Kind::Theme) {
                    // Loading can normalize a glob once patterned directories
                    // exist. Protect both spellings when that can happen.
                    let normalized = normalize_resource_path(&patterns[0]);
                    if kind == Kind::Skill && !parent_removes_pattern(&patterns[0], |_| true) {
                        patterns[0] = normalized;
                    } else if normalized != patterns[0]
                        && (kind == Kind::Skill || path_has_pattern(project, &normalized))
                    {
                        patterns.push(normalized);
                    }
                }
                for pattern in patterns {
                    let prefix = glob_root(&pattern);
                    if prefix != pattern && !roots.contains(&prefix) {
                        roots.push(prefix);
                    }
                    if !roots.contains(&pattern) {
                        roots.push(pattern);
                    }
                }
            }
            let literal = normalize_resource_path(&input.literal_spelling);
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
fn parent_removes_pattern(path: &Path, mut is_glob: impl FnMut(&Path) -> bool) -> bool {
    use std::path::Component;

    let mut components = path.components();
    let mut parents = 0;
    loop {
        let prefix = components.as_path();
        match components.next_back() {
            Some(Component::ParentDir) => parents += 1,
            Some(Component::Normal(name)) if parents > 0 => {
                parents -= 1;
                if has_pattern(&name.to_string_lossy()) && is_glob(prefix) {
                    return true;
                }
            }
            Some(_) => {}
            None => return false,
        }
    }
}

fn parent_removes_unresolved_pattern(base: &Path, path: &Path) -> bool {
    let based_here = path.starts_with(base);
    // Earlier parent segments may cancel missing directories before reaching
    // a literal directory whose name contains metacharacters.
    parent_removes_pattern(path, |prefix| {
        (!based_here || !base.starts_with(prefix)) && !normalize_resource_path(prefix).is_dir()
    })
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
    value.starts_with("builtin:") || matches!(value, "notes" | "todo")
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
pub(super) fn resolve(
    args: &Cli,
    kind: Kind,
    packaged: &[PathBuf],
    explicit: &[ExplicitPath],
    warnings: &mut Vec<String>,
) -> Result<Vec<PathBuf>> {
    let workspace = args.workspace.canonicalize()?;
    let mut paths = Vec::new();
    for input in explicit {
        let (path, allow_glob) = match input {
            ExplicitPath::Cli(value) => {
                let (path, allow_glob) = cli_path(&workspace, value, kind)?;
                if kind == Kind::Skill && !is_skill_path(args, &value.to_string_lossy(), &path) {
                    continue;
                }
                (path, allow_glob)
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
                (path, false)
            }
        };
        if kind == Kind::Skill && !allow_glob {
            let normalized = normalize_resource_path(&path);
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
        if !allow_glob && !skill_file_is_markdown(kind, &path, warnings) {
            continue;
        }
        if kind == Kind::Prompt && !allow_glob && path.is_dir() {
            append(&mut paths, vec![path]);
            continue;
        }
        let mut found = match input {
            ExplicitPath::Cli(value) if allow_glob => {
                expand_glob(&glob_base(&workspace, value), &path, kind, true, warnings)?
            }
            _ => collect(&path, kind, true, warnings)?,
        };
        if kind == Kind::Theme {
            for path in &mut found {
                *path = path.canonicalize()?;
            }
            found.sort_unstable();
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
    let mut layers = args.settings.resource_layers(kind.key())?;
    let project = workspace.join(".pi");
    let project = project.canonicalize().unwrap_or(project);
    if args.trusted
        && !layers
            .iter()
            .any(|(base, _)| base.canonicalize().as_ref().unwrap_or(base) == &project)
    {
        layers.push((project, Vec::new()));
    }
    let mut seen_prompts = Vec::new();
    // An excluded theme still wins against aliases from lower-priority sources.
    let mut seen_themes = HashSet::new();
    for (layer_index, (base, entries)) in layers.into_iter().enumerate().rev() {
        let base = base.canonicalize().unwrap_or(base);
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
        for entry in entries
            .iter()
            .filter(|entry| !entry.starts_with(['+', '-', '!']))
        {
            let input = configured_input(&base, entry)?;
            let literal = normalize_resource_path(&input.literal_spelling);
            let (path, allow_glob) = match kind {
                Kind::Skill if input.pattern.is_some() && literal.exists() => (literal, false),
                Kind::Theme => input.select_theme(&base, literal),
                _ => input.select(&base, literal, kind),
            };
            if !allow_glob && !skill_file_is_markdown(kind, &path, warnings) {
                continue;
            }
            let found = if allow_glob {
                expand_glob(
                    &glob_base(&base, Path::new(entry)),
                    &path,
                    kind,
                    false,
                    warnings,
                )?
            } else {
                collect(&path, kind, false, warnings)?
            };
            if found.is_empty() && (allow_glob || !path.exists()) {
                warnings.push(format!("Resource {} was not found", path.display()));
            }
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
        append(&mut paths, configured);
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
        overrides.extend(
            entries
                .iter()
                .filter(|entry| entry.starts_with(['+', '-', '!']))
                .cloned(),
        );
        for (root, scope) in roots {
            let mut discovered = match kind {
                Kind::Prompt | Kind::Theme => auto_resources(&root, kind, warnings)?,
                _ => collect(&root, kind, false, warnings)?,
            };
            discovered.retain(|path| {
                if kind == Kind::Prompt {
                    let previous = seen_prompts.len();
                    append(&mut seen_prompts, vec![path.clone()]);
                    if seen_prompts.len() == previous {
                        return false;
                    }
                }
                (kind != Kind::Theme || seen_themes.insert(path_key(path)))
                    && packages::selected(path, &scope, &overrides)
            });
            append(&mut paths, discovered);
        }
    }
    append(
        &mut paths,
        packaged
            .iter()
            .filter(|path| {
                path.is_file() && (kind != Kind::Theme || !seen_themes.contains(&path_key(path)))
            })
            .cloned()
            .collect(),
    );
    append(&mut paths, additional_prompts);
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
    for path in additions {
        let key = path_key(&path);
        if !paths.iter().any(|existing| path_key(existing) == key) {
            paths.push(path);
        }
    }
}

pub(super) fn path_key(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}
// Pi treats resource names literally. Only file tools search alternate
// spellings. Native positive globs retain the original input as a fallback.
struct InputPaths {
    literal_spelling: PathBuf,
    pattern: Option<PathBuf>,
}

impl InputPaths {
    fn select(self, base: &Path, literal: PathBuf, kind: Kind) -> (PathBuf, bool) {
        if let Some(pattern) = self.pattern {
            let spelling = &self.literal_spelling;
            if parent_removes_unresolved_pattern(base, spelling) {
                return (pattern, true);
            }
            // Strip the literal base before resolving parents. If the path
            // climbs out of that base, the retained base components stay literal.
            let relative = spelling.strip_prefix(base).unwrap_or(spelling);
            if path_contains_pattern(&normalize_resource_path(relative)) && !literal.exists() {
                // Native globs retain their original whitespace, so the
                // pattern can have different literal prefixes.
                let pattern = if kind == Kind::Skill
                    && (&pattern == spelling || !parent_removes_unresolved_pattern(base, &pattern))
                {
                    normalize_resource_path(&pattern)
                } else {
                    pattern
                };
                return (pattern, true);
            }
        }
        (literal, false)
    }

    fn select_theme(self, base: &Path, literal: PathBuf) -> (PathBuf, bool) {
        let Some(pattern) = self.pattern else {
            return (literal, false);
        };
        let relative = pattern.strip_prefix(base).unwrap_or(&pattern);
        let glob = relative.to_string_lossy().contains(['*', '?'])
            || (path_has_pattern(base, &literal) && !literal.exists());
        // Configured themes resolve parent segments before following symlinks.
        // To expand a glob, patterned prefixes must resolve to directories.
        if unresolved_pattern_before_parent(&self.literal_spelling, glob) {
            return (pattern, true);
        }
        if literal.exists() {
            return (literal, false);
        }
        let pattern = if unresolved_pattern_before_parent(&pattern, true) {
            pattern
        } else {
            normalize_resource_path(&pattern)
        };
        if path_has_pattern(base, &pattern) {
            (pattern, true)
        } else {
            (literal, false)
        }
    }
}

fn configured_input(base: &Path, entry: &str) -> Result<InputPaths> {
    let trimmed = trim_ecmascript_whitespace(entry);
    Ok(InputPaths {
        literal_spelling: local_path_spelling(base, Path::new(trimmed))?,
        pattern: (!trimmed.starts_with("file://") && has_pattern(entry))
            .then(|| absolute(base, entry))
            .filter(|path| path_has_pattern(base, path)),
    })
}

pub(super) fn cli_path(workspace: &Path, value: &Path, kind: Kind) -> Result<(PathBuf, bool)> {
    let workspace = std::path::absolute(workspace)?;
    let path = local_path_spelling(&workspace, value)?;
    // The CLI resolves first, including decoding file URLs. The loader trims
    // the resulting absolute path, so leading characters in a relative name
    // are already inside the path.
    let resolved = normalize_resource_path(&path);
    let literal = match resolved.to_str() {
        Some(text) => normalize_resource_path(Path::new(trim_ecmascript_whitespace(text))),
        None => resolved,
    };
    let Some(text) = value.to_str() else {
        return Ok((literal, false));
    };
    if text.starts_with("file://") || !has_pattern(text) {
        return Ok((literal, false));
    }
    let base = glob_base(&workspace, value);
    if !path_has_pattern(&base, &path) {
        return Ok((literal, false));
    }
    // Existing skill paths and extension package directories take precedence
    // over native glob expansion after lexical resolution.
    if (kind == Kind::Skill && literal.exists()) || (kind == Kind::Extension && literal.is_dir()) {
        return Ok((literal, false));
    }
    // CLI skills resolve parent segments before native expansion. A glob
    // that survives this step still has to match, even if an earlier
    // component looked like a pattern or a symlink.
    if kind == Kind::Skill {
        let normalized = normalize_resource_path(&path);
        if path_has_pattern(&base, &normalized) {
            return Ok((normalized, true));
        }
    }
    let trimmed = text.trim_end_matches(super::resources::is_prompt_space);
    let input = InputPaths {
        literal_spelling: absolute(&workspace, trimmed),
        pattern: Some(path),
    };
    Ok(input.select(&base, literal, kind))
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

fn path_has_pattern(base: &Path, path: &Path) -> bool {
    path_contains_pattern(path.strip_prefix(base).unwrap_or(path))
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
    #[cfg(windows)]
    let windows_path = pi_rs_workbench::windows_shell_path(value);
    #[cfg(windows)]
    let value = windows_path.as_str();
    let home_relative = if value == "~" {
        Some("")
    } else if cfg!(windows) {
        value.strip_prefix("~/").or_else(|| value.strip_prefix("~\\"))
    } else {
        value.strip_prefix("~/")
    };
    // Preserve parent segments for the native glob fallback. Direct paths
    // normalize this spelling with the same rules as package filters.
    let expanded_home = home_relative.and_then(|relative| {
        packages::filter_home_dir().map(|home| join_filter_home(&home, relative))
    });
    let path = expanded_home.as_deref().unwrap_or_else(|| Path::new(value));
    if path.is_absolute() {
        path.to_owned()
    } else {
        join_resource_path(base, path)
    }
}
fn unresolved_pattern_before_parent(path: &Path, glob: bool) -> bool {
    use std::path::Component;

    let mut components = path.components();
    if components
        .rfind(|part| *part == Component::ParentDir)
        .is_none()
    {
        return false;
    }
    // Resolve explicit names lexically, before following symlinks. A
    // wildcard search can only descend through an actual directory.
    components.as_path().ancestors().any(|prefix| {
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
    // `PathBuf::push` normalizes `..` on Windows verbatim bases. Keep glob
    // components intact until the pattern has been expanded.
    if cfg!(windows)
        && path.components().any(|component| matches!(component, std::path::Component::ParentDir))
        && path.components().any(|component| matches!(component, std::path::Component::Normal(name) if has_pattern(&name.to_string_lossy())))
    {
        let mut joined = base.as_os_str().to_os_string();
        joined.push(std::path::MAIN_SEPARATOR_STR);
        #[cfg(windows)]
        {
            use std::os::windows::ffi::{OsStrExt, OsStringExt};
            let separators = path.as_os_str().encode_wide().map(|ch| if ch == b'/' as u16 { b'\\' as u16 } else { ch }).collect::<Vec<_>>();
            joined.push(std::ffi::OsString::from_wide(&separators));
        }
        #[cfg(not(windows))]
        joined.push(path.as_os_str());
        return PathBuf::from(joined);
    }
    base.join(path)
}
fn glob_base<'a>(base: &'a Path, input: &Path) -> Cow<'a, Path> {
    // A directory supplied by home expansion is part of the base, even
    // when its name contains glob metacharacters.
    if input.starts_with("~") {
        Cow::Owned(normalize_resource_path(&absolute(base, "~")))
    } else {
        Cow::Borrowed(base)
    }
}

fn expand_glob(
    base: &Path,
    path: &Path,
    kind: Kind,
    explicit: bool,
    warnings: &mut Vec<String>,
) -> Result<Vec<PathBuf>> {
    let lexical_parents = explicit && kind == Kind::Prompt;
    let prefer_literal_dirs = explicit && kind == Kind::Skill;
    let (root, suffix, resolved_prefix) =
        split_glob_path(base, path, lexical_parents, prefer_literal_dirs);
    // Try the longest literal prefix first. A directory name may contain
    // the opening part of a brace glob that continues in another component.
    // Only the complete pattern can give a definitive syntax error.
    let alternatives = root
        .ancestors()
        .take_while(|dir| prefer_literal_dirs && !base.starts_with(dir))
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
    let (prefix, suffix) = spelling.split_at(split);
    let escaped = if let Some(resolved_prefix) = resolved_prefix {
        let mut pattern = globset::escape(&root.to_string_lossy());
        let remaining_prefix = resolved_prefix
            .strip_prefix(root)
            .expect("the walk root is a prefix of the resolved glob");
        if !remaining_prefix.as_os_str().is_empty() {
            pattern.push('/');
            pattern.push_str(&remaining_prefix.to_string_lossy());
        }
        pattern.push('/');
        pattern.push_str(suffix);
        pattern
    } else {
        globset::escape(prefix) + suffix
    };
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

fn split_glob_path<'a>(
    base: &Path,
    path: &'a Path,
    lexical_parents: bool,
    prefer_literal_dirs: bool,
) -> (PathBuf, &'a Path, Option<PathBuf>) {
    use std::path::Component;

    let mut root = PathBuf::new();
    let mut components = path.components();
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
                if !base.starts_with(&directory) {
                    if !(lexical_parents || prefer_literal_dirs) || !directory.is_dir() {
                        break suffix;
                    }
                    if lexical_parents && first_pattern.is_none() {
                        // If this directory survives "..", walk from its parent
                        // so this component can match as a glob.
                        first_pattern = Some(root.clone());
                    }
                }
            }
        }
        if lexical_parents && component == Component::ParentDir {
            // Resolve the literal prefix lexically, even if the directory
            // is missing or is a symlink. Unresolved patterns end the prefix above.
            root.pop();
            if first_pattern.as_ref() == Some(&root) {
                first_pattern = None;
            }
        } else {
            root.push(component);
        }
    };
    if lexical_parents {
        // Rebuild the examined prefix after lexical resolution. Keep the
        // untouched suffix from the first unresolved pattern or final name.
        let walk_root = first_pattern.unwrap_or_else(|| root.clone());
        (walk_root, remainder, Some(root))
    } else {
        (root, remainder, None)
    }
}

#[cfg(unix)]
fn glob_root(path: &Path) -> PathBuf {
    path.components()
        .take_while(|component| {
            !matches!(component, std::path::Component::Normal(name) if has_pattern(&name.to_string_lossy()))
        })
        .collect()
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
        return Ok(vec![if matches!(kind, Kind::Prompt | Kind::Skill | Kind::Theme) {
            path.to_owned()
        } else {
            path.canonicalize()?
        }]);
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
            files.push(if matches!(kind, Kind::Prompt | Kind::Theme) {
                entry.into_path()
            } else {
                entry.path().canonicalize()?
            });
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
                project.to_owned(),
                project.join("literal[1]/../../demo*/SKILL.md"),
                PathBuf::from("/workspace"),
                PathBuf::from("/workspace/demo*/SKILL.md"),
                project.join("prompts"),
                project.join("custom/review.md"),
                project.join("direct.md"),
                PathBuf::from("/outside/with-trailing-space "),
                PathBuf::from("/outside/review notes[1].md"),
                PathBuf::from("/scope\u{a0}name/review.md"),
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
    fn resource_globs_expand_files_directories_and_literal_metacharacters() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("a/nested")).unwrap();
        std::fs::create_dir_all(root.path().join("b")).unwrap();
        for path in ["a/one.md", "a/nested/deep.md", "b/two.md", "[literal].md"] {
            std::fs::write(root.path().join(path), "text").unwrap();
        }
        let mut warnings = Vec::new();
        let files = expand_glob(
            root.path(),
            &root.path().join("{a,b}/*.md"),
            Kind::Prompt,
            true,
            &mut warnings,
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        let files = expand_glob(
            root.path(),
            &root.path().join("a/*"),
            Kind::Prompt,
            true,
            &mut warnings,
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        assert!(files.iter().any(|path| path.ends_with("deep.md")));
        let input = configured_input(root.path(), "[literal].md").unwrap();
        let literal = normalize_resource_path(&input.literal_spelling);
        assert_eq!(
            input.select(root.path(), literal, Kind::Prompt),
            (root.path().join("[literal].md"), false)
        );
        assert!(
            expand_glob(
                root.path(),
                &root.path().join("missing/*.md"),
                Kind::Prompt,
                true,
                &mut warnings
            )
            .is_err()
        );
    }
}

#[cfg(all(test, windows))]
mod windows_path_tests {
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
