//! Resource discovery keeps user and trusted-project paths in their own scopes.
use std::path::{Path, PathBuf};

use pi_rs::{Error, Result, trim_ecmascript_whitespace};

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
                let pattern = if kind == Kind::Skill { normalize_resource_path(&pattern) } else { pattern };
                let prefix = glob_root(&pattern);
                if prefix != pattern {
                    roots.push(prefix);
                }
                if !roots.contains(&pattern) {
                    roots.push(pattern);
                }
            }
            let literal = if kind == Kind::Skill {
                normalize_resource_path(&input.literal)
            } else {
                input.literal
            };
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
fn pattern_before_parent(path: &Path) -> bool {
    let mut patterned = false;
    for component in path.components() {
        if matches!(component, std::path::Component::ParentDir) && patterned {
            return true;
        }
        if matches!(component, std::path::Component::Normal(name) if has_pattern(&name.to_string_lossy()))
        {
            patterned = true;
        }
    }
    false
}
// Windows may collapse a patterned component followed by `..` during a
// metadata check. Test the literal prefix first, preserving real bracket names.
fn wildcard_parent_path(path: &Path) -> bool {
    if !cfg!(windows) {
        return false;
    }
    let mut prefix = PathBuf::new();
    let mut patterned = false;
    for component in path.components() {
        if matches!(component, std::path::Component::ParentDir) && patterned && !prefix.exists() {
            return true;
        }
        if matches!(component, std::path::Component::Normal(name) if has_pattern(&name.to_string_lossy()))
        {
            patterned = true;
        }
        prefix.push(component.as_os_str());
    }
    false
}
pub fn skill_path(args: &Cli, value: &str) -> Option<PathBuf> {
    let workspace = args
        .workspace
        .canonicalize()
        .unwrap_or_else(|_| args.workspace.clone());
    let (path, _) = cli_path(&workspace, Kind::Skill, Path::new(value)).ok()?;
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
                let (path, allow_glob) = cli_path(&workspace, kind, value)?;
                if kind == Kind::Skill && !is_skill_path(args, &value.to_string_lossy(), &path) {
                    continue;
                }
                (path, allow_glob)
            }
            ExplicitPath::Resolved(path) => {
                let path = absolute_path(&workspace, path);
                (normalize_explicit_path(&workspace, kind, path, false), false)
            }
        };
        let patterned = allow_glob && path_has_pattern(&workspace, &path);
        if kind == Kind::Skill {
            let normalized = normalize_resource_path(&path);
            let patterned = allow_glob && path_has_pattern(&workspace, &normalized);
            if !patterned && !normalized.exists() {
                warnings.push(format!(
                    "{}: skill path does not exist",
                    normalized.display()
                ));
                continue;
            }
        }
        if kind == Kind::Prompt && !patterned && !path.exists() {
            continue;
        }
        if !skill_file_is_markdown(kind, &path, warnings) {
            continue;
        }
        if kind == Kind::Prompt && !wildcard_parent_path(&path) && path.is_dir() {
            append(&mut paths, vec![path]);
            continue;
        }
        let found = if allow_glob {
            expand(&path, kind, true, warnings)?
        } else {
            collect(&path, kind, true, warnings)?
        };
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
            let (path, allow_glob) = configured_input(&base, entry)?.select(kind);
            if !skill_file_is_markdown(kind, &path, warnings) {
                continue;
            }
            let found = if allow_glob {
                expand(&path, kind, false, warnings)?
            } else {
                collect(&path, kind, false, warnings)?
            };
            if found.is_empty() && !path.exists() {
                warnings.push(format!("Resource {} was not found", path.display()));
            }
            configured.extend(found);
        }
        if kind == Kind::Prompt {
            configured.retain(|path| {
                let previous = seen_prompts.len();
                append(&mut seen_prompts, vec![path.clone()]);
                seen_prompts.len() != previous
                    && (patterns.is_empty() || packages::selected(path, &base, &patterns))
            });
        } else if !patterns.is_empty() {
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
                packages::selected(path, &scope, &overrides)
            });
            append(&mut paths, discovered);
        }
    }
    append(
        &mut paths,
        packaged
            .iter()
            .filter(|path| path.is_file())
            .cloned()
            .collect(),
    );
    append(&mut paths, additional_prompts);
    Ok(paths)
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
        let key = path.canonicalize().unwrap_or_else(|_| path.clone());
        if !paths
            .iter()
            .any(|existing| existing.canonicalize().unwrap_or_else(|_| existing.clone()) == key)
        {
            paths.push(path);
        }
    }
}
// Pi treats resource names literally. Only file tools search alternate
// spellings. Native positive globs retain the original input as a fallback.
struct InputPaths {
    literal: PathBuf,
    pattern: Option<PathBuf>,
}

impl InputPaths {
    fn new(base: &Path, input: &str, trimmed: &str) -> Result<Self> {
        if trimmed.starts_with("file://") {
            return Ok(Self {
                literal: pi_rs_file_url::to_file_path(trimmed).map_err(Error::Config)?,
                pattern: None,
            });
        }
        Ok(Self {
            literal: absolute(base, trimmed),
            pattern: has_pattern(input).then(|| absolute(base, input)),
        })
    }

    fn select(self, kind: Kind) -> (PathBuf, bool) {
        if let Some(pattern) = self.pattern {
            let normalized;
            let path = if kind == Kind::Skill {
                normalized = normalize_resource_path(&self.literal);
                &normalized
            } else {
                &self.literal
            };
            if wildcard_parent_path(path) || !path.exists() {
                return (pattern, true);
            }
        }
        (self.literal, false)
    }
}

fn configured_input(base: &Path, entry: &str) -> Result<InputPaths> {
    InputPaths::new(base, entry, trim_ecmascript_whitespace(entry))
}

fn cli_path(workspace: &Path, kind: Kind, value: &Path) -> Result<(PathBuf, bool)> {
    let Some(text) = value.to_str() else {
        return Ok((absolute_path(workspace, value), false));
    };
    // Pi resolves CLI paths before trimming. A leading space in a relative
    // filename is inside the resulting absolute path.
    let trimmed = text.trim_end_matches(super::resources::is_prompt_space);
    let trimmed = if trimmed.is_empty() { text } else { trimmed };
    let mut input = InputPaths::new(workspace, text, trimmed)?;
    input.literal = normalize_explicit_path(workspace, kind, input.literal, false);
    if let Some(pattern) = input.pattern {
        input.pattern = Some(normalize_explicit_path(workspace, kind, pattern, true));
    }
    Ok(input.select(kind))
}

fn normalize_explicit_path(
    workspace: &Path,
    kind: Kind,
    path: PathBuf,
    allow_glob: bool,
) -> PathBuf {
    if kind == Kind::Prompt
        && (!allow_glob
            || !path_has_pattern(workspace, &path)
            || cfg!(windows) && pattern_before_parent(&path) && !wildcard_parent_path(&path))
        && path
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        normalize_resource_path(&path)
    } else {
        path
    }
}

fn path_has_pattern(base: &Path, path: &Path) -> bool {
    path.strip_prefix(base).unwrap_or(path).components().any(|component| {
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
    if let Some(relative) = value.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
    {
        return join_resource_path(&PathBuf::from(home), Path::new(relative));
    }
    let path = Path::new(value);
    if path.is_absolute() {
        path.to_owned()
    } else {
        join_resource_path(base, path)
    }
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
fn expand(
    path: &Path,
    kind: Kind,
    required: bool,
    warnings: &mut Vec<String>,
) -> Result<Vec<PathBuf>> {
    let normalized;
    let path = if kind == Kind::Skill {
        normalized = normalize_resource_path(path);
        normalized.as_path()
    } else {
        path
    };
    let patterned = path.components().any(|component| {
        matches!(component, std::path::Component::Normal(name) if has_pattern(&name.to_string_lossy()))
    });
    let literal_exists = !wildcard_parent_path(path) && path.exists();
    if literal_exists || !patterned {
        return collect(path, kind, required, warnings);
    }
    let pattern = path.to_string_lossy().replace('\\', "/");
    // The '?' in a Windows verbatim prefix is a literal, not a wildcard.
    #[cfg(windows)]
    let pattern = pattern.replacen("//?/", "//[?]/", 1);
    let matcher = globset::GlobBuilder::new(&pattern)
        .literal_separator(true)
        .backslash_escape(false)
        .build()
        .map_err(|error| Error::Config(format!("invalid resource pattern {pattern:?}: {error}")))?
        .compile_matcher();
    let root = glob_root(path);
    let found = collect_matching(&root, kind, false, warnings, Some(&matcher))?;
    if required && found.is_empty() {
        return Err(Error::Config(format!(
            "Resource pattern {pattern:?} matched no files"
        )));
    }
    Ok(found)
}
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
// Node's resolve removes lexical dot components without resolving symlinks.
fn normalize_resource_path(path: &Path) -> PathBuf {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                result.pop();
            }
            component => result.push(component.as_os_str()),
        }
    }
    result
}
fn collect_matching(
    path: &Path,
    kind: Kind,
    required: bool,
    warnings: &mut Vec<String>,
    matcher: Option<&globset::GlobMatcher>,
) -> Result<Vec<PathBuf>> {
    if path.is_file() {
        return Ok(vec![if matches!(kind, Kind::Prompt | Kind::Skill) {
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
            files.push(if kind == Kind::Prompt {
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
        for name in [
            "meeting\u{3000}notes.md",
            "\u{3000}meeting\u{3000}notes.md",
            "meeting notes.md",
            "\u{0085}preserved.md",
            "\u{3000}native-glob/item.md",
            "review[1].md",
            "review1.md",
            "unclosed[.md",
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
                "unclosed[.md ",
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
                dunce::simplified(&url_prompt).to_owned(),
                user.join("user.md"),
            ]
        );
        assert_eq!(warnings.len(), 2, "{warnings:?}");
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
    fn project_protection_covers_trimmed_settings_paths() {
        let project = Path::new("/workspace/.pi");
        let settings = serde_json::json!({
            "extensions": ["notes", "todo", "builtin:mcp", "-builtin:mcp", " notes "],
            "prompts": [
                "\u{3000}custom/review.md ",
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
                project.join("prompts"),
                project.join("custom/review.md"),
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
    fn resource_globs_expand_files_directories_and_literal_metacharacters() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("a/nested")).unwrap();
        std::fs::create_dir_all(root.path().join("b")).unwrap();
        for path in ["a/one.md", "a/nested/deep.md", "b/two.md", "[literal].md"] {
            std::fs::write(root.path().join(path), "text").unwrap();
        }
        let mut warnings = Vec::new();
        let files = expand(
            &root.path().join("{a,b}/*.md"),
            Kind::Prompt,
            true,
            &mut warnings,
        )
        .unwrap();
        assert_eq!(files.len(), 2);
        let files = expand(&root.path().join("a/*"), Kind::Prompt, true, &mut warnings).unwrap();
        assert_eq!(files.len(), 2);
        assert!(files.iter().any(|path| path.ends_with("deep.md")));
        assert_eq!(
            expand(
                &root.path().join("[literal].md"),
                Kind::Prompt,
                true,
                &mut warnings
            )
            .unwrap()
            .len(),
            1
        );
        assert!(
            expand(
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
