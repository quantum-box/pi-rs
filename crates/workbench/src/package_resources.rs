//! Read-only discovery in package directories granted by a native SDK host.
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::fs::{self, Metadata};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use pi_rs::{Error, Result};
use serde_json::Value;

use crate::package_filter;
use crate::package_manifest::{
    extension_stem_matches, has_resource_fields, is_native_executable, local_startup_manifest,
    manifest_pi, resource_patterns, select_resource_with, validate_resource_patterns,
};

use crate::package_pattern::{ResourceMatcher, comparable_path, has_extglob, has_path_glob};

mod settings;
pub use settings::{
    ExcludedPackageSource, PackageSettingsLayer, PackageSettingsPlan, PackageSettingsScope,
    PackageSourceExclusion, resolve_local_package_grants,
};

const MAX_PATHS: usize = 128;
const MAX_ENTRIES: usize = 10_000;
const MAX_DEPTH: usize = 64;

/// One package directory that the host permits the SDK to inspect. The
/// filters choose from that package's manifest-selected resources.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackageReadGrant {
    pub directory: PathBuf,
    pub filters: PackageResourceFilters,
}

/// Package-specific selection from Pi settings. Omitted kinds inherit the
/// package selection when autoload is enabled. Empty arrays disable the kind.
/// In delta mode (autoload disabled), only matching entries cast a vote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackageResourceFilters {
    pub autoload: bool,
    pub extensions: Option<Vec<String>>,
    pub skills: Option<Vec<String>>,
    pub prompts: Option<Vec<String>>,
    pub themes: Option<Vec<String>>,
}

impl Default for PackageResourceFilters {
    fn default() -> Self {
        Self {
            autoload: true,
            extensions: None,
            skills: None,
            prompts: None,
            themes: None,
        }
    }
}

impl PackageResourceFilters {
    /// Read only the filter fields of one package declaration. A string
    /// declaration uses the default selection. The caller authorizes and
    /// resolves the source to a local package directory separately.
    pub fn from_settings(declaration: &Value) -> Result<Self> {
        if declaration.is_string() {
            return Ok(Self::default());
        }
        let object = declaration.as_object().ok_or_else(|| {
            Error::Config("package declaration must be a string or object".into())
        })?;
        let patterns = |kind: &str| -> Result<Option<Vec<String>>> {
            object
                .get(kind)
                .map(|value| serde_json::from_value(value.clone()).map_err(Error::from))
                .transpose()
        };
        let autoload = object
            .get("autoload")
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| Error::Config("package autoload must be a boolean".into()))
            })
            .transpose()?
            .unwrap_or(true);
        let filters = Self {
            autoload,
            extensions: patterns("extensions")?,
            skills: patterns("skills")?,
            prompts: patterns("prompts")?,
            themes: patterns("themes")?,
        };
        filters.validate()?;
        Ok(filters)
    }

    fn patterns(&self, kind: Kind) -> Option<&[String]> {
        match kind {
            Kind::Extension => self.extensions.as_deref(),
            Kind::Skill => self.skills.as_deref(),
            Kind::Prompt => self.prompts.as_deref(),
            Kind::Theme => self.themes.as_deref(),
        }
    }

    fn validate(&self) -> Result<()> {
        for kind in Kind::ALL {
            if let Some(patterns) = self.patterns(kind) {
                if patterns.len() > MAX_PATHS {
                    return Err(Error::Config("too many package resource filters".into()));
                }
                validate_resource_patterns(patterns, true)?;
            }
        }
        Ok(())
    }
}

/// Paths in host-granted package roots. Executables are candidates for the
/// host to authorize separately through `pi_rs_extensions::NativeExtensionLoader`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackageResourcePaths {
    pub extension_candidates: Vec<PathBuf>,
    pub skills: Vec<PathBuf>,
    pub prompts: Vec<PathBuf>,
    pub themes: Vec<PathBuf>,
}

/// The host grant that contributed a selected file path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResourcePathOrigin {
    /// The host supplied the file path directly.
    DirectFile,
    /// Package traversal selected the path from this host-granted directory.
    Package {
        /// The original grant spelling, even when a symlink is followed.
        grant_root: PathBuf,
    },
}

/// A selected path and the grant that contributed it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResourcePathSelection {
    pub path: PathBuf,
    pub origin: ResourcePathOrigin,
}

/// Selected paths in discovery or combined file-grant order, before the
/// resource loaders read their content. Extension candidates require separate
/// execution authorization.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackageResourceProvenance {
    pub extension_candidates: Vec<ResourcePathSelection>,
    pub skills: Vec<ResourcePathSelection>,
    pub prompts: Vec<ResourcePathSelection>,
    pub themes: Vec<ResourcePathSelection>,
}

impl PackageResourcePaths {
    /// Inspect local package directories in grant order, using the native
    /// manifest precedence. Reads are synchronous. Grants follow symlinks in
    /// exact paths, including the roots and manifests. Recursive scans skip
    /// hidden entries, dependency/build directories, and symlinked directories.
    /// A scan can discover a file symlink whose target is outside the package.
    /// File reads through the resulting paths follow those links.
    /// This operation performs filesystem discovery only.
    pub fn discover(directories: &[PathBuf]) -> Result<Self> {
        let provenance = Self::discover_with_provenance(directories)?;
        let paths = |selected: Vec<ResourcePathSelection>| {
            selected.into_iter().map(|entry| entry.path).collect()
        };
        Ok(Self {
            extension_candidates: paths(provenance.extension_candidates),
            skills: paths(provenance.skills),
            prompts: paths(provenance.prompts),
            themes: paths(provenance.themes),
        })
    }

    /// Discover the same paths as [`Self::discover`] with their originating host
    /// grants. Within each kind, paths are sorted per root and the first grant
    /// that selects an equal path supplies its provenance. Path equality does
    /// not resolve symlinks.
    pub fn discover_with_provenance(directories: &[PathBuf]) -> Result<PackageResourceProvenance> {
        Self::discover_grants(directories.iter().map(|directory| (directory, None)), None)
    }

    /// Discover manifest-selected resources and apply the same per-package
    /// settings filters as the native CLI. The first selection or explicit
    /// disabled vote for an equal path wins. A delta leaves unmentioned
    /// paths available to later grants. Repeated grants for one root reuse
    /// its discovered candidates. Pass grants in precedence order, with a
    /// project delta before its user declaration.
    ///
    /// An optional host-supplied home directory resolves home-relative filter
    /// paths. Absolute filters also try a safe lexical spelling of the candidate.
    /// Matching never opens paths named by filters. Executable
    /// discovery does not authorize loading an extension.
    pub fn discover_filtered_with_provenance(
        grants: &[PackageReadGrant],
        home: Option<&Path>,
    ) -> Result<PackageResourceProvenance> {
        Self::discover_grants(
            grants
                .iter()
                .map(|grant| (&grant.directory, Some(&grant.filters))),
            home,
        )
    }

    fn discover_grants<'a>(
        grants: impl ExactSizeIterator<Item = (&'a PathBuf, Option<&'a PackageResourceFilters>)> + Clone,
        home: Option<&Path>,
    ) -> Result<PackageResourceProvenance> {
        if grants.len() > MAX_PATHS {
            return Err(Error::Config("too many package directories".into()));
        }
        if let Some(home) = home {
            validate_directory_path(home, "package filter home")?;
        }
        for (directory, filters) in grants.clone() {
            validate_directory_path(directory, "package grant")?;
            if let Some(filters) = filters {
                filters.validate()?;
            }
        }
        let mut paths = PackageResourceProvenance::default();
        let mut examined = 0;
        let mut decided: [BTreeSet<PathBuf>; 4] = Default::default();
        let mut packages = BTreeMap::new();
        for (root, filters) in grants {
            let can_select = |kind| {
                filters.is_none_or(|filters| {
                    filters.autoload
                        || filters
                            .patterns(kind)
                            .is_some_and(|patterns| !patterns.is_empty())
                })
            };
            if !Kind::ALL.into_iter().any(can_select) {
                continue;
            }
            // A cached candidate retains the spelling used by absolute filters.
            let (manifest, cached_paths) = match packages.entry(root.as_os_str()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    if !fs::metadata(root)?.is_dir() {
                        return Err(Error::Config(format!(
                            "package grant must be a directory: {}",
                            root.display()
                        )));
                    }
                    let (manifest, _) = local_startup_manifest(root)?;
                    entry.insert((manifest, BTreeMap::new()))
                }
            };
            let pi = manifest_pi(manifest)?;
            let explicit = has_resource_fields(pi);
            for ((kind, output), decided) in [
                (Kind::Extension, &mut paths.extension_candidates),
                (Kind::Skill, &mut paths.skills),
                (Kind::Prompt, &mut paths.prompts),
                (Kind::Theme, &mut paths.themes),
            ]
            .into_iter()
            .zip(&mut decided)
            {
                if !can_select(kind) {
                    continue;
                }
                let name = kind.directory();
                let candidates = match cached_paths.entry(kind) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let patterns = if explicit {
                            resource_patterns(pi, name)?
                        } else {
                            vec![name.into()]
                        };
                        entry.insert(discover_kind(
                            root,
                            kind,
                            &patterns,
                            explicit,
                            &mut examined,
                        )?)
                    }
                };
                let states = package_filter::states(
                    candidates,
                    filters.and_then(|filters| filters.patterns(kind)),
                    filters.is_none_or(|filters| filters.autoload),
                    |path, pattern, exact| matches_setting_filter(path, root, pattern, exact, home),
                )?;
                for (index, enabled) in states {
                    let path = &candidates[index];
                    if decided.insert(comparable_path(path).into_owned()) && enabled {
                        if output.len() == MAX_PATHS {
                            return Err(Error::Config(format!("too many package {name}")));
                        }
                        output.push(ResourcePathSelection {
                            path: path.clone(),
                            origin: ResourcePathOrigin::Package {
                                grant_root: root.clone(),
                            },
                        });
                    }
                }
            }
        }
        Ok(paths)
    }
}

fn matches_setting_filter(
    path: &Path,
    root: &Path,
    pattern: &str,
    exact: bool,
    home: Option<&Path>,
) -> Result<bool> {
    let (pattern, absolute) =
        package_filter::resolve_filter_pattern(pattern, exact, || home.map(Path::to_owned))?;
    let matcher = ResourceMatcher::new(&pattern, exact, false);
    if matcher.matches(path, root) {
        return Ok(true);
    }
    if !absolute {
        return Ok(false);
    }
    let (Some(lexical_path), Some(lexical_root)) =
        (settings::lexical_path(path), settings::lexical_path(root))
    else {
        return Ok(false);
    };
    // Only the matcher sees these aliases. Selection retains the original
    // paths for resource reads and provenance.
    let alias = package_filter::normalize_filter_path(&lexical_path);
    let alias_root = package_filter::normalize_filter_path(&lexical_root);
    Ok(
        (alias.as_os_str() != path.as_os_str() || alias_root.as_os_str() != root.as_os_str())
            && matcher.matches(&alias, &alias_root),
    )
}

fn validate_directory_path(path: &Path, description: &str) -> Result<()> {
    if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
        return Err(Error::Config(format!(
            "{description} must be absolute without parent components: {}",
            path.display()
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Extension,
    Skill,
    Prompt,
    Theme,
}

impl Kind {
    const ALL: [Self; 4] = [Self::Extension, Self::Skill, Self::Prompt, Self::Theme];

    fn directory(self) -> &'static str {
        match self {
            Self::Extension => "extensions",
            Self::Skill => "skills",
            Self::Prompt => "prompts",
            Self::Theme => "themes",
        }
    }

    fn accepts(self, path: &Path, metadata: &Metadata) -> bool {
        if !metadata.is_file() {
            return false;
        }
        match self {
            Self::Extension => is_native_executable(path, metadata),
            Self::Skill => path.file_name().is_some_and(|name| name == "SKILL.md"),
            Self::Prompt => has_suffix(path, b".md"),
            Self::Theme => has_suffix(path, b".json"),
        }
    }
}

fn has_suffix(path: &Path, suffix: &[u8]) -> bool {
    path.file_name()
        .is_some_and(|name| name.as_encoded_bytes().ends_with(suffix))
}

fn has_glob(pattern: &str) -> bool {
    has_path_glob(pattern) || has_extglob(pattern)
}

fn normalize_pattern(pattern: &str) -> Result<String> {
    let normalized = pattern.replace('\\', "/");
    let value = normalized
        .strip_prefix(['!', '+', '-'])
        .unwrap_or(&normalized);
    if value.is_empty()
        || value.contains(':')
        || value == "~"
        || value.starts_with("~/")
        || Path::new(value)
            .components()
            .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
    {
        return Err(Error::Config(format!(
            "package resource pattern must be relative without parent components: {pattern:?}"
        )));
    }
    Ok(normalized)
}

fn discover_kind(
    root: &Path,
    kind: Kind,
    patterns: &[String],
    explicit: bool,
    examined: &mut usize,
) -> Result<Vec<PathBuf>> {
    if patterns.is_empty() {
        return Ok(Vec::new());
    }
    if patterns.len() > MAX_PATHS {
        return Err(Error::Config("too many package resource patterns".into()));
    }
    let patterns = patterns
        .iter()
        .map(|pattern| normalize_pattern(pattern))
        .collect::<Result<Vec<_>>>()?;
    let mut candidates = if matches!(kind, Kind::Extension) {
        discover_extensions(root, &patterns, explicit, examined)?
    } else {
        discover_file_resources(root, kind, &patterns, explicit, examined)?
    };
    candidates.sort();
    candidates.dedup();
    Ok(candidates)
}

fn discover_extensions(
    root: &Path,
    patterns: &[String],
    explicit: bool,
    examined: &mut usize,
) -> Result<Vec<PathBuf>> {
    let extension_dir = root.join("extensions");
    let mut candidates = Vec::new();
    if metadata(&extension_dir)?.is_some_and(|metadata| metadata.is_dir()) {
        for entry in fs::read_dir(&extension_dir)? {
            count_entry(examined)?;
            let path = entry?.path();
            if metadata(&path)?.is_some_and(|metadata| is_native_executable(&path, &metadata)) {
                candidates.push(path);
            }
        }
    }

    if explicit {
        let matcher = ManifestMatcher::new(patterns);
        for (_, path) in literal_sources(root, Kind::Extension, patterns) {
            if metadata(&path)?.is_some_and(|metadata| is_native_executable(&path, &metadata)) {
                candidates.push(path);
            }
        }
        candidates.retain(|path| matcher.selects(path, root, Kind::Extension, patterns));
    }
    Ok(candidates)
}

fn literal_sources<'a>(
    root: &'a Path,
    kind: Kind,
    patterns: &'a [String],
) -> impl Iterator<Item = (&'a str, PathBuf)> + 'a {
    patterns
        .iter()
        .filter(move |pattern| {
            !is_override(pattern)
                && !has_path_glob(pattern)
                && (matches!(kind, Kind::Prompt | Kind::Theme) || !has_extglob(pattern))
        })
        .map(|pattern| (pattern.as_str(), root.join(pattern)))
}

fn is_override(pattern: &str) -> bool {
    pattern.starts_with(['!', '+', '-'])
}

struct ManifestMatcher<'a> {
    patterns: BTreeMap<(&'a str, bool), ResourceMatcher<'a>>,
}

impl<'a> ManifestMatcher<'a> {
    fn new(patterns: &'a [String]) -> Self {
        let patterns = patterns
            .iter()
            .map(|pattern| {
                let exact = pattern.starts_with(['+', '-']);
                let value = pattern.strip_prefix(['!', '+', '-']).unwrap_or(pattern);
                let normalized = if exact {
                    value.strip_prefix("./").unwrap_or(value)
                } else {
                    value
                };
                (
                    (value, exact),
                    ResourceMatcher::new(normalized, exact, true),
                )
            })
            .collect();
        Self { patterns }
    }

    fn matches(&self, path: &Path, root: &Path, pattern: &str, exact: bool) -> bool {
        self.patterns[&(pattern, exact)].matches(path, root)
    }

    fn selects(&self, path: &Path, root: &Path, kind: Kind, patterns: &[String]) -> bool {
        select_resource_with(patterns, |pattern, exact| {
            (kind == Kind::Extension && extension_stem_matches(path, pattern))
                || self.matches(path, root, pattern, exact)
        })
    }
}

fn discover_file_resources(
    root: &Path,
    kind: Kind,
    patterns: &[String],
    explicit: bool,
    examined: &mut usize,
) -> Result<Vec<PathBuf>> {
    let matcher = ManifestMatcher::new(patterns);
    let mut candidates = Vec::new();
    // Retain exact sources, including authorized directory symlinks that a
    // recursive scan of the package would skip.
    for (pattern, source) in literal_sources(root, kind, patterns) {
        if let Some(info) = metadata(&source)? {
            if info.is_dir() {
                // The native theme prepass checks named files. Extglob theme
                // patterns still use the package scan for directories.
                if kind != Kind::Theme || !has_extglob(pattern) {
                    scan(&source, kind, examined, |path| candidates.push(path))?;
                }
            } else if kind.accepts(&source, &info) {
                candidates.push(source);
            }
        }
    }
    if !explicit {
        return Ok(candidates);
    }

    if kind == Kind::Prompt {
        collect_prompt_matches(root, patterns, &matcher, examined, &mut candidates)?;
    } else if needs_package_scan(patterns) {
        // For skills and themes the native matcher selects files and skill
        // directories, never arbitrary glob-matched ancestors.
        scan(root, kind, examined, |path| {
            if matcher.selects(&path, root, kind, patterns) {
                candidates.push(path);
            }
        })?;
    }

    for value in patterns
        .iter()
        .filter_map(|pattern| pattern.strip_prefix('+'))
    {
        let mut path = root.join(value);
        let Some(mut info) = metadata(&path)? else {
            continue;
        };
        if info.is_dir() && kind == Kind::Skill {
            path.push("SKILL.md");
            let Some(index) = metadata(&path)? else {
                continue;
            };
            info = index;
        }
        if kind.accepts(&path, &info) {
            candidates.push(path);
        }
    }
    let overrides: Vec<_> = patterns
        .iter()
        .filter(|pattern| is_override(pattern))
        .cloned()
        .collect();
    let selection = if kind == Kind::Prompt {
        &overrides
    } else {
        patterns
    };
    if !selection.is_empty() {
        candidates.retain(|path| matcher.selects(path, root, kind, selection));
    }
    Ok(candidates)
}

fn needs_package_scan(patterns: &[String]) -> bool {
    let mut plain = patterns
        .iter()
        .filter(|pattern| !is_override(pattern))
        .peekable();
    plain.peek().is_none()
        || plain.any(|pattern| has_glob(pattern) || !pattern.trim_start_matches("./").contains('/'))
}

fn collect_prompt_matches(
    root: &Path,
    patterns: &[String],
    matcher: &ManifestMatcher<'_>,
    examined: &mut usize,
    candidates: &mut Vec<PathBuf>,
) -> Result<()> {
    let mut plain = patterns
        .iter()
        .filter(|pattern| !is_override(pattern))
        .peekable();
    let implicit = plain.peek().is_none();
    let scan_patterns: Vec<_> = plain
        .filter(|pattern| {
            has_path_glob(pattern)
                || (!pattern.trim_start_matches("./").contains('/') && pattern.ends_with(".md"))
        })
        .collect();
    if implicit || !scan_patterns.is_empty() {
        scan(root, Kind::Prompt, examined, |path| {
            let selected = implicit
                || scan_patterns.iter().any(|pattern| {
                    if pattern.trim_start_matches("./").contains('/') {
                        // A qualified path glob can select a directory source.
                        let glob = &matcher.patterns[&(pattern.as_str(), false)];
                        path.ancestors()
                            .take_while(|source| *source != root)
                            .any(|source| glob.matches_relative_glob(source, root))
                    } else {
                        matcher.matches(&path, root, pattern, false)
                    }
                });
            if selected {
                candidates.push(path);
            }
        })?;
    }
    Ok(())
}

fn metadata(path: &Path) -> Result<Option<Metadata>> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn scan(
    root: &Path,
    kind: Kind,
    examined: &mut usize,
    mut accept: impl FnMut(PathBuf),
) -> Result<()> {
    for entry in ignore::WalkBuilder::new(root)
        .standard_filters(false)
        .hidden(true)
        .max_depth(Some(MAX_DEPTH + 1))
        .filter_entry(|entry| {
            entry.depth() == 0
                || !matches!(entry.file_name().to_str(), Some("target" | "node_modules"))
        })
        .build()
    {
        let entry =
            entry.map_err(|error| Error::Config(format!("package scan failed: {error}")))?;
        if entry.depth() == 0 {
            continue;
        }
        count_entry(examined)?;
        if entry.depth() > MAX_DEPTH {
            return Err(Error::Config(
                "package directory scan limit exceeded".into(),
            ));
        }
        let path = entry.into_path();
        if metadata(&path)?.is_some_and(|metadata| kind.accepts(&path, &metadata)) {
            accept(path);
        }
    }
    Ok(())
}

fn count_entry(examined: &mut usize) -> Result<()> {
    *examined += 1;
    if *examined > MAX_ENTRIES {
        return Err(Error::Config(
            "package directory scan limit exceeded".into(),
        ));
    }
    Ok(())
}
