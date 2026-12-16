//! Shared read-only package manifest parsing for the CLI and SDK.
use std::fs::{File, Metadata};
use std::path::{Path, PathBuf};

use cap_std::fs::Dir;
use pi_rs::{Error, Result};
use serde_json::{Value, json};

use crate::package_filter::{normalize_filter_path, resolve_filter_pattern};
use crate::package_pattern::{
    ResourceMatcher, comparable_path, extension_url_contains, has_extglob, has_path_glob,
    is_literal_theme_source, relative_path,
};

pub const MAX_PACKAGE_MANIFEST_BYTES: u64 = 1024 * 1024;

// Open nonblocking before checking the opened descriptor, so a FIFO or device
// substituted between path inspection and open cannot hang the startup UI.
pub fn read_optional_manifest(root: &Path, name: &str) -> Result<Option<Vec<u8>>> {
    read_optional_manifest_after_probe(root, name, || {})
}

pub fn read_optional_manifest_after_probe(
    root: &Path,
    name: &str,
    after_probe: impl FnOnce(),
) -> Result<Option<Vec<u8>>> {
    let path = root.join(name);
    match std::fs::symlink_metadata(&path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(Error::Config(format!("{}: {error}", path.display()))),
    }
    after_probe();
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options
        .open(&path)
        .map_err(|error| Error::Config(format!("{}: {error}", path.display())))?;
    read_manifest_file(&path, file).map(Some)
}

pub(crate) fn read_scoped_manifest(
    directory: &Dir,
    root: &Path,
    name: &str,
) -> Result<Option<Vec<u8>>> {
    let path = root.join(name);
    // Distinguish a missing entry from a present broken symlink. Both
    // lookups stay relative to the held directory, even after replacement.
    match directory.symlink_metadata(name) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(Error::Config(format!("{}: {error}", path.display()))),
    }
    let mut options = cap_std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use cap_std::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = directory
        .open_with(name, &options)
        .map_err(|error| Error::Config(format!("{}: {error}", path.display())))?;
    read_manifest_file(&path, file.into_std()).map(Some)
}

fn read_manifest_file(path: &Path, file: File) -> Result<Vec<u8>> {
    let metadata = file
        .metadata()
        .map_err(|error| Error::Config(format!("{}: {error}", path.display())))?;
    if !metadata.is_file() {
        return Err(Error::Config(format!(
            "{} must be a regular file",
            path.display()
        )));
    }
    if metadata.len() > MAX_PACKAGE_MANIFEST_BYTES {
        return Err(Error::Config(format!(
            "{} exceeds the package manifest size limit",
            path.display()
        )));
    }
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(
        &mut std::io::Read::take(file, MAX_PACKAGE_MANIFEST_BYTES + 1),
        &mut bytes,
    )
    .map_err(|error| Error::Config(format!("{}: {error}", path.display())))?;
    if bytes.len() as u64 > MAX_PACKAGE_MANIFEST_BYTES {
        return Err(Error::Config(format!(
            "{} exceeds the package manifest size limit",
            path.display()
        )));
    }
    Ok(bytes)
}

// Mirror installation precedence without running Cargo or loading executables.
pub fn local_startup_manifest(root: &Path) -> Result<(Value, bool)> {
    let parsed = local_startup_manifest_with(root, |name| read_optional_manifest(root, name))?;
    Ok((parsed.manifest, parsed.uses_pi_package_json))
}

pub(crate) struct PackageManifest {
    pub manifest: Value,
    pub has_pi_manifest: bool,
    pub has_cargo_manifest: bool,
    uses_pi_package_json: bool,
}

pub(crate) fn local_startup_manifest_with(
    root: &Path,
    mut read: impl FnMut(&str) -> Result<Option<Vec<u8>>>,
) -> Result<PackageManifest> {
    let pi_bytes = read("pi-package.json")?;
    let cargo_bytes = read("Cargo.toml")?;
    let has_pi_manifest = pi_bytes.is_some();
    let has_cargo_manifest = cargo_bytes.is_some();
    let cargo_manifest = if let Some(bytes) = cargo_bytes {
        let text = std::str::from_utf8(&bytes)
            .map_err(|error| Error::Config(format!("invalid Cargo manifest: {error}")))?;
        let manifest: toml::Value = toml::from_str(text)
            .map_err(|error| Error::Config(format!("invalid Cargo manifest: {error}")))?;
        let metadata = manifest
            .get("package")
            .and_then(|v| v.get("metadata"))
            .and_then(|v| v.get("pi"));
        if let Some(metadata) = metadata {
            validate_pi(&serde_json::to_value(metadata)?)?;
        }
        Some(manifest)
    } else {
        None
    };
    // Validate a competing Pi package manifest even when a higher-priority
    // native or Cargo manifest supplies the selected resources.
    let package_manifest = read_pi_package_json(root, &mut read)?;
    let (manifest, uses_pi_package_json) = if let Some(bytes) = pi_bytes {
        let manifest = parse_manifest_object(&root.join("pi-package.json"), &bytes, false)?;
        manifest_pi(&manifest)?;
        (manifest, false)
    } else if let Some(metadata) = cargo_manifest.as_ref().and_then(|manifest| {
        manifest
            .get("package")
            .and_then(|value| value.get("metadata"))
            .and_then(|value| value.get("pi"))
    }) {
        let name = cargo_manifest
            .as_ref()
            .and_then(|manifest| manifest.get("package"))
            .and_then(|manifest| manifest.get("name"));
        (json!({"pi": metadata, "name": name}), false)
    } else {
        let pi_package = package_manifest.is_some();
        (package_manifest.unwrap_or_else(|| json!({})), pi_package)
    };
    Ok(PackageManifest {
        manifest,
        has_pi_manifest,
        has_cargo_manifest,
        uses_pi_package_json,
    })
}

// A present manifest is authoritative, including broken links or devices.
pub fn read_optional_pi_package_json(root: &Path) -> Result<Option<Value>> {
    read_pi_package_json(root, |name| read_optional_manifest(root, name))
}

fn read_pi_package_json(
    root: &Path,
    mut read: impl FnMut(&str) -> Result<Option<Vec<u8>>>,
) -> Result<Option<Value>> {
    read("package.json")?
        .map(|bytes| parse_pi_package_json(&root.join("package.json"), &bytes))
        .transpose()
}

pub fn parse_manifest_object(path: &Path, bytes: &[u8], strip_bom: bool) -> Result<Value> {
    let input = if strip_bom {
        bytes.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(bytes)
    } else {
        bytes
    };
    let value: Value = serde_json::from_slice(input)
        .map_err(|error| Error::Config(format!("{}: {error}", path.display())))?;
    if !value.is_object() {
        return Err(Error::Config(format!(
            "{} must contain an object",
            path.display()
        )));
    }
    Ok(value)
}

pub fn has_resource_fields(pi: &Value) -> bool {
    ["extensions", "skills", "prompts", "themes"]
        .iter()
        .any(|name| pi.get(name).is_some())
}

pub fn resource_patterns(pi: &Value, name: &str) -> Result<Vec<String>> {
    let patterns = pi
        .get(name)
        .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
        .transpose()?
        .unwrap_or_default();
    validate_resource_pattern_entries(
        patterns.iter().map(String::as_str).filter(|pattern| {
            if name == "themes" {
                // Positive file URLs are checked individually after parsing their path.
                return !pattern.starts_with("file://") && !is_literal_theme_source(pattern);
            }
            // Validate glob sources and overrides, but do not parse the
            // punctuation in a literal extension file URL as glob syntax.
            name != "extensions" || literal_extension_file_url(pattern).is_none()
        }),
        false,
    )?;
    Ok(patterns)
}

fn literal_extension_file_url(source: &str) -> Option<PathBuf> {
    // An unescaped '?' starts the query. Only a written '*' in the path
    // denotes a glob. Percent-encoded punctuation names a literal file.
    let authority_and_path = source.strip_prefix("file://")?.split(['?', '#']).next()?;
    let start = authority_and_path.find(['/', '\\'])?;
    if authority_and_path[start..].contains('*') {
        return None;
    }
    pi_rs_file_url::to_file_path(source).ok()
}

/// Resolve an explicit theme source using its manifest spelling.
#[doc(hidden)]
pub fn literal_theme_path(root: &Path, source: &str) -> PathBuf {
    let source = source.replace(['/', '\\'], std::path::MAIN_SEPARATOR_STR);
    normalize_filter_path(&root.join(source))
}

fn validate_pi(pi: &Value) -> Result<()> {
    if !pi.is_object() {
        return Err(Error::Config("pi must contain an object".into()));
    }
    for name in ["extensions", "skills", "prompts", "themes"] {
        resource_patterns(pi, name)?;
    }
    Ok(())
}

pub fn manifest_pi(manifest: &Value) -> Result<&Value> {
    let pi = manifest.get("pi").unwrap_or(manifest);
    validate_pi(pi)?;
    Ok(pi)
}

// Pi packages describe resources in package.json's `pi` object. Never run
// package scripts while reading it, and accept Pi's UTF-8 BOM handling.
fn parse_pi_package_json(path: &Path, bytes: &[u8]) -> Result<Value> {
    let value = parse_manifest_object(path, bytes, true)?;
    let pi = value.get("pi");
    if let Some(pi) = pi {
        validate_pi(pi)?;
    }
    let explicit = pi.is_some_and(has_resource_fields);
    let mut theme_only = if explicit {
        json!({"extensions": [], "skills": [], "prompts": [],
            "themes": pi.and_then(|pi| pi.get("themes")).cloned().unwrap_or_else(|| json!([]))})
    } else {
        json!({})
    };
    if let Some(path) = pi.and_then(|pi| pi["changelogPath"].as_str()) {
        theme_only["changelogPath"] = json!(path);
    }
    // Treat an explicit Pi resource manifest as authoritative before scanning
    // native executables; only theme entries are supported from this format.
    Ok(json!({"pi": theme_only, "version": value.get("version"), "name": value.get("name")}))
}

pub fn validate_patterns(patterns: &[String]) -> Result<()> {
    validate_resource_patterns(patterns, false)
}

pub fn validate_resource_patterns(patterns: &[String], settings_filter: bool) -> Result<()> {
    validate_resource_pattern_entries(patterns.iter().map(String::as_str), settings_filter)
}

fn validate_resource_pattern_entries<'a>(
    patterns: impl Iterator<Item = &'a str>,
    settings_filter: bool,
) -> Result<()> {
    for pattern in patterns {
        if pattern.starts_with(['+', '-']) {
            continue;
        }
        let pattern = pattern
            .strip_prefix('!')
            .unwrap_or(pattern)
            .replace('\\', "/");
        if settings_filter && pattern.starts_with('#') {
            continue;
        }
        let target = if settings_filter {
            pattern.trim_start_matches('!')
        } else {
            &pattern
        };
        resource_glob(target, settings_filter).map_err(|error| {
            Error::Config(format!("invalid resource pattern {pattern:?}: {error}"))
        })?;
    }
    Ok(())
}

pub fn resource_glob(
    pattern: &str,
    allow_unclosed_class: bool,
) -> std::result::Result<globset::Glob, globset::Error> {
    globset::GlobBuilder::new(pattern)
        .literal_separator(true)
        .backslash_escape(false)
        .allow_unclosed_class(allow_unclosed_class)
        .build()
}

/// Order selected executables by their first manifest source without changing membership.
#[doc(hidden)]
pub fn order_manifest_extensions<T>(
    entries: &mut [T],
    root: &Path,
    patterns: &[String],
    settings_filtered: bool,
    home: impl Fn() -> Option<PathBuf>,
    path_of: impl Fn(&T) -> &Path,
) {
    order_manifest_extensions_with_filter_root(
        entries,
        root,
        None,
        patterns,
        settings_filtered,
        home,
        path_of,
    );
}

pub(crate) fn order_manifest_extensions_with_filter_root<T>(
    entries: &mut [T],
    root: &Path,
    filter_root: Option<&Path>,
    patterns: &[String],
    settings_filtered: bool,
    home: impl Fn() -> Option<PathBuf>,
    path_of: impl Fn(&T) -> &Path,
) {
    let sources: Vec<_> = patterns
        .iter()
        .filter(|pattern| !pattern.starts_with(['!', '+', '-']))
        .filter_map(|source| {
            // A positive file URL names a literal path, including any decoded
            // glob punctuation. It can order candidates below a named directory.
            if let Some(path) = literal_extension_file_url(source) {
                return Some((Some(normalize_filter_path(&comparable_path(&path))), None));
            }
            // Plain sources are package-relative under a literal "~" directory.
            // Home expansion applies to the overrides below.
            let (pattern, absolute) = resolve_filter_pattern(source, false, || None).ok()?;
            let is_extglob = has_extglob(&pattern);
            let literal = (!has_path_glob(&pattern) && !is_extglob)
                .then(|| normalize_filter_path(&root.join(&pattern)));
            Some((literal, Some((pattern, absolute || is_extglob))))
        })
        .collect();
    if sources.is_empty() {
        return;
    }
    let matchers: Vec<_> = sources
        .iter()
        .map(|(literal, pattern)| {
            let matcher = pattern.as_ref().map(|(pattern, full_match)| {
                (
                    pattern,
                    *full_match,
                    ResourceMatcher::new(pattern, false, true),
                )
            });
            (literal.as_deref(), matcher)
        })
        .collect();

    // Settings filters consume the manifest list with force-included entries
    // restored at the end. Default loading walks the source list.
    let override_patterns = if settings_filtered { patterns } else { &[] };
    let overrides: Vec<_> = override_patterns
        .iter()
        .filter_map(|rule| {
            let (pattern, exact) = if let Some(pattern) = rule.strip_prefix('!') {
                (pattern, false)
            } else {
                (rule.strip_prefix('+')?, true)
            };
            let (resolved, absolute) = resolve_filter_pattern(pattern, exact, &home).ok()?;
            Some((pattern, exact, resolved, absolute))
        })
        .collect();
    let override_matchers: Vec<_> = overrides
        .iter()
        .map(|(pattern, exact, resolved, absolute)| {
            (
                *pattern,
                *exact,
                *absolute,
                // Ordering uses filter glob visibility, including explicit dots.
                ResourceMatcher::new(resolved, *exact, false),
            )
        })
        .collect();
    let lexical_root = normalize_filter_path(root);
    let comparison_root = comparable_path(root);
    let filter_root = filter_root
        .filter(|_| {
            override_matchers
                .iter()
                .any(|(_, _, absolute, _)| *absolute)
        })
        .map(normalize_filter_path);

    entries.sort_by_cached_key(|entry| {
        let path = path_of(entry);
        let lexical = normalize_filter_path(path);
        let lexical_comparison = comparable_path(&lexical);
        // Glob expansion skips hidden paths. An exact source can still place
        // a hidden executable at its declared position.
        let visible = lexical
            .strip_prefix(&lexical_root)
            .ok()
            .is_none_or(|relative| {
                relative
                    .components()
                    .all(|part| !part.as_os_str().as_encoded_bytes().starts_with(b"."))
            });
        // Prefer actual manifest sources before the native basename and stem
        // fallbacks, so a root file does not claim an explicitly listed namesake.
        let position = matchers
            .iter()
            .position(|(literal, matcher)| match (literal, matcher) {
                (Some(literal), None) => extension_url_contains(&lexical_comparison, literal),
                (Some(literal), _) => lexical.starts_with(literal),
                (None, Some((_, true, matcher))) if visible => matcher.matches(path, root),
                (None, Some((_, false, matcher))) if visible => lexical
                    .ancestors()
                    .take_while(|ancestor| *ancestor != root)
                    .any(|ancestor| matcher.matches_relative_glob(ancestor, root)),
                _ => false,
            })
            .or_else(|| {
                matchers.iter().position(|(_, matcher)| {
                    matcher.as_ref().is_some_and(|(pattern, _, matcher)| {
                        matcher.matches(path, root) || extension_stem_matches(path, pattern)
                    })
                })
            });
        // Use the approved source spelling for absolute overrides on files
        // inside the installed root. The original path supplies the source position.
        let alias = filter_root.as_deref().and_then(|filter_root| {
            let comparison = comparable_path(path);
            relative_path(path, root, &comparison, &comparison_root).map(|relative| {
                (
                    normalize_filter_path(&filter_root.join(relative)),
                    filter_root,
                )
            })
        });
        let matches_override = |exact| {
            override_matchers
                .iter()
                .any(|(pattern, is_exact, absolute, matcher)| {
                    *is_exact == exact
                        && (matcher.matches(path, root)
                            || extension_stem_matches(path, pattern)
                            || (*absolute
                                && alias
                                    .as_ref()
                                    .is_some_and(|(path, root)| matcher.matches(path, root))))
                })
        };
        // Keep source order within both groups, including lexical order
        // within each glob and the existing order of native-only candidates.
        (
            matches_override(true) && matches_override(false),
            position.unwrap_or(sources.len()),
            position.map(|_| path.as_os_str().to_owned()),
        )
    });
}

/// Match the native extension name in addition to its relative path.
pub fn extension_stem_matches(path: &Path, pattern: &str) -> bool {
    path.file_stem().is_some_and(|stem| stem == pattern)
}

/// A skill can be selected by either its index file or its containing directory.
pub fn skill_directory(path: &Path) -> Option<&Path> {
    path.parent()
        .filter(|_| path.file_name().is_some_and(|name| name == "SKILL.md"))
}

/// Test a regular file using the native platform's executable convention.
pub fn is_native_executable(_path: &Path, metadata: &Metadata) -> bool {
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        _path.extension().is_some_and(|ext| ext == "exe")
    }
}

/// Apply native include, exclude, force-include and force-exclude precedence.
pub fn select_resource_with(filters: &[String], matches: impl Fn(&str, bool) -> bool) -> bool {
    select_resource_with_includes(filters, |pattern| matches(pattern, false), &matches)
}

/// Apply native manifest precedence with a separate matcher for positive entries.
pub fn select_resource_with_includes(
    filters: &[String],
    matches_include: impl Fn(&str) -> bool,
    matches_override: impl Fn(&str, bool) -> bool,
) -> bool {
    if filters.is_empty() {
        return false;
    }
    let mut plain = filters
        .iter()
        .filter(|filter| !filter.starts_with(['!', '+', '-']))
        .peekable();
    let mut included = plain.peek().is_none() || plain.any(|pattern| matches_include(pattern));
    if filters
        .iter()
        .filter_map(|filter| filter.strip_prefix('!'))
        .any(|pattern| matches_override(pattern, false))
    {
        included = false;
    }
    if filters
        .iter()
        .filter_map(|filter| filter.strip_prefix('+'))
        .any(|pattern| matches_override(pattern, true))
    {
        included = true;
    }
    if filters
        .iter()
        .filter_map(|filter| filter.strip_prefix('-'))
        .any(|pattern| matches_override(pattern, true))
    {
        included = false;
    }
    included
}

#[cfg(all(test, any(unix, windows)))]
mod extension_url_tests {
    use super::*;

    #[test]
    fn validates_brackets_in_positive_extension_file_urls() {
        let source = "file:///C:/pkg/extensions/a[.exe";
        let with_brace = "file:///C:/pkg/extensions/b{.exe";
        let patterns = json!({"extensions": [source, with_brace]});
        assert_eq!(
            resource_patterns(&patterns, "extensions").unwrap(),
            [source, with_brace]
        );
        assert!(resource_patterns(&json!({"prompts": [source]}), "prompts").is_err());

        for pattern in [
            "extensions/a?[.exe",
            "!file:///C:/pkg/extensions/a[.exe",
            "file:///C:/pkg/extensions/a*[.exe",
            "file:///C:/pkg/extensions/a[%2Fbad.exe",
        ] {
            let result = resource_patterns(&json!({"extensions": [pattern]}), "extensions");
            assert!(result.is_err(), "{pattern}: {result:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn file_url_escapes_distinguish_a_literal_star_from_a_glob() {
        let root = Path::new("/pkg");
        let literal = root.join("extensions/a*");
        let sibling = root.join("extensions/a1");
        let other = root.join("extensions/z");
        for (name, expected) in [
            ("a*", [&literal, &sibling, &other]),
            ("a%2A", [&literal, &other, &sibling]),
        ] {
            let mut entries = [&other, &sibling, &literal];
            let patterns = [
                format!("file:///pkg/extensions/{name}"),
                "extensions/z".into(),
                "extensions/*".into(),
            ];
            order_manifest_extensions(
                &mut entries,
                root,
                &patterns,
                false,
                || None,
                |p| p.as_path(),
            );
            assert_eq!(entries, expected, "{name}");
        }
    }

    #[test]
    fn unescaped_star_in_extension_file_url_keeps_glob_order() {
        let base = "file:///C:/pkg";
        let root = pi_rs_file_url::to_file_path(base).unwrap();
        let mut entries = ["extensions/z.exe", "extensions/a1.exe"].map(|path| root.join(path));
        let patterns = [
            format!("{base}/extensions/a*.exe"),
            "extensions/z.exe".into(),
            "extensions/*".into(),
        ];
        order_manifest_extensions(
            &mut entries,
            &root,
            &patterns,
            false,
            || None,
            PathBuf::as_path,
        );
        assert_eq!(
            entries,
            ["extensions/a1.exe", "extensions/z.exe"].map(|path| root.join(path))
        );
    }

    #[cfg(windows)]
    #[test]
    fn extension_url_comparison_keeps_the_case_of_directories_and_files() {
        let source = Path::new(r"\\server\share\pkg\extensions");
        assert!(extension_url_contains(
            Path::new(r"\\SERVER\Share\pkg\extensions\one.exe"),
            source
        ));
        for path in [
            r"\\server\Share\Pkg\extensions\one.exe",
            r"\\server\other\pkg\extensions\one.exe",
            r"\\other\share\pkg\extensions\one.exe",
            r"\\server\share\pkg\extensions-old\one.exe",
        ] {
            assert!(!extension_url_contains(Path::new(path), source));
        }
    }

    #[cfg(windows)]
    #[test]
    fn extension_file_urls_order_safe_verbatim_paths() {
        for (root, url) in [
            (r"\\?\C:\pkg", "file:///C:/pkg"),
            (r"\\?\UNC\server\share\pkg", "file://server/share/pkg"),
            (r"\\?\UNC\SERVER\Share\pkg", "file://server/share/pkg"),
        ] {
            let root = Path::new(root);
            let first = root.join(r"extensions\a[1].exe");
            let later = root.join(r"extensions\z.exe");
            let verbatim_only = root.join(r"extensions\unsafe.exe.");
            let mut entries = [later.clone(), verbatim_only.clone(), first.clone()];
            let patterns = [
                format!("{url}/extensions/a%5B1%5D.exe"),
                format!("{url}/extensions/unsafe.exe."),
                "extensions/z.exe".into(),
            ];
            order_manifest_extensions(
                &mut entries,
                root,
                &patterns,
                false,
                || None,
                PathBuf::as_path,
            );
            assert_eq!(entries, [first, later, verbatim_only], "{url}");
        }
    }
}

#[cfg(all(test, unix))]
mod scoped_tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    #[test]
    fn scoped_manifest_reads_held_directory_after_ambient_root_is_replaced() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("approved");
        let outside = fixture.path().join("outside");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::write(root.join("pi-package.json"), r#"{"version":"approved"}"#).unwrap();
        fs::write(outside.join("pi-package.json"), r#"{"version":"outside"}"#).unwrap();
        let approved = Dir::open_ambient_dir(&root, cap_std::ambient_authority()).unwrap();
        fs::rename(&root, fixture.path().join("held")).unwrap();
        symlink(&outside, &root).unwrap();

        let parsed =
            local_startup_manifest_with(&root, |name| read_scoped_manifest(&approved, &root, name))
                .unwrap();
        assert_eq!(parsed.manifest["version"], "approved");
        assert_eq!(
            local_startup_manifest(&root).unwrap().0["version"],
            "outside"
        );
    }
}
