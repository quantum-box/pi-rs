//! Native package settings filters for the CLI and SDK hosts.

use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use pi_rs::{Error, Result};

use crate::package_pattern::ResourceMatcher;
#[cfg(windows)]
use crate::package_pattern::comparable_path;

/// The location compared across installed generations of one package.
#[doc(hidden)]
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum ResourceLocation {
    WithinPackage(PathBuf),
    BuiltExecutable(std::ffi::OsString),
    External(PathBuf),
}

impl ResourceLocation {
    pub fn from_path(path: &Path, relative: Option<&Path>, extension: bool) -> Self {
        match relative {
            Some(relative) => Self::WithinPackage(relative.to_path_buf()),
            None if extension => {
                Self::BuiltExecutable(path.file_name().unwrap_or(path.as_os_str()).to_os_string())
            }
            None => Self::External(path.to_path_buf()),
        }
    }
}

/// Return candidate indices and their enabled state in CLI selection order.
/// Autoload applies include, exclude, force-include and force-exclude stages in
/// candidate order. With autoload disabled, only matching candidates are
/// returned in first-match order and the last matching pattern sets the state.
/// The caller supplies matching and any pattern validation.
pub fn states(
    paths: &[PathBuf],
    patterns: Option<&[String]>,
    autoload: bool,
    matches: impl Fn(&Path, &str, bool) -> Result<bool>,
) -> Result<Vec<(usize, bool)>> {
    Ok(votes(paths, patterns, autoload, matches)?
        .into_iter()
        .map(|(index, vote)| (index, vote.enabled))
        .collect())
}

/// A resource's effective state, with the deciding rule for a delta.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct FilterVote {
    pub enabled: bool,
    pub delta_pattern: Option<usize>,
}

#[doc(hidden)]
pub fn votes(
    paths: &[PathBuf],
    patterns: Option<&[String]>,
    autoload: bool,
    matches: impl Fn(&Path, &str, bool) -> Result<bool>,
) -> Result<Vec<(usize, FilterVote)>> {
    let default_vote = |enabled| FilterVote {
        enabled,
        delta_pattern: None,
    };
    let Some(patterns) = patterns else {
        return Ok(if autoload {
            paths
                .iter()
                .enumerate()
                .map(|(index, _)| (index, default_vote(true)))
                .collect()
        } else {
            Vec::new()
        });
    };
    if !autoload {
        let mut enabled = IndexMap::new();
        for (pattern_index, pattern) in patterns.iter().enumerate() {
            let prefix = pattern.chars().next();
            let override_pattern = matches!(prefix, Some('+' | '-' | '!'));
            let target = if override_pattern {
                &pattern[1..]
            } else {
                pattern.as_str()
            };
            // A later pattern replaces the vote while preserving the first match position.
            for (index, path) in paths.iter().enumerate() {
                if matches(path, target, matches!(prefix, Some('+' | '-')))? {
                    enabled.insert(
                        index,
                        FilterVote {
                            enabled: !matches!(prefix, Some('-' | '!')),
                            delta_pattern: Some(pattern_index),
                        },
                    );
                }
            }
        }
        return Ok(enabled.into_iter().collect());
    }
    if patterns.is_empty() {
        return Ok(paths
            .iter()
            .enumerate()
            .map(|(index, _)| (index, default_vote(false)))
            .collect());
    }
    let any = |path: &Path, prefix: Option<char>, exact: bool| -> Result<bool> {
        for pattern in patterns {
            let target = match prefix {
                Some(prefix) => match pattern.strip_prefix(prefix) {
                    Some(target) => target,
                    None => continue,
                },
                None if !pattern.starts_with(['!', '+', '-']) => pattern.as_str(),
                None => continue,
            };
            if matches(path, target, exact)? {
                return Ok(true);
            }
        }
        Ok(false)
    };
    let has_plain = patterns.iter().any(|p| !p.starts_with(['!', '+', '-']));
    let mut enabled = vec![!has_plain; paths.len()];
    if has_plain {
        for (path, enabled) in paths.iter().zip(&mut enabled) {
            *enabled = any(path, None, false)?;
        }
    }
    for (prefix, exact, current, replacement) in [
        ('!', false, true, false),
        ('+', true, false, true),
        ('-', true, true, false),
    ] {
        for (path, enabled) in paths.iter().zip(&mut enabled) {
            if *enabled == current && any(path, Some(prefix), exact)? {
                *enabled = replacement;
            }
        }
    }
    Ok(enabled
        .into_iter()
        .enumerate()
        .map(|(index, enabled)| (index, default_vote(enabled)))
        .collect())
}

#[doc(hidden)]
pub fn normalize_filter_home(home: &Path, suffix: &str) -> PathBuf {
    normalize_filter_path(&join_filter_home(home, suffix))
}

#[doc(hidden)]
pub fn join_filter_home(home: &Path, suffix: &str) -> PathBuf {
    // Node's path.join does not let a later absolute component replace home.
    let mut joined = home.as_os_str().to_owned();
    if !joined.is_empty() {
        joined.push(std::path::MAIN_SEPARATOR_STR);
    }
    #[cfg(windows)]
    let suffix = suffix.replace('/', "\\");
    joined.push(suffix);
    PathBuf::from(joined)
}

#[doc(hidden)]
pub fn normalize_filter_path(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(result.components().next_back(), Some(Component::Normal(_))) {
                    result.pop();
                } else if !result.has_root() {
                    result.push("..");
                }
            }
            component => result.push(component.as_os_str()),
        }
    }
    result
}

/// Match a settings pattern against a candidate using the host's home lookup.
/// File URL errors are reported when the pattern is evaluated.
pub fn matches_setting(
    path: &Path,
    root: &Path,
    pattern: &str,
    exact: bool,
    home: impl FnOnce() -> Option<PathBuf>,
) -> Result<bool> {
    matches_resource(path, root, pattern, exact, false, home)
}

#[doc(hidden)]
pub fn matches_resource(
    path: &Path,
    root: &Path,
    pattern: &str,
    exact: bool,
    directory_roots: bool,
    home: impl FnOnce() -> Option<PathBuf>,
) -> Result<bool> {
    let (pattern, _) = resolve_filter_pattern(pattern, exact, home)?;
    Ok(ResourceMatcher::new(&pattern, exact, directory_roots).matches(path, root))
}

/// Match a package theme, including package-relative spellings of external files.
#[doc(hidden)]
pub fn matches_package_theme(
    path: &Path,
    root: &Path,
    pattern: &str,
    exact: bool,
    directory_roots: bool,
    home: impl FnOnce() -> Option<PathBuf>,
) -> Result<bool> {
    let (pattern, _) = resolve_filter_pattern(pattern, exact, home)?;
    Ok(ResourceMatcher::new(&pattern, exact, directory_roots).matches_package_theme(path, root))
}

pub(crate) fn resolve_filter_pattern(
    pattern: &str,
    exact: bool,
    home: impl FnOnce() -> Option<PathBuf>,
) -> Result<(String, bool)> {
    // Upstream removes one leading ./ or .\ from exact overrides before
    // expanding a tilde or converting a file URL.
    let pattern = if exact {
        pattern
            .strip_prefix("./")
            .or_else(|| pattern.strip_prefix(".\\"))
            .unwrap_or(pattern)
    } else {
        pattern
    };
    #[cfg(windows)]
    let windows_pattern = crate::coding_paths::windows_shell_path(pattern);
    #[cfg(windows)]
    let pattern = windows_pattern.as_str();
    // Pi normalizes home-relative paths and file URLs before matching both
    // ordinary patterns and exact +/- overrides.
    let expanded = if pattern == "~"
        || pattern.starts_with("~/")
        || (cfg!(windows) && pattern.starts_with("~\\"))
    {
        home().map(|home| {
            if pattern == "~" {
                home
            } else {
                normalize_filter_home(&home, &pattern[2..])
            }
        })
    } else if pattern.starts_with("file://") {
        Some(pi_rs_file_url::to_file_path(pattern).map_err(Error::Config)?)
    } else {
        None
    };
    let pattern = expanded.as_deref().unwrap_or_else(|| Path::new(pattern));
    let absolute = pattern.is_absolute();
    // Match the candidate's Windows spelling without reinterpreting globs or
    // dropping a verbatim prefix that is needed to preserve path semantics.
    #[cfg(windows)]
    let pattern = if exact && absolute {
        comparable_path(pattern)
    } else {
        std::borrow::Cow::Borrowed(pattern)
    };
    Ok((pattern.to_string_lossy().replace('\\', "/"), absolute))
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn package_theme_filters_keep_relative_paths_on_the_same_volume() {
        for (root, same_volume, other_volume, absolute) in [
            (
                r"C:\package",
                r"\\?\C:\shared\theme.json",
                r"D:\shared\theme.json",
                "D:/shared/theme.json",
            ),
            (
                r"\\server\share\package",
                r"\\server\share\shared\theme.json",
                r"\\server\other\shared\theme.json",
                "//server/other/shared/theme.json",
            ),
            (
                r"C:\Work\package",
                r"\\?\c:\work\shared\theme.json",
                r"D:\work\shared\theme.json",
                "D:/work/shared/theme.json",
            ),
            (
                r"\\Server\Share\Work\package",
                r"\\?\UNC\server\share\work\shared\theme.json",
                r"\\server\other\work\shared\theme.json",
                "//server/other/work/shared/theme.json",
            ),
        ] {
            let root = Path::new(root);
            let same_volume = Path::new(same_volume);
            let other_volume = Path::new(other_volume);
            for directory_roots in [false, true] {
                let matches = |path: &Path, pattern: &str, exact| {
                    matches_package_theme(path, root, pattern, exact, directory_roots, || None)
                        .unwrap()
                };
                assert!(matches(same_volume, "../shared/theme.json", true));
                assert!(matches(same_volume, "../shared/*.json", false));
                assert!(!matches(other_volume, "../shared/theme.json", true));
                assert!(!matches(other_volume, "../shared/*.json", false));
                assert!(matches(other_volume, absolute, true));
            }
        }
    }

    #[test]
    fn package_theme_unc_filters_keep_verbatim_suffixes_relative_to_the_share() {
        let theme = Path::new(r"\\?\UNC\server\share\work\shared.\theme.json");
        for root in [
            r"\\?\UNC\SERVER\Share\Work\package",
            r"//SERVER/SHARE/Work/package",
        ] {
            let root = Path::new(root);
            let matches = |pattern, exact| {
                matches_package_theme(theme, root, pattern, exact, false, || None).unwrap()
            };
            assert!(matches("../shared./theme.json", true));
            assert!(matches("../shared./*.json", false));
            assert!(!matches("../shared/theme.json", true));
        }

        let share = Path::new(r"\\?\UNC\SERVER\Share");
        assert!(
            matches_package_theme(theme, share, "work/shared./theme.json", true, false, || {
                None
            })
            .unwrap()
        );
        let different_share = Path::new(r"\\?\UNC\SERVER\Other\Work\package");
        assert!(
            !matches_package_theme(
                theme,
                different_share,
                "../shared./theme.json",
                true,
                false,
                || None
            )
            .unwrap()
        );
    }

    #[test]
    fn exact_overrides_accept_plain_and_verbatim_unc_paths() {
        let root = Path::new(r"\\?\UNC\server\share");
        let path = root.join(r"prompts\review.md");
        let paths = std::slice::from_ref(&path);
        let matches = |path: &Path, pattern: &str, exact| {
            matches_setting(path, root, pattern, exact, || None)
        };
        for target in [
            r"\\server\share\prompts\review.md",
            path.to_str().unwrap(),
            "file://server/share/prompts/review.md",
        ] {
            let include = ["!*.md".into(), format!("+{target}")];
            assert_eq!(
                states(paths, Some(&include), true, matches).unwrap(),
                [(0, true)]
            );
            let exclude = [format!("-{target}")];
            assert_eq!(
                states(paths, Some(&exclude), true, matches).unwrap(),
                [(0, false)]
            );
        }
    }

    #[test]
    fn exclusions_keep_matching_original_verbatim_unc_globs() {
        let root = Path::new(r"\\?\UNC\server\share");
        let paths = [root.join(r"prompts\review.md")];
        let filter = ["!//[?]/UNC/server/share/prompts/*.md".to_owned()];
        assert_eq!(
            states(&paths, Some(&filter), true, |path, filter, exact| {
                matches_setting(path, root, filter, exact, || None)
            })
            .unwrap(),
            [(0, false)]
        );
    }

    #[test]
    fn exact_overrides_match_canonical_windows_drive_paths() {
        let root = Path::new(r"C:\package");
        let path = PathBuf::from(r"\\?\C:\package\prompts\review.md");
        let target = path.to_str().unwrap();
        let paths = std::slice::from_ref(&path);
        let matches = |path: &Path, pattern: &str, exact| {
            matches_setting(path, root, pattern, exact, || None)
        };
        let include = ["!*.md".into(), format!("+{target}")];
        assert_eq!(
            states(paths, Some(&include), true, matches).unwrap(),
            [(0, true)]
        );
        let exclude = [format!("-{target}")];
        assert_eq!(
            states(paths, Some(&exclude), true, matches).unwrap(),
            [(0, false)]
        );
    }
}
