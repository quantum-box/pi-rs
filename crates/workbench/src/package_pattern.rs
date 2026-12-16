//! Native package resource matching shared by the CLI and bounded SDK discovery.
use std::borrow::Cow;
use std::path::{Path, PathBuf};

use crate::package_manifest::{resource_glob, skill_directory};

/// A lexical comparison spelling. Keep the original path for filesystem access.
pub(crate) fn comparable_path(path: &Path) -> Cow<'_, Path> {
    #[cfg(windows)]
    if let Some(plain) = plain_unc_alias(path) {
        return Cow::Owned(plain);
    }
    Cow::Borrowed(dunce::simplified(path))
}

#[cfg(windows)]
fn plain_unc_alias(path: &Path) -> Option<std::path::PathBuf> {
    let unc = path.to_str()?.strip_prefix(r"\\?\UNC\")?;
    let names = unc.strip_suffix('\\').unwrap_or(unc);
    // A plain UNC path needs a server and share and must fit Win32 MAX_PATH
    // with its two leading separators and terminating NUL.
    if !names.contains('\\')
        || unc.encode_utf16().count() + 2 >= 260
        || !names.split('\\').all(safe_unc_component)
    {
        return None;
    }
    Some(std::path::PathBuf::from(format!(r"\\{unc}")))
}

#[cfg(windows)]
fn safe_unc_component(name: &str) -> bool {
    if name.is_empty()
        || name.ends_with(['.', ' '])
        || name
            .bytes()
            .any(|byte| byte < 32 || b"<>:\"/|?*".contains(&byte))
        || name.encode_utf16().count() > 255
    {
        return false;
    }
    let stem = name.split('.').next().unwrap_or(name).trim_end_matches(' ');
    let device = ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"]
        .iter()
        .any(|device| stem.eq_ignore_ascii_case(device));
    let port = stem.get(..3).is_some_and(|prefix| {
        prefix.eq_ignore_ascii_case("COM") || prefix.eq_ignore_ascii_case("LPT")
    }) && matches!(
        &stem[3..],
        "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
    );
    !device && !port
}

fn strip_resource_prefix<'a>(path: &'a Path, root: &Path) -> Option<&'a Path> {
    let relative = path.strip_prefix(root).ok()?;
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};

        // A bare verbatim UNC share has no RootDir component. Consume the
        // child's separator in its original verbatim component iterator.
        if let Some(Component::Prefix(prefix)) = root.components().next()
            && root.as_os_str() == prefix.as_os_str()
            && matches!(prefix.kind(), Prefix::VerbatimUNC(server, share) if !server.is_empty() && !share.is_empty())
        {
            let mut components = path.components();
            if components.nth(1) == Some(Component::RootDir) {
                return Some(components.as_path());
            }
        }
    }
    Some(relative)
}

pub(crate) fn relative_path<'a>(
    path: &'a Path,
    root: &Path,
    comparison: &'a Path,
    comparison_root: &Path,
) -> Option<&'a Path> {
    strip_resource_prefix(comparison, comparison_root).or_else(|| {
        // An unsafe child may need its verbatim prefix even when its root can
        // be simplified. It is still relative to the original verbatim root.
        if cfg!(windows) {
            strip_resource_prefix(path, root)
        } else {
            None
        }
    })
}

/// Order only already selected candidates. A Windows network authority and
/// share can differ in case, while individual directories can be case-sensitive.
/// Both operands have already passed through comparable_path.
pub(crate) fn extension_url_contains(path: &Path, source: &Path) -> bool {
    if path.starts_with(source) {
        return true;
    }
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};

        let mut path = path.components();
        let mut source = source.components();
        if let (Some(Component::Prefix(a)), Some(Component::Prefix(b))) =
            (path.next(), source.next())
            && let (Prefix::UNC(host, share), Prefix::UNC(other_host, other_share)) =
                (a.kind(), b.kind())
        {
            return windows_path_component_eq(host, other_host)
                && windows_path_component_eq(share, other_share)
                && path.as_path().starts_with(source.as_path());
        }
    }
    false
}

/// Strip a theme path prefix lexically, using Windows ordinal case comparison
/// on Windows. Preserve the spelling of the remaining path components.
#[doc(hidden)]
pub fn strip_theme_prefix<'a>(path: &'a Path, root: &Path) -> Option<&'a Path> {
    if let Some(relative) = strip_resource_prefix(path, root) {
        return Some(relative);
    }
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};

        let mut components = path.components();
        let mut root_components = root.components();
        while let Some(expected) = root_components.next() {
            let actual = components.next()?;
            let equal = match (actual, expected) {
                (Component::Prefix(left), Component::Prefix(right)) => {
                    match (left.kind(), right.kind()) {
                        (
                            Prefix::UNC(left_server, left_share)
                            | Prefix::VerbatimUNC(left_server, left_share),
                            Prefix::UNC(right_server, right_share)
                            | Prefix::VerbatimUNC(right_server, right_share),
                        ) => {
                            // A bare verbatim UNC share can omit the root separator.
                            if components.clone().next() == Some(Component::RootDir) {
                                components.next();
                            }
                            if root_components.clone().next() == Some(Component::RootDir) {
                                root_components.next();
                            }
                            windows_path_component_eq(left_server, right_server)
                                && windows_path_component_eq(left_share, right_share)
                        }
                        (
                            Prefix::Disk(left) | Prefix::VerbatimDisk(left),
                            Prefix::Disk(right) | Prefix::VerbatimDisk(right),
                        ) => left.eq_ignore_ascii_case(&right),
                        _ => actual == expected,
                    }
                }
                (Component::Normal(left), Component::Normal(right)) => {
                    windows_path_component_eq(left, right)
                }
                _ => actual == expected,
            };
            if !equal {
                return None;
            }
        }
        Some(components.as_path())
    }
    #[cfg(not(windows))]
    None
}

#[cfg(windows)]
fn windows_path_component_eq(left: &std::ffi::OsStr, right: &std::ffi::OsStr) -> bool {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Globalization::{CSTR_EQUAL, CompareStringOrdinal};

    if left == right {
        return true;
    }
    let left: Vec<_> = left.encode_wide().collect();
    let right: Vec<_> = right.encode_wide().collect();
    let (Ok(left_len), Ok(right_len)) = (i32::try_from(left.len()), i32::try_from(right.len()))
    else {
        return false;
    };
    // SAFETY: Each pointer is valid for its specified number of UTF-16 units.
    (unsafe { CompareStringOrdinal(left.as_ptr(), left_len, right.as_ptr(), right_len, 1) })
        == CSTR_EQUAL
}

// An external file has a relative spelling only if both paths share a
// filesystem root. Stop at the drive or share boundary on Windows.
fn external_relative_path(path: &Path, root: &Path) -> Option<PathBuf> {
    if !path.is_absolute() || !root.is_absolute() {
        return None;
    }
    root.ancestors()
        .take_while(|ancestor| ancestor.is_absolute())
        .enumerate()
        .find_map(|(levels, ancestor)| {
            let suffix = strip_theme_prefix(path, ancestor)?;
            let parents: PathBuf = std::iter::repeat_n("..", levels).collect();
            Some(parents.join(suffix))
        })
}

/// A native resource pattern after the caller has resolved its path syntax.
/// Matching is lexical and performs no filesystem or environment lookups.
pub struct ResourceMatcher<'a> {
    pattern: &'a str,
    exact: bool,
    directory_roots: bool,
    negated: bool,
    glob: Option<globset::GlobMatcher>,
    positive_extglob: Option<regex::Regex>,
    negative_extglob: Option<fancy_regex::Regex>,
    subtree: Option<String>,
}

impl<'a> ResourceMatcher<'a> {
    pub fn new(pattern: &'a str, exact: bool, directory_roots: bool) -> Self {
        let disabled = exact || (!directory_roots && pattern.starts_with('#'));
        let (pattern, negated) = if !exact && !directory_roots {
            let target = pattern.trim_start_matches('!');
            (target, (pattern.len() - target.len()) % 2 == 1)
        } else {
            (pattern, false)
        };
        let pattern = if exact {
            pattern
        } else {
            pattern.trim_start_matches("./")
        };
        Self {
            pattern,
            exact,
            directory_roots,
            negated,
            glob: (!disabled)
                .then(|| {
                    resource_glob(pattern, !directory_roots)
                        .ok()
                        .map(|glob| glob.compile_matcher())
                })
                .flatten(),
            positive_extglob: (!disabled)
                .then(|| extglob_regex(pattern).flatten())
                .flatten(),
            negative_extglob: (!disabled && !directory_roots)
                .then(|| negative_extglob_regex(pattern))
                .flatten(),
            subtree: (!exact && directory_roots && !pattern.contains(['*', '?', '[', '{']))
                .then(|| format!("{pattern}/")),
        }
    }

    pub fn matches(&self, path: &Path, root: &Path) -> bool {
        self.matches_path(path, root, false)
    }

    pub(crate) fn matches_package_theme(&self, path: &Path, root: &Path) -> bool {
        self.matches_path(path, root, true)
    }

    fn matches_path(&self, path: &Path, root: &Path, allow_external_relative: bool) -> bool {
        let comparison = comparable_path(path);
        let comparison_root = comparable_path(root);
        let normalize = |path: &Path| path.to_string_lossy().replace('\\', "/");
        let inside = relative_path(path, root, &comparison, &comparison_root).or_else(|| {
            if allow_external_relative && cfg!(windows) {
                strip_theme_prefix(path, root)
            } else {
                None
            }
        });
        let relative = inside.map(Cow::Borrowed).or_else(|| {
            if !allow_external_relative {
                return None;
            }
            external_relative_path(path, root).map(Cow::Owned)
        });
        let mut candidates = vec![
            comparison.as_ref(),
            relative.as_deref().unwrap_or(&comparison),
        ];
        let skill_parent = skill_directory(&comparison);
        if let Some(parent) = skill_parent {
            let original_parent = skill_directory(path).unwrap_or(parent);
            candidates.push(parent);
            candidates.push(
                relative_path(original_parent, root, parent, &comparison_root).unwrap_or(parent),
            );
        }
        if self.exact {
            return candidates.into_iter().any(|candidate| {
                (!cfg!(windows) || candidate.to_str().is_some())
                    && normalize(candidate) == self.pattern
            });
        }
        // Existing absolute globs can refer to the original verbatim UNC
        // spelling. Exact overrides normalize the pattern and use one key.
        if matches!(comparison, Cow::Owned(_)) {
            candidates.push(path);
            candidates.extend(skill_directory(path));
        }
        let external = allow_external_relative && inside.is_none();
        let mut candidates = candidates.into_iter().map(normalize).chain(
            skill_parent
                .and_then(Path::file_name)
                .into_iter()
                .chain(comparison.file_name())
                .map(|name| name.to_string_lossy().into_owned()),
        );
        if external {
            return self.matches_external_candidates(candidates);
        }
        candidates.any(|candidate| self.matches_candidate(&candidate))
    }

    /// Match a package-relative prompt source using the path glob only.
    pub fn matches_relative_glob(&self, path: &Path, root: &Path) -> bool {
        let comparison = comparable_path(path);
        let comparison_root = comparable_path(root);
        relative_path(path, root, &comparison, &comparison_root).is_some_and(|relative| {
            self.glob
                .as_ref()
                .is_some_and(|glob| glob.is_match(relative))
        })
    }

    fn matches_external_candidates(&self, candidates: impl Iterator<Item = String>) -> bool {
        if self.glob.is_none() {
            return false;
        }
        let pattern = protect_dollar_braces(self.pattern);
        let variants = expand_braces(&pattern, true);
        candidates.into_iter().any(|candidate| {
            let matched = if let Some(variants) = &variants {
                variants
                    .iter()
                    .any(|variant| matches_external_segments(&candidate, variant, false))
            } else {
                matches_external_segments(&candidate, &pattern, true)
            };
            self.accepts_candidate(&candidate, matched)
        })
    }

    fn matches_translated_extglob(&self, candidate: &str) -> Option<bool> {
        if !candidate.is_ascii() {
            return None;
        }
        if candidate.split('/').any(|part| part.starts_with('.')) {
            if self.positive_extglob.is_none()
                || candidate.split('/').any(|part| matches!(part, "." | ".."))
            {
                return None;
            }
            let regex = hidden_extglob_regex(self.pattern)?;
            let mut marked = String::with_capacity(candidate.len());
            for part in candidate.split_inclusive('/') {
                if let Some(tail) = part.strip_prefix('.') {
                    marked.push('\0');
                    marked.push_str(tail);
                } else {
                    marked.push_str(part);
                }
            }
            return regex.is_match(&marked).ok();
        }
        if let Some(regex) = &self.negative_extglob {
            regex.is_match(candidate).ok()
        } else {
            self.positive_extglob
                .as_ref()
                .map(|regex| regex.is_match(candidate))
        }
    }

    fn matches_candidate(&self, candidate: &str) -> bool {
        if let Some(matched) = self.matches_translated_extglob(candidate) {
            return matched != self.negated;
        }
        let Some(glob) = &self.glob else {
            return false;
        };
        let external_relative = candidate.starts_with("../");
        let matched = if external_relative && self.pattern.contains('{') {
            matches_hidden_filter_segments(candidate, self.pattern)
        } else {
            glob.is_match(candidate)
                && ((self.directory_roots && !external_relative)
                    || matches_hidden_filter_segments(candidate, self.pattern))
        };
        self.accepts_candidate(candidate, matched)
    }

    fn accepts_candidate(&self, candidate: &str, matched: bool) -> bool {
        matched != self.negated
            || self
                .subtree
                .as_ref()
                .is_some_and(|prefix| candidate.starts_with(prefix))
    }
}

pub fn has_path_glob(pattern: &str) -> bool {
    pattern.contains(['*', '?', '[', '{'])
}

pub fn has_extglob(pattern: &str) -> bool {
    pattern
        .as_bytes()
        .windows(2)
        .any(|w| matches!(w[0], b'@' | b'?' | b'*' | b'+' | b'!') && w[1] == b'(')
}

/// Punctuation in a theme manifest source is literal unless it has * or ?.
/// Ordinary names retain the native package directory and basename rules.
#[doc(hidden)]
pub fn is_literal_theme_source(pattern: &str) -> bool {
    !pattern.starts_with(['!', '+', '-'])
        && !pattern.contains(['*', '?'])
        && (pattern.contains(['[', ']', '{', '}']) || has_extglob(pattern))
}

// Minimatch requires a leading dot in the pattern segment that matches a
// hidden component. A globstar can skip zero segments or consume visible ones.
fn matches_hidden_filter_segments(candidate: &str, pattern: &str) -> bool {
    if !candidate.split('/').any(|segment| segment.starts_with('.')) {
        return true;
    }
    let external_relative = candidate.starts_with("../");
    if pattern.contains('{') {
        if let Some(variants) = expand_braces(pattern, external_relative) {
            return variants
                .iter()
                .any(|variant| matches_hidden_filter_segments(candidate, variant));
        }
        if !external_relative {
            return true;
        }
    }
    let components: Vec<_> = candidate.split('/').collect();
    matches_filter_segments(&components, pattern.split('/'), false, external_relative)
}

fn split_external_path(path: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    if path.starts_with('/') {
        parts.push("");
        if cfg!(windows) && path.starts_with("//") {
            parts.push("");
        }
    }
    parts.extend(path.split('/').filter(|part| !part.is_empty()));
    if parts.is_empty() || (path.ends_with('/') && !path.trim_matches('/').is_empty()) {
        parts.push("");
    }
    parts
}

fn matches_external_segments(candidate: &str, pattern: &str, expand_segments: bool) -> bool {
    let parts = split_external_path(pattern);
    let pattern_root = external_windows_root(&parts);
    let root_len = pattern_root.as_ref().map_or(0, |root| root.end);
    let mut normalized = Vec::with_capacity(parts.len());
    for segment in parts {
        let previous = normalized.last().copied();
        if segment == "**" && previous == Some("**") {
            continue;
        }
        // Minimatch reduces literal /.. after expansion, including wildcard
        // predecessors, but keeps leading parents and those after . or **.
        if segment == ".."
            && previous.is_some_and(|part: &str| !matches!(part, "" | "." | ".." | "**"))
            && normalized.len() > root_len
        {
            normalized.pop();
        } else {
            normalized.push(segment);
        }
    }
    let components = split_external_path(candidate);
    let patterns = normalized.into_iter();
    if let (Some(pattern_root), Some(candidate_root)) =
        (pattern_root, external_windows_root(&components))
    {
        // Minimatch compares the drive or host/share without case and accepts
        // the corresponding Win32 and verbatim spellings of the same root.
        let candidate_start = candidate_root.end;
        let root_matches = pattern_root.len() == candidate_root.len()
            && patterns.as_slice()[pattern_root]
                .iter()
                .zip(&components[candidate_root])
                .all(|(pattern, candidate)| pattern.to_lowercase() == candidate.to_lowercase());
        return root_matches
            && matches_filter_segments(
                &components[candidate_start..],
                patterns.skip(root_len),
                true,
                expand_segments,
            );
    }
    matches_filter_segments(&components, patterns, true, expand_segments)
}

fn external_windows_root(parts: &[&str]) -> Option<std::ops::Range<usize>> {
    if !cfg!(windows) {
        return None;
    }
    let is_drive =
        |part: &str| matches!(part.as_bytes(), [letter, b':'] if letter.is_ascii_alphabetic());
    let literal_unc = |server: &str, share: &str| {
        [server, share]
            .iter()
            .all(|part| !part.is_empty() && !has_path_glob(part) && !has_extglob(part))
    };
    match parts {
        ["", "", "?", drive, ..] if is_drive(drive) => Some(3..4),
        ["", "", "?", unc, server, share, ..]
            if unc.eq_ignore_ascii_case("UNC") && literal_unc(server, share) =>
        {
            Some(4..6)
        }
        ["", "", server, share, ..] if literal_unc(server, share) => Some(2..4),
        [drive, ..] if is_drive(drive) => Some(0..1),
        _ => None,
    }
}

fn matches_filter_segments<'a>(
    components: &[&str],
    patterns: impl Iterator<Item = &'a str>,
    external: bool,
    expand_segments: bool,
) -> bool {
    let mut matched = vec![false; components.len() + 1];
    matched[0] = true;
    let mut patterns = patterns.peekable();
    while let Some(segment) = patterns.next() {
        if segment == "**" {
            // A terminal globstar in minimatch needs a remaining path portion.
            if external && patterns.peek().is_none() {
                matched[components.len()] = false;
            }
            for (index, component) in components.iter().enumerate() {
                matched[index + 1] |= matched[index] && !component.starts_with('.');
            }
            continue;
        }
        // When the full expansion exceeds a bound, a segment can still have
        // simple alternatives. Keep the dot and parent checks with each one.
        let expanded = (expand_segments && segment.contains('{'))
            .then(|| expand_braces(segment, true))
            .flatten();
        let alternatives = expanded.as_deref().map_or_else(
            || vec![segment],
            |variants| variants.iter().map(String::as_str).collect(),
        );
        let matchers = alternatives
            .into_iter()
            .filter_map(|part| {
                let matcher = SegmentMatcher::new(part, external)?;
                let dot = part.starts_with('.')
                    || (part.starts_with("[.]") && (!external || is_literal_segment(part)));
                let parent =
                    part == ".." || (external && matches!(part, ".[.]" | "[.]." | "[.][.]"));
                Some((part, parent, dot, matcher))
            })
            .collect::<Vec<_>>();
        for (index, component) in components.iter().enumerate().rev() {
            matched[index + 1] = matched[index]
                && matchers.iter().any(|(part, parent, dot, matcher)| {
                    if external && component.is_empty() {
                        part.is_empty()
                    } else {
                        matcher.matches(component, *parent, *dot)
                    }
                });
        }
        matched[0] = false;
        if !matched.iter().any(|&value| value) {
            return false;
        }
    }
    matched[components.len()]
}

enum SegmentMatcher {
    Glob(globset::GlobMatcher),
    PositiveExtglob {
        visible: regex::Regex,
        hidden: Option<fancy_regex::Regex>,
        dots: Option<regex::Regex>,
    },
    NegativeExtglob(fancy_regex::Regex),
}

impl SegmentMatcher {
    fn new(pattern: &str, external: bool) -> Option<Self> {
        if external && has_extglob(pattern) {
            if let Some(visible) = extglob_regex(pattern).flatten() {
                let hidden = hidden_extglob_regex(pattern);
                // For "." and "..", wildcards are disallowed at every position.
                let dots = extglob_expression(pattern, [r"\x00", r"\x00", r"\."])
                    .and_then(|expression| regex::Regex::new(&expression).ok());
                return Some(Self::PositiveExtglob {
                    visible,
                    hidden,
                    dots,
                });
            }
            if let Some(regex) = negative_extglob_regex(pattern) {
                return Some(Self::NegativeExtglob(regex));
            }
        }
        let glob = if external {
            external_segment_glob(pattern)
        } else {
            resource_glob(pattern, true)
        }
        .ok()?;
        Some(Self::Glob(glob.compile_matcher()))
    }

    fn matches(&self, component: &str, parent: bool, dot: bool) -> bool {
        match self {
            Self::Glob(glob) => {
                if component == ".." {
                    parent
                } else {
                    (dot || !component.starts_with('.')) && glob.is_match(component)
                }
            }
            Self::PositiveExtglob {
                visible,
                hidden,
                dots,
            } => {
                if matches!(component, "." | "..") {
                    return dots.as_ref().is_some_and(|regex| regex.is_match(component));
                }
                if let Some(tail) = component.strip_prefix('.') {
                    return hidden.as_ref().is_some_and(|regex| {
                        regex.is_match(&format!("\0{tail}")).unwrap_or(false)
                    });
                }
                visible.is_match(component)
            }
            Self::NegativeExtglob(regex) => {
                component != ".."
                    && (dot || !component.starts_with('.'))
                    && regex.is_match(component).unwrap_or(false)
            }
        }
    }
}

// A marked leading dot requires a literal dot in the matching branch.
// A wildcard cannot consume it or skip it with a zero-length match.
fn hidden_extglob_regex(pattern: &str) -> Option<fancy_regex::Regex> {
    let expression = extglob_expression(pattern, [r"(?!\x00)[^/\x00]*", r"[^/\x00]", r"[.\x00]"])?;
    bounded_segment_regex(&expression)
}

fn bounded_segment_regex(expression: &str) -> Option<fancy_regex::Regex> {
    fancy_regex::RegexBuilder::new(expression)
        .backtrack_limit(NEGATIVE_BACKTRACK_LIMIT)
        .delegate_size_limit(1024 * 1024)
        .delegate_dfa_size_limit(1024 * 1024)
        .build()
        .ok()
}

// brace-expansion preserves a balanced group immediately after a dollar.
// Quote its delimiters before expanding surrounding groups. Its other glob
// syntax (such as '*' or a character class) still belongs to the matcher.
fn protect_dollar_braces(pattern: &str) -> Cow<'_, str> {
    if !pattern.contains("${") {
        return Cow::Borrowed(pattern);
    }
    let mut protected = String::with_capacity(pattern.len());
    let mut rest = pattern;
    while let Some(dollar) = rest.find("${") {
        let start = dollar + 1;
        let mut depth = 0;
        let end = rest[start..].char_indices().find_map(|(offset, ch)| {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(start + offset + 1);
                    }
                }
                _ => {}
            }
            None
        });
        let Some(end) = end else {
            break;
        };
        protected.push_str(&rest[..start]);
        for ch in rest[start..end].chars() {
            if matches!(ch, '{' | '}' | ',') {
                protected.push('\\');
            }
            protected.push(ch);
        }
        rest = &rest[end..];
    }
    protected.push_str(rest);
    Cow::Owned(protected)
}

fn split_glob_class(pattern: &str) -> Option<(&str, &str)> {
    let body = pattern.strip_prefix('[')?;
    let items = body.strip_prefix(['!', '^']).unwrap_or(body);
    let first = items.chars().next()?.len_utf8();
    let close = body.len() - items.len() + first + items[first..].find(']')?;
    Some((&body[..close], &body[close + 1..]))
}

fn is_literal_segment(mut pattern: &str) -> bool {
    // Minimatch can parse a singleton class as a literal character when the
    // whole segment is literal. In a glob such as [.]sh*, the class is magic
    // and cannot opt in to matching a hidden path.
    if has_extglob(pattern) {
        return false;
    }
    while let Some(ch) = pattern.chars().next() {
        let tail = &pattern[ch.len_utf8()..];
        match ch {
            '*' | '?' | '{' | '}' => return false,
            '[' => {
                if let Some((body, rest)) = split_glob_class(pattern) {
                    if body.starts_with(['!', '^']) || body.chars().count() != 1 {
                        return false;
                    }
                    pattern = rest;
                    continue;
                }
            }
            '\\' => {
                pattern = tail
                    .chars()
                    .next()
                    .map_or(tail, |escaped| &tail[escaped.len_utf8()..]);
                continue;
            }
            _ => {}
        }
        pattern = tail;
    }
    true
}

fn external_segment_glob(pattern: &str) -> Result<globset::Glob, globset::Error> {
    if !pattern.contains('\\') {
        return resource_glob(pattern, true);
    }
    // globset treats backslashes inside a class as class members. Remove the
    // protection there, where braces and commas already have literal meaning.
    let mut glob = String::with_capacity(pattern.len());
    let mut rest = pattern;
    while let Some(open) = rest.find('[') {
        let Some((_, tail)) = split_glob_class(&rest[open..]) else {
            break;
        };
        glob.push_str(&rest[..open]);
        glob.extend(
            rest[open..rest.len() - tail.len()]
                .chars()
                .filter(|&ch| ch != '\\'),
        );
        rest = tail;
    }
    glob.push_str(rest);
    globset::GlobBuilder::new(&glob)
        .literal_separator(true)
        .backslash_escape(true)
        .allow_unclosed_class(true)
        .build()
}

pub const MAX_EXTGLOB_PATTERN: usize = 1024;
pub const MAX_EXTGLOB_DEPTH: usize = 16;
pub const NEGATIVE_BACKTRACK_LIMIT: usize = 2_000;
const MAX_BRACE_VARIANTS: usize = 128;
const MAX_BRACE_PATTERN_BYTES: usize = 65_536;
const MAX_BRACE_INPUT: usize = 4_096;
pub const MAX_BRACE_DEPTH: usize = 16;

// Expand only syntax whose Node semantics we can establish. Bounds apply to
// the whole expansion, before any filesystem traversal or matcher compilation.
pub fn expand_diagnostic_braces(pattern: &str) -> Option<Vec<String>> {
    expand_braces(pattern, false)
}

fn expand_braces(pattern: &str, allow_empty: bool) -> Option<Vec<String>> {
    fn expand(
        pattern: &str,
        depth: usize,
        out: &mut Vec<String>,
        bytes: &mut usize,
        allow_empty: bool,
    ) -> Option<()> {
        if depth > MAX_BRACE_DEPTH || pattern.len() > MAX_BRACE_INPUT {
            return None;
        }
        let mut escaped = false;
        let mut delimiters = pattern.char_indices().filter(|&(_, ch)| {
            if std::mem::take(&mut escaped) {
                return false;
            }
            escaped = allow_empty && ch == '\\';
            !escaped && matches!(ch, '{' | '}' | ',')
        });
        let first_brace = delimiters.by_ref().find(|&(_, ch)| ch != ',');
        let Some((start, '{')) = first_brace else {
            if first_brace.is_some() || out.len() >= MAX_BRACE_VARIANTS {
                return None;
            }
            *bytes = bytes.checked_add(pattern.len())?;
            if *bytes > MAX_BRACE_PATTERN_BYTES {
                return None;
            }
            out.push(pattern.to_owned());
            return Some(());
        };
        let mut level = 1usize;
        let mut end = None;
        let mut separators = Vec::new();
        for (i, ch) in delimiters {
            match ch {
                '{' => {
                    level += 1;
                    if level > MAX_BRACE_DEPTH {
                        return None;
                    }
                }
                '}' => {
                    level = level.checked_sub(1)?;
                    if level == 0 {
                        end = Some(i);
                        break;
                    }
                }
                ',' if level == 1 => separators.push(i),
                _ => {}
            }
        }
        let end = end?;
        let body = &pattern[start + 1..end];
        let mut alternatives = Vec::new();
        if !separators.is_empty() {
            let mut begin = start + 1;
            for stop in separators.into_iter().chain(std::iter::once(end)) {
                let part = &pattern[begin..stop];
                if !allow_empty && part.is_empty() {
                    return None;
                }
                alternatives.push(part.to_owned());
                begin = stop + 1;
            }
        } else {
            let parts: Vec<_> = body.split("..").collect();
            if !(2..=3).contains(&parts.len()) {
                return None;
            }
            let numeric = |s: &str| {
                !s.is_empty()
                    && s.trim_start_matches('-')
                        .bytes()
                        .all(|b| b.is_ascii_digit())
                    && s != "-"
                    && !s.starts_with("--")
            };
            let step = if parts.len() == 3 {
                if !numeric(parts[2]) {
                    return None;
                }
                parts[2].parse::<i64>().ok()?.checked_abs()?.max(1)
            } else {
                1
            };
            let (first, last, width, alphabetic) = if numeric(parts[0]) && numeric(parts[1]) {
                let padded = parts.iter().any(|s| {
                    let digits = s.strip_prefix('-').unwrap_or(s);
                    digits.len() > 1 && digits.starts_with('0')
                });
                (
                    parts[0].parse::<i64>().ok()?,
                    parts[1].parse::<i64>().ok()?,
                    if padded {
                        parts[0].len().max(parts[1].len())
                    } else {
                        0
                    },
                    false,
                )
            } else if parts[0].len() == 1
                && parts[1].len() == 1
                && ((parts[0].as_bytes()[0].is_ascii_lowercase()
                    && parts[1].as_bytes()[0].is_ascii_lowercase())
                    || (parts[0].as_bytes()[0].is_ascii_uppercase()
                        && parts[1].as_bytes()[0].is_ascii_uppercase()))
            {
                (
                    parts[0].as_bytes()[0] as i64,
                    parts[1].as_bytes()[0] as i64,
                    0,
                    true,
                )
            } else {
                return None;
            };
            // JavaScript range expansion uses Number; do not infer results
            // outside its exact integer range.
            if [first, last, step]
                .iter()
                .any(|n| i128::from(*n).abs() > 9_007_199_254_740_991)
            {
                return None;
            }
            let distance = (i128::from(last) - i128::from(first)).unsigned_abs();
            if distance / step as u128 + 1 > MAX_BRACE_VARIANTS as u128 {
                return None;
            }
            let mut value = first;
            loop {
                alternatives.push(if alphabetic {
                    char::from(value as u8).to_string()
                } else if width > 0 {
                    if value < 0 {
                        format!("-{:0width$}", value.unsigned_abs(), width = width - 1)
                    } else {
                        format!("{value:0width$}")
                    }
                } else {
                    value.to_string()
                });
                let Some(next) = (if first <= last {
                    value.checked_add(step)
                } else {
                    value.checked_sub(step)
                }) else {
                    break;
                };
                if (first <= last && next > last) || (first > last && next < last) {
                    break;
                }
                value = next;
            }
        }
        for alternative in alternatives {
            expand(
                &format!(
                    "{}{}{}",
                    &pattern[..start],
                    alternative,
                    &pattern[end + 1..]
                ),
                depth + 1,
                out,
                bytes,
                allow_empty,
            )?;
        }
        Some(())
    }
    if !allow_empty && (pattern.contains(['[', ']']) || has_extglob(pattern)) {
        return None;
    }
    let mut out = Vec::new();
    let mut bytes = 0;
    expand(pattern, 0, &mut out, &mut bytes, allow_empty)?;
    Some(out)
}

#[cfg(test)]
#[test]
fn external_brace_expansion_retains_its_limits() {
    let within_limit = format!("${{literal,}}{}", "{a,b}".repeat(7));
    let protected = protect_dollar_braces(&within_limit);
    assert_eq!(expand_braces(&protected, true).unwrap().len(), 128);
    assert!(expand_braces(&("{a,b}".repeat(8)), true).is_none());
    assert!(expand_braces("{1..129}", true).is_none());
    let wide = format!("{}{}", "a".repeat(1000), "{a,b}".repeat(7));
    assert!(expand_braces(&wide, true).is_none());
}

#[cfg(test)]
#[test]
fn package_local_theme_keeps_the_existing_filter_rules() {
    let root = Path::new("package");
    let theme = root.join("themes/.hidden/theme.json");
    let pattern = "themes/*/[t]heme.json";
    assert!(ResourceMatcher::new(pattern, false, true).matches_package_theme(&theme, root));
    assert!(!ResourceMatcher::new(pattern, false, false).matches_package_theme(&theme, root));
}

#[cfg(test)]
#[test]
fn positive_extglob_filters_require_an_explicit_dot_per_hidden_component() {
    let root = Path::new("package");
    for (pattern, candidate, expected) in [
        ("bin/.@(restored|other)", "bin/.restored", true),
        ("bin/.@(restored|other)", "bin/.other", true),
        ("bin/.@(restored|other)", "bin/.hidden", false),
        ("bin/@(.restored|*)", "bin/.restored", true),
        ("bin/@(.other|*)", "bin/.restored", false),
        ("bin/@(*.restored|other)", "bin/.restored", false),
        ("bin/@(*|other)", "bin/visible", true),
        (".bin/.@(restored|other)", ".bin/.restored", true),
        ("*/.@(restored|other)", ".bin/.restored", false),
    ] {
        for directory_roots in [false, true] {
            let matcher = ResourceMatcher::new(pattern, false, directory_roots);
            assert_eq!(
                matcher.matches(&root.join(candidate), root),
                expected,
                "{pattern} against {candidate} with directory_roots={directory_roots}"
            );
        }
    }
}

// One top-level negation with literal alternatives and a simple component
// suffix. Anything more complex must keep using the diagnostic fallback.
pub fn negative_extglob_regex(pattern: &str) -> Option<fancy_regex::Regex> {
    if pattern.len() > MAX_EXTGLOB_PATTERN
        || !pattern.is_ascii()
        || pattern.contains(['[', ']', '{', '}'])
        || pattern.contains("**")
    {
        return None;
    }
    let start = pattern.find("!(")?;
    if has_extglob(&pattern[..start]) {
        return None;
    }
    let end = start + 2 + pattern[start + 2..].find(')')?;
    let alternatives = &pattern[start + 2..end];
    if alternatives.split('|').any(|s| {
        s.is_empty()
            || !s
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    }) {
        return None;
    }
    let after = &pattern[end + 1..];
    if has_extglob(after) || after.contains(['(', ')', '|']) {
        return None;
    }
    let suffix_end = after.find('/').unwrap_or(after.len());
    let (suffix, rest) = after.split_at(suffix_end);
    // Node's minimatch handles a terminal wildcard after !() differently
    // from the suffix-aware lookahead below (including an empty match).
    if suffix.ends_with(['*', '?']) {
        return None;
    }
    fn simple(pattern: &str) -> Option<String> {
        let mut result = String::new();
        for c in pattern.chars() {
            match c {
                '*' => result.push_str("[^/]*?"),
                '?' => result.push_str("[^/]"),
                '(' | ')' | '|' => return None,
                _ => result.push_str(&regex::escape(&c.to_string())),
            }
        }
        Some(result)
    }
    let prefix = simple(&pattern[..start])?;
    let suffix = simple(suffix)?;
    let rest = simple(rest)?;
    let alternatives = alternatives
        .split('|')
        .map(regex::escape)
        .collect::<Vec<_>>()
        .join("|");
    let expression =
        format!(r"\A{prefix}(?!(?:{alternatives}){suffix}(?:/|\z))[^/]*?{suffix}{rest}\z");
    bounded_segment_regex(&expression)
}

// This deliberately supports a bounded subset. In particular negated extglobs,
// classes, braces and globstars require Node-specific semantics; falling back
// is preferable to reporting a partial or incorrectly empty candidate set.
pub fn extglob_regex(pattern: &str) -> Option<Option<regex::Regex>> {
    if !has_extglob(pattern) {
        return Some(None);
    }
    let expression = extglob_expression(pattern, [r"[^/]*", r"[^/]", r"\."])?;
    let regex = regex::RegexBuilder::new(&expression)
        .size_limit(1024 * 1024)
        .build()
        .ok()?;
    Some(Some(regex))
}

fn extglob_expression(pattern: &str, syntax: [&str; 3]) -> Option<String> {
    let bytes = pattern.as_bytes();
    if bytes.len() > MAX_EXTGLOB_PATTERN
        || !pattern.is_ascii()
        || pattern.contains(['[', ']', '{', '}'])
        || pattern.contains("**")
    {
        return None;
    }
    fn sequence(bytes: &[u8], pos: &mut usize, depth: usize, syntax: [&str; 3]) -> Option<String> {
        let [star, any, dot] = syntax;
        if depth > MAX_EXTGLOB_DEPTH {
            return None;
        }
        let mut out = String::new();
        while *pos < bytes.len() {
            let ch = bytes[*pos];
            if depth > 0 && matches!(ch, b'|' | b')') {
                break;
            }
            if matches!(ch, b'@' | b'?' | b'*' | b'+' | b'!') && bytes.get(*pos + 1) == Some(&b'(')
            {
                if ch == b'!' {
                    return None;
                }
                *pos += 2;
                let mut alternatives = Vec::new();
                loop {
                    alternatives.push(sequence(bytes, pos, depth + 1, syntax)?);
                    match bytes.get(*pos) {
                        Some(b'|') => *pos += 1,
                        Some(b')') => {
                            *pos += 1;
                            break;
                        }
                        _ => return None,
                    }
                }
                let quantifier = match ch {
                    b'@' => "",
                    b'?' => "?",
                    b'*' => "*",
                    b'+' => "+",
                    _ => return None,
                };
                out.push_str(&format!("(?:{}){quantifier}", alternatives.join("|")));
            } else {
                // Bare parentheses inside an extglob are parsed differently by
                // Node's matcher; do not infer a partial interpretation.
                if depth > 0 && ch == b'(' {
                    return None;
                }
                *pos += 1;
                match ch {
                    b'*' => out.push_str(star),
                    b'?' => out.push_str(any),
                    b'.' => out.push_str(dot),
                    b'/' if depth > 0 => return None,
                    _ => out.push_str(&regex::escape(&(ch as char).to_string())),
                }
            }
        }
        Some(out)
    }
    let mut pos = 0;
    let expression = sequence(bytes, &mut pos, 0, syntax)?;
    (pos == bytes.len()).then(|| format!("\\A{expression}\\z"))
}

#[cfg(all(test, windows))]
mod unc_tests {
    use super::*;
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;
    use std::path::PathBuf;

    #[test]
    fn safe_unc_aliases_match_absolute_and_relative_candidates() {
        let root = Path::new(r"\\server\share");
        let verbatim_root = Path::new(r"\\?\UNC\server\share");
        let path = verbatim_root.join(r"prompts\review.md");
        assert_eq!(
            comparable_path(&path),
            root.join(r"prompts\review.md").as_path()
        );
        assert!(
            ResourceMatcher::new("//server/share/prompts/review.md", true, false)
                .matches(&path, root)
        );
        let glob = ResourceMatcher::new("prompts/*.md", false, true);
        assert!(glob.matches_relative_glob(&path, root));
        assert!(glob.matches_relative_glob(&root.join(r"prompts\review.md"), verbatim_root));
    }

    #[test]
    fn external_theme_extglobs_compare_windows_roots_separately() {
        let root = Path::new(r"C:\package");
        let theme = Path::new(r"D:\shared\one.json");
        let matches = |pattern| {
            ResourceMatcher::new(pattern, false, false).matches_package_theme(theme, root)
        };
        assert!(matches("d:/shared/@(one|two).json"));
        assert!(matches("//?/d:/shared/@(one|two).json"));
        assert!(!matches("C:/shared/@(one|two).json"));
        assert!(!matches("../shared/@(one|two).json"));

        let share_root = Path::new(r"\\host\share\package");
        let shared = Path::new(r"\\host\share\shared\one.json");
        let matches = |pattern| {
            ResourceMatcher::new(pattern, false, false).matches_package_theme(shared, share_root)
        };
        assert!(matches("//?/UNC/HOST/SHARE/shared/@(one).json"));
        assert!(!matches("//host/other/shared/@(one).json"));
    }

    #[test]
    fn unsafe_unc_paths_keep_their_verbatim_spelling() {
        let root = Path::new(r"\\?\UNC\server\share");
        for suffix in [
            r"dir.\review.md",
            r"dir \review.md",
            r"..\review.md",
            r"COM¹.md",
            r"dir/name.md",
            r"dir\\review.md",
            r"file:stream",
        ] {
            let path = PathBuf::from(format!(r"{}\{suffix}", root.display()));
            assert!(matches!(comparable_path(&path), Cow::Borrowed(original) if original == path));
        }
        let child = Path::new(r"\\?\UNC\server\share\prompts\review.md.");
        let dotted_child = Path::new(r"\\?\UNC\server\share\.\prompts\review.md.");
        let exact = ResourceMatcher::new("prompts/review.md.", true, false);
        let glob = ResourceMatcher::new("prompts/*.md.", false, true);
        for root in [root, Path::new(r"\\?\UNC\server\share\")] {
            assert!(exact.matches(child, root));
            assert!(glob.matches_relative_glob(child, root));
            assert!(!exact.matches(dotted_child, root));
        }
        for spelling in [r"\\server\share", r"\\?\UNC\server\other_share"] {
            let other_root = Path::new(spelling);
            assert!(!exact.matches(child, other_root));
            assert!(!glob.matches_relative_glob(child, other_root));
        }
    }

    #[test]
    fn malformed_utf16_cannot_alias_a_unicode_exact_path() {
        let root = Path::new(r"\\?\UNC\server\share");
        let mut wide: Vec<_> = r"\\?\UNC\server\share\".encode_utf16().collect();
        wide.push(0xD800);
        let path = PathBuf::from(OsString::from_wide(&wide));
        assert!(
            matches!(comparable_path(&path), Cow::Borrowed(original) if original.as_os_str() == path.as_os_str())
        );
        assert!(!ResourceMatcher::new("�", true, false).matches(&path, root));
    }
}
