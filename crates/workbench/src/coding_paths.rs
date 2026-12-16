//! Path input normalization used by Pi's local file tools.
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

use pi_rs::{Error, Result};

pub(super) use normalize_plain as normalize;

/// Normalize a filesystem path while preserving its spaces.
pub fn normalize_plain(value: &str) -> Result<PathBuf> {
    #[cfg(unix)]
    {
        normalize_unix_path(value, |name| std::env::var_os(name), unix_account_home)
    }
    #[cfg(not(unix))]
    {
        plain_input(value, home().as_deref().map(Path::new))
    }
}

/// Normalize an upstream Pi session-directory override.
pub fn normalize_session_directory(value: &str) -> Result<PathBuf> {
    if !is_home_relative(value) {
        return normalize_plain(value);
    }

    // On Unix, Node's os.homedir() honors HOME even when it is empty.
    #[cfg(unix)]
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .or_else(unix_account_home);
    #[cfg(not(unix))]
    let home = std::env::home_dir();
    if value == "~" {
        return plain_input(value, home.as_deref());
    }
    let path = if home
        .as_deref()
        .is_some_and(|home| home.as_os_str().is_empty())
    {
        // Joining an empty home leaves the suffix as supplied, including its root.
        PathBuf::from(&value[2..])
    } else {
        plain_input(value, home.as_deref())?
    };

    // Pi uses path.join for the tilde suffix. Resolve its dot components
    // lexically, before the filesystem has a chance to follow symlinks.
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(
                    normalized.components().next_back(),
                    Some(Component::Normal(_))
                ) {
                    normalized.pop();
                } else if !normalized.has_root() {
                    normalized.push(component.as_os_str());
                }
            }
            component => normalized.push(component.as_os_str()),
        }
    }
    if normalized.as_os_str().is_empty() {
        normalized.push(".");
    }
    Ok(normalized)
}

/// Find a saved session's working directory, keeping existing literal paths.
pub fn resolve_session_workspace(value: &str) -> Result<PathBuf> {
    let literal = Path::new(value);
    let has_parent = literal
        .components()
        .any(|part| part == Component::ParentDir);
    if literal.is_dir() {
        if !has_parent {
            return Ok(literal.to_owned());
        }
        // Follow a symlink only when ".." climbs out of it. Canonicalizing
        // the entire path would also dereference a later alias and change
        // the base of relative links such as "../notes.md".
        let mut cwd = PathBuf::new();
        for part in std::path::absolute(literal)?.components() {
            match part {
                Component::CurDir => {}
                Component::ParentDir => {
                    if cwd.is_symlink() {
                        cwd = cwd.canonicalize()?;
                    }
                    cwd.pop();
                }
                _ => cwd.push(part.as_os_str()),
            }
        }
        return Ok(cwd);
    }
    let normalized = if is_home_relative(value) {
        Some(normalize_session_directory(value)?)
    } else if has_parent {
        // Pi resolves dot components even when an intermediate directory is absent.
        Some(resolve(Path::new(""), &std::path::absolute(literal)?))
    } else {
        None
    };
    normalized
        .filter(|path| path.is_dir())
        .ok_or_else(|| Error::Config("session working directory no longer exists".into()))
}

fn is_home_relative(value: &str) -> bool {
    value == "~" || value.starts_with("~/") || (cfg!(windows) && value.starts_with("~\\"))
}

#[cfg(unix)]
fn normalize_unix_path(
    value: &str,
    variable: impl Fn(&str) -> Option<OsString>,
    system_home: impl FnOnce() -> Option<PathBuf>,
) -> Result<PathBuf> {
    if !is_home_relative(value) {
        return plain_input(value, None);
    }
    let home = variable("HOME")
        .or_else(|| variable("USERPROFILE"))
        .map(PathBuf::from)
        .or_else(system_home);
    plain_input(value, home.as_deref())
}

#[cfg(unix)]
pub fn unix_account_home() -> Option<PathBuf> {
    use std::os::unix::ffi::OsStringExt;

    lookup_unix_account_home(|uid, buffer| {
        let mut entry = std::mem::MaybeUninit::<libc::passwd>::uninit();
        let mut result = std::ptr::null_mut();
        // On success pw_dir points into buffer. Copy it before buffer is reused.
        let status = unsafe {
            libc::getpwuid_r(
                uid,
                entry.as_mut_ptr(),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                &mut result,
            )
        };
        if status != 0 {
            return Err(status);
        }
        if result.is_null() {
            return Ok(None);
        }
        let dir = unsafe { std::ffi::CStr::from_ptr((*result).pw_dir) };
        Ok(Some(OsString::from_vec(dir.to_bytes().to_vec())))
    })
}

#[cfg(unix)]
fn lookup_unix_account_home(
    mut lookup: impl FnMut(
        libc::uid_t,
        &mut [u8],
    ) -> std::result::Result<Option<OsString>, libc::c_int>,
) -> Option<PathBuf> {
    let uid = unsafe { libc::geteuid() };
    let mut size = 1024;
    loop {
        match lookup(uid, &mut vec![0; size]) {
            Ok(home) => return home.map(PathBuf::from),
            Err(libc::ERANGE) if size < 1024 * 1024 => size *= 2,
            Err(_) => return None,
        }
    }
}

#[cfg(not(unix))]
fn home() -> Option<OsString> {
    #[cfg(windows)]
    let home = std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"));
    #[cfg(not(windows))]
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    home
}

pub(super) fn remote_input(value: &str, home: Option<&Path>) -> Result<PathBuf> {
    plain_input_with_policy(value, home, true)
}

pub(super) fn plain_input(value: &str, home: Option<&Path>) -> Result<PathBuf> {
    plain_input_with_policy(value, home, false)
}

fn plain_input_with_policy(value: &str, home: Option<&Path>, remote: bool) -> Result<PathBuf> {
    #[cfg(windows)]
    let windows_value = windows_shell_path(value);
    #[cfg(windows)]
    let value = windows_value.as_str();
    if is_home_relative(value) {
        let home = home.ok_or_else(|| Error::Config("home directory is unavailable".into()))?;
        return Ok(if value == "~" {
            home.to_path_buf()
        } else {
            let tail = Path::new(&value[2..]);
            if remote
                && (tail.has_root()
                    || matches!(tail.components().next(), Some(Component::Prefix(_))))
            {
                return Err(Error::Config("invalid backend home-relative path".into()));
            }
            let tail = if remote {
                tail
            } else {
                Path::new(
                    value[2..].trim_start_matches(|ch| ch == '/' || (cfg!(windows) && ch == '\\')),
                )
            };
            if matches!(tail.components().next(), Some(Component::Prefix(_))) {
                return Err(Error::Config(
                    "home-relative path cannot include a drive prefix".into(),
                ));
            }
            home.join(tail)
        });
    }
    if value.starts_with("file://") {
        return pi_rs_file_url::to_file_path(value).map_err(Error::Config);
    }
    Ok(PathBuf::from(value))
}

#[cfg(test)]
fn validate_file_url_path(path: &str, windows: bool) -> Result<()> {
    pi_rs_file_url::validate_path(path, windows).map_err(Error::Config)
}

pub fn resolve(root: &Path, input: &Path) -> PathBuf {
    let absolute = if input.is_absolute() {
        input.to_path_buf()
    } else {
        root.join(input)
    };
    let mut resolved = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                resolved.pop();
            }
            component => resolved.push(component.as_os_str()),
        }
    }
    resolved
}

pub(super) fn resolve_remote(root: &Path, input: &Path) -> Result<PathBuf> {
    if !input.is_absolute() && matches!(input.components().next(), Some(Component::Prefix(_))) {
        return Err(Error::Config(
            "drive-relative backend path is not supported".into(),
        ));
    }
    let path = resolve(root, input);
    if !path.is_absolute() {
        return Err(Error::Config("backend path must be absolute".into()));
    }
    Ok(path)
}

#[cfg(test)]
type LookupProbeHook = std::sync::Arc<dyn Fn(&Path) + Send + Sync>;

#[cfg(test)]
pub(super) static LOOKUP_PROBE_HOOK: std::sync::Mutex<Option<(PathBuf, LookupProbeHook)>> =
    std::sync::Mutex::new(None);

/// Choose an existing name for a file. The subsequent file operation owns
/// any access errors, so the common single-name case needs no extra stat.
pub(super) fn existing(root: &Path, value: &str) -> Result<(String, PathBuf)> {
    lookup(root, value, None, Probe::File)
}

pub(super) enum Probe {
    File,
    Search,
}

pub(super) fn lookup(
    root: &Path,
    value: &str,
    cancellation: Option<&pi_rs::CancellationToken>,
    probe: Probe,
) -> Result<(String, PathBuf)> {
    let cancelled = || cancellation.is_some_and(pi_rs::CancellationToken::is_cancelled);
    let spellings = pi_rs_file_url::tool_spellings(value);
    let mut candidates = Vec::with_capacity(spellings.len());
    for spelling in spellings {
        if cancelled() {
            return Err(Error::Cancelled);
        }
        let path = resolve(root, &normalize(&spelling)?);
        if !candidates.iter().any(|(_, tried)| *tried == path) {
            candidates.push((spelling, path));
        }
    }
    // A single resolved name goes directly to the tool's normal operation.
    // For alternatives, a dangling symlink is an entry too. Only ENOENT
    // permits trying another name.
    if candidates.len() > 1 {
        for (index, (_, path)) in candidates.iter().enumerate() {
            if cancelled() {
                return Err(Error::Cancelled);
            }
            let result = std::fs::symlink_metadata(path);
            #[cfg(test)]
            {
                // Let tests pause before the lookup handles the lstat result.
                let hook = LOOKUP_PROBE_HOOK
                    .lock()
                    .unwrap()
                    .as_ref()
                    .filter(|(root, _)| path.starts_with(root))
                    .map(|(_, hook)| hook.clone());
                if let Some(hook) = hook {
                    hook(path);
                }
            }
            if cancelled() {
                return Err(Error::Cancelled);
            }
            match result {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) if matches!(probe, Probe::Search) => {
                    return Err(lookup_failure(path, &e, "lstat"));
                }
                _ => return Ok(candidates.swap_remove(index)),
            }
        }
    }
    // When nothing existed, name the original in the diagnostic.
    candidates
        .into_iter()
        .next()
        .ok_or_else(|| Error::Config("empty path candidate list".into()))
}

pub(super) fn lookup_failure(path: &Path, error: &std::io::Error, operation: &str) -> Error {
    let reason = match error.kind() {
        std::io::ErrorKind::NotADirectory => "ENOTDIR: not a directory",
        std::io::ErrorKind::PermissionDenied => "EACCES: permission denied",
        _ => return Error::Config(format!("Could not check {}: {error}", path.display())),
    };
    Error::Config(format!(
        "Could not check {0}: {reason}, {operation} '{0}'",
        path.display()
    ))
}

#[cfg(any(windows, test))]
pub fn windows_shell_path(value: &str) -> String {
    if !value.starts_with('/')
        || value.starts_with("//")
        || value.contains(['\\', '\n', '\r', '\u{2028}', '\u{2029}'])
    {
        return value.into();
    }
    let path = &value[1..];
    let drive = ["mnt/", "cygdrive/"]
        .into_iter()
        .find_map(|prefix| {
            path.get(..prefix.len())
                .filter(|candidate| candidate.eq_ignore_ascii_case(prefix))
                .map(|_| &path[prefix.len()..])
        })
        .unwrap_or(path);
    let bytes = drive.as_bytes();
    if bytes.first().is_some_and(u8::is_ascii_alphabetic)
        && (bytes.len() == 1 || bytes.get(1) == Some(&b'/'))
    {
        return format!(
            "{}:\\{}",
            char::from(bytes[0]).to_ascii_uppercase(),
            drive.get(2..).unwrap_or("").replace('/', "\\")
        );
    }
    value.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn session_workspace_preserves_aliases_not_crossed_by_a_parent() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let project = root.join("real/project");
        std::fs::create_dir_all(project.join("child")).unwrap();
        std::os::unix::fs::symlink("real/project", root.join("alias")).unwrap();
        std::os::unix::fs::symlink("project", root.join("real/other")).unwrap();
        let workspace =
            |cwd: &str| resolve_session_workspace(root.join(cwd).to_str().unwrap()).unwrap();
        assert_eq!(workspace("real/../alias"), root.join("alias"));
        assert_eq!(workspace("alias/child/.."), root.join("alias"));
        assert_eq!(workspace("alias/.."), root.join("real"));
        assert_eq!(workspace("alias/../other"), root.join("real/other"));
    }

    #[test]
    fn file_url_validation_matches_node_separator_and_utf8_rules() {
        let message = |path: &str, windows: bool| match validate_file_url_path(path, windows) {
            Err(Error::Config(message)) => message,
            result => panic!("expected invalid URL path, got {result:?}"),
        };
        for path in ["/tmp/a%2Fb", "/tmp/a%2fb", "/tmp/%zz%2F"] {
            assert_eq!(
                message(path, false),
                "File URL path must not include encoded / characters"
            );
            assert_eq!(
                message(path, true),
                "File URL path must not include encoded \\ or / characters"
            );
        }
        assert!(validate_file_url_path("/tmp/a%5Cb", false).is_ok());
        assert_eq!(
            message("/tmp/a%5Cb", true),
            "File URL path must not include encoded \\ or / characters"
        );
        for path in ["/tmp/%zz", "/tmp/%", "/tmp/%FF", "/tmp/%C3%28"] {
            assert_eq!(message(path, false), "URI malformed");
        }
        assert!(validate_file_url_path("/tmp/a%20b/%E6%97%A5", false).is_ok());
        assert!(validate_file_url_path("/tmp/a%252Fb", false).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn unix_home_paths_use_the_account_home_when_both_variables_are_unset() {
        let account_home = Path::new("/account/home");
        for (input, expected) in [
            ("~", account_home.to_owned()),
            ("~/report.txt", account_home.join("report.txt")),
        ] {
            let path = normalize_unix_path(input, |_| None, || Some(account_home.to_owned()));
            assert_eq!(path.unwrap(), expected);
        }
        assert!(matches!(
            normalize_unix_path("~/report.txt", |_| None, || None),
            Err(Error::Config(message)) if message == "home directory is unavailable"
        ));
        for input in ["./~/report.txt", "~other/report.txt"] {
            let path = normalize_unix_path(
                input,
                |_| panic!("literal paths should not query environment variables"),
                || panic!("literal paths should not query the account home"),
            );
            assert_eq!(path.unwrap(), Path::new(input));
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_account_home_retries_the_effective_uid_lookup() {
        use std::os::unix::ffi::OsStringExt;

        let uid = unsafe { libc::geteuid() };
        let home = OsString::from_vec(b"/account/home-\xff".to_vec());
        let mut sizes = Vec::new();
        let resolved = normalize_unix_path(
            "~/report.txt",
            |_| None,
            || {
                lookup_unix_account_home(|queried_uid, buffer| {
                    assert_eq!(queried_uid, uid);
                    sizes.push(buffer.len());
                    if sizes.len() == 1 {
                        return Err(libc::ERANGE);
                    }
                    Ok(Some(home.clone()))
                })
            },
        )
        .unwrap();

        assert_eq!(sizes, [1024, 2048]);
        assert_eq!(resolved, PathBuf::from(home).join("report.txt"));
    }

    #[cfg(unix)]
    #[test]
    fn unix_home_paths_preserve_environment_precedence_and_empty_home() {
        for (home, profile, expected) in [
            (Some("/env/home"), Some("/env/profile"), "/env/home"),
            (None, Some("/env/profile"), "/env/profile"),
            (Some(""), Some("/env/profile"), ""),
        ] {
            let path = normalize_unix_path(
                "~",
                |name| match name {
                    "HOME" => home.map(OsString::from),
                    "USERPROFILE" => profile.map(OsString::from),
                    _ => panic!("unexpected variable: {name}"),
                },
                || panic!("a set variable should take precedence over the account home"),
            );
            assert_eq!(path.unwrap(), Path::new(expected));
        }
    }

    #[cfg(windows)]
    #[test]
    fn home_path_rejects_drive_prefix_after_repeated_separators() {
        assert!(plain_input("~//D:/profile", Some(Path::new("C:/home"))).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn windows_file_url_decodes_idn_unc_host() {
        assert_eq!(
            plain_input("file://xn--n3h/share/a%20b", None).unwrap(),
            PathBuf::from(r"\\☃\share\a b")
        );
        assert_eq!(
            plain_input("file:///C:/hello", None).unwrap(),
            PathBuf::from(r"C:\hello")
        );
    }

    #[test]
    fn file_urls_reject_encoded_separator_before_filesystem_access() {
        let directory = tempfile::tempdir().unwrap();
        let nested = directory.path().join("folder").join("note.txt");
        std::fs::create_dir_all(nested.parent().unwrap()).unwrap();
        std::fs::write(&nested, "contents").unwrap();
        let file_url = reqwest::Url::from_file_path(&nested).unwrap().to_string();
        let escaped = file_url.replace("folder/note.txt", "folder%2Fnote.txt");
        assert_ne!(escaped, file_url);
        assert!(
            matches!(plain_input(&escaped, None), Err(Error::Config(message)) if message.contains("encoded"))
        );
        assert_eq!(plain_input(&file_url, None).unwrap(), nested);
        assert_eq!(
            plain_input(&format!("{file_url}?ignored=%2F#%FF"), None).unwrap(),
            nested
        );
    }

    #[test]
    fn normalizes_tool_paths_without_stripping_at_or_trimming() {
        let home = Path::new("/home/example");
        assert_eq!(
            plain_input("@some\u{202f}file", Some(home)).unwrap(),
            Path::new("@some\u{202f}file")
        );
        assert_eq!(
            plain_input("@@literal", Some(home)).unwrap(),
            Path::new("@@literal")
        );
        assert_eq!(
            plain_input(" spaced ", Some(home)).unwrap(),
            Path::new(" spaced ")
        );
        assert_eq!(plain_input("~", Some(home)).unwrap(), home);
        assert_eq!(
            plain_input("~/notes", Some(home)).unwrap(),
            home.join("notes")
        );
        assert_eq!(
            plain_input("~someone/notes", Some(home)).unwrap(),
            Path::new("~someone/notes")
        );
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("space name");
        let url = reqwest::Url::from_file_path(&file).unwrap();
        assert_eq!(plain_input(url.as_str(), None).unwrap(), file);
        assert!(plain_input("~/notes", None).is_err());
        assert!(plain_input("file://%invalid", None).is_err());
    }

    #[test]
    fn resolves_dot_segments_before_filesystem_lookup() {
        let directory = tempfile::tempdir().unwrap();
        assert_eq!(
            resolve(directory.path(), Path::new("a/../b/./c")),
            directory.path().join("b/c")
        );
    }

    #[test]
    fn windows_shell_paths_preserve_unc_and_non_drive_paths() {
        for (input, expected) in [
            ("/c/Users/name", "C:\\Users\\name"),
            ("/mnt/d/file", "D:\\file"),
            ("/MNT/c/Work/a", "C:\\Work\\a"),
            ("/MNT/z", "Z:\\"),
            ("/cygdrive/e/folder/file", "E:\\folder\\file"),
            ("/CyGdRiVe/d/file", "D:\\file"),
            ("/c", "C:\\"),
            ("//host/share", "//host/share"),
            ("/usr/share", "/usr/share"),
            ("/mnt/case/foo", "/mnt/case/foo"),
            ("/MNT/c/a\\b", "/MNT/c/a\\b"),
            ("/MNT/c/a\nb", "/MNT/c/a\nb"),
            ("/MNT/c/a\rb", "/MNT/c/a\rb"),
            ("/CyGdRiVe/d/a\u{2028}b", "/CyGdRiVe/d/a\u{2028}b"),
            ("/CyGdRiVe/d/a\u{2029}b", "/CyGdRiVe/d/a\u{2029}b"),
            ("/é/c", "/é/c"),
            ("/c/mixed\\path", "/c/mixed\\path"),
        ] {
            assert_eq!(windows_shell_path(input), expected);
        }
    }

    #[cfg(windows)]
    #[test]
    fn local_tool_input_normalizes_mixed_case_shell_prefixes() {
        assert_eq!(
            plain_input("/MnT/c/notes\u{202f}file.txt", None).unwrap(),
            Path::new("C:\\notes\u{202f}file.txt")
        );
        assert_eq!(
            plain_input("/CYGDRIVE/d/notes.txt", None).unwrap(),
            Path::new("D:\\notes.txt")
        );
    }

    #[test]
    fn variants_are_scoped_to_the_input_and_fallback_preserves_its_spelling() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("work's　copy");
        let other = directory.path().join("work’s copy");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("notes file"), "other root").unwrap();
        let requested = "notes\u{a0}file";
        assert_eq!(
            existing(&root, requested).unwrap(),
            (requested.to_owned(), root.join(requested))
        );
        std::fs::write(root.join("notes file"), "plain").unwrap();
        assert_eq!(
            existing(&root, requested).unwrap(),
            ("notes file".to_owned(), root.join("notes file"))
        );
        std::fs::write(root.join(requested), "exact").unwrap();
        assert_eq!(existing(&root, requested).unwrap().1, root.join(requested));
        let token = pi_rs::CancellationToken::new();
        token.cancel();
        assert!(matches!(
            lookup(&root, requested, Some(&token), Probe::File),
            Err(Error::Cancelled)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn a_dangling_symlink_or_non_directory_blocks_fallback() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("a b"), "plain").unwrap();
        let link = root.path().join("a　b");
        std::os::unix::fs::symlink("missing", &link).unwrap();
        assert_eq!(existing(root.path(), "a　b").unwrap().1, link);
        std::fs::create_dir(root.path().join("some dir")).unwrap();
        std::fs::write(root.path().join("some dir/file"), "plain").unwrap();
        std::fs::write(root.path().join("some　dir"), "file").unwrap();
        assert_eq!(
            existing(root.path(), "some　dir/file").unwrap().1,
            root.path().join("some　dir/file")
        );
    }

    #[test]
    fn reader_fallbacks_preserve_exact_matches_and_find_screenshot_names() {
        let directory = tempfile::tempdir().unwrap();
        let exact = directory.path().join("Capture d'ecran.png");
        let curly = directory.path().join("Capture d’ecran.png");
        std::fs::write(&exact, "exact").unwrap();
        std::fs::write(&curly, "curly").unwrap();
        let find = |name: &str| existing(directory.path(), name).unwrap().1;
        assert_eq!(find("Capture d'ecran.png"), exact);
        std::fs::remove_file(&exact).unwrap();
        assert_eq!(find("Capture d'ecran.png"), curly);
        let screenshot = directory.path().join("Screenshot 10.00.00\u{202f}PM.png");
        std::fs::write(&screenshot, "screenshot").unwrap();
        assert_eq!(find("Screenshot 10.00.00 PM.png"), screenshot);
        let decomposed = directory.path().join("Capture d’e\u{301}cran.png");
        std::fs::write(&decomposed, "decomposed").unwrap();
        let result = find("Capture d'écran.png");
        assert_eq!(std::fs::read_to_string(result).unwrap(), "decomposed");
    }
}
