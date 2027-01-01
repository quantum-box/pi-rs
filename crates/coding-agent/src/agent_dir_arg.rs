//! Extract Pi's process-wide profile option before any configuration is read.
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

pub(super) fn take(argv: Vec<OsString>) -> Result<(Vec<OsString>, Option<PathBuf>), String> {
    let trailing =
        if argv.iter().any(|arg| arg == "mcp") && argv.iter().any(|arg| is_profile_option(arg)) {
            super::cli_compat::trailing_subcommand_args(&argv)
        } else {
            0
        };
    let scan_len = argv.len() - trailing;
    let mut input = argv.into_iter();
    let mut scan = (&mut input).take(scan_len);
    let mut rest = Vec::new();
    if let Some(program) = scan.next() {
        rest.push(program);
    }
    let mut selected = None;
    while let Some(arg) = scan.next() {
        if arg == "--" {
            rest.push(arg);
            rest.extend(scan);
            break;
        }
        if arg == "--agent-dir" {
            let value = scan
                .next()
                .filter(|value| !value.is_empty())
                .ok_or("--agent-dir requires a directory")?;
            selected = Some(value);
        } else if is_profile_option(&arg) {
            return Err("--agent-dir requires a separate directory argument".into());
        } else {
            rest.push(arg);
        }
    }
    rest.extend(input);
    let selected = selected
        .map(|value| resolve(Path::new(&value)))
        .transpose()
        .map_err(|_| "cannot resolve --agent-dir")?;
    Ok((rest, selected))
}

fn is_profile_option(arg: &std::ffi::OsStr) -> bool {
    arg == "--agent-dir" || arg.as_encoded_bytes().starts_with(b"--agent-dir=")
}

pub(super) fn resolve(path: &Path) -> std::io::Result<PathBuf> {
    let expanded = if let Some(value) = path.to_str() {
        pi_rs_coding_agent::normalize_path(value).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, error.to_string())
        })?
    } else {
        path.to_owned()
    };
    let absolute = std::path::absolute(expanded)?;
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::ParentDir => {
                normalized.pop();
            }
            Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    Ok(normalized)
}

pub(super) fn resolve_existing_profile(path: &Path) -> std::io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    if absolute
        .components()
        .any(|part| part == Component::ParentDir)
    {
        canonical_profile_with_missing_suffix(&absolute)
    } else {
        Ok(absolute)
    }
}

fn canonical_profile_with_missing_suffix(path: &Path) -> std::io::Result<PathBuf> {
    match path.canonicalize() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let Some((parent, name)) = path.parent().zip(path.file_name()) else {
                return Err(error);
            };
            Ok(canonical_profile_with_missing_suffix(parent)?.join(name))
        }
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn resume_resolves_parent_after_symlink() {
        let root = tempfile::tempdir().unwrap();
        let child = root.path().join("nested/child");
        std::fs::create_dir_all(&child).unwrap();
        let profile = root.path().join("nested/profile");
        std::fs::create_dir(&profile).unwrap();
        let link = root.path().join("link");
        std::os::unix::fs::symlink(child, &link).unwrap();
        let missing = resolve_existing_profile(&link.join("../profile/missing")).unwrap();
        assert_eq!(missing, profile.canonicalize().unwrap().join("missing"));
        let reported = resolve_existing_profile(&link.join("../profile")).unwrap();
        assert_eq!(reported, profile.canonicalize().unwrap());
        assert_eq!(resolve(&reported).unwrap(), reported);
    }

    #[test]
    fn takes_last_profile_before_delimiter() {
        let args = [
            "pi",
            "--agent-dir",
            "file://invalid-host/profile",
            "auth",
            "--agent-dir",
            "a/../last",
            "--",
            "--agent-dir",
            "message",
        ]
        .map(OsString::from)
        .to_vec();
        let (args, profile) = take(args).unwrap();
        assert_eq!(
            args,
            ["pi", "auth", "--", "--agent-dir", "message"].map(OsString::from)
        );
        assert_eq!(profile, Some(resolve(Path::new("last")).unwrap()));
        assert!(take(["pi", "--agent-dir"].map(OsString::from).to_vec()).is_err());
        assert!(take(["pi", "--agent-dir", ""].map(OsString::from).to_vec()).is_err());
        assert!(take(["pi", "--agent-dir=other"].map(OsString::from).to_vec()).is_err());
    }
}
