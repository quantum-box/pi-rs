//! Resolve scoped project settings without following a link through a replaced
//! public workspace entry. External directories still use normal filesystem paths.
use std::collections::VecDeque;
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::File;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};

const ROOT: &str = "/";
const MAX_SYMLINKS: usize = 40;

#[cfg(target_os = "macos")]
const DIRECTORY_ACCESS: libc::c_int = libc::O_SEARCH;
#[cfg(target_os = "linux")]
const DIRECTORY_ACCESS: libc::c_int = libc::O_PATH | libc::O_DIRECTORY;
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
const DIRECTORY_ACCESS: libc::c_int = libc::O_RDONLY | libc::O_DIRECTORY;

struct Directory {
    path: PathBuf,
    handle: File,
    workspace_depth: Option<usize>,
}

pub(super) fn read(workspace: &Path, anchor: &File) -> io::Result<Vec<u8>> {
    read_project_file(workspace, anchor, "settings.json")
}

pub(super) fn read_project_file(
    workspace: &Path,
    anchor: &File,
    filename: &str,
) -> io::Result<Vec<u8>> {
    let workspace_components: Vec<_> = workspace.iter().skip(1).collect();
    let anchored = || {
        Ok::<_, io::Error>(Directory {
            path: workspace.to_owned(),
            handle: anchor.try_clone()?,
            workspace_depth: Some(workspace_components.len()),
        })
    };
    let mut directories = vec![anchored()?];
    let mut pending = VecDeque::from([OsString::from(".pi"), OsString::from(filename)]);
    let mut symlinks = 0;
    while let Some(component) = pending.pop_front() {
        let directory = directories
            .last()
            .expect("directory stack starts at a root");
        if component == "." {
            continue;
        }
        if component == ".." {
            if directories.len() > 1 {
                directories.pop();
            } else if let Some(parent) = directory.path.parent() {
                prepend_path(parent, &mut pending);
                directories = root_directory(workspace, anchor)?;
            }
            continue;
        }

        let next = directory.path.join(&component);
        let workspace_depth = advance_workspace_match(
            &workspace_components,
            directory.workspace_depth,
            &component,
            || case_insensitive(&directory.handle),
        );
        if workspace_depth == Some(workspace_components.len()) {
            directories.push(anchored()?);
            continue;
        }

        let name = CString::new(component.into_vec())?;
        let final_component = pending.is_empty();
        let access = if final_component {
            libc::O_RDONLY
        } else {
            DIRECTORY_ACCESS
        };
        match open_at(directory.handle.as_raw_fd(), &name, access) {
            Ok(mut file) if final_component => {
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                return Ok(bytes);
            }
            Ok(handle) => directories.push(Directory {
                path: next,
                handle,
                workspace_depth,
            }),
            Err(open_error) => {
                let target = match read_link_at(directory.handle.as_raw_fd(), &name)? {
                    Some(target) => target,
                    None => return Err(open_error),
                };
                symlinks += 1;
                if symlinks > MAX_SYMLINKS {
                    return Err(io::Error::from_raw_os_error(libc::ELOOP));
                }
                if target.is_absolute() {
                    directories = root_directory(workspace, anchor)?;
                }
                prepend_path(&target, &mut pending);
            }
        }
    }
    Err(io::Error::from_raw_os_error(libc::EISDIR))
}

fn advance_workspace_match(
    workspace: &[&OsStr],
    depth: Option<usize>,
    component: &OsStr,
    parent_case_insensitive: impl FnOnce() -> bool,
) -> Option<usize> {
    use unicode_normalization::UnicodeNormalization;

    let depth = depth?;
    let expected = *workspace.get(depth)?;
    (component == expected
        || (parent_case_insensitive()
            && component
                .to_str()
                .zip(expected.to_str())
                .is_some_and(|(a, b)| {
                    a.nfd()
                        .flat_map(char::to_lowercase)
                        .eq(b.nfd().flat_map(char::to_lowercase))
                })))
    .then_some(depth + 1)
}

fn case_insensitive(directory: &File) -> bool {
    #[cfg(target_os = "macos")]
    {
        (unsafe { libc::fpathconf(directory.as_raw_fd(), libc::_PC_CASE_SENSITIVE) }) == 0
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = directory;
        false
    }
}

fn root_directory(workspace: &Path, anchor: &File) -> io::Result<Vec<Directory>> {
    let root = PathBuf::from(ROOT);
    let handle = if root == workspace {
        anchor.try_clone()?
    } else {
        open_at(libc::AT_FDCWD, c"/", DIRECTORY_ACCESS)?
    };
    Ok(vec![Directory {
        path: root,
        handle,
        workspace_depth: Some(0),
    }])
}

fn prepend_path(path: &Path, pending: &mut VecDeque<OsString>) {
    let bytes = path.as_os_str().as_bytes();
    // A trailing slash requires a directory even when the link is the last
    // component. Keep explicit "." and ".." components during traversal.
    if bytes.ends_with(b"/") {
        pending.push_front(OsString::from("."));
    }
    for component in bytes
        .rsplit(|byte| *byte == b'/')
        .filter(|part| !part.is_empty())
    {
        pending.push_front(OsString::from_vec(component.to_vec()));
    }
}

fn open_at(directory: RawFd, name: &CStr, access: libc::c_int) -> io::Result<File> {
    let fd = unsafe {
        libc::openat(
            directory,
            name.as_ptr(),
            access | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

fn read_link_at(directory: RawFd, name: &CStr) -> io::Result<Option<PathBuf>> {
    let mut bytes = vec![0u8; libc::PATH_MAX as usize + 1];
    let length = unsafe {
        libc::readlinkat(
            directory,
            name.as_ptr(),
            bytes.as_mut_ptr().cast(),
            bytes.len(),
        )
    };
    if length < 0 {
        return Ok(None);
    }
    if length == 0 || length as usize >= bytes.len() {
        return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG));
    }
    bytes.truncate(length as usize);
    Ok(Some(PathBuf::from(OsString::from_vec(bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn project_trust_workspace_match_uses_each_parent_case_policy() {
        let workspace = [OsStr::new("Outer"), OsStr::new("Workspace")];
        let matching_parent =
            advance_workspace_match(&workspace, Some(0), OsStr::new("outer"), || true);
        assert_eq!(matching_parent, Some(1));
        assert_eq!(
            advance_workspace_match(&workspace, matching_parent, OsStr::new("workspace"), || {
                false
            }),
            None
        );
        assert_eq!(
            advance_workspace_match(&workspace, matching_parent, OsStr::new("Workspace"), || {
                false
            }),
            Some(2)
        );

        let different_parent =
            advance_workspace_match(&workspace, Some(0), OsStr::new("outer"), || false);
        assert_eq!(different_parent, None);
        assert_eq!(
            advance_workspace_match(
                &workspace,
                different_parent,
                OsStr::new("Workspace"),
                || true
            ),
            None
        );
    }

    #[test]
    fn project_trust_settings_links_reenter_the_verified_workspace() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let workspace = root.join("workspace");
        let moved = root.join("moved");
        let replacement = root.join("replacement");
        let external = root.join("external");
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        std::fs::create_dir_all(replacement.join(".pi")).unwrap();
        std::fs::create_dir(&external).unwrap();
        std::fs::write(workspace.join("approved.json"), b"approved").unwrap();
        std::fs::write(replacement.join("approved.json"), b"replacement").unwrap();
        std::fs::write(external.join("stable.json"), b"external").unwrap();
        symlink(&workspace, external.join("return")).unwrap();

        let mut targets = vec![
            (workspace.join("approved.json"), b"approved".as_slice()),
            (PathBuf::from("../../workspace/approved.json"), b"approved"),
            (external.join("return/approved.json"), b"approved"),
            (external.join("stable.json"), b"external"),
            (PathBuf::from("../../external/stable.json"), b"external"),
        ];
        if root.join("WORKSPACE").is_dir() {
            targets.push((root.join("WORKSPACE/approved.json"), b"approved"));
        }
        let settings = workspace.join(".pi/settings.json");
        let anchor = File::open(&workspace).unwrap();

        for (target, expected) in targets {
            symlink(&target, &settings).unwrap();
            assert_eq!(read(&workspace, &anchor).unwrap(), expected, "{target:?}");
            std::fs::rename(&workspace, &moved).unwrap();
            std::fs::rename(&replacement, &workspace).unwrap();
            let result = read(&workspace, &anchor);
            std::fs::rename(&workspace, &replacement).unwrap();
            std::fs::rename(&moved, &workspace).unwrap();
            std::fs::remove_file(&settings).unwrap();
            assert_eq!(result.unwrap(), expected, "{target:?}");
        }
    }

    #[test]
    fn project_trust_settings_links_use_the_verified_workspaces_parent() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let workspace = root.join("actual/sub");
        let alias = root.join("alias");
        std::fs::create_dir_all(workspace.join(".pi")).unwrap();
        symlink("actual/sub", &alias).unwrap();
        symlink("../../settings.json", workspace.join(".pi/settings.json")).unwrap();
        std::fs::write(root.join("actual/settings.json"), b"physical parent").unwrap();
        std::fs::write(root.join("settings.json"), b"alias parent").unwrap();

        let anchor = File::open(&alias).unwrap();
        assert_eq!(
            read(&workspace, &anchor).unwrap().as_slice(),
            b"physical parent"
        );
    }

    #[test]
    fn project_trust_settings_links_preserve_errors_and_bound_resolution() {
        let workspace = tempfile::tempdir().unwrap();
        let workspace = workspace.path().canonicalize().unwrap();
        std::fs::create_dir(workspace.join(".pi")).unwrap();
        std::fs::write(workspace.join("regular.json"), "{}").unwrap();
        let settings = workspace.join(".pi/settings.json");
        let anchor = File::open(&workspace).unwrap();

        for (target, expected) in [
            ("settings.json", libc::ELOOP),
            ("missing.json", libc::ENOENT),
            ("../regular.json/", libc::ENOTDIR),
            ("../regular.json/.", libc::ENOTDIR),
        ] {
            symlink(target, &settings).unwrap();
            assert_eq!(
                read(&workspace, &anchor).unwrap_err().raw_os_error(),
                Some(expected),
                "{target}"
            );
            std::fs::remove_file(&settings).unwrap();
        }
    }
}
