//! Convert paths reported by extensions into explicit native SDK read grants.
use std::path::{Component, Path, PathBuf};

use pi_rs::{Error, ExtensionResources, ResourceDiscoveryEvent, Result};

use crate::coding_paths;
use crate::resource_factory::ResourceReadGrants;

/// The loader that will handle a path proposed by an extension.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum ExtensionResourceKind {
    Skill,
    PromptTemplate,
    Theme,
}

/// One path from an extension's startup or reload discovery. The source
/// identifies the extension. Relative paths resolve against the event's cwd.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionResourceCandidate {
    pub extension_id: String,
    pub extension_source: Option<PathBuf>,
    pub kind: ExtensionResourceKind,
    pub path: PathBuf,
}

/// One path that could not be resolved without additional host information.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionResourceDiagnostic {
    pub extension_id: String,
    pub reported_path: PathBuf,
    pub message: String,
}

/// Resolved candidates in extension order and any path resolution problems.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExtensionResourceDiscovery {
    pub candidates: Vec<ExtensionResourceCandidate>,
    pub diagnostics: Vec<ExtensionResourceDiagnostic>,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum ExtensionResourceAccess {
    /// Read this exact file using its resource loader.
    File,
    /// Enumerate this directory using the resource loader's existing rules.
    Directory,
}

/// The host authorizes a candidate and selects its access mode. Both modes
/// include symlink targets, like the corresponding direct resource grants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionResourceGrant {
    pub candidate: ExtensionResourceCandidate,
    pub access: ExtensionResourceAccess,
}

/// Resolve extension paths for host review. Uses the event's cwd and the
/// supplied home directory without accessing files or ambient settings.
/// A malformed path yields a diagnostic and leaves later paths available.
pub fn resolve_extension_resources(
    event: &ResourceDiscoveryEvent,
    discovered: &[ExtensionResources],
    home: Option<&Path>,
) -> Result<ExtensionResourceDiscovery> {
    validate_base(&event.cwd)?;
    if let Some(home) = home {
        validate_base(home)?;
    }

    let mut result = ExtensionResourceDiscovery::default();
    for extension in discovered {
        for (kind, paths) in [
            (
                ExtensionResourceKind::Skill,
                &extension.resources.skill_paths,
            ),
            (
                ExtensionResourceKind::PromptTemplate,
                &extension.resources.prompt_paths,
            ),
            (
                ExtensionResourceKind::Theme,
                &extension.resources.theme_paths,
            ),
        ] {
            for path in paths {
                match resolve_candidate(path, &event.cwd, home) {
                    Ok(path) => result.candidates.push(ExtensionResourceCandidate {
                        extension_id: extension.extension_id.clone(),
                        extension_source: extension.source.clone(),
                        kind,
                        path,
                    }),
                    Err(error) => result.diagnostics.push(ExtensionResourceDiagnostic {
                        extension_id: extension.extension_id.clone(),
                        reported_path: path.clone(),
                        message: error.to_string(),
                    }),
                }
            }
        }
    }
    Ok(result)
}

impl ResourceReadGrants {
    /// Add host-approved extension resources after direct grants of the same
    /// kind and access mode. The resulting grants work with any resource
    /// factory load, including package discovery. Use
    /// [`crate::resource_factory::ResourceFactory::load_with_resource_provenance`]
    /// to retain the origin of each loaded file.
    pub fn with_extension_grants(
        &self,
        theme_directories: &[PathBuf],
        approved: &[ExtensionResourceGrant],
    ) -> (Self, Vec<PathBuf>) {
        self.merge_extension_grants(theme_directories, approved, |_| {})
    }

    pub(crate) fn merge_extension_grants<'a>(
        &self,
        theme_directories: &[PathBuf],
        approved: &'a [ExtensionResourceGrant],
        mut on_added: impl FnMut(&'a ExtensionResourceGrant),
    ) -> (Self, Vec<PathBuf>) {
        use ExtensionResourceAccess::{Directory, File};
        use ExtensionResourceKind::{PromptTemplate, Skill, Theme};

        let mut combined = self.clone();
        let mut theme_directories = theme_directories.to_vec();
        for grant in approved {
            let paths = match (grant.candidate.kind, grant.access) {
                (Skill, File) => &mut combined.skills.files,
                (Skill, Directory) => &mut combined.skill_directories,
                (PromptTemplate, File) => &mut combined.templates.files,
                (PromptTemplate, Directory) => &mut combined.template_directories,
                (Theme, File) => &mut combined.themes.files,
                (Theme, Directory) => &mut theme_directories,
            };
            if !paths.contains(&grant.candidate.path) {
                paths.push(grant.candidate.path.clone());
                on_added(grant);
            }
        }
        (combined, theme_directories)
    }
}

fn validate_base(base: &Path) -> Result<()> {
    if !base.is_absolute() || base.components().any(|part| part == Component::ParentDir) {
        return Err(Error::Config(
            "extension resource base must be absolute without parent components".into(),
        ));
    }
    Ok(())
}

fn resolve_candidate(path: &Path, cwd: &Path, home: Option<&Path>) -> Result<PathBuf> {
    let input = match path.to_str() {
        Some(text) => coding_paths::plain_input(text, home)?,
        None => path.to_path_buf(),
    };
    if input.as_os_str().is_empty() || input.as_os_str().as_encoded_bytes().contains(&0) {
        return Err(Error::Config("invalid extension resource path".into()));
    }
    if !input.is_absolute() && matches!(input.components().next(), Some(Component::Prefix(_))) {
        return Err(Error::Config(
            "extension resource path must resolve to an absolute path".into(),
        ));
    }
    let path = if input.is_absolute() {
        input
    } else {
        cwd.join(input)
    };
    if !path.components().any(|part| part == Component::ParentDir) {
        validate_base(&path)?;
        return Ok(path);
    }
    #[cfg(windows)]
    if let Some(Component::Prefix(prefix)) = path.components().next()
        && prefix.kind().is_verbatim()
    {
        return Err(Error::Config(
            "verbatim extension resource path cannot contain parent components".into(),
        ));
    }
    let resolved = coding_paths::resolve(cwd, &path);
    validate_base(&resolved)?;
    Ok(resolved)
}
