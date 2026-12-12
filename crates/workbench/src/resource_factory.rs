//! Resource snapshots for native SDK hosts that own discovery and permissions.
use std::path::{Component, Path, PathBuf};

use pi_rs::{Error, Registry, RegistryUpdate, Result, SessionBuilder};

use crate::package_pattern::comparable_path;
use crate::package_resources::{
    PackageReadGrant, PackageResourcePaths, PackageResourceProvenance, ResourcePathOrigin,
    ResourcePathSelection,
};
use crate::prompt_resources::{
    ContextReadGrants, ContextResources, ExplicitPromptResourceFactory, PromptReadGrants,
    PromptResources,
};
use crate::skill_resources::{SkillReadGrants, SkillReader, SkillResources};
use crate::template_resources::{PromptTemplate, TemplateReadGrants};
use crate::theme_resources::{ThemeReadGrants, ThemeSnapshot};

/// Files and directories the host authorizes for one load. Paths must be absolute
/// without parent components. Grants include symlink targets.
#[derive(Clone, Debug, Default)]
pub struct ResourceReadGrants {
    pub prompts: PromptReadGrants,
    pub prompt_files: Vec<PathBuf>,
    pub context: ContextReadGrants,
    pub skills: SkillReadGrants,
    pub skill_directories: Vec<PathBuf>,
    pub templates: TemplateReadGrants,
    pub template_directories: Vec<PathBuf>,
    pub themes: ThemeReadGrants,
}

/// Load the file resources used by a native session, without global discovery.
#[derive(Clone, Debug, Default)]
pub struct ResourceFactory {
    pub prompts: ExplicitPromptResourceFactory,
}

/// An owned snapshot. A later load never updates the snapshot or any session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResourceSnapshot {
    pub prompts: PromptResources,
    pub context: ContextResources,
    pub skills: SkillResources,
    pub templates: Vec<PromptTemplate>,
    pub themes: ThemeSnapshot,
}

/// A combined snapshot with executable paths for the host to review.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackageResourceSnapshot {
    pub resources: ResourceSnapshot,
    pub extension_candidates: Vec<PathBuf>,
}

impl ResourceFactory {
    /// Read resources using the supplied grants. Run this off the UI thread.
    /// A read or validation error returns no snapshot. Skill diagnostics are
    /// retained by the skill loader.
    pub fn load(&self, grants: &ResourceReadGrants) -> Result<ResourceSnapshot> {
        self.load_with_theme_directories(grants, &[])
    }

    /// Load a combined snapshot, also reading direct `.json` files from the
    /// explicitly granted theme directories. See [`ThemeReadGrants::load_with_directories`].
    pub fn load_with_theme_directories(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
    ) -> Result<ResourceSnapshot> {
        validate_grants(grants, theme_directories)?;
        self.load_paths(grants, theme_directories)
    }

    /// Add skill, template and theme files from explicitly granted local
    /// package directories. Direct file grants are read first, followed by
    /// package files and separately granted resource directories.
    /// Package grants authorize reads and executable discovery by filename and
    /// metadata. The host must separately authorize execution through the
    /// native extension loader. See [`PackageResourcePaths::discover`].
    pub fn load_with_packages(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        package_directories: &[PathBuf],
    ) -> Result<PackageResourceSnapshot> {
        self.load_with_package_provenance(grants, theme_directories, package_directories)
            .map(|(snapshot, _)| snapshot)
    }

    /// Load the same snapshot as [`Self::load_with_packages`] and return the
    /// selected package paths and exact skill, template and theme file grants
    /// sent to the loaders. Exact direct grants precede package paths and take
    /// precedence on an equal path. Other resource kinds and separately
    /// granted resource directories are handled by their respective loaders.
    pub fn load_with_package_provenance(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        package_directories: &[PathBuf],
    ) -> Result<(PackageResourceSnapshot, PackageResourceProvenance)> {
        validate_grants(grants, theme_directories)?;
        let provenance = PackageResourcePaths::discover_with_provenance(package_directories)?;
        self.load_package_paths(grants, theme_directories, provenance)
    }

    /// Load a resource snapshot using package-specific settings filters.
    /// The host supplies authorized local roots in precedence order and can
    /// provide its home directory for filter matching. Direct file grants
    /// remain independent of package filters.
    pub fn load_with_package_filters(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        packages: &[PackageReadGrant],
        home: Option<&Path>,
    ) -> Result<(PackageResourceSnapshot, PackageResourceProvenance)> {
        validate_grants(grants, theme_directories)?;
        let provenance = PackageResourcePaths::discover_filtered_with_provenance(packages, home)?;
        self.load_package_paths(grants, theme_directories, provenance)
    }

    fn load_package_paths(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        mut provenance: PackageResourceProvenance,
    ) -> Result<(PackageResourceSnapshot, PackageResourceProvenance)> {
        let mut grants = grants.clone();
        merge_file_grants(&mut grants.skills.files, &mut provenance.skills);
        merge_file_grants(&mut grants.templates.files, &mut provenance.prompts);
        merge_file_grants(&mut grants.themes.files, &mut provenance.themes);
        let snapshot = PackageResourceSnapshot {
            resources: self.load_paths(&grants, theme_directories)?,
            extension_candidates: provenance
                .extension_candidates
                .iter()
                .map(|entry| entry.path.clone())
                .collect(),
        };
        Ok((snapshot, provenance))
    }

    fn load_paths(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
    ) -> Result<ResourceSnapshot> {
        Ok(ResourceSnapshot {
            prompts: self.prompts.load(&grants.prompts, &grants.prompt_files)?,
            context: grants.context.load()?,
            skills: grants
                .skills
                .load_with_directories(&grants.skill_directories)?,
            templates: grants
                .templates
                .load_with_directories(&grants.template_directories)?,
            themes: grants.themes.load_with_directories(theme_directories)?,
        })
    }
}

fn validate_grants(grants: &ResourceReadGrants, theme_directories: &[PathBuf]) -> Result<()> {
    if grants.context.directories.len() > 128 || grants.prompt_files.len() > 128 {
        return Err(Error::Config(
            "too many context directories or prompt files".into(),
        ));
    }
    // The focused loaders have their own path contracts. Validate all paths
    // here before any loader can enumerate a directory or open a file.
    for path in grants
        .prompts
        .project
        .iter()
        .chain(grants.prompts.global.iter())
        .chain(&grants.prompt_files)
        .chain(&grants.context.directories)
        .chain(&grants.skills.files)
        .chain(&grants.skill_directories)
        .chain(&grants.templates.files)
        .chain(&grants.template_directories)
        .chain(&grants.themes.files)
        .chain(theme_directories)
    {
        if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
            return Err(Error::Config(format!(
                "resource grant must be absolute without parent components: {}",
                path.display()
            )));
        }
    }
    Ok(())
}

fn merge_file_grants(grants: &mut Vec<PathBuf>, selected: &mut Vec<ResourcePathSelection>) {
    selected.retain(|entry| {
        let path = comparable_path(&entry.path);
        !grants.iter().any(|direct| comparable_path(direct) == path)
    });
    let mut combined: Vec<_> = grants
        .iter()
        .map(|path| ResourcePathSelection {
            path: path.clone(),
            origin: ResourcePathOrigin::DirectFile,
        })
        .collect();
    grants.extend(selected.iter().map(|entry| entry.path.clone()));
    combined.append(selected);
    *selected = combined;
}

impl ResourceSnapshot {
    /// Compose the configured prompt using Pi's resource section order.
    /// The host supplies its default preamble (including any tool and docs
    /// sections) and selects the reader available in its tool loadout. Pass
    /// `None` to omit the skill list when no reader is available.
    pub fn system_prompt(
        &self,
        default: &str,
        cwd: &Path,
        skill_reader: Option<SkillReader>,
    ) -> Result<String> {
        let mut prompt = self
            .prompts
            .system
            .as_ref()
            .map(|resource| resource.text.as_str())
            .filter(|text| !text.is_empty())
            .unwrap_or(default)
            .to_owned();
        let addendum = self
            .prompts
            .append
            .iter()
            .filter(|resource| resource.source.is_some() || !resource.text.is_empty())
            .map(|resource| resource.text.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        let context = self.context.render();
        let skills = match skill_reader {
            Some(reader) => self.skills.render(reader)?,
            None => String::new(),
        };
        for (name, content) in [
            ("addendum", addendum.as_str()),
            ("project_context", context.as_str()),
            ("skills", skills.trim_start_matches('\n')),
        ] {
            if !content.is_empty() {
                push_section(&mut prompt, name, content);
            }
        }
        push_section(
            &mut prompt,
            "cwd",
            &cwd.to_string_lossy().replace('\\', "/"),
        );
        Ok(prompt)
    }

    /// Set the configured system prompt on a host-owned builder. The host
    /// handles template invocation, theme selection and extension registration.
    pub fn apply(
        &self,
        builder: SessionBuilder,
        default: &str,
        cwd: &Path,
        skill_reader: Option<SkillReader>,
    ) -> Result<SessionBuilder> {
        Ok(builder.system_prompt(self.system_prompt(default, cwd, skill_reader)?))
    }

    /// Prepare the registry and resource-derived prompt for an existing session.
    /// Build the registry from extensions the host authorizes and choose the
    /// skill reader available in the replacement tool set.
    /// Use `pi_rs::AgentSession::reload_with_host_state` to install this update
    /// together with the resource snapshot the host presents to its users.
    pub fn reload_update(
        &self,
        registry: Registry,
        default: &str,
        cwd: &Path,
        skill_reader: Option<SkillReader>,
    ) -> Result<RegistryUpdate> {
        Ok(RegistryUpdate {
            registry,
            system_prompt: Some(self.system_prompt(default, cwd, skill_reader)?),
        })
    }
}

fn push_section(prompt: &mut String, name: &str, content: &str) {
    if !prompt.is_empty() {
        prompt.push_str("\n\n");
    }
    prompt.push_str(&format!("<{name}>\n{content}\n</{name}>"));
}
