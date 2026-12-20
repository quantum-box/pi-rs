//! Resource snapshots for native SDK hosts that own discovery and permissions.
use std::collections::{BTreeMap, HashMap};
use std::path::{Component, Path, PathBuf};

use pi_rs::{
    Error, ExtensionPackageOrigin, ExtensionPackageScope, Registry, RegistryUpdate, Result,
    SessionBuilder,
};

use crate::extension_resources::{
    ExtensionResourceAccess, ExtensionResourceGrant, ExtensionResourceKind,
};
use crate::package_install::cli::display_configured_source;
use crate::package_pattern::comparable_path;
use crate::package_resources::{
    PackageReadGrant, PackageResourcePaths, PackageResourceProvenance, PackageSettingsLayer,
    PackageSettingsScope, PreparedConfiguredPackages, PreparedPackageSlot, ResourcePathOrigin,
    ResourcePathSelection, declaration_source,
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

/// The grant that supplied a file in a loaded resource snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LoadedResourceOrigin {
    /// A direct grant supplied by the host.
    Host {
        grant_path: PathBuf,
        access: ExtensionResourceAccess,
    },
    /// A candidate proposed by an extension and approved by the host.
    Extension(ExtensionResourceGrant),
    /// A file selected from a prepared configured package's approved root.
    Package { grant_root: PathBuf },
}

/// A successfully loaded skill, prompt template, or theme and its origin.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedResource {
    pub kind: ExtensionResourceKind,
    pub name: String,
    /// The file path used by the loader.
    pub path: PathBuf,
    pub origin: LoadedResourceOrigin,
}

pub(crate) enum SelectedResourceGrant<'a> {
    File(&'a Path),
    Directory(&'a Path),
}

/// A combined snapshot with executable paths for the host to review.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackageResourceSnapshot {
    pub resources: ResourceSnapshot,
    pub extension_candidates: Vec<PathBuf>,
}

/// The prepared resource snapshot and its selected paths' provenance.
#[derive(Clone, Debug)]
pub struct PreparedPackageResourceSnapshot {
    pub snapshot: PackageResourceSnapshot,
    pub loaded: Vec<LoadedResource>,
    /// Exact candidate paths for use after separate executable approval.
    pub extension_command_origins: BTreeMap<PathBuf, ExtensionPackageOrigin>,
}

impl PackageResourceSnapshot {
    fn from_load(resources: ResourceSnapshot, provenance: &PackageResourceProvenance) -> Self {
        Self {
            resources,
            extension_candidates: provenance
                .extension_candidates
                .iter()
                .map(|entry| entry.path.clone())
                .collect(),
        }
    }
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

    /// Read host grants and approved extension grants and report the origin
    /// of every loaded skill, template, and theme, in that order and in
    /// snapshot order within each kind.
    ///
    /// Exact files precede directory scans. Within each kind and access mode,
    /// host grants precede extension grants, and the first grant that selects
    /// an equal path supplies its origin. The load uses the same validation,
    /// symlink policy, limits, and errors as combining the grants with
    /// [`ResourceReadGrants::with_extension_grants`].
    pub fn load_with_resource_provenance(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        approved: &[ExtensionResourceGrant],
    ) -> Result<(ResourceSnapshot, Vec<LoadedResource>)> {
        self.load_with_tracked_grants(grants, theme_directories, approved, None, |_, _| Ok(()))
            .map(|(snapshot, loaded)| (snapshot.resources, loaded))
    }

    /// Load a prepared configured package snapshot with host and approved
    /// extension grants and report the winning origin of each loaded resource.
    ///
    /// Selection matches combining the extension grants first and then calling
    /// [`Self::load_with_prepared_package_settings`]. Host and extension file
    /// grants precede package files, which precede resource directory scans.
    /// The records follow snapshot order within skills, templates and themes.
    /// Executable candidates are returned for separate approval.
    pub fn load_with_prepared_package_resource_provenance(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        approved: &[ExtensionResourceGrant],
        prepared: &PreparedConfiguredPackages,
        home: Option<&Path>,
    ) -> Result<(PackageResourceSnapshot, Vec<LoadedResource>)> {
        self.load_with_tracked_grants(
            grants,
            theme_directories,
            approved,
            Some((prepared, home)),
            |_, _| Ok(()),
        )
    }

    /// Load resources and retain the declaration that selected each executable.
    /// Pass the same user and project layers that produced the prepared plan.
    /// Candidates still require separate execution approval.
    pub fn load_with_prepared_package_command_origins(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        approved: &[ExtensionResourceGrant],
        prepared: &PreparedConfiguredPackages,
        home: Option<&Path>,
        settings: (PackageSettingsLayer<'_>, Option<PackageSettingsLayer<'_>>),
    ) -> Result<PreparedPackageResourceSnapshot> {
        let mut extension_command_origins = BTreeMap::new();
        let (snapshot, loaded) = self.load_with_tracked_grants(
            grants,
            theme_directories,
            approved,
            Some((prepared, home)),
            |path, slot| {
                let (layer, scope) = match slot.scope {
                    PackageSettingsScope::User => (Some(settings.0), ExtensionPackageScope::User),
                    PackageSettingsScope::Project => (settings.1, ExtensionPackageScope::Project),
                };
                let declaration = layer
                    .and_then(|layer| layer.packages.get(slot.index))
                    .ok_or_else(|| {
                        Error::Config(format!(
                            "missing {:?} package {} from the prepared settings snapshot",
                            slot.scope, slot.index
                        ))
                    })?;
                let source = display_configured_source(declaration_source(
                    slot.scope,
                    slot.index,
                    declaration,
                )?);
                extension_command_origins
                    .insert(path.to_owned(), ExtensionPackageOrigin { source, scope });
                Ok(())
            },
        )?;
        Ok(PreparedPackageResourceSnapshot {
            snapshot,
            loaded,
            extension_command_origins,
        })
    }

    fn load_with_tracked_grants(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        approved: &[ExtensionResourceGrant],
        prepared: Option<(&PreparedConfiguredPackages, Option<&Path>)>,
        selected_extension: impl FnMut(&Path, &PreparedPackageSlot) -> Result<()>,
    ) -> Result<(PackageResourceSnapshot, Vec<LoadedResource>)> {
        use ExtensionResourceAccess::{Directory, File};
        use ExtensionResourceKind::{PromptTemplate, Skill, Theme};

        let mut grant_origins = HashMap::new();
        let (mut grants, theme_directories) =
            grants.merge_extension_grants(theme_directories, approved, |grant| {
                let candidate = &grant.candidate;
                grant_origins.insert(
                    (candidate.kind, grant.access, candidate.path.as_path()),
                    LoadedResourceOrigin::Extension(grant.clone()),
                );
            });
        validate_grants(&grants, &theme_directories)?;
        let mut package_provenance = PackageResourceProvenance::default();
        if let Some((prepared, home)) = prepared {
            package_provenance = PackageResourcePaths::discover_prepared_with_provenance(
                prepared,
                home,
                selected_extension,
            )?;
            merge_package_file_grants(&mut grants, &mut package_provenance);
            for (kind, selections) in [
                (Skill, &package_provenance.skills),
                (PromptTemplate, &package_provenance.prompts),
                (Theme, &package_provenance.themes),
            ] {
                for selection in selections {
                    if let ResourcePathOrigin::Package { grant_root } = &selection.origin {
                        grant_origins.insert(
                            (kind, File, selection.path.as_path()),
                            LoadedResourceOrigin::Package {
                                grant_root: grant_root.clone(),
                            },
                        );
                    }
                }
            }
        }

        let mut origins = HashMap::<_, HashMap<_, _>>::new();
        let snapshot =
            self.load_paths_with_selection(&grants, &theme_directories, |kind, path, grant| {
                let (access, grant_path) = match grant {
                    SelectedResourceGrant::File(path) => (File, path),
                    SelectedResourceGrant::Directory(path) => (Directory, path),
                };
                origins
                    .entry(kind)
                    .or_default()
                    .entry(path.to_path_buf())
                    .or_insert_with(|| {
                        grant_origins
                            .get(&(kind, access, grant_path))
                            .cloned()
                            .unwrap_or_else(|| LoadedResourceOrigin::Host {
                                grant_path: grant_path.to_path_buf(),
                                access,
                            })
                    });
            })?;

        // Selection includes files the skill loader may skip. Use the
        // successful output to determine membership, names and order.
        let record = |kind, name: &str, path: &Path| LoadedResource {
            kind,
            name: name.to_owned(),
            path: path.to_path_buf(),
            origin: origins[&kind][path].clone(),
        };
        let loaded = snapshot
            .skills
            .skills
            .iter()
            .map(|item| record(Skill, &item.name, &item.path))
            .chain(
                snapshot
                    .templates
                    .iter()
                    .map(|item| record(PromptTemplate, &item.name, &item.path)),
            )
            .chain(
                snapshot
                    .themes
                    .themes()
                    .iter()
                    .map(|item| record(Theme, item.name(), item.path())),
            )
            .collect();
        Ok((
            PackageResourceSnapshot::from_load(snapshot, &package_provenance),
            loaded,
        ))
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

    /// Load the host-approved generations prepared from configured settings.
    /// A matched project delta keeps its precedence across package generations.
    /// Discovery filters the installed candidates fixed during preparation.
    /// Hosts can opt into exact home-relative restores when preparing local
    /// packages. Execution requires separate approval.
    pub fn load_with_prepared_package_settings(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        prepared: &PreparedConfiguredPackages,
        home: Option<&Path>,
    ) -> Result<(PackageResourceSnapshot, PackageResourceProvenance)> {
        validate_grants(grants, theme_directories)?;
        let provenance =
            PackageResourcePaths::discover_prepared_with_provenance(prepared, home, |_, _| Ok(()))?;
        self.load_package_paths(grants, theme_directories, provenance)
    }

    fn load_package_paths(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        mut provenance: PackageResourceProvenance,
    ) -> Result<(PackageResourceSnapshot, PackageResourceProvenance)> {
        let mut grants = grants.clone();
        merge_package_file_grants(&mut grants, &mut provenance);
        let resources = self.load_paths(&grants, theme_directories)?;
        let snapshot = PackageResourceSnapshot::from_load(resources, &provenance);
        Ok((snapshot, provenance))
    }

    fn load_paths(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
    ) -> Result<ResourceSnapshot> {
        self.load_paths_with_selection(grants, theme_directories, |_, _, _| {})
    }

    fn load_paths_with_selection(
        &self,
        grants: &ResourceReadGrants,
        theme_directories: &[PathBuf],
        mut selected: impl FnMut(ExtensionResourceKind, &Path, SelectedResourceGrant<'_>),
    ) -> Result<ResourceSnapshot> {
        use ExtensionResourceKind::{PromptTemplate, Skill, Theme};

        Ok(ResourceSnapshot {
            prompts: self.prompts.load(&grants.prompts, &grants.prompt_files)?,
            context: grants.context.load()?,
            skills: grants.skills.load_with_selection(
                &grants.skill_directories,
                |path, grant| {
                    selected(Skill, path, grant);
                },
            )?,
            templates: grants.templates.load_with_selection(
                &grants.template_directories,
                |path, grant| {
                    selected(PromptTemplate, path, grant);
                },
            )?,
            themes: grants
                .themes
                .load_with_selection(theme_directories, |path, grant| {
                    selected(Theme, path, grant);
                })?,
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

fn merge_package_file_grants(
    grants: &mut ResourceReadGrants,
    provenance: &mut PackageResourceProvenance,
) {
    merge_file_grants(&mut grants.skills.files, &mut provenance.skills);
    merge_file_grants(&mut grants.templates.files, &mut provenance.prompts);
    merge_file_grants(&mut grants.themes.files, &mut provenance.themes);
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
