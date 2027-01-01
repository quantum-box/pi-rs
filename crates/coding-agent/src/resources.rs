//! Context files, discoverable skills, and non-executable prompt templates.
use super::Cli;
use pi_rs::{Error, Result};
use pi_rs_coding_agent::prompt_template_arguments;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub struct Skill {
    pub path: PathBuf,
    pub description: String,
    pub automatic: bool,
}
#[derive(Clone)]
pub struct Prompt {
    pub path: PathBuf,
    pub body: String,
    pub description: String,
    pub argument_hint: Option<String>,
    pub(super) fallback_surrogate: Option<u16>,
}
#[derive(Clone, Default)]
pub struct Resources {
    pub instructions: String,
    pub system: Option<String>,
    pub append_system: String,
    pub skills: BTreeMap<String, Skill>,
    pub prompts: BTreeMap<String, Prompt>,
    pub(super) skill_load_order: Vec<String>,
    pub(super) prompt_load_order: Vec<String>,
    pub warnings: Vec<String>,
    collisions: Vec<ResourceCollision>,
    pub packages: super::packages::PackageResources,
    pub extensions: Vec<PathBuf>,
    pub(super) extension_command_origins: BTreeMap<PathBuf, pi_rs::ExtensionPackageOrigin>,
    pub(super) top_level_extension_origins:
        BTreeMap<PathBuf, super::resource_paths::TopLevelExtensionOrigin>,
    pub themes: Vec<PathBuf>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum CollisionKind {
    Skill,
    Prompt,
}

#[derive(Clone)]
struct ResourceCollision {
    kind: CollisionKind,
    name: String,
    loser: PathBuf,
}

#[derive(Default)]
struct Frontmatter {
    name: Option<String>,
    description: Option<String>,
    argument_hint: Option<String>,
    manual: bool,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum ResourceLoad {
    Cli,
    Startup,
    Discovered,
}

impl Resources {
    pub fn load_with_discovered(
        args: &Cli,
        discovered: &pi_rs::DiscoveredResources,
    ) -> Result<Self> {
        let mut resources = Self::load_inner(args, ResourceLoad::Cli)?;
        if discovered.skill_paths.is_empty()
            && discovered.prompt_paths.is_empty()
            && discovered.theme_paths.is_empty()
        {
            resources.finish_collisions();
            return Ok(resources);
        }
        let mut augmented = args.clone();
        augmented.no_skills = true;
        augmented.no_prompt_templates = true;
        augmented.no_themes = true;
        augmented.no_extensions = true;
        augmented.no_context_files = true;
        augmented.extensions.clear();
        augmented.skill = discovered
            .skill_paths
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect();
        augmented.prompt_template = discovered.prompt_paths.clone();
        augmented.themes = discovered.theme_paths.clone();
        let additions = match Self::load_inner(&augmented, ResourceLoad::Discovered) {
            Ok(additional) => vec![additional],
            Err(_) => {
                // A resource can disappear or become unreadable between the
                // extension callback and the host loading it. Keep the other
                // extensions' resources available in that case.
                let mut base = augmented.clone();
                base.skill.clear();
                base.prompt_template.clear();
                base.themes.clear();
                let mut loaded = Vec::new();
                for (kind, paths) in [
                    (0, &discovered.skill_paths),
                    (1, &discovered.prompt_paths),
                    (2, &discovered.theme_paths),
                ] {
                    for path in paths {
                        let mut one = base.clone();
                        match kind {
                            0 => one.skill.push(path.to_string_lossy().into_owned()),
                            1 => one.prompt_template.push(path.clone()),
                            _ => one.themes.push(path.clone()),
                        }
                        match Self::load_inner(&one, ResourceLoad::Discovered) {
                            Ok(additional) => loaded.push(additional),
                            Err(error) => resources.warnings.push(format!(
                                "Could not load discovered resource {}: {error}",
                                path.display()
                            )),
                        }
                    }
                }
                loaded
            }
        };
        for mut additional in additions {
            for name in additional.skill_load_order {
                let skill = additional.skills.remove(&name).expect("loaded skill");
                if resources
                    .skills
                    .values()
                    .any(|existing| same_resource_file(&existing.path, &skill.path))
                {
                    continue;
                }
                match resources.skills.entry(name.clone()) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        resources.skill_load_order.push(name);
                        entry.insert(skill);
                    }
                    std::collections::btree_map::Entry::Occupied(entry)
                        if !same_resource_file(&entry.get().path, &skill.path) =>
                    {
                        resources.collisions.push(ResourceCollision {
                            kind: CollisionKind::Skill,
                            name,
                            loser: skill.path,
                        });
                    }
                    _ => {}
                }
            }
            for name in additional.prompt_load_order {
                let prompt = additional.prompts.remove(&name).expect("loaded prompt");
                match resources.prompts.entry(name.clone()) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        resources.prompt_load_order.push(name);
                        entry.insert(prompt);
                    }
                    std::collections::btree_map::Entry::Occupied(entry)
                        if !same_resource_file(&entry.get().path, &prompt.path) =>
                    {
                        resources.collisions.push(ResourceCollision {
                            kind: CollisionKind::Prompt,
                            name,
                            loser: prompt.path,
                        });
                    }
                    _ => {}
                }
            }
            for theme in additional.themes {
                if !resources.themes.contains(&theme) {
                    resources.themes.push(theme);
                }
            }
            resources.warnings.extend(additional.warnings);
            resources.collisions.extend(additional.collisions);
        }
        resources.finish_collisions();
        Ok(resources)
    }

    pub fn load(args: &Cli) -> Result<Self> {
        let mut resources = Self::load_inner(args, ResourceLoad::Cli)?;
        resources.finish_collisions();
        Ok(resources)
    }

    pub(super) fn load_for_startup(args: &Cli) -> Result<Self> {
        let mut resources = Self::load_inner(args, ResourceLoad::Startup)?;
        resources.finish_collisions();
        Ok(resources)
    }

    fn finish_collisions(&mut self) {
        let mut reported: Vec<ResourceCollision> = Vec::new();
        for collision in self.collisions.drain(..) {
            let (kind, winner) = match collision.kind {
                CollisionKind::Skill => (
                    "skill",
                    self.skills.get(&collision.name).map(|skill| &skill.path),
                ),
                CollisionKind::Prompt => (
                    "prompt",
                    self.prompts.get(&collision.name).map(|prompt| &prompt.path),
                ),
            };
            let Some(winner) = winner else { continue };
            if same_resource_file(winner, &collision.loser)
                || reported.iter().any(|existing| {
                    existing.kind == collision.kind
                        && existing.name == collision.name
                        && same_resource_file(&existing.loser, &collision.loser)
                })
            {
                continue;
            }
            self.warnings.push(resource_collision(
                kind,
                &collision.name,
                winner,
                &collision.loser,
            ));
            reported.push(collision);
        }
    }

    fn load_inner(args: &Cli, load: ResourceLoad) -> Result<Self> {
        args.verify_project_workspace()?;
        let startup = load == ResourceLoad::Startup;
        let mut resources = Self {
            packages: super::packages::resources(args)?,
            ..Self::default()
        };
        if startup {
            resources.packages.themes = super::packages::startup_themes(args, false)?;
        }
        let agent = crate::config::agent_dir();
        let workspace = args.workspace.canonicalize()?;
        if !args.no_context_files {
            let mut directories: Vec<_> = workspace.ancestors().collect();
            directories.reverse();
            let shadowed = if args.project.is_none() {
                shadowed_context(&workspace)
            } else {
                None
            };
            let mut seen = std::collections::BTreeSet::new();
            for (index, directory) in std::iter::once(agent.as_path())
                .chain(directories)
                .enumerate()
            {
                // Explicit --project continues to use the core's project-scoped loader.
                if args.project.is_some() && directory.starts_with(&workspace) {
                    continue;
                }
                if let Some((path, resolved, text)) =
                    context_file(directory, &mut resources.warnings)
                    && (index == 0 || shadowed.as_ref() != Some(&path))
                    && seen.insert(resolved)
                {
                    resources
                        .instructions
                        .push_str(&format!("\n\n# Context {}\n{text}", path.display()));
                }
            }
        }
        use super::resource_paths::{self, ExplicitPath, Kind};
        let explicit_path = |path: &Path| match load {
            ResourceLoad::Discovered => ExplicitPath::Resolved(path.to_owned()),
            _ => ExplicitPath::Cli(path.to_owned()),
        };
        let explicit_skills = args.skill.iter().filter_map(|path| {
            if load == ResourceLoad::Discovered {
                resource_paths::skill_source_path(args, path).map(ExplicitPath::Resolved)
            } else {
                Some(ExplicitPath::Cli(PathBuf::from(path)))
            }
        });
        let mut transient = super::packages::transient_resources(args)?;
        if startup {
            transient.themes = super::packages::startup_themes(args, true)?;
        }
        let explicit_skills: Vec<_> = explicit_skills
            .chain(transient.skills.into_iter().map(ExplicitPath::Resolved))
            .collect();
        let explicit_prompts: Vec<_> = args
            .prompt_template
            .iter()
            .map(|path| explicit_path(path))
            .chain(transient.prompts.into_iter().map(ExplicitPath::Resolved))
            .collect();
        let explicit_themes: Vec<_> = args
            .themes
            .iter()
            .map(|path| explicit_path(path))
            .chain(transient.themes.into_iter().map(ExplicitPath::Resolved))
            .collect();
        let skill_roots = resource_paths::resolve(
            args,
            Kind::Skill,
            &resources.packages.skills,
            &explicit_skills,
            &mut resources.warnings,
        )?;
        let prompt_roots = resource_paths::resolve(
            args,
            Kind::Prompt,
            &resources.packages.prompts,
            &explicit_prompts,
            &mut resources.warnings,
        )?;
        let explicit_extensions: Vec<_> = args
            .extensions
            .iter()
            .filter(|entry| {
                !resource_paths::named_extension(entry)
                    && !super::packages::is_package_source(entry, &workspace)
            })
            .map(|entry| explicit_path(Path::new(entry)))
            .chain(transient.extensions.into_iter().map(ExplicitPath::Resolved))
            .collect();
        let package_origins = &resources.packages.extension_command_origins;
        let selected_origins = &mut resources.extension_command_origins;
        let top_level_origins = &mut resources.top_level_extension_origins;
        resources.extensions = resource_paths::resolve_with_package_selection(
            args,
            Kind::Extension,
            (&resources.packages.extensions, package_origins),
            &explicit_extensions,
            &mut resources.warnings,
            |load_path, package_path, top_level| {
                if let Some(origin) = top_level {
                    top_level_origins.insert(load_path.to_owned(), origin);
                } else if let Some(origin) = package_origins.get(package_path) {
                    selected_origins
                        .entry(load_path.to_owned())
                        .or_insert_with(|| origin.origin.clone());
                }
            },
        )?;
        if args.no_extensions {
            resources.packages.extension_packages.clear();
        }
        resources
            .packages
            .extension_packages
            .extend(transient.extension_packages);
        resources.themes = resource_paths::resolve(
            args,
            Kind::Theme,
            &resources.packages.themes,
            &explicit_themes,
            &mut resources.warnings,
        )?;
        let project_config = workspace.join(".pi");
        let discover_prompt = |name: &str| {
            let project = project_config.join(name);
            let user = agent.join(name);
            (args.trusted && project.is_file())
                .then_some(project)
                .or_else(|| user.is_file().then_some(user))
        };
        resources.system = if let Some(argument) = &args.system_prompt {
            Some(prompt_argument(&workspace, &argument.to_string_lossy())?)
        } else {
            discover_prompt("SYSTEM.md")
                .as_deref()
                .map(read_without_bom)
                .transpose()?
        }
        .filter(|text| !text.is_empty());
        resources.append_system = if args.append_system_prompt.is_empty() {
            discover_prompt("APPEND_SYSTEM.md")
                .as_deref()
                .map(read_without_bom)
                .transpose()?
                .unwrap_or_default()
        } else {
            args.append_system_prompt
                .iter()
                .filter(|argument| !argument.is_empty())
                .map(|argument| prompt_argument(&workspace, argument))
                .collect::<Result<Vec<_>>>()?
                .join("\n\n")
        };
        for path in skill_roots {
            match parse_skill(&path, &mut resources.warnings) {
                Ok(Some((name, skill))) => match resources.skills.entry(name.clone()) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        resources.skill_load_order.push(name);
                        entry.insert(skill);
                    }
                    std::collections::btree_map::Entry::Occupied(entry)
                        if !same_resource_file(&entry.get().path, &skill.path) =>
                    {
                        resources.collisions.push(ResourceCollision {
                            kind: CollisionKind::Skill,
                            name: name.clone(),
                            loser: skill.path,
                        });
                    }
                    _ => {}
                },
                Ok(None) => {}
                Err(error) if path.file_name().is_some_and(|name| name == "SKILL.md") => {
                    resources
                        .warnings
                        .push(format!("{}: {error}", path.display()));
                }
                Err(_) => {}
            }
        }
        for root in prompt_roots {
            let mut files = if root.is_file() {
                if root
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().ends_with(".md"))
                {
                    vec![root]
                } else {
                    Vec::new()
                }
            } else {
                std::fs::read_dir(root)
                    .into_iter()
                    .flatten()
                    .filter_map(|entry| entry.ok())
                    .map(|entry| entry.path())
                    .filter(|path| {
                        path.is_file() && path.extension().is_some_and(|ext| ext == "md")
                    })
                    .collect()
            };
            files.sort();
            for path in files {
                let Some(name) = path.file_stem().and_then(|name| name.to_str()) else {
                    continue;
                };
                match parse_prompt(&path) {
                    Ok(prompt) => match resources.prompts.entry(name.into()) {
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            resources.prompt_load_order.push(name.to_owned());
                            entry.insert(prompt);
                        }
                        std::collections::btree_map::Entry::Occupied(entry)
                            if !same_resource_file(&entry.get().path, &prompt.path) =>
                        {
                            resources.collisions.push(ResourceCollision {
                                kind: CollisionKind::Prompt,
                                name: name.into(),
                                loser: prompt.path,
                            });
                        }
                        _ => {}
                    },
                    Err(error) => resources
                        .warnings
                        .push(format!("{}: {error}", path.display())),
                }
            }
        }
        if resources.instructions.len() > 256 * 1024 {
            return Err(Error::Config("context files exceed size limit".into()));
        }
        Ok(resources)
    }
    pub fn system_prompt_sections(
        &self,
        base: &str,
        tools: &[pi_rs::ToolSpec],
        workspace: &Path,
    ) -> (String, Vec<(String, String)>) {
        let preamble = self.system.as_deref().unwrap_or(base).to_owned();
        let mut sections = Vec::new();
        if self.system.is_none() {
            let mut listing = String::new();
            if tools.is_empty() {
                listing.push_str("(none)\n");
            }
            for tool in tools {
                listing.push_str(&format!("- {}: {}\n", tool.name, tool.description));
            }
            listing.push_str("Additional tools may be available.");
            sections.push(("tools".into(), listing));

            let mut rules = String::new();
            if tools.iter().any(|tool| tool.name == "read") {
                rules.push_str("- Use read to inspect files before editing them.\n");
            }
            if tools.iter().any(|tool| tool.name == "edit") {
                rules.push_str("- Use edit for targeted changes. Batch changes to one file in a single call.\n- Each edits[].oldText must exactly and uniquely match the original file. Keep matches short and non-overlapping; merge nearby changes without including large unchanged regions.\n");
            }
            if tools.iter().any(|tool| tool.name == "write") {
                rules.push_str("- Use write only for new files or complete rewrites.\n");
            }
            rules.push_str("- Be concise in your responses.\n- Show file paths clearly when working with files.");
            sections.push(("rules".into(), rules));
        }
        if !self.append_system.is_empty() {
            sections.push(("addendum".into(), self.append_system.clone()));
        }
        if !self.instructions.is_empty() {
            sections.push(("project_context".into(), self.instructions.clone()));
        }
        let reader = ["read", "bash", "powershell"]
            .into_iter()
            .find(|name| tools.iter().any(|tool| tool.name == *name));
        let automatic = self
            .skills
            .iter()
            .filter(|(_, skill)| skill.automatic)
            .collect::<Vec<_>>();
        if let Some(reader) = reader
            && !automatic.is_empty()
        {
            let mut skills = format!(
                "The following skills provide specialized instructions for specific tasks.\nUse {reader} to load a skill's file when the task matches its description.\nResolve relative paths against the skill's directory (parent of SKILL.md). Use absolute paths in tool calls.\n\n<available_skills>\n"
            );
            for (name, skill) in automatic {
                skills.push_str(&format!("  <skill>\n    <name>{}</name>\n    <description>{}</description>\n    <location>{}</location>\n  </skill>\n", xml(name), xml(&skill.description), xml(&skill.path.to_string_lossy())));
            }
            skills.push_str("</available_skills>");
            sections.push(("skills".into(), skills));
        }
        sections.push(("cwd".into(), workspace.display().to_string()));
        (preamble, sections)
    }

    pub(super) fn has_prompt_command(&self, input: &str) -> bool {
        split_skill_command(input).is_some_and(|(name, _)| self.skills.contains_key(name))
            || prompt_template_arguments::split_command(input)
                .is_some_and(|(name, _)| self.prompts.contains_key(name))
    }

    pub fn expand(&self, input: &str) -> Option<String> {
        if let Some((name, arguments)) = split_skill_command(input)
            && let Some(skill) = self.skills.get(name)
        {
            match read_resource(&skill.path).and_then(|text| frontmatter(&text)) {
                Ok((_, body)) => {
                    return Some(pi_rs_coding_agent::skill_resources::format_skill_invocation(
                        name,
                        &skill.path,
                        &body,
                        arguments,
                    ));
                }
                Err(error) => {
                    eprintln!("Could not expand skill {}: {error}", skill.path.display())
                }
            }
        }
        prompt_template_arguments::expand_command(input, |name| {
            self.prompts.get(name).map(|prompt| prompt.body.as_str())
        })
    }
}

fn split_skill_command(input: &str) -> Option<(&str, &str)> {
    let command = input.strip_prefix("/skill:")?;
    Some(command.split_once(' ').unwrap_or((command, "")))
}

fn xml(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
fn resource_path(workspace: &Path, path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
    {
        return PathBuf::from(home).join(rest);
    }
    let path = PathBuf::from(path);
    if path.is_absolute() {
        path
    } else {
        workspace.join(path)
    }
}
// Pi's collision diagnostics identify both the resource in use and the one
// ignored. Treat aliases to the same file as one resource.
fn same_resource_file(left: &Path, right: &Path) -> bool {
    left == right || matches!((left.canonicalize(), right.canonicalize()), (Ok(a), Ok(b)) if a == b)
}

fn resource_collision(kind: &str, name: &str, winner: &Path, loser: &Path) -> String {
    format!(
        "Duplicate {kind} {name} at {}; using {}",
        loser.display(),
        winner.display()
    )
}

fn validate_skill(name: &str, skill: &Skill, warnings: &mut Vec<String>) {
    let mut warning = |message: &str| warnings.push(format!("{}: {message}", skill.path.display()));
    let name_length = name.encode_utf16().count();
    if name_length > 64 {
        warning(&format!("name exceeds 64 characters ({name_length})"));
    }
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        warning("name contains invalid characters (must be lowercase a-z, 0-9, hyphens only)");
    }
    if name.starts_with('-') || name.ends_with('-') {
        warning("name must not start or end with a hyphen");
    }
    if name.contains("--") {
        warning("name must not contain consecutive hyphens");
    }
    let description_length = skill.description.encode_utf16().count();
    if description_length > 1024 {
        warning(&format!(
            "description exceeds 1024 characters ({description_length})"
        ));
    }
}

fn parse_skill(path: &Path, warnings: &mut Vec<String>) -> Result<Option<(String, Skill)>> {
    let text = match read_resource(path) {
        Ok(text) => text,
        Err(error) => {
            warnings.push(format!("{}: {error}", path.display()));
            return Ok(None);
        }
    };
    let (metadata, _) = frontmatter(&text)?;
    let description = metadata
        .description
        .filter(|text| !text.trim_matches(is_prompt_space).is_empty());
    let declared = path.file_name().is_some_and(|name| name == "SKILL.md");
    if description.is_none() && !declared {
        return Ok(None);
    }
    if description.is_none() {
        warnings.push(format!("{}: description is required", path.display()));
    }
    let name = metadata
        .name
        .filter(|name| !name.is_empty())
        .or_else(|| path.parent()?.file_name()?.to_str().map(str::to_owned))
        .ok_or_else(|| Error::Config("skill name is required".into()))?;
    let skill = Skill {
        path: path.to_owned(),
        description: description.clone().unwrap_or_default(),
        automatic: !metadata.manual,
    };
    validate_skill(&name, &skill, warnings);
    Ok(description.map(|_| (name, skill)))
}

fn parse_prompt(path: &Path) -> Result<Prompt> {
    let (metadata, body) = frontmatter(&read_resource(path)?)?;
    let mut fallback_surrogate = None;
    let description = metadata
        .description
        .filter(|description| !description.is_empty())
        .unwrap_or_else(|| {
            let first = body
                .lines()
                .find(|line| !line.trim_matches(is_prompt_space).is_empty())
                .unwrap_or_default();
            // Pi's String.slice and length count UTF-16 code units. A slice
            // through a surrogate pair is encoded as a replacement character
            // when displayed as UTF-8.
            let mut units = first.encode_utf16();
            let prefix: Vec<_> = units.by_ref().take(60).collect();
            let mut description = String::from_utf16_lossy(&prefix);
            if units.next().is_some() {
                fallback_surrogate = prefix
                    .last()
                    .copied()
                    .filter(|unit| (0xd800..=0xdbff).contains(unit));
                description.push_str("...");
            }
            description
        });
    Ok(Prompt {
        path: path.to_owned(),
        description,
        fallback_surrogate,
        argument_hint: metadata.argument_hint.filter(|hint| !hint.is_empty()),
        body,
    })
}

fn frontmatter(text: &str) -> Result<(Frontmatter, String)> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
    let Some(end) = normalized
        .strip_prefix("---")
        .and_then(|rest| rest.find("\n---"))
        .map(|index| index + 3)
    else {
        return Ok((Frontmatter::default(), normalized));
    };
    let yaml = normalized.get(4..=end).unwrap_or_default();
    let value: serde_yaml::Value =
        serde_yaml::from_str(yaml).map_err(|error| Error::Config(error.to_string()))?;
    let metadata = Frontmatter {
        name: value
            .get("name")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        description: value
            .get("description")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        argument_hint: value
            .get("argument-hint")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        manual: value
            .get("disable-model-invocation")
            .and_then(|v| v.as_bool())
            == Some(true),
    };
    let body = &normalized[end + 4..];
    Ok((metadata, body.trim_matches(is_prompt_space).into()))
}
fn context_file(
    directory: &Path,
    warnings: &mut Vec<String>,
) -> Option<(PathBuf, PathBuf, String)> {
    for filename in [
        "AGENTS.override.md",
        "AGENTS.md",
        "AGENTS.MD",
        "CLAUDE.md",
        "CLAUDE.MD",
    ] {
        let path = directory.join(filename);
        if !path.is_file() {
            continue;
        }
        match path
            .canonicalize()
            .map_err(Error::from)
            .and_then(|resolved| read_without_bom(&path).map(|text| (resolved, text)))
        {
            Ok((resolved, text)) => return Some((path, resolved, text)),
            Err(error) => warnings.push(format!(
                "Warning: Could not read {}: {error}",
                path.display()
            )),
        }
    }
    None
}

fn shadowed_context(workspace: &Path) -> Option<PathBuf> {
    let worktree = workspace
        .ancestors()
        .find(|directory| directory.join(".git").exists())?;
    let git_file = worktree.join(".git");
    if !git_file.is_file() {
        return None;
    }
    let link = read(&git_file).ok()?;
    let git_dir = worktree.join(link.trim().strip_prefix("gitdir: ")?.trim());
    if !git_dir.join("HEAD").is_file() {
        return None;
    }
    let common = read(&git_dir.join("commondir")).ok()?;
    let common = git_dir.join(common.trim()).canonicalize().ok()?;
    let main = common.parent()?;
    if main == worktree
        || !worktree.starts_with(main)
        || main.join(".git").canonicalize().ok()? != common
    {
        return None;
    }
    let (path, _, _) = context_file(worktree, &mut Vec::new())?;
    Some(main.join(path.file_name()?))
}

fn prompt_argument(workspace: &Path, argument: &str) -> Result<String> {
    let path = resource_path(workspace, argument);
    if path.is_file() {
        read_without_bom(&path)
    } else {
        Ok(argument.into())
    }
}
fn read_without_bom(path: &Path) -> Result<String> {
    let bytes = read_bytes(path)?;
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
    Ok(String::from_utf8_lossy(bytes).into_owned())
}
// Pi reads skill and prompt files as UTF-8 text, replacing malformed byte
// sequences. Keep the BOM for the frontmatter parser to handle exactly once.
fn read_resource(path: &Path) -> Result<String> {
    Ok(String::from_utf8_lossy(&read_bytes(path)?).into_owned())
}
fn read(path: &Path) -> Result<String> {
    String::from_utf8(read_bytes(path)?)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error).into())
}
fn read_bytes(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(64 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 64 * 1024 {
        return Err(Error::Config(format!(
            "{} exceeds resource size limit",
            path.display()
        )));
    }
    Ok(bytes)
}
pub(super) use pi_rs_coding_agent::skill_resources::skill_invocation;

pub(super) fn is_prompt_space(character: char) -> bool {
    (character.is_whitespace() && character != '\u{0085}') || character == '\u{feff}'
}

#[cfg(test)]
mod tests {
    #[test]
    fn discovered_resources_remain_available_when_auto_discovery_is_disabled() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let skill = directory.path().join("skills/example/SKILL.md");
        let prompt = directory.path().join("prompts/greet.md");
        let theme = directory.path().join("themes/example.json");
        #[cfg(unix)]
        let (theme, other_theme) = (theme.with_file_name("example.json "), theme);
        let original = directory.path().join("existing/greet.md");
        for path in [&skill, &prompt, &theme, &original] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        }
        std::fs::write(
            &skill,
            "---\nname: example\ndescription: Example skill\n---\nSkill instructions",
        )
        .unwrap();
        std::fs::write(&prompt, "Say hello to $ARGUMENTS").unwrap();
        std::fs::write(&original, "Existing prompt: $ARGUMENTS").unwrap();
        std::fs::write(&theme, "{}").unwrap();
        #[cfg(unix)]
        std::fs::write(other_theme, "{}").unwrap();
        let mut args =
            super::Cli::parse_from(["pi", "--no-skills", "--no-prompt-templates", "--no-themes"]);
        args.workspace = directory.path().into();
        let mut discovered = pi_rs::DiscoveredResources {
            skill_paths: vec![skill],
            prompt_paths: vec![prompt],
            theme_paths: vec![theme.clone()],
        };
        let resources = super::Resources::load_with_discovered(&args, &discovered).unwrap();
        assert!(resources.skills.contains_key("example"));
        assert!(resources.expand("/greet world").unwrap().contains("world"));
        assert!(resources.themes.contains(&theme.canonicalize().unwrap()));
        args.prompt_template.push(original);
        let resources = super::Resources::load_with_discovered(&args, &discovered).unwrap();
        assert!(
            resources
                .expand("/greet world")
                .unwrap()
                .contains("Existing prompt: world")
        );
        let missing = directory.path().join("missing/SKILL.md");
        discovered.skill_paths.push(missing.clone());
        let resources = super::Resources::load_with_discovered(&args, &discovered).unwrap();
        assert!(resources.skills.contains_key("example"));
        assert!(
            resources
                .expand("/greet world")
                .unwrap()
                .contains("Existing prompt: world")
        );
        assert!(resources.themes.contains(&theme.canonicalize().unwrap()));
        assert!(resources.warnings.iter().any(|warning| {
            warning
                .replace('\\', "/")
                .contains(&missing.to_string_lossy().replace('\\', "/"))
        }));
    }
    use super::*;
    #[test]
    fn skill_discovery_honors_declared_roots_hidden_paths_and_local_ignores() {
        use super::super::resource_paths::skill_files;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        for path in [
            "declared/SKILL.md",
            "declared/child/SKILL.md",
            "group/second/SKILL.md",
            "group/nested-legacy.md",
            "git-hidden/SKILL.md",
            "ignore-hidden/SKILL.md",
            "fd-hidden/SKILL.md",
            ".private/SKILL.md",
            "node_modules/vendor/SKILL.md",
            "legacy.md",
        ] {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "---\ndescription: fixture\n---\nSkill content").unwrap();
        }
        std::fs::write(root.join(".gitignore"), "git-hidden/\n").unwrap();
        std::fs::write(root.join(".ignore"), "ignore-hidden/\n").unwrap();
        std::fs::write(root.join(".fdignore"), "fd-hidden/\n").unwrap();
        assert_eq!(
            skill_files(root),
            [
                root.join("declared/SKILL.md"),
                root.join("group/second/SKILL.md"),
                root.join("legacy.md"),
            ],
        );
        let declared = root.join("declared");
        assert_eq!(skill_files(&declared), [declared.join("SKILL.md")]);
    }

    #[test]
    fn duplicate_resources_report_winner_and_ignored_path_for_explicit_and_discovered() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let skill_a = root.join("first").join("SKILL.md");
        let skill_b = root.join("second").join("SKILL.md");
        let skill_c = root.join("third").join("SKILL.md");
        let prompt_a = root.join("first").join("greet.md");
        let prompt_b = root.join("second").join("greet.md");
        let prompt_c = root.join("third").join("greet.md");
        for path in [
            &skill_a, &skill_b, &skill_c, &prompt_a, &prompt_b, &prompt_c,
        ] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        }
        std::fs::write(
            &skill_a,
            "---\nname: shared\ndescription: first\n---\nFirst",
        )
        .unwrap();
        std::fs::write(
            &skill_b,
            "---\nname: shared\ndescription: second\n---\nSecond",
        )
        .unwrap();
        std::fs::write(
            &skill_c,
            "---\nname: shared\ndescription: third\n---\nThird",
        )
        .unwrap();
        std::fs::write(&prompt_c, "third prompt").unwrap();
        std::fs::write(&prompt_a, "first prompt").unwrap();
        std::fs::write(&prompt_b, "second prompt").unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = root.into();
        args.skill = vec![
            skill_a.to_string_lossy().into_owned(),
            skill_b.to_string_lossy().into_owned(),
        ];
        args.prompt_template = vec![root.join("first/greet.md"), root.join("second/greet.md")];
        let resources = Resources::load(&args).unwrap();
        let skill_warning = format!(
            "Duplicate skill shared at {}; using {}",
            skill_b.display(),
            skill_a.display()
        );
        let prompt_warning = format!(
            "Duplicate prompt greet at {}; using {}",
            prompt_b.display(),
            prompt_a.display()
        );
        assert!(
            resources.warnings.contains(&skill_warning),
            "{:?}",
            resources.warnings
        );
        assert!(
            resources.warnings.contains(&prompt_warning),
            "{:?}",
            resources.warnings
        );
        assert_eq!(resources.skills["shared"].path, skill_a);
        assert_eq!(resources.prompts["greet"].body, "first prompt");

        args.skill.truncate(1);
        args.prompt_template.truncate(1);
        let discovered = pi_rs::DiscoveredResources {
            skill_paths: vec![skill_b.clone(), skill_c.clone()],
            prompt_paths: vec![prompt_b.clone(), prompt_c.clone()],
            theme_paths: vec![],
        };
        let resources = Resources::load_with_discovered(&args, &discovered).unwrap();
        assert!(
            resources.warnings.contains(&skill_warning),
            "{:?}",
            resources.warnings
        );
        assert!(
            resources.warnings.contains(&prompt_warning),
            "{:?}",
            resources.warnings
        );
        assert_eq!(resources.skills["shared"].path, skill_a);
        assert_eq!(resources.prompts["greet"].body, "first prompt");
        let third_skill_warning = format!(
            "Duplicate skill shared at {}; using {}",
            skill_c.display(),
            skill_a.display()
        );
        let third_prompt_warning = format!(
            "Duplicate prompt greet at {}; using {}",
            prompt_c.display(),
            prompt_a.display()
        );
        assert!(
            resources.warnings.contains(&third_skill_warning),
            "{:?}",
            resources.warnings
        );
        assert!(
            resources.warnings.contains(&third_prompt_warning),
            "{:?}",
            resources.warnings
        );
        assert!(!resources.warnings.iter().any(|warning| {
            warning.contains(&format!("using {}", skill_b.display()))
                || warning.contains(&format!("using {}", prompt_b.display()))
        }));

        // A missing path is diagnosed while the later files still report the
        // winner from the original resource set.
        let mut recovered = discovered.clone();
        recovered.skill_paths.push(root.join("missing/SKILL.md"));
        let resources = Resources::load_with_discovered(&args, &recovered).unwrap();
        for warning in [
            &skill_warning,
            &prompt_warning,
            &third_skill_warning,
            &third_prompt_warning,
        ] {
            assert!(
                resources.warnings.contains(warning),
                "{:?}",
                resources.warnings
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn prompt_symlink_alias_does_not_report_a_collision() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let first = directory.path().join("first");
        let second = directory.path().join("second");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        std::fs::write(first.join("greet.md"), "hello").unwrap();
        std::os::unix::fs::symlink(first.join("greet.md"), second.join("greet.md")).unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = directory.path().into();
        args.prompt_template = vec![first, second];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.prompts["greet"].body, "hello");
        assert!(
            !resources
                .warnings
                .iter()
                .any(|warning| warning.contains("Duplicate prompt greet"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn skill_symlink_keeps_its_location_and_deduplicates_the_target() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let canonical = directory.path().canonicalize().unwrap();
        let root = dunce::simplified(&canonical).to_owned();
        let target = root.join("target/SKILL.md");
        let alias = root.join("alias/SKILL.md");
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::create_dir_all(alias.parent().unwrap()).unwrap();
        std::fs::write(
            &target,
            "---\ndescription: example\n---\nRead reference.txt",
        )
        .unwrap();
        std::os::unix::fs::symlink(&target, &alias).unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = root;
        args.skill = vec![
            alias.to_string_lossy().into(),
            target.to_string_lossy().into(),
        ];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.skills.len(), 1);
        assert_eq!(resources.skills["alias"].path, alias);
        let expanded = resources.expand("/skill:alias").unwrap();
        assert!(expanded.contains(&format!("location=\"{}\"", alias.display())));
        assert!(expanded.contains(&format!(
            "References are relative to {}.",
            alias.parent().unwrap().display()
        )));
        assert!(
            !resources
                .warnings
                .iter()
                .any(|warning| warning.contains("Duplicate skill"))
        );
        let discovered = pi_rs::DiscoveredResources {
            skill_paths: vec![target],
            ..Default::default()
        };
        let resources = Resources::load_with_discovered(&args, &discovered).unwrap();
        assert_eq!(resources.skills.len(), 1);
        assert_eq!(resources.skills["alias"].path, alias);
    }

    #[test]
    fn skill_path_normalizes_dot_components_without_resolving_symlinks() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let canonical = directory.path().canonicalize().unwrap();
        let root = canonical.clone();
        let path = root.join("example/SKILL.md");
        std::fs::create_dir_all(root.join("example/child")).unwrap();
        std::fs::write(&path, "---\ndescription: example\n---\nbody").unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = root;
        #[cfg(not(windows))]
        let explicit = path
            .parent()
            .unwrap()
            .join("child/../SKILL.md")
            .to_string_lossy()
            .into_owned();
        #[cfg(windows)]
        let explicit = format!(r"{}\example\child\..\SKILL.md", canonical.display());
        args.skill = vec![explicit];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.skills["example"].path, path);
        #[cfg(not(windows))]
        let pattern = canonical
            .join("example/child/../*")
            .to_string_lossy()
            .into_owned();
        #[cfg(windows)]
        let pattern = format!(r"{}\example\child\..\*", canonical.display());
        args.skill = vec![pattern];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.skills["example"].path, path);
    }

    #[test]
    fn skill_metadata_warnings_preserve_loadable_skills() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("SKILL.md");
        let description = "x".repeat(1025);
        std::fs::write(
            &file,
            format!("---\nname: -Bad--name\ndescription: {description}\n---\nBody"),
        )
        .unwrap();
        let mut warnings = Vec::new();
        let (name, _skill) = parse_skill(&file, &mut warnings).unwrap().unwrap();
        assert_eq!(name, "-Bad--name");
        assert_eq!(warnings.len(), 4);
        assert!(
            warnings
                .iter()
                .any(|message| message.contains("exceeds 1024"))
        );
        assert!(warnings.iter().all(|message| message.contains("SKILL.md")));
    }

    #[test]
    fn explicit_skill_paths_reject_non_markdown_files_without_hiding_valid_skills() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let invalid = directory.path().join("instruction.txt");
        let valid = directory.path().join("valid.md");
        std::fs::write(
            &invalid,
            "---\nname: rejected\ndescription: example\n---\nbody",
        )
        .unwrap();
        std::fs::write(
            &valid,
            "---\nname: accepted\ndescription: example\n---\nbody",
        )
        .unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = directory.path().to_owned();
        args.skill = vec![
            invalid.to_string_lossy().into(),
            valid.to_string_lossy().into(),
        ];
        let resources = Resources::load(&args).unwrap();
        assert!(!resources.skills.contains_key("rejected"));
        assert!(resources.skills.contains_key("accepted"));
        assert!(resources.warnings.iter().any(|warning| {
            warning.contains("skill path is not a markdown file")
                && warning.contains("instruction.txt")
        }));
    }

    #[test]
    fn missing_explicit_skill_warns_and_preserves_other_resources() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let missing = directory.path().join("missing.md");
        let valid = directory.path().join("valid.md");
        std::fs::write(
            &valid,
            "---\nname: accepted\ndescription: example\n---\nbody",
        )
        .unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = directory.path().to_owned();
        args.skill = vec![
            missing.to_string_lossy().into(),
            valid.to_string_lossy().into(),
        ];
        let resources = Resources::load(&args).unwrap();
        assert!(resources.skills.contains_key("accepted"));
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("missing.md")
                    && warning.contains("skill path does not exist"))
        );
        args.skill = vec![directory.path().join("none-*.md").to_string_lossy().into()];
        assert!(Resources::load(&args).is_err());
    }

    #[test]
    fn missing_skill_under_workspace_with_glob_characters_is_not_a_glob() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path().join("workspace[1]");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(
            workspace.join("valid.md"),
            "---\nname: accepted\ndescription: example\n---\nbody",
        )
        .unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = workspace;
        args.skill = vec!["missing/file.md".into(), "valid.md".into()];
        let resources = Resources::load(&args).unwrap();
        assert!(resources.skills.contains_key("accepted"));
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("skill path does not exist"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn explicit_skill_suffix_is_checked_before_following_symlinks() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let non_markdown = root.join("target.txt");
        let markdown = root.join("target.md");
        let accepted = root.join("accepted.md");
        let rejected = root.join("rejected.txt");
        std::fs::write(
            &non_markdown,
            "---\nname: shared\ndescription: from alias\n---\nbody",
        )
        .unwrap();
        std::fs::write(
            &markdown,
            "---\nname: shared\ndescription: later\n---\nbody",
        )
        .unwrap();
        std::os::unix::fs::symlink(&non_markdown, &accepted).unwrap();
        std::os::unix::fs::symlink(&markdown, &rejected).unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = root.to_owned();
        args.skill = vec![
            rejected.to_string_lossy().into(),
            accepted.to_string_lossy().into(),
            markdown.to_string_lossy().into(),
        ];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.skills["shared"].description, "from alias");
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("rejected.txt")
                    && warning.contains("skill path is not a markdown file"))
        );
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("Duplicate skill shared"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn explicit_skill_alias_uses_its_name_and_declared_file_status() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let source = root.join("source.txt");
        let alias = root.join("alias/entry.md");
        let declared = root.join("declared/SKILL.md");
        std::fs::create_dir_all(alias.parent().unwrap()).unwrap();
        std::fs::create_dir_all(declared.parent().unwrap()).unwrap();
        std::fs::write(&source, "---\ndescription: example\n---\nbody").unwrap();
        std::os::unix::fs::symlink(&source, &alias).unwrap();
        std::os::unix::fs::symlink(&source, &declared).unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = root;
        args.skill = vec![alias.to_string_lossy().into()];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.skills["alias"].path, alias);
        std::fs::write(&source, "---\nname: invalid--name\n---\nbody").unwrap();
        let resources = Resources::load(&args).unwrap();
        assert!(resources.warnings.is_empty());
        args.skill = vec![declared.to_string_lossy().into()];
        let resources = Resources::load(&args).unwrap();
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("description is required"))
        );
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("consecutive hyphens"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn explicit_skill_suffix_checks_lexically_normalized_path() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let target = root.join("other/deep");
        std::fs::create_dir_all(&target).unwrap();
        std::os::unix::fs::symlink(&target, root.join("link")).unwrap();
        std::fs::write(
            root.join("instruction.txt"),
            "---\nname: rejected\ndescription: example\n---\nbody",
        )
        .unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = root.clone();
        args.skill = vec![
            root.join("link/../instruction.txt")
                .to_string_lossy()
                .into(),
        ];
        let resources = Resources::load(&args).unwrap();
        assert!(resources.skills.is_empty());
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("skill path is not a markdown file"))
        );
    }

    #[test]
    fn skill_description_uses_ecmascript_whitespace() {
        let directory = tempfile::tempdir().unwrap();
        let declared = directory.path().join("SKILL.md");
        let legacy = directory.path().join("legacy.md");
        for path in [&declared, &legacy] {
            std::fs::write(
                path,
                "---\nname: fixture\ndescription: \"\\uFEFF\"\n---\nBody",
            )
            .unwrap();
            let mut warnings = Vec::new();
            assert!(parse_skill(path, &mut warnings).unwrap().is_none());
            assert_eq!(
                warnings
                    .iter()
                    .any(|warning| warning.contains("description is required")),
                path == &declared
            );

            std::fs::write(
                path,
                "---\nname: fixture\ndescription: \"\\u0085\"\n---\nBody",
            )
            .unwrap();
            let mut warnings = Vec::new();
            let (name, skill) = parse_skill(path, &mut warnings).unwrap().unwrap();
            assert_eq!(name, "fixture");
            assert_eq!(skill.description, "\u{0085}");
            assert!(warnings.is_empty());
        }
    }

    #[test]
    fn declared_skill_reports_description_and_name_errors_together() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let declared = directory.path().join("SKILL.md");
        std::fs::write(&declared, "---\nname: -Bad--name\n---\nBody").unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-themes",
            "--no-extensions",
            "--no-context-files",
        ]);
        args.workspace = directory.path().to_owned();
        args.skill.push(declared.to_string_lossy().into_owned());
        let resources = Resources::load(&args).unwrap();
        assert!(!resources.skills.contains_key("-Bad--name"));
        for message in [
            "description is required",
            "invalid characters",
            "start or end",
            "consecutive hyphens",
        ] {
            assert!(
                resources
                    .warnings
                    .iter()
                    .any(|warning| warning.contains(message) && warning.contains("SKILL.md")),
                "missing {message}: {:?}",
                resources.warnings
            );
        }
        let legacy = directory.path().join("legacy.md");
        std::fs::write(&legacy, "---\nname: -Bad--name\n---\nBody").unwrap();
        let mut warnings = Vec::new();
        assert!(parse_skill(&legacy, &mut warnings).unwrap().is_none());
        assert!(warnings.is_empty());
    }

    #[test]
    fn unreadable_legacy_skill_reports_read_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("vanished.md");
        let mut warnings = Vec::new();
        assert!(parse_skill(&path, &mut warnings).unwrap().is_none());
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("vanished.md"));
    }

    #[test]
    fn prompt_arguments_accept_text_and_workspace_relative_files() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("system.md"), "File instruction").unwrap();
        assert_eq!(
            prompt_argument(directory.path(), "system.md").unwrap(),
            "File instruction"
        );
        assert_eq!(
            prompt_argument(directory.path(), "A literal instruction.").unwrap(),
            "A literal instruction."
        );
    }
    #[test]
    fn nested_worktree_shadows_only_the_matching_main_repo_context_file() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let main = root.join("main");
        let worktree = main.join("nested");
        let workspace = worktree.join("src");
        let git = main.join(".git/worktrees/nested");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&git).unwrap();
        std::fs::write(worktree.join(".git"), "gitdir: ../.git/worktrees/nested\n").unwrap();
        std::fs::write(git.join("HEAD"), "ref: refs/heads/fixture\n").unwrap();
        std::fs::write(git.join("commondir"), "../..\n").unwrap();
        std::fs::write(root.join("AGENTS.md"), "outer fixture").unwrap();
        std::fs::write(main.join("AGENTS.md"), "main fixture").unwrap();
        std::fs::write(worktree.join("AGENTS.md"), "worktree fixture").unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = workspace;
        let resources = Resources::load(&args).unwrap();
        assert!(resources.instructions.contains("outer fixture"));
        assert!(resources.instructions.contains("worktree fixture"));
        assert!(!resources.instructions.contains("main fixture"));
        std::fs::rename(worktree.join("AGENTS.md"), worktree.join("CLAUDE.md")).unwrap();
        let resources = Resources::load(&args).unwrap();
        assert!(resources.instructions.contains("main fixture"));
        assert!(resources.instructions.contains("worktree fixture"));
    }

    #[test]
    fn context_uses_one_readable_file_per_directory_in_pi_order() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let project = root.join("project");
        std::fs::create_dir(&project).unwrap();
        std::fs::write(root.join("AGENTS.MD"), "\u{feff}parent fixture").unwrap();
        std::fs::write(project.join("AGENTS.md"), "primary fixture").unwrap();
        std::fs::write(project.join("CLAUDE.md"), "fallback fixture").unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = project.clone();
        let resources = Resources::load(&args).unwrap();
        let parent = resources.instructions.find("parent fixture").unwrap();
        let child = resources.instructions.find("primary fixture").unwrap();
        assert!(parent < child);
        assert!(!resources.instructions.contains("\u{feff}parent fixture"));
        assert!(!resources.instructions.contains("fallback fixture"));
        std::fs::write(
            project.join("AGENTS.override.md"),
            vec![b'x'; 64 * 1024 + 1],
        )
        .unwrap();
        let resources = Resources::load(&args).unwrap();
        assert!(resources.instructions.contains("primary fixture"));
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("AGENTS.override.md"))
        );
        std::fs::write(project.join("AGENTS.override.md"), "override fixture").unwrap();
        let resources = Resources::load(&args).unwrap();
        assert!(resources.instructions.contains("override fixture"));
        assert!(!resources.instructions.contains("primary fixture"));
    }

    #[test]
    fn explicit_prompt_sources_replace_discovery_and_strip_file_boms() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path();
        std::fs::create_dir(workspace.join(".pi")).unwrap();
        std::fs::write(workspace.join(".pi/SYSTEM.md"), "\u{feff}discovered base").unwrap();
        std::fs::write(
            workspace.join(".pi/APPEND_SYSTEM.md"),
            "\u{feff}discovered addendum",
        )
        .unwrap();
        std::fs::write(workspace.join("extra.md"), "\u{feff}second").unwrap();
        let mut args = Cli::try_parse_from(["pi"]).unwrap();
        args.workspace = workspace.to_path_buf();
        args.trusted = true;
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.system.as_deref(), Some("discovered base"));
        assert_eq!(resources.append_system, "discovered addendum");
        std::fs::write(workspace.join(".pi/SYSTEM.md"), "x".repeat(65_537)).unwrap();
        std::fs::write(workspace.join(".pi/APPEND_SYSTEM.md"), "x".repeat(65_537)).unwrap();
        args.system_prompt = Some("explicit base".into());
        args.append_system_prompt = vec!["first".into(), "".into(), "extra.md".into()];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.system.as_deref(), Some("explicit base"));
        assert_eq!(resources.append_system, "first\n\nsecond");
    }

    #[test]
    fn explicit_prompt_files_only_load_markdown() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("note.txt"), "text prompt").unwrap();
        std::fs::write(root.join("review.md"), "markdown prompt").unwrap();
        let mut args = Cli::try_parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--prompt-template",
            "note.txt",
            "--prompt-template",
            "review.md",
        ])
        .unwrap();
        args.workspace = root.to_path_buf();
        let resources = Resources::load(&args).unwrap();
        assert!(resources.prompts.contains_key("review"));
        assert!(!resources.prompts.contains_key("note"));
    }

    #[cfg(unix)]
    #[test]
    fn explicit_prompt_alias_uses_selected_name_and_extension() {
        use clap::Parser;
        use std::os::unix::fs::symlink;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("content.txt"), "text target").unwrap();
        std::fs::write(root.join("content.md"), "markdown target").unwrap();
        symlink("content.txt", root.join("alias.md")).unwrap();
        symlink("content.md", root.join("alias.txt")).unwrap();
        symlink("content.txt", root.join("second.md")).unwrap();
        let mut args = Cli::try_parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--prompt-template",
            "alias.txt",
            "--prompt-template",
            "alias.md",
            "--prompt-template",
            "second.md",
            "--prompt-template",
            "content.md",
        ])
        .unwrap();
        args.workspace = root.to_path_buf();
        let resources = Resources::load(&args).unwrap();
        assert_eq!(
            resources
                .prompts
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["alias"]
        );
        assert_eq!(resources.prompts["alias"].body, "text target");
        args.prompt_template = vec!["content.md".into(), "alias.txt".into()];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.prompts["content"].body, "markdown target");
    }

    #[cfg(unix)]
    #[test]
    fn explicit_prompt_alias_deduplicates_before_suffix_filtering() {
        use clap::Parser;
        use std::os::unix::fs::symlink;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("content.txt"), "fixture").unwrap();
        symlink("content.txt", root.join("alias.md")).unwrap();
        let mut args = Cli::try_parse_from(["pi", "--no-skills", "--no-prompt-templates"]).unwrap();
        args.workspace = root.to_path_buf();
        args.prompt_template = vec!["content.txt".into(), "alias.md".into()];
        assert!(Resources::load(&args).unwrap().prompts.is_empty());
        args.prompt_template.reverse();
        assert_eq!(
            Resources::load(&args).unwrap().prompts["alias"].body,
            "fixture"
        );
    }

    #[test]
    fn missing_explicit_prompt_paths_do_not_hide_existing_templates() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::write(root.join("valid.md"), "available").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("missing-target.md", root.join("broken-link.md")).unwrap();
        let mut args = Cli::try_parse_from(["pi", "--no-skills", "--no-prompt-templates"]).unwrap();
        args.workspace = root.to_owned();
        args.prompt_template = vec![
            "missing.md".into(),
            "missing-directory".into(),
            "broken-link.md".into(),
            "missing-directory/../valid.md".into(),
        ];
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.prompts["valid"].body, "available");
        let workspace = root.canonicalize().unwrap();
        assert_eq!(
            resources.warnings,
            ["missing.md", "missing-directory", "broken-link.md"].map(|name| format!(
                "{}: prompt template path does not exist",
                workspace.join(name).display()
            ))
        );
        std::fs::write(root.join("literal[1].md"), "literal").unwrap();
        args.prompt_template = vec!["literal[1].md".into()];
        assert_eq!(
            Resources::load(&args).unwrap().prompts["literal[1]"].body,
            "literal"
        );
        std::fs::create_dir(root.join("literal[dir]")).unwrap();
        args.prompt_template = vec!["literal[dir]/../valid.md".into()];
        #[cfg(windows)]
        args.prompt_template
            .insert(0, "literal[dir]/../missing.md".into());
        assert_eq!(
            Resources::load(&args).unwrap().prompts["valid"].body,
            "available"
        );
        #[cfg(windows)]
        let rooted_workspace = {
            use std::path::Component;
            let mut components = workspace.components();
            assert!(matches!(components.next(), Some(Component::Prefix(_))));
            assert!(matches!(components.clone().next(), Some(Component::RootDir)));
            components.as_path()
        };
        let parent_globs = [PathBuf::from("missing/../*.md")];
        #[cfg(windows)]
        let parent_globs = parent_globs.into_iter().chain([
            PathBuf::from(format!(r"{}\missing\..\*.md", workspace.display())),
            PathBuf::from(format!("{}/missing/../*.md", workspace.display())),
            rooted_workspace.join(r"missing\..\*.md"),
        ]);
        for pattern in parent_globs {
            args.prompt_template = vec![pattern.clone()];
            let resources =
                Resources::load(&args).unwrap_or_else(|error| panic!("{pattern:?}: {error}"));
            assert_eq!(resources.prompts["valid"].body, "available", "{pattern:?}");
        }
        let unmatched_globs = [
            "no-match-*.md",
            "no-match-*/../valid.md",
            "no-match-*/../.",
            "[ab]/../valid.md",
            "{a,b}/../.",
        ]
        .map(PathBuf::from);
        #[cfg(windows)]
        let unmatched_globs = unmatched_globs
            .into_iter()
            .chain([rooted_workspace.join(r"no-match-*\..\valid.md")]);
        for pattern in unmatched_globs {
            args.prompt_template = vec![pattern.clone()];
            assert!(
                Resources::load(&args)
                    .err()
                    .unwrap_or_else(|| panic!("pattern {pattern:?} unexpectedly resolved"))
                    .to_string()
                    .contains("matched no files"),
                "pattern {pattern:?} should not resolve"
            );
        }
    }

    #[test]
    fn discovered_prompt_precedes_explicit_prompt_with_same_name() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        std::fs::create_dir_all(root.join(".pi/prompts")).unwrap();
        std::fs::create_dir(root.join("extra")).unwrap();
        std::fs::write(root.join(".pi/prompts/review.md"), "discovered").unwrap();
        std::fs::write(root.join("extra/review.md"), "explicit").unwrap();
        let mut args =
            Cli::try_parse_from(["pi", "--no-skills", "--prompt-template", "extra/review.md"])
                .unwrap();
        args.workspace = root.to_path_buf();
        args.trusted = true;
        args.settings = Default::default();
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.prompts["review"].body, "discovered");
        assert_eq!(resources.expand("/review").as_deref(), Some("discovered"));
    }

    #[test]
    fn prompt_uses_available_readers_and_preserves_custom_precedence() {
        let mut resources = Resources::default();
        resources.skills.insert(
            "demo&skill".into(),
            Skill {
                path: "/tmp/SKILL.md".into(),
                description: "specific <task>".into(),
                automatic: true,
            },
        );
        let render = |resources: &Resources, tools: &[pi_rs::ToolSpec]| {
            let (preamble, sections) =
                resources.system_prompt_sections("default", tools, Path::new("/workspace"));
            pi_rs::Registry::default().compose_system_prompt(preamble, sections)
        };
        let no_reader = render(&resources, &[]);
        assert!(!no_reader.contains("available_skills"));
        let tools = [pi_rs::ToolSpec {
            name: "read".into(),
            description: "Read a file".into(),
            parameters: serde_json::json!({}),
        }];
        let prompt = render(&resources, &tools);
        assert!(prompt.contains("<tools>"));
        assert!(prompt.contains("demo&amp;skill"));
        assert!(prompt.contains("specific &lt;task&gt;"));
        resources.system = Some("explicit system".into());
        let custom = render(&resources, &tools);
        assert!(custom.starts_with("explicit system"));
        assert!(!custom.contains("project system"));
        assert!(!custom.contains("<rules>"));
        assert!(custom.contains("<skills>"));
    }
    #[test]
    fn malformed_prompt_warns_without_hiding_other_prompts() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path();
        std::fs::write(workspace.join("broken.md"), "---\ndescription: [\n---\nBad").unwrap();
        let description = "日".repeat(61);
        std::fs::write(
            workspace.join("valid.md"),
            format!("---\n---\n{description}"),
        )
        .unwrap();
        let mut args = Cli::try_parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--prompt-template",
            ".",
        ])
        .unwrap();
        args.workspace = workspace.to_owned();
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.prompts.keys().collect::<Vec<_>>(), ["valid"]);
        assert_eq!(
            resources.prompts["valid"].description,
            format!("{}...", "日".repeat(60))
        );
        assert!(
            resources
                .warnings
                .iter()
                .any(|warning| warning.contains("broken.md"))
        );
    }

    #[test]
    fn skill_and_prompt_resources_decode_malformed_utf8_without_changing_files() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let skill_path = directory.path().join("skills/fixture/SKILL.md");
        let prompt_path = directory.path().join("review.md");
        std::fs::create_dir_all(skill_path.parent().unwrap()).unwrap();
        let skill_bytes =
            b"---\nname: fixture\ndescription: Skill \xff\n---\nSkill body \xe2\x82\n";
        let prompt_bytes = b"---\ndescription: Review \xff\n---\nPrompt body \xe2\x82 $1\n";
        std::fs::write(&skill_path, skill_bytes).unwrap();
        std::fs::write(&prompt_path, prompt_bytes).unwrap();
        let mut args = Cli::parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--skill",
            skill_path.to_str().unwrap(),
            "--prompt-template",
            prompt_path.to_str().unwrap(),
        ]);
        args.workspace = directory.path().to_owned();
        let resources = Resources::load(&args).unwrap();
        assert_eq!(resources.skills["fixture"].description, "Skill �");
        assert_eq!(resources.prompts["review"].description, "Review �");
        assert_eq!(
            resources.expand("/review test").as_deref(),
            Some("Prompt body � test")
        );
        assert!(
            resources
                .expand("/skill:fixture")
                .unwrap()
                .contains("Skill body �")
        );
        assert_eq!(std::fs::read(&skill_path).unwrap(), skill_bytes);
        assert_eq!(std::fs::read(&prompt_path).unwrap(), prompt_bytes);
    }

    #[test]
    fn malformed_utf8_resources_still_obey_the_size_limit() {
        let directory = tempfile::tempdir().unwrap();
        let skill_path = directory.path().join("SKILL.md");
        let prompt_path = directory.path().join("review.md");
        let bytes = vec![0xff; 64 * 1024 + 1];
        std::fs::write(&skill_path, &bytes).unwrap();
        std::fs::write(&prompt_path, &bytes).unwrap();
        assert!(parse_prompt(&prompt_path).is_err());
        let mut warnings = Vec::new();
        assert!(parse_skill(&skill_path, &mut warnings).unwrap().is_none());
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("exceeds resource size limit"))
        );
    }

    #[test]
    fn disabled_discovery_keeps_explicit_resource_paths() {
        use clap::Parser;
        let directory = tempfile::tempdir().unwrap();
        let workspace = directory.path();
        std::fs::create_dir_all(workspace.join(".pi/skills/discovered")).unwrap();
        std::fs::create_dir_all(workspace.join(".pi/prompts")).unwrap();
        std::fs::write(workspace.join("AGENTS.md"), "excluded context marker").unwrap();
        std::fs::write(
            workspace.join(".pi/skills/discovered/SKILL.md"),
            "---\nname: discovered\ndescription: discovered skill\n---\nHidden",
        )
        .unwrap();
        std::fs::write(workspace.join(".pi/prompts/discovered.md"), "Hidden").unwrap();
        std::fs::write(
            workspace.join("explicit-skill.md"),
            "---\nname: explicit\ndescription: explicit skill\n---\nVisible",
        )
        .unwrap();
        std::fs::write(workspace.join("explicit-prompt.md"), "Visible $1").unwrap();
        let mut args = Cli::try_parse_from([
            "pi",
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
            "--skill",
            "explicit-skill.md",
            "--prompt-template",
            "explicit-prompt.md",
        ])
        .unwrap();
        args.workspace = workspace.to_path_buf();
        args.trusted = true;
        let resources = Resources::load(&args).unwrap();
        assert!(resources.instructions.is_empty());
        assert_eq!(
            resources.skills.keys().collect::<Vec<_>>(),
            vec!["explicit"]
        );
        assert_eq!(
            resources.prompts.keys().collect::<Vec<_>>(),
            vec!["explicit-prompt"]
        );
        args.no_skills = false;
        args.no_prompt_templates = false;
        args.no_context_files = false;
        let resources = Resources::load(&args).unwrap();
        assert!(resources.instructions.contains("excluded context marker"));
        assert!(resources.skills.contains_key("discovered"));
        assert!(resources.prompts.contains_key("discovered"));
    }
    #[test]
    fn explicit_skill_expansion_sends_body_and_optional_user_text() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("SKILL.md");
        std::fs::write(&path, "\u{feff}---\r\nname: fixture\r\ndescription: hidden metadata\r\n---\r\n  skill body  \r\n").unwrap();
        let (name, skill) = parse_skill(&path, &mut Vec::new()).unwrap().unwrap();
        let location = skill.path.display();
        let base = skill.path.parent().unwrap().display();
        let block = format!(
            "<skill name=\"fixture\" location=\"{location}\">\nReferences are relative to {base}.\n\nskill body\n</skill>"
        );
        let resources = Resources {
            skills: BTreeMap::from([(name, skill)]),
            ..Resources::default()
        };
        assert_eq!(resources.expand("/skill:fixture  "), Some(block.clone()));
        assert_eq!(
            resources.expand("/skill:fixture  do this \n"),
            Some(format!("{block}\n\ndo this"))
        );
        assert_eq!(resources.expand("/skill:missing"), None);
    }

    #[test]
    fn templates_preserve_quoted_arguments_defaults_and_slices() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("review.md");
        let mut resources = Resources::default();
        for (body, input, expected) in [
            (
                "$1|$2|$@|${3:-default}|${@:2:1}",
                r#"/review "API compatibility" tests"#,
                "API compatibility|tests|API compatibility tests|default|tests",
            ),
            (
                "$1|$2|$3|$4|$5",
                r#"/review C:\work\file "" "two words" 'unfinished quote"#,
                r"C:\work\file||two words|'unfinished|quote",
            ),
            (
                "$1|$ARGUMENTSsuffix|${2:-$1}|${1}|${bad:-literal}|${@:0:1}|${@:1:0}",
                "/review '$@'",
                "$@|$@suffix|$1|${1}|${bad:-literal}|$@|",
            ),
        ] {
            std::fs::write(&path, body).unwrap();
            resources.prompts.insert("review".into(), parse_prompt(&path).unwrap());
            assert_eq!(resources.expand(input).as_deref(), Some(expected), "{input:?}");
        }
        assert_eq!(resources.expand("/review-extra"), None);
    }
    #[test]
    fn prompt_argument_hint_uses_nonempty_string_frontmatter() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("review.md");
        for (yaml, expected) in [
            ("argument-hint: '<path> [focus]'", Some("<path> [focus]")),
            ("argument-hint: ''", None),
            ("argument-hint: 42", None),
            ("other: value", None),
        ] {
            std::fs::write(&path, format!("---\n{yaml}\n---\nReview $1")).unwrap();
            let prompt = parse_prompt(&path).unwrap();
            assert_eq!(prompt.argument_hint.as_deref(), expected);
            assert_eq!(prompt.body, "Review $1");
        }
    }

    #[test]
    fn prompt_fallback_description_matches_ecmascript_whitespace_and_utf16() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("review.md");
        for (body, expected) in [
            (" \u{feff}\nvisible", "visible".to_owned()),
            ("\u{0085}\nvisible", "\u{0085}".to_owned()),
            (
                "😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀x",
                format!("{}...", "😀".repeat(30)),
            ),
        ] {
            std::fs::write(&path, body).unwrap();
            let prompt = parse_prompt(&path).unwrap();
            assert_eq!(prompt.description, expected);
            assert_eq!(prompt.body, body);
        }
        let body = format!("{}😀tail", "x".repeat(59));
        std::fs::write(&path, &body).unwrap();
        let prompt = parse_prompt(&path).unwrap();
        assert_eq!(prompt.description, format!("{}�...", "x".repeat(59)));
        assert_eq!(prompt.body, body);
        std::fs::write(&path, format!("---\ndescription: explicit\n---\n{body}")).unwrap();
        assert_eq!(parse_prompt(&path).unwrap().description, "explicit");
    }

    #[test]
    fn prompt_fallback_preserves_only_actually_split_surrogates() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("review.md");
        for (body, expected) in [
            (format!("{}😀tail", "x".repeat(59)), Some(0xd83d)),
            (format!("{}𠀀tail", "x".repeat(59)), Some(0xd840)),
            (format!("{}�tail", "x".repeat(59)), None),
            (format!("{}tail", "😀".repeat(30)), None),
            (
                format!("---\ndescription: explicit �...\n---\n{}😀", "x".repeat(59)),
                None,
            ),
        ] {
            std::fs::write(&path, body).unwrap();
            assert_eq!(parse_prompt(&path).unwrap().fallback_surrogate, expected);
        }
    }

    #[test]
    fn frontmatter_reads_multiline_yaml_without_exposing_it_as_prompt() {
        let (metadata, body) = frontmatter(
            "---\nname: test\ndescription: >\n  first line\n  second line\n---\nInstructions",
        )
        .unwrap();
        assert_eq!(
            metadata.description.as_deref(),
            Some("first line second line\n")
        );
        assert_eq!(body, "Instructions");
    }

    #[test]
    fn frontmatter_body_uses_ecmascript_trim() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("review.md");
        for (input, body, description) in [
            (
                "---\nother: value\n---\n\u{0085}\nvisible\n\u{0085}",
                "\u{0085}\nvisible\n\u{0085}",
                "\u{0085}",
            ),
            (
                "---\nother: value\n---\n\u{feff}\nvisible\n\u{feff}",
                "visible",
                "visible",
            ),
        ] {
            std::fs::write(&path, input).unwrap();
            let prompt = parse_prompt(&path).unwrap();
            assert_eq!(prompt.body, body);
            assert_eq!(prompt.description, description);
        }
        assert_eq!(
            frontmatter("---\nother: value\n---\n\u{0085}body\u{0085}")
                .unwrap()
                .1,
            "\u{0085}body\u{0085}"
        );
    }

    #[test]
    fn prompt_frontmatter_strips_only_one_leading_bom() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("review.md");
        for (input, body, description) in [
            ("\u{feff}\u{feff}", "\u{feff}", ""),
            (
                "\u{feff}---\ndescription: explicit\n---\nbody",
                "body",
                "explicit",
            ),
            (
                "\u{feff}\u{feff}---\ndescription: explicit\n---\nbody",
                "\u{feff}---\ndescription: explicit\n---\nbody",
                "\u{feff}---",
            ),
        ] {
            std::fs::write(&path, input).unwrap();
            let prompt = parse_prompt(&path).unwrap();
            assert_eq!(prompt.body, body);
            assert_eq!(prompt.description, description);
        }
        assert_eq!(
            frontmatter("\u{feff}\u{feff}body").unwrap().1,
            "\u{feff}body"
        );
    }

    #[test]
    fn discovered_skill_expands_lossy_utf8_and_ecmascript_whitespace() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("SKILL.md");
        let mut bytes = b"---\nname: fixture\ndescription: example\n---\n".to_vec();
        bytes.extend_from_slice("\u{0085}".as_bytes());
        bytes.push(0xff);
        bytes.extend_from_slice("\u{0085}".as_bytes());
        std::fs::write(&path, bytes).unwrap();
        let (name, skill) = parse_skill(&path, &mut Vec::new()).unwrap().unwrap();
        let resources = Resources {
            skills: BTreeMap::from([(name, skill)]),
            ..Resources::default()
        };
        let expanded = resources.expand("/skill:fixture").unwrap();
        assert!(
            expanded.contains("\n\n\u{0085}\u{fffd}\u{0085}\n</skill>"),
            "{expanded:?}"
        );
    }

    #[test]
    fn skill_discovery_and_invocation_strip_only_one_bom() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("SKILL.md");
        let content = "---\nname: fixture\ndescription: example\n---\nbody";
        std::fs::write(&path, format!("\u{feff}{content}")).unwrap();
        let (name, skill) = parse_skill(&path, &mut Vec::new()).unwrap().unwrap();
        let resources = Resources {
            skills: BTreeMap::from([(name, skill)]),
            ..Resources::default()
        };
        std::fs::write(&path, format!("\u{feff}\u{feff}{content}")).unwrap();
        assert!(parse_skill(&path, &mut Vec::new()).unwrap().is_none());
        let expanded = resources.expand("/skill:fixture").unwrap();
        assert!(
            expanded.contains(&format!("\n\n{content}\n</skill>")),
            "{expanded:?}"
        );
    }

    #[test]
    fn skill_frontmatter_ignores_wrong_field_types() {
        let directory = tempfile::tempdir().unwrap();
        let skill_dir = directory.path().join("fallback-name");
        std::fs::create_dir(&skill_dir).unwrap();
        let path = skill_dir.join("SKILL.md");
        std::fs::write(
            &path,
            "---\nname: [invalid]\ndescription: A usable skill\ndisable-model-invocation: 'true'\n---\nBody",
        )
        .unwrap();
        let (name, skill) = parse_skill(&path, &mut Vec::new()).unwrap().unwrap();
        assert_eq!(name, "fallback-name");
        assert!(skill.automatic);

        std::fs::write(
            &path,
            "---\nname: 42\ndescription: A usable skill\n---\nBody",
        )
        .unwrap();
        assert_eq!(
            parse_skill(&path, &mut Vec::new()).unwrap().unwrap().0,
            "fallback-name"
        );
        std::fs::write(
            &path,
            "---\ndescription: A usable skill\ndisable-model-invocation: true\n---\nBody",
        )
        .unwrap();
        assert!(
            !parse_skill(&path, &mut Vec::new())
                .unwrap()
                .unwrap()
                .1
                .automatic
        );
        std::fs::write(&path, "---\ndescription: [invalid]\n---\nBody").unwrap();
        let mut warnings = Vec::new();
        assert!(parse_skill(&path, &mut warnings).unwrap().is_none());
        assert!(
            warnings
                .iter()
                .any(|warning| warning.contains("description is required"))
        );
    }
}
