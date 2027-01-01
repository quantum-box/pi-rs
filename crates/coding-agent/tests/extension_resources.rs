use std::fs;
use std::path::{Path, PathBuf};

use pi_rs::{
    DiscoveredResources, ExtensionResources, ResourceDiscoveryEvent, ResourceDiscoveryReason,
};
use pi_rs_coding_agent::extension_resources::{
    ExtensionResourceAccess, ExtensionResourceCandidate, ExtensionResourceGrant,
    ExtensionResourceKind, resolve_extension_resources,
};
use pi_rs_coding_agent::resource_factory::{
    LoadedResource, LoadedResourceOrigin, ResourceFactory, ResourceReadGrants,
};

fn discovered(
    extension_id: &str,
    source: Option<PathBuf>,
    resources: DiscoveredResources,
) -> ExtensionResources {
    ExtensionResources {
        extension_id: extension_id.into(),
        source,
        resources,
    }
}

#[test]
fn loaded_provenance_reports_the_winning_grant_in_snapshot_order() {
    use ExtensionResourceAccess::{Directory, File};
    use ExtensionResourceKind::{PromptTemplate, Skill, Theme};
    use LoadedResourceOrigin::{Extension, Host};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let write = |relative, text: &str| {
        let path = root.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, text).unwrap();
        path
    };
    let exact_skill = write("skills/exact/SKILL.md", "---\ndescription: Exact\n---\n");
    let scanned_skill = write(
        "skills/scanned/SKILL.md",
        "---\ndescription: Scanned\n---\n",
    );
    let ignored_skill = write("skills/empty/SKILL.md", "");
    let extension_skill = write("extra/nested/SKILL.md", "---\ndescription: Nested\n---\n");
    let host_template = write("prompts/host.md", "---\nname: ignored\n---\nBody");
    let empty_template = write("prompts/empty.md", "");
    let exact_theme = write("colors/other.json", &theme_json("exact"));
    let z_theme = write("colors/z.json", &theme_json("last"));
    let a_theme = write("colors/a.json", &theme_json("first"));
    let colors = root.join("colors");
    let host_skills = root.join("skills");
    let mut host = ResourceReadGrants::default();
    host.skill_directories.push(host_skills.clone());
    host.templates.files.push(host_template.clone());
    let approved = [
        resource_grant(root, "first", Skill, &exact_skill, File),
        resource_grant(root, "later", Skill, &exact_skill, File),
        resource_grant(
            root,
            "later",
            Skill,
            scanned_skill.parent().unwrap(),
            Directory,
        ),
        resource_grant(root, "first", Skill, &root.join("extra"), Directory),
        resource_grant(
            root,
            "later",
            Skill,
            extension_skill.parent().unwrap(),
            Directory,
        ),
        resource_grant(root, "first", PromptTemplate, &host_template, File),
        resource_grant(
            root,
            "first",
            PromptTemplate,
            &root.join("prompts"),
            Directory,
        ),
        resource_grant(root, "first", Theme, &exact_theme, File),
        resource_grant(root, "later", Theme, &colors, Directory),
    ];

    let factory = ResourceFactory::default();
    let (snapshot, loaded) = factory
        .load_with_resource_provenance(&host, &[], &approved)
        .unwrap();
    let (combined, directories) = host.with_extension_grants(&[], &approved);
    assert_eq!(
        snapshot,
        factory
            .load_with_theme_directories(&combined, &directories)
            .unwrap()
    );
    assert!(
        snapshot
            .skills
            .diagnostics
            .iter()
            .any(|item| item.path == ignored_skill)
    );
    assert!(snapshot.templates[1].body.is_empty());
    let record = |kind, name: &str, path, origin| LoadedResource {
        kind,
        name: name.into(),
        path,
        origin,
    };
    assert_eq!(
        loaded,
        [
            record(Skill, "exact", exact_skill, Extension(approved[0].clone())),
            record(
                Skill,
                "scanned",
                scanned_skill,
                Host {
                    grant_path: host_skills,
                    access: Directory
                }
            ),
            record(
                Skill,
                "nested",
                extension_skill,
                Extension(approved[3].clone())
            ),
            record(
                PromptTemplate,
                "host",
                host_template.clone(),
                Host {
                    grant_path: host_template,
                    access: File
                }
            ),
            record(
                PromptTemplate,
                "empty",
                empty_template,
                Extension(approved[6].clone())
            ),
            record(Theme, "exact", exact_theme, Extension(approved[7].clone())),
            record(Theme, "first", a_theme, Extension(approved[8].clone())),
            record(Theme, "last", z_theme, Extension(approved[8].clone())),
        ]
    );
}

#[test]
fn loaded_provenance_keeps_file_only_theme_and_existing_load_errors() {
    use ExtensionResourceAccess::File;
    use ExtensionResourceKind::{PromptTemplate, Theme};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let theme = root.join("only.json");
    fs::write(&theme, theme_json("only")).unwrap();
    let first = root.join("template.md");
    let second = root.join("other/template.md");
    fs::create_dir(second.parent().unwrap()).unwrap();
    fs::write(&first, "first").unwrap();
    fs::write(&second, "second").unwrap();
    let mut host = ResourceReadGrants::default();
    host.templates.files.push(first);
    let factory = ResourceFactory::default();
    let theme_grant = resource_grant(root, "first", Theme, &theme, File);
    let (_, loaded) = factory
        .load_with_resource_provenance(&host, &[], std::slice::from_ref(&theme_grant))
        .unwrap();
    assert_eq!(
        loaded[1].origin,
        LoadedResourceOrigin::Extension(theme_grant)
    );

    let duplicate = resource_grant(root, "first", PromptTemplate, &second, File);
    let bad_theme = root.join("invalid.json");
    fs::write(&bad_theme, "").unwrap();
    let invalid = resource_grant(root, "first", Theme, &bad_theme, File);
    for grant in [duplicate, invalid] {
        let approved = std::slice::from_ref(&grant);
        let error = factory
            .load_with_resource_provenance(&host, &[], approved)
            .unwrap_err();
        let (combined, directories) = host.with_extension_grants(&[], approved);
        let legacy_error = factory
            .load_with_theme_directories(&combined, &directories)
            .unwrap_err();
        assert_eq!(error.to_string(), legacy_error.to_string());
    }
}

fn resource_grant(
    root: &Path,
    id: &str,
    kind: ExtensionResourceKind,
    path: &Path,
    access: ExtensionResourceAccess,
) -> ExtensionResourceGrant {
    ExtensionResourceGrant {
        candidate: ExtensionResourceCandidate {
            extension_id: id.into(),
            extension_source: Some(root.join("extensions").join(id)),
            kind,
            path: path.to_owned(),
        },
        access,
    }
}

fn theme_json(name: &str) -> String {
    let mut theme: serde_json::Value =
        serde_json::from_str(include_str!("../assets/themes/dark.json")).unwrap();
    theme["name"] = name.into();
    theme.to_string()
}

#[test]
fn resolves_candidates_before_existing_files_and_keeps_path_diagnostics() {
    let temp = tempfile::tempdir().unwrap();
    let workspace = temp.path().join("workspace");
    let home = temp.path().join("home");
    let source = temp.path().join("installed/extension");
    let theme = workspace.join("colors/dark.json");
    let url = reqwest::Url::from_file_path(&theme).unwrap();
    let event = ResourceDiscoveryEvent {
        cwd: workspace.clone(),
        reason: ResourceDiscoveryReason::Startup,
    };
    let results = [
        discovered(
            "first",
            Some(source.clone()),
            DiscoveredResources {
                skill_paths: vec!["sub/../skills".into()],
                prompt_paths: vec!["".into(), "~/notes.md".into()],
                theme_paths: vec![url.as_str().into()],
            },
        ),
        discovered(
            "second",
            None,
            DiscoveredResources {
                prompt_paths: vec!["local.md".into()],
                ..Default::default()
            },
        ),
    ];
    let resolution = resolve_extension_resources(&event, &results, Some(&home)).unwrap();
    assert_eq!(resolution.diagnostics.len(), 1);
    assert_eq!(resolution.diagnostics[0].extension_id, "first");
    assert_eq!(resolution.diagnostics[0].reported_path, Path::new(""));
    assert_eq!(
        resolution
            .candidates
            .iter()
            .map(|item| (item.kind, item.path.clone()))
            .collect::<Vec<_>>(),
        [
            (ExtensionResourceKind::Skill, workspace.join("skills")),
            (ExtensionResourceKind::PromptTemplate, home.join("notes.md")),
            (ExtensionResourceKind::Theme, theme),
            (
                ExtensionResourceKind::PromptTemplate,
                workspace.join("local.md")
            ),
        ]
    );
    assert_eq!(
        resolution.candidates[0].extension_source.as_ref(),
        Some(&source)
    );
    assert_eq!(resolution.candidates[3].extension_id, "second");
    assert_eq!(resolution.candidates[3].extension_source, None);
    assert!(!workspace.exists() && !home.exists());

    let without_home = resolve_extension_resources(&event, &results, None).unwrap();
    assert_eq!(without_home.candidates.len(), 3);
    assert_eq!(without_home.diagnostics.len(), 2);
    assert_eq!(
        without_home.diagnostics[1].reported_path,
        Path::new("~/notes.md")
    );
}

#[cfg(unix)]
#[test]
fn approvals_preserve_significant_whitespace_in_resource_names() {
    let temp = tempfile::tempdir().unwrap();
    let event = ResourceDiscoveryEvent {
        cwd: temp.path().to_owned(),
        reason: ResourceDiscoveryReason::Startup,
    };
    let reported_name = " notes\u{3000}team ";
    for (name, body) in [
        (reported_name, "approved"),
        ("notes\u{3000}team", "trimmed directory"),
        (" notes team ", "ASCII-space directory"),
    ] {
        let directory = temp.path().join(name);
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("review.md"), body).unwrap();
    }
    let mut resolved = resolve_extension_resources(
        &event,
        &[discovered(
            "fixture",
            None,
            DiscoveredResources {
                prompt_paths: vec![reported_name.into()],
                ..Default::default()
            },
        )],
        None,
    )
    .unwrap();
    assert!(resolved.diagnostics.is_empty());
    let candidate = resolved.candidates.pop().unwrap();
    assert_eq!(candidate.path, temp.path().join(reported_name));
    let (grants, theme_directories) = ResourceReadGrants::default().with_extension_grants(
        &[],
        &[ExtensionResourceGrant {
            candidate,
            access: ExtensionResourceAccess::Directory,
        }],
    );
    let snapshot = ResourceFactory::default()
        .load_with_theme_directories(&grants, &theme_directories)
        .unwrap();
    assert_eq!(snapshot.templates[0].body, "approved");
}

#[cfg(windows)]
#[test]
fn windows_verbatim_candidates_preserve_significant_trailing_spaces() {
    let event = ResourceDiscoveryEvent {
        cwd: PathBuf::from(r"C:\workspace"),
        reason: ResourceDiscoveryReason::Startup,
    };
    let plain = PathBuf::from(r"\\?\C:\workspace\themes");
    let trailing = PathBuf::from(r"\\?\C:\workspace\themes ");
    let discovery = resolve_extension_resources(
        &event,
        &[discovered(
            "fixture",
            None,
            DiscoveredResources {
                theme_paths: vec![plain.clone(), trailing.clone()],
                ..Default::default()
            },
        )],
        None,
    )
    .unwrap();
    assert!(discovery.diagnostics.is_empty());
    assert_eq!(discovery.candidates[0].path.as_os_str(), plain.as_os_str());
    assert_eq!(
        discovery.candidates[1].path.as_os_str(),
        trailing.as_os_str()
    );
}

struct DiscoveryFixture;

#[async_trait::async_trait]
impl pi_rs::Extension for DiscoveryFixture {
    fn id(&self) -> &str {
        "fixture"
    }

    fn handles_resource_discovery(&self) -> bool {
        true
    }

    async fn discover_resources(
        &self,
        event: &ResourceDiscoveryEvent,
        _state: Option<&pi_rs::ExtensionState>,
    ) -> pi_rs::ExtensionResult<DiscoveredResources> {
        assert!(matches!(event.reason, ResourceDiscoveryReason::Startup));
        Ok(DiscoveredResources {
            skill_paths: vec!["skills".into(), "package/skills".into()],
            prompt_paths: vec![
                "approved.md".into(),
                "missing/denied.md".into(),
                "package/prompts".into(),
            ],
            theme_paths: vec![
                "themes".into(),
                "malformed.json".into(),
                "package/themes".into(),
            ],
        })
    }
}

struct DiscoveryOnly;

#[async_trait::async_trait]
impl pi_rs::Model for DiscoveryOnly {
    async fn stream(&self, _: pi_rs::ModelRequest) -> pi_rs::Result<pi_rs::ModelStream> {
        panic!("discovery unexpectedly started a model request")
    }
}

#[tokio::test]
async fn reads_approved_files_and_directories_alongside_existing_package_resources() {
    let temp = tempfile::tempdir().unwrap();
    let workspace = temp.path();
    let event = ResourceDiscoveryEvent {
        cwd: workspace.to_owned(),
        reason: ResourceDiscoveryReason::Startup,
    };
    let mut session = pi_rs::SessionBuilder::new(std::sync::Arc::new(DiscoveryOnly), "fixture")
        .extension(std::sync::Arc::new(DiscoveryFixture))
        .unwrap()
        .in_memory()
        .unwrap();
    session.start().await.unwrap();
    let reports = session.discover_extension_resources(&event).await.unwrap();
    let candidates = resolve_extension_resources(&event, &reports, None)
        .unwrap()
        .candidates;

    fs::create_dir_all(workspace.join("skills/reference")).unwrap();
    fs::write(
        workspace.join("skills/reference/SKILL.md"),
        "---\nname: reference\ndescription: Reference guide\n---\n",
    )
    .unwrap();
    fs::write(workspace.join("approved.md"), "extension prompt").unwrap();
    fs::create_dir(workspace.join("themes")).unwrap();
    fs::write(
        workspace.join("themes/light.json"),
        include_str!("../assets/themes/light.json"),
    )
    .unwrap();
    fs::write(workspace.join("malformed.json"), "{").unwrap();

    let package = workspace.join("package");
    fs::create_dir_all(package.join("prompts")).unwrap();
    fs::create_dir_all(package.join("skills/in-package")).unwrap();
    fs::write(
        package.join("skills/in-package/SKILL.md"),
        "---\nname: in-package\ndescription: From the package\n---\n",
    )
    .unwrap();
    fs::write(package.join("prompts/package.md"), "package prompt").unwrap();
    fs::create_dir(package.join("themes")).unwrap();
    fs::write(
        package.join("themes/dark.json"),
        include_str!("../assets/themes/dark.json"),
    )
    .unwrap();
    let prompt = workspace.join("approved.md");
    let mut direct = ResourceReadGrants::default();
    direct.templates.files.push(prompt.clone());

    use ExtensionResourceAccess::{Directory, File};
    let approved = [
        (0, Directory),
        (1, Directory),
        (2, File),
        (4, Directory),
        (5, Directory),
        (7, Directory),
    ]
    .map(|(index, access)| ExtensionResourceGrant {
        candidate: candidates[index].clone(),
        access,
    });
    let (grants, theme_directories) = direct.with_extension_grants(&[], &approved);
    assert_eq!(grants.templates.files, [prompt]);
    assert!(grants.themes.files.is_empty());
    assert_eq!(
        theme_directories,
        [workspace.join("themes"), package.join("themes")]
    );
    let snapshot = ResourceFactory::default()
        .load_with_packages(&grants, &theme_directories, &[package])
        .unwrap();
    assert_eq!(
        snapshot
            .resources
            .skills
            .skills
            .iter()
            .map(|skill| skill.name.as_str())
            .collect::<Vec<_>>(),
        ["in-package", "reference"]
    );
    assert!(snapshot.resources.skills.diagnostics.is_empty());
    assert_eq!(
        snapshot
            .resources
            .templates
            .iter()
            .map(|template| template.body.as_str())
            .collect::<Vec<_>>(),
        ["extension prompt", "package prompt"]
    );
    assert_eq!(
        snapshot
            .resources
            .themes
            .themes()
            .iter()
            .map(|theme| theme.name())
            .collect::<Vec<_>>(),
        ["dark", "light"]
    );
    assert_eq!(approved[0].candidate.extension_id, "fixture");
    assert_eq!(direct.skill_directories.len(), 0);
    assert!(!workspace.join("missing").exists());
}
