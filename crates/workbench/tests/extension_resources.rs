use std::fs;
use std::path::{Path, PathBuf};

use pi_rs::{
    DiscoveredResources, ExtensionResources, ResourceDiscoveryEvent, ResourceDiscoveryReason,
};
use pi_rs_workbench::extension_resources::{
    ExtensionResourceAccess, ExtensionResourceGrant, ExtensionResourceKind,
    resolve_extension_resources,
};
use pi_rs_workbench::resource_factory::{ResourceFactory, ResourceReadGrants};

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
                prompt_paths: vec![" ".into(), "~/notes.md".into()],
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
    assert_eq!(resolution.diagnostics[0].reported_path, Path::new(" "));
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
            skill_paths: vec!["skills".into()],
            prompt_paths: vec!["approved.md".into(), "missing/denied.md".into()],
            theme_paths: vec!["themes".into(), "malformed.json".into()],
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
    fs::write(package.join("prompts/package.md"), "package prompt").unwrap();
    let prompt = workspace.join("approved.md");
    let mut direct = ResourceReadGrants::default();
    direct.templates.files.push(prompt.clone());

    let approved = [
        ExtensionResourceGrant {
            candidate: candidates[0].clone(),
            access: ExtensionResourceAccess::Directory,
        },
        ExtensionResourceGrant {
            candidate: candidates[1].clone(),
            access: ExtensionResourceAccess::File,
        },
        ExtensionResourceGrant {
            candidate: candidates[3].clone(),
            access: ExtensionResourceAccess::Directory,
        },
    ];
    let (grants, theme_directories) = direct.with_extension_grants(&[], &approved);
    assert_eq!(grants.templates.files, [prompt]);
    assert!(grants.themes.files.is_empty());
    assert_eq!(theme_directories, [workspace.join("themes")]);
    let snapshot = ResourceFactory::default()
        .load_with_packages(&grants, &theme_directories, &[package])
        .unwrap();
    assert_eq!(snapshot.resources.skills.skills[0].name, "reference");
    assert_eq!(
        snapshot
            .resources
            .templates
            .iter()
            .map(|template| template.body.as_str())
            .collect::<Vec<_>>(),
        ["extension prompt", "package prompt"]
    );
    assert_eq!(snapshot.resources.themes.themes()[0].name(), "light");
    assert_eq!(approved[0].candidate.extension_id, "fixture");
    assert_eq!(direct.skill_directories.len(), 0);
    assert!(!workspace.join("missing").exists());
}
