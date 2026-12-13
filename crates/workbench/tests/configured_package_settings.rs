use std::fs;
use std::path::{Path, PathBuf};

use pi_rs_workbench::package_resources::{
    PackageReadGrant, PackageResourceFilters, PackageSettingsScope, PreparedConfiguredPackages,
    PreparedPackageSlot,
};
use pi_rs_workbench::resource_factory::{ResourceFactory, ResourceReadGrants};

fn generation(root: &Path, name: &str) -> PathBuf {
    let directory = root.join(name);
    fs::create_dir_all(directory.join("prompts")).unwrap();
    fs::write(directory.join("prompts/masked.md"), name).unwrap();
    directory
}

#[test]
fn project_delta_keeps_vetoes_across_package_generations() {
    let temp = tempfile::tempdir().unwrap();
    let first = generation(temp.path(), "first");
    let second = generation(temp.path(), "second");
    fs::write(first.join("prompts/chosen.md"), "from the first pin").unwrap();
    fs::write(second.join("prompts/chosen.md"), "from the second pin").unwrap();
    fs::write(
        second.join("prompts/extra.md"),
        "available in the second pin",
    )
    .unwrap();

    let built = |pin: &str| temp.path().join("build").join(pin).join("native-addon");
    let initial_binary = built("first");
    let second_binary = built("second");
    let slot = |scope, index, directory, filters, binary| PreparedPackageSlot {
        scope,
        index,
        group: 0,
        grant: PackageReadGrant { directory, filters },
        extension_candidates: Some(vec![binary]),
        filter_root: None,
    };
    let prepared = PreparedConfiguredPackages {
        slots: vec![
            slot(
                PackageSettingsScope::Project,
                0,
                first.clone(),
                PackageResourceFilters {
                    autoload: false,
                    prompts: Some(vec!["-prompts/masked.md".into()]),
                    extensions: Some(vec![format!("-{}", initial_binary.display())]),
                    ..Default::default()
                },
                initial_binary.clone(),
            ),
            slot(
                PackageSettingsScope::User,
                0,
                first.clone(),
                PackageResourceFilters::default(),
                initial_binary,
            ),
            slot(
                PackageSettingsScope::User,
                1,
                second.clone(),
                PackageResourceFilters::default(),
                second_binary,
            ),
        ],
        excluded: Vec::new(),
    };
    let (snapshot, provenance) = ResourceFactory::default()
        .load_with_prepared_package_settings(&ResourceReadGrants::default(), &[], &prepared, None)
        .unwrap();
    assert!(snapshot.extension_candidates.is_empty());
    assert!(provenance.extension_candidates.is_empty());
    assert_eq!(snapshot.resources.templates.len(), 2);
    assert_eq!(
        snapshot.resources.templates[0].path,
        first.join("prompts/chosen.md")
    );
    assert_eq!(
        snapshot.resources.templates[1].path,
        second.join("prompts/extra.md")
    );
}

#[cfg(unix)]
#[test]
fn loaded_package_provenance_keeps_grant_precedence_and_receipt_candidates() {
    use std::os::unix::fs::PermissionsExt;

    use pi_rs_workbench::extension_resources::{
        ExtensionResourceAccess::{Directory, File},
        ExtensionResourceCandidate, ExtensionResourceGrant,
        ExtensionResourceKind::PromptTemplate,
    };
    use pi_rs_workbench::resource_factory::LoadedResourceOrigin::{Extension, Host, Package};

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("package");
    let prompts = root.join("prompts");
    fs::create_dir_all(&prompts).unwrap();
    let host_file = prompts.join("host.md");
    let extension_file = prompts.join("extension.md");
    let package_file = prompts.join("package.md");
    let directory_file = prompts.join("directory.md");
    for path in [&host_file, &extension_file, &package_file, &directory_file] {
        fs::write(path, "template body").unwrap();
    }
    let empty_skill = root.join("skills/empty/SKILL.md");
    fs::create_dir_all(empty_skill.parent().unwrap()).unwrap();
    fs::write(&empty_skill, "").unwrap();

    let compiled = temp.path().join("compiled-addon");
    let marker = temp.path().join("executed");
    fs::write(&compiled, "#!/bin/sh\n: > \"${0%/*}/executed\"\n").unwrap();
    fs::set_permissions(&compiled, fs::Permissions::from_mode(0o755)).unwrap();
    let prepared = PreparedConfiguredPackages {
        slots: vec![PreparedPackageSlot {
            scope: PackageSettingsScope::User,
            index: 0,
            group: 0,
            grant: PackageReadGrant {
                directory: root.clone(),
                filters: PackageResourceFilters {
                    prompts: Some(vec!["-prompts/directory.md".into()]),
                    ..Default::default()
                },
            },
            filter_root: None,
            extension_candidates: Some(vec![compiled.clone()]),
        }],
        excluded: Vec::new(),
    };
    let mut direct = ResourceReadGrants::default();
    direct.templates.files.push(host_file.clone());
    let grant = |path, access| ExtensionResourceGrant {
        candidate: ExtensionResourceCandidate {
            extension_id: "fixture".into(),
            extension_source: Some(temp.path().join("fixture-extension")),
            kind: PromptTemplate,
            path,
        },
        access,
    };
    let approved = [
        grant(host_file.clone(), File),
        grant(extension_file.clone(), File),
        grant(prompts, Directory),
    ];

    let factory = ResourceFactory::default();
    let (snapshot, loaded) = factory
        .load_with_prepared_package_resource_provenance(&direct, &[], &approved, &prepared, None)
        .unwrap();
    let (merged_grants, directories) = direct.with_extension_grants(&[], &approved);
    let (legacy, selections) = factory
        .load_with_prepared_package_settings(&merged_grants, &directories, &prepared, None)
        .unwrap();
    assert_eq!(snapshot, legacy);
    assert_eq!(snapshot.extension_candidates, [compiled]);
    assert_eq!(selections.skills[0].path, empty_skill);
    assert!(snapshot.resources.skills.skills.is_empty());
    assert!(loaded.iter().all(|file| file.kind == PromptTemplate));
    assert_eq!(
        loaded
            .iter()
            .map(|file| (file.name.as_str(), file.path.as_path(), &file.origin))
            .collect::<Vec<_>>(),
        [
            (
                "host",
                host_file.as_path(),
                &Host {
                    grant_path: host_file.clone(),
                    access: File
                }
            ),
            (
                "extension",
                extension_file.as_path(),
                &Extension(approved[1].clone())
            ),
            (
                "package",
                package_file.as_path(),
                &Package { grant_root: root }
            ),
            (
                "directory",
                directory_file.as_path(),
                &Extension(approved[2].clone())
            ),
        ]
    );

    fs::write(&package_file, [0xff]).unwrap();
    let error = factory
        .load_with_prepared_package_resource_provenance(&direct, &[], &approved, &prepared, None)
        .unwrap_err();
    let legacy_error = factory
        .load_with_prepared_package_settings(&merged_grants, &directories, &prepared, None)
        .unwrap_err();
    assert_eq!(error.to_string(), legacy_error.to_string());
    assert!(!marker.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn approved_local_install_uses_the_configured_spelling_for_absolute_filters() {
    use pi_rs_workbench::package_install::{PackageInstallPermissions, PackageSource};
    use pi_rs_workbench::package_resources::{
        ConfiguredPackageApproval, PackageSettingsLayer, plan_configured_packages,
        prepare_configured_packages,
    };
    use serde_json::json;
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let actual = generation(temp.path(), "actual");
    fs::write(actual.join("prompts/kept.md"), "keep this prompt").unwrap();
    let alias = temp.path().join("alias");
    symlink(&actual, &alias).unwrap();
    let configured = "./alias";
    let declarations = [json!({
        "source": configured,
        "prompts": [format!("-{}", alias.join("prompts/masked.md").display())],
    })];
    let plan = plan_configured_packages(
        PackageSettingsLayer {
            base: temp.path(),
            packages: &declarations,
        },
        None,
        None,
        &[],
        &[ConfiguredPackageApproval {
            scope: PackageSettingsScope::User,
            configured_source: configured.into(),
            source: PackageSource::Local(alias.clone()),
        }],
    )
    .unwrap();
    let cache = temp.path().join("cache");
    fs::create_dir(&cache).unwrap();
    let prepared =
        prepare_configured_packages(&plan, &cache, &PackageInstallPermissions::default(), |_| {
            true
        })
        .await
        .unwrap();
    let (snapshot, provenance) = ResourceFactory::default()
        .load_with_prepared_package_settings(&ResourceReadGrants::default(), &[], &prepared, None)
        .unwrap();
    let actual = dunce::canonicalize(&actual).unwrap();
    assert_eq!(snapshot.resources.templates.len(), 1);
    assert_eq!(
        snapshot.resources.templates[0].path,
        actual.join("prompts/kept.md")
    );
    assert_eq!(provenance.prompts[0].path, actual.join("prompts/kept.md"));
}
