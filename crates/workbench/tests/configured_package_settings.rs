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
