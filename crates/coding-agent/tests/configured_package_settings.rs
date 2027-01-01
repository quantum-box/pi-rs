use std::fs;
use std::path::{Path, PathBuf};

use pi_rs_coding_agent::package_resources::{
    PackageReadGrant, PackageResourceFilters, PackageSettingsScope, PreparedConfiguredPackages,
    PreparedPackageSlot,
};
use pi_rs_coding_agent::resource_factory::{ResourceFactory, ResourceReadGrants};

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

    use pi_rs_coding_agent::extension_resources::{
        ExtensionResourceAccess::{Directory, File},
        ExtensionResourceCandidate, ExtensionResourceGrant,
        ExtensionResourceKind::PromptTemplate,
    };
    use pi_rs_coding_agent::resource_factory::LoadedResourceOrigin::{Extension, Host, Package};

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
    use pi_rs_coding_agent::package_install::{PackageInstallPermissions, PackageSource};
    use pi_rs_coding_agent::package_resources::{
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

#[cfg(unix)]
mod command_fixture {
    use super::{Path, fs};
    use serde_json::{Value, json};
    use std::os::unix::fs::PermissionsExt;
    use std::process::Stdio;
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
    use tokio::process::{Child, ChildStdout, Command};
    use tokio::time::timeout;

    pub(super) struct UnusedModel;

    #[async_trait::async_trait]
    impl pi_rs::Model for UnusedModel {
        async fn stream(&self, _: pi_rs::ModelRequest) -> pi_rs::Result<pi_rs::ModelStream> {
            unreachable!("command inventory does not use a model")
        }
    }

    pub(super) fn executable(path: &Path, id: &str) {
        let description = json!({
            "version": 1,
            "response": {"Ok": {
                "id": id, "dependencies": [], "commands": ["inspect-package-origin"], "tools": []
            }}
        });
        fs::write(
            path,
            format!("#!/bin/sh\nIFS= read -r request\nprintf '%s\\n' '{description}'\n"),
        )
        .unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    const RPC_TIMEOUT: Duration = Duration::from_secs(30);

    pub(super) struct Rpc {
        child: Child,
        output: Lines<BufReader<ChildStdout>>,
    }

    impl Rpc {
        pub(super) fn start(workspace: &Path, agent: &Path, extensions: &[&Path]) -> Self {
            Self::start_with_home(workspace, agent, extensions, None)
        }

        pub(super) fn start_with_home(
            workspace: &Path,
            agent: &Path,
            extensions: &[&Path],
            home: Option<&Path>,
        ) -> Self {
            let mut command = Command::new(env!("CARGO_BIN_EXE_pi"));
            if let Some(home) = home {
                command.env("HOME", home);
            }
            command
                .current_dir(workspace)
                .env("PI_RS_HOME", agent)
                .args([
                    "--trust",
                    "--offline",
                    "--no-mcp",
                    "--no-session",
                    "--mode",
                    "rpc",
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .kill_on_drop(true);
            for path in extensions {
                command.arg("-e").arg(path);
            }
            let mut child = command.spawn().unwrap();
            let output = BufReader::new(child.stdout.take().unwrap()).lines();
            Self { child, output }
        }

        pub(super) async fn request(&mut self, kind: &str, id: &str) -> Value {
            let request = format!("{}\n", json!({"id":id, "type":kind}));
            timeout(RPC_TIMEOUT, async {
                self.child
                    .stdin
                    .as_mut()
                    .unwrap()
                    .write_all(request.as_bytes())
                    .await
                    .unwrap();
                loop {
                    let Some(line) = self.output.next_line().await.unwrap() else {
                        panic!("RPC closed stdout before responding to {id}");
                    };
                    let event: Value = serde_json::from_str(&line).unwrap();
                    if event["id"] == id {
                        assert_eq!(event["success"], true, "{event}");
                        return event["data"].clone();
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("RPC did not respond to {id} within {RPC_TIMEOUT:?}"))
        }

        pub(super) async fn finish(mut self) {
            drop(self.child.stdin.take());
            let status = timeout(RPC_TIMEOUT, async {
                while self.output.next_line().await.unwrap().is_some() {}
                self.child.wait().await.unwrap()
            })
            .await
            .expect("RPC did not exit after stdin closed");
            assert!(status.success(), "RPC exited with {status}");
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn explicit_home_restores_only_prepared_local_candidates() {
    use std::os::unix::fs::PermissionsExt;

    use pi_rs_coding_agent::package_install::{
        InstalledPackage, PackageInstallPermissions, PackageSource, install_or_reuse,
    };
    use pi_rs_coding_agent::package_resources::{
        ConfiguredPackagePlan, ConfiguredPackageSlot, ConfiguredPackageTarget,
        prepare_configured_packages, prepare_configured_packages_with_home,
    };
    use serde_json::json;

    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().canonicalize().unwrap();
    let root = home.join("package");
    let other_home = home.join("other-home");
    let cache = home.join("cache");
    fs::create_dir_all(root.join("bin")).unwrap();
    fs::create_dir(root.join("extensions")).unwrap();
    fs::create_dir(&other_home).unwrap();
    fs::create_dir(&cache).unwrap();

    let restored = root.join("bin/.restored");
    for path in [
        restored.clone(),
        root.join("bin/.blocked"),
        root.join("bin/.wildcard"),
        root.join("extensions/undeclared"),
        home.join("outside"),
    ] {
        fs::write(&path, "").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    fs::write(root.join("bin/.non-executable"), "").unwrap();

    let manifest_path = root.join("pi-package.json");
    let manifest = json!({"pi": {"extensions": [
        "bin/.restored",
        "bin/.blocked",
        "bin/.wildcard",
        "bin/.non-executable",
        "!bin/.*",
        "!extensions/undeclared",
        "+~/package/bin/.restored",
        "+~/package/bin/.blocked",
        "-~/package/bin/.blocked",
        "+~/package/bin/.wild*",
        "+~/package/bin/.non-executable",
        "+~/package/extensions/undeclared",
        "+~/outside",
    ]}});
    fs::write(&manifest_path, manifest.to_string()).unwrap();

    let source = PackageSource::Local(root);
    let plan = ConfiguredPackagePlan {
        slots: vec![ConfiguredPackageSlot {
            scope: PackageSettingsScope::User,
            index: 0,
            group: 0,
            target: ConfiguredPackageTarget::Install(source.clone()),
            filters: PackageResourceFilters::default(),
        }],
        excluded: Vec::new(),
    };
    let permissions = PackageInstallPermissions::default();
    let receipt = install_or_reuse(source.clone(), &cache, &permissions)
        .await
        .unwrap();
    assert!(receipt.executable_candidates.is_empty());
    let approve = |installed: &InstalledPackage| {
        assert_eq!(installed, &receipt);
        true
    };

    fs::write(&manifest_path, "invalid manifest").unwrap();
    let denied =
        prepare_configured_packages_with_home(&plan, &cache, &permissions, Some(&home), |_| false)
            .await
            .unwrap_err();
    assert!(
        denied
            .to_string()
            .contains("installed resource read approval denied")
    );
    fs::write(&manifest_path, manifest.to_string()).unwrap();

    let legacy = prepare_configured_packages(&plan, &cache, &permissions, approve)
        .await
        .unwrap();
    let mut prepared =
        prepare_configured_packages_with_home(&plan, &cache, &permissions, Some(&home), approve)
            .await
            .unwrap();
    assert_eq!(
        prepared.slots[0].extension_candidates.as_deref(),
        Some(std::slice::from_ref(&restored))
    );
    let other = prepare_configured_packages_with_home(
        &plan,
        &cache,
        &permissions,
        Some(&other_home),
        approve,
    )
    .await
    .unwrap();
    assert_eq!(legacy.slots[0].extension_candidates, Some(Vec::new()));
    assert_eq!(other, legacy);
    assert_eq!(
        install_or_reuse(source, &cache, &permissions)
            .await
            .unwrap(),
        receipt
    );

    let load = |prepared: &PreparedConfiguredPackages| {
        ResourceFactory::default()
            .load_with_prepared_package_settings(
                &ResourceReadGrants::default(),
                &[],
                prepared,
                Some(&home),
            )
            .unwrap()
            .0
            .extension_candidates
    };
    assert_eq!(load(&prepared), [restored]);
    prepared.slots[0].extension_candidates = Some(Vec::new());
    assert!(load(&prepared).is_empty());
    assert!(load(&legacy).is_empty());
    assert!(load(&other).is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn explicit_home_filters_receipt_candidates_per_approved_source_spelling() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use pi_rs_coding_agent::package_install::{
        InstalledPackage, PackageInstallPermissions, PackageSource, install_or_reuse,
    };
    use pi_rs_coding_agent::package_resources::{
        ConfiguredPackagePlan, ConfiguredPackageSlot, ConfiguredPackageTarget,
        prepare_configured_packages, prepare_configured_packages_with_home,
    };
    use serde_json::json;

    let fixture = tempfile::tempdir().unwrap();
    let fixture = fixture.path().canonicalize().unwrap();
    let actual_home = fixture.join("actual-home");
    let linked_home = fixture.join("linked-home");
    let other_home = fixture.join("other-home");
    let root = actual_home.join("package");
    fs::create_dir_all(root.join("bin/hidden")).unwrap();
    fs::create_dir_all(other_home.join("package/bin")).unwrap();
    symlink(&actual_home, &linked_home).unwrap();

    let no_include = [
        "bin/kept",
        "bin/another",
        "bin/hidden/.kept",
        "bin/drop-glob",
        "bin/drop-exact",
        "!~/package/bin/hidden/*",
        "!~/package/bin/drop-g*",
        "-~/package/bin/drop-exact",
    ];
    let conflict = [
        "bin/.restored",
        "bin/.blocked",
        "bin/.relative-kept",
        "bin/.relative-dropped",
        "!bin/.restored",
        "!bin/.blocked",
        "!~/package/bin/.relative-*",
        "+bin/.blocked",
        "+bin/.relative-kept",
        "-./~/package/bin/.blocked",
        "+~/package/bin/.blocked",
        "+./~/package/bin/.restored",
    ];
    for path in no_include[..5]
        .iter()
        .chain(&conflict[..4])
        .map(|name| root.join(name))
        .chain(std::iter::once(other_home.join("package/bin/.restored")))
    {
        fs::write(&path, "").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    // Two declarations share the installation but have different absolute
    // spellings for filter matching.
    let source = PackageSource::Local(root.clone());
    let plan = ConfiguredPackagePlan {
        slots: [
            PackageSource::Local(linked_home.join("package")),
            source.clone(),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, source)| ConfiguredPackageSlot {
            scope: PackageSettingsScope::User,
            index,
            group: index,
            target: ConfiguredPackageTarget::Install(source),
            filters: PackageResourceFilters::default(),
        })
        .collect(),
        excluded: Vec::new(),
    };
    let permissions = PackageInstallPermissions::default();
    let names = |entries: &[&str]| {
        entries
            .iter()
            .map(|name| root.join(name))
            .collect::<Vec<_>>()
    };
    for (id, rules, original, linked) in [
        (
            "no-force-include",
            &no_include[..],
            names(&no_include[..5]),
            names(&no_include[..3]),
        ),
        (
            "force-exclude-wins",
            &conflict[..],
            names(&conflict[1..4]),
            names(&["bin/.relative-kept", "bin/.restored"]),
        ),
    ] {
        let cache = fixture.join(id);
        fs::create_dir(&cache).unwrap();
        fs::write(
            root.join("pi-package.json"),
            json!({"pi": {"extensions": rules}}).to_string(),
        )
        .unwrap();
        let receipt = install_or_reuse(source.clone(), &cache, &permissions)
            .await
            .unwrap();
        assert_eq!(receipt.executable_candidates, original, "{id}");
        let approve = |installed: &InstalledPackage| {
            assert_eq!(installed, &receipt, "{id}");
            true
        };
        let legacy = prepare_configured_packages(&plan, &cache, &permissions, approve)
            .await
            .unwrap();
        let mut approved = 0;
        let mut prepared = prepare_configured_packages_with_home(
            &plan,
            &cache,
            &permissions,
            Some(&linked_home),
            |installed| {
                approved += 1;
                approve(installed)
            },
        )
        .await
        .unwrap();
        assert_eq!(approved, 1, "{id}");
        assert_eq!(prepared.slots[0].grant.directory, root, "{id}");
        assert_eq!(
            prepared.slots[0].extension_candidates.as_deref(),
            Some(linked.as_slice()),
            "{id}"
        );
        assert_eq!(prepared.slots[1], legacy.slots[1], "{id}");
        assert_eq!(
            legacy.slots[0].extension_candidates.as_deref(),
            Some(original.as_slice()),
            "{id}"
        );

        let canonical = prepare_configured_packages_with_home(
            &plan,
            &cache,
            &permissions,
            Some(&actual_home),
            approve,
        )
        .await
        .unwrap();
        for slot in canonical.slots {
            assert_eq!(
                slot.extension_candidates.as_deref(),
                Some(linked.as_slice()),
                "{id}"
            );
        }

        let other = prepare_configured_packages_with_home(
            &plan,
            &cache,
            &permissions,
            Some(&other_home),
            approve,
        )
        .await
        .unwrap();
        assert_eq!(other, legacy, "{id}");
        assert_eq!(
            install_or_reuse(source.clone(), &cache, &permissions)
                .await
                .unwrap(),
            receipt,
            "{id}"
        );

        prepared.slots.truncate(1);
        let kept = linked.last().unwrap().clone();
        prepared.slots[0].extension_candidates = Some(vec![kept.clone()]);
        let (snapshot, _) = ResourceFactory::default()
            .load_with_prepared_package_settings(
                &ResourceReadGrants::default(),
                &[],
                &prepared,
                Some(&other_home),
            )
            .unwrap();
        assert_eq!(snapshot.extension_candidates, [kept], "{id}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn native_file_url_orders_selected_extensions_as_literal_paths() {
    use command_fixture::executable;
    use pi_rs_coding_agent::package_install::{PackageInstallPermissions, PackageSource};
    use pi_rs_coding_agent::package_resources::{
        ConfiguredPackagePlan, ConfiguredPackageSlot, ConfiguredPackageTarget,
        PreparedConfiguredPackages, prepare_configured_packages_with_home,
    };

    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().canonicalize().unwrap();
    let root = home.join("package");
    let cache = home.join("cache");
    fs::create_dir(&cache).unwrap();
    let literal = root.join("extensions/a[1]");
    let raw_bracket = root.join("extensions/b[");
    let similar = root.join("extensions/a1");
    let z = root.join("extensions/z");
    let nested = root.join("nested/child");
    let sibling = root.join("nested-backup/child");
    // A file URL can order native candidates, but cannot grant access to
    // executables outside the discovered set, even with a matching glob.
    let unlisted = root.join("outside[1]");
    let unlisted_similar = root.join("outside1");
    for path in [
        &literal,
        &raw_bracket,
        &similar,
        &z,
        &nested,
        &sibling,
        &unlisted,
        &unlisted_similar,
    ] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        executable(path, "fixture");
    }
    let extensions_url = reqwest::Url::from_directory_path(root.join("extensions")).unwrap();
    let file_url = extensions_url.join("a%5B1%5D").unwrap();
    let unlisted_url = reqwest::Url::from_directory_path(&root)
        .unwrap()
        .join("outside%5B1%5D")
        .unwrap();
    let raw_bracket_url = format!("{extensions_url}b[");
    let directory_url = reqwest::Url::from_directory_path(root.join("nested")).unwrap();
    fs::write(
        root.join("pi-package.json"),
        serde_json::json!({
            "pi": {"extensions": [
                unlisted_url.as_str(),
                "outside*",
                file_url.as_str(),
                "extensions/z",
                directory_url.as_str(),
                "nested-backup/child",
                "nested/child",
                raw_bracket_url,
                "extensions/*",
            ]}
        })
        .to_string(),
    )
    .unwrap();
    let plan = ConfiguredPackagePlan {
        slots: vec![ConfiguredPackageSlot {
            scope: PackageSettingsScope::User,
            index: 0,
            group: 0,
            target: ConfiguredPackageTarget::Install(PackageSource::Local(root)),
            filters: PackageResourceFilters::default(),
        }],
        excluded: Vec::new(),
    };
    let mut prepared = prepare_configured_packages_with_home(
        &plan,
        &cache,
        &PackageInstallPermissions::default(),
        Some(&home),
        |_| true,
    )
    .await
    .unwrap();
    let load = |prepared: &PreparedConfiguredPackages| {
        ResourceFactory::default()
            .load_with_prepared_package_settings(
                &ResourceReadGrants::default(),
                &[],
                prepared,
                Some(&home),
            )
            .unwrap()
            .0
            .extension_candidates
    };
    assert_eq!(
        load(&prepared),
        [
            literal,
            z.clone(),
            nested.clone(),
            sibling.clone(),
            raw_bracket.clone(),
            similar.clone(),
        ]
    );
    prepared.slots[0].grant.filters.extensions = Some(vec![format!("-{file_url}")]);
    assert_eq!(
        load(&prepared),
        [
            z.clone(),
            nested.clone(),
            sibling.clone(),
            raw_bracket.clone(),
            similar.clone(),
        ]
    );
    prepared.slots[0]
        .extension_candidates
        .as_mut()
        .unwrap()
        .retain(|path| path != &raw_bracket);
    assert_eq!(load(&prepared), [z, nested, sibling, similar]);
}

#[cfg(unix)]
#[tokio::test]
async fn explicit_home_orders_restored_extensions_using_the_approved_source_spelling() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use pi_rs_coding_agent::package_install::{PackageInstallPermissions, PackageSource};
    use pi_rs_coding_agent::package_resources::{
        ConfiguredPackagePlan, ConfiguredPackageSlot, ConfiguredPackageTarget,
        prepare_configured_packages_with_home,
    };
    use serde_json::json;

    let fixture = tempfile::tempdir().unwrap();
    let fixture = fixture.path().canonicalize().unwrap();
    let actual_home = fixture.join("actual-home");
    let linked_home = fixture.join("linked-home");
    let root = actual_home.join("package");
    let cache = fixture.join("cache");
    fs::create_dir_all(root.join("bin")).unwrap();
    fs::create_dir(&cache).unwrap();
    symlink(&actual_home, &linked_home).unwrap();

    let [first, second, kept] = ["bin/first", "bin/second", "bin/kept"].map(|name| root.join(name));
    for path in [&first, &second, &kept] {
        fs::write(path, "").unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    fs::write(
        root.join("pi-package.json"),
        json!({"pi": {"extensions": [
            "bin/first",
            "bin/second",
            "bin/kept",
            "!bin/first",
            "+~/package/bin/first",
            "!~/package/bin/s*",
            "+bin/second",
        ]}})
        .to_string(),
    )
    .unwrap();

    let plan = ConfiguredPackagePlan {
        slots: vec![ConfiguredPackageSlot {
            scope: PackageSettingsScope::User,
            index: 0,
            group: 0,
            target: ConfiguredPackageTarget::Install(PackageSource::Local(
                linked_home.join("package"),
            )),
            filters: PackageResourceFilters {
                extensions: Some(vec!["bin/*".into()]),
                ..PackageResourceFilters::default()
            },
        }],
        excluded: Vec::new(),
    };
    let mut prepared = prepare_configured_packages_with_home(
        &plan,
        &cache,
        &PackageInstallPermissions::default(),
        Some(&linked_home),
        |installed| installed.root == root,
    )
    .await
    .unwrap();
    let load = |prepared: &PreparedConfiguredPackages| {
        ResourceFactory::default()
            .load_with_prepared_package_settings(
                &ResourceReadGrants::default(),
                &[],
                prepared,
                Some(&linked_home),
            )
            .unwrap()
            .0
            .extension_candidates
    };
    assert_eq!(
        load(&prepared),
        [kept.clone(), first.clone(), second.clone()]
    );

    prepared.slots[0].grant.filters.extensions = None;
    assert_eq!(load(&prepared), [first, second, kept]);
}

#[cfg(unix)]
#[tokio::test]
async fn package_manifest_sources_order_colliding_commands_in_sdk_and_rpc() {
    use std::sync::Arc;

    use command_fixture::{Rpc, UnusedModel, executable};
    use pi_rs_coding_agent::package_install::{PackageInstallPermissions, PackageSource};
    use pi_rs_coding_agent::package_resources::{
        ConfiguredPackageApproval, PackageSettingsLayer, plan_configured_packages,
        prepare_configured_packages,
    };
    use pi_rs_extensions::{NativeExtensionLoader, NativeExtensionSource};
    use serde_json::json;

    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    let project = workspace.join(".pi");
    let agent = root.join("agent");
    let package = workspace.join("package");
    let cache = root.join("cache");
    fs::create_dir_all(&project).unwrap();
    fs::create_dir_all(package.join("extensions")).unwrap();
    fs::create_dir(package.join("bin")).unwrap();
    fs::create_dir(&agent).unwrap();
    fs::create_dir(&cache).unwrap();

    for (path, id) in [
        ("entry", "root-entry"),
        ("extensions/entry", "nested-entry"),
        ("extensions/z-2", "z-two"),
        ("extensions/z-1", "z-one"),
        ("extensions/a-2", "a-two"),
        ("extensions/a-1", "a-one"),
        ("extensions/a-skip", "excluded"),
        ("extensions/forced", "forced"),
        ("bin/visible", "visible"),
        ("bin/.hidden", "hidden"),
        ("bin/.restored", "restored"),
        ("middle", "middle"),
    ] {
        executable(&package.join(path), id);
    }

    let configured_source = "../package";
    let user_settings = PackageSettingsLayer {
        base: &agent,
        packages: &[],
    };
    let literals = ["entry", "extensions/entry"];
    let mixed = [
        "extensions/z-*",
        "entry",
        "extensions/a-*",
        "extensions/entry",
        "extensions/z-1",
        "!extensions/a-skip",
        "+extensions/forced",
    ];
    let mixed_order = [
        "extensions/z-1",
        "extensions/z-2",
        "entry",
        "extensions/a-1",
        "extensions/a-2",
        "extensions/entry",
        "extensions/forced",
    ];
    let hidden = ["bin/visible", "bin/*", "middle", "bin/.hidden"];
    let hidden_order = ["bin/visible", "middle", "bin/.hidden"];
    let reinclude = [
        "bin/visible",
        "extensions/z-1",
        "!bin/visible",
        "+bin/visible",
    ];
    let reinclude_filtered = ["extensions/z-1", "bin/visible"];
    let hidden_reinclude = [
        "bin/.hidden",
        "bin/.restored",
        "middle",
        "!bin/*",
        "!~/workspace/package/bin/.restore*",
        "+bin/.hidden",
        "+bin/.restored",
    ];
    let hidden_reinclude_filtered = ["bin/.hidden", "middle", "bin/.restored"];
    let hidden_extglob_reinclude = [
        "bin/.hidden",
        "bin/.restored",
        "middle",
        "!bin/.@(restored|other)",
        "+bin/.restored",
    ];
    let hidden_extglob_excluded = ["bin/.hidden", "middle"];
    for (id, manifest, settings_patterns, expected) in [
        ("literals", &literals[..], None, &literals[..]),
        ("mixed", &mixed[..], None, &mixed_order[..]),
        ("hidden", &hidden[..], None, &hidden_order[..]),
        ("reinclude-default", &reinclude[..], None, &reinclude[..2]),
        (
            "reinclude-filtered",
            &reinclude[..],
            Some(&reinclude[..2]),
            &reinclude_filtered[..],
        ),
        (
            "hidden-reinclude-default",
            &hidden_reinclude[..],
            None,
            &hidden_reinclude[..3],
        ),
        (
            "hidden-reinclude-filtered",
            &hidden_reinclude[..],
            Some(&hidden_reinclude[..3]),
            &hidden_reinclude_filtered[..],
        ),
        (
            "hidden-extglob-exclude-default",
            &hidden_extglob_reinclude[..4],
            None,
            &hidden_extglob_excluded[..],
        ),
        (
            "hidden-extglob-exclude-filtered",
            &hidden_extglob_reinclude[..4],
            Some(&hidden_extglob_reinclude[4..]),
            &hidden_extglob_excluded[..],
        ),
        (
            "hidden-extglob-settings-exclude",
            &hidden_extglob_reinclude[..3],
            Some(&hidden_extglob_reinclude[..4]),
            &hidden_extglob_excluded[..],
        ),
        (
            "hidden-extglob-reinclude-default",
            &hidden_extglob_reinclude[..],
            None,
            &hidden_extglob_reinclude[..3],
        ),
        (
            "hidden-extglob-reinclude-filtered",
            &hidden_extglob_reinclude[..],
            Some(&hidden_extglob_reinclude[..3]),
            &hidden_reinclude_filtered[..],
        ),
    ] {
        let packages = [match settings_patterns {
            Some(patterns) => json!({"source": configured_source, "extensions": patterns}),
            None => json!(configured_source),
        }];
        let project_settings = PackageSettingsLayer {
            base: &project,
            packages: &packages,
        };
        fs::write(
            package.join("pi-package.json"),
            json!({"pi": {"extensions": manifest}}).to_string(),
        )
        .unwrap();
        // Give the duplicate top-level entries a different order from the
        // package so RPC must use manifest order to assign command suffixes.
        let top_level: Vec<_> = expected
            .iter()
            .rev()
            .map(|path| format!("{configured_source}/{path}"))
            .collect();
        fs::write(
            project.join("settings.json"),
            json!({"packages": packages, "extensions": top_level}).to_string(),
        )
        .unwrap();

        let plan = plan_configured_packages(
            user_settings,
            Some(project_settings),
            None,
            &[],
            &[ConfiguredPackageApproval {
                scope: PackageSettingsScope::Project,
                configured_source: configured_source.into(),
                source: PackageSource::Local(package.clone()),
            }],
        )
        .unwrap();
        assert_eq!(plan.slots.len(), 1);
        assert!(plan.excluded.is_empty());

        let generation_cache = cache.join(id);
        fs::create_dir(&generation_cache).unwrap();
        let prepared = prepare_configured_packages(
            &plan,
            &generation_cache,
            &PackageInstallPermissions::default(),
            |_| true,
        )
        .await
        .unwrap();
        let snapshot = ResourceFactory::default()
            .load_with_prepared_package_command_origins(
                &ResourceReadGrants::default(),
                &[],
                &[],
                &prepared,
                Some(&root),
                (user_settings, Some(project_settings)),
            )
            .unwrap();
        let expected_paths: Vec<_> = expected.iter().map(|path| package.join(path)).collect();
        assert_eq!(
            snapshot.snapshot.extension_candidates, expected_paths,
            "{id}"
        );
        let loader = NativeExtensionLoader {
            sources: snapshot
                .snapshot
                .extension_candidates
                .into_iter()
                .map(|path| NativeExtensionSource::Executable {
                    path,
                    flags: Default::default(),
                })
                .collect(),
            ..Default::default()
        };
        let registry = loader
            .load_with_package_origins(&snapshot.extension_command_origins)
            .await
            .unwrap();
        let mut session = pi_rs::SessionBuilder::new(Arc::new(UnusedModel), "fixture")
            .registry(registry)
            .in_memory()
            .unwrap();
        let sdk = session.registered_commands_with_source_info();
        assert_eq!(sdk.len(), expected_paths.len(), "{id}");

        let rpc_agent = agent.join(id);
        fs::create_dir(&rpc_agent).unwrap();
        let mut rpc = Rpc::start_with_home(&workspace, &rpc_agent, &[], Some(&root));
        let response = rpc.request("get_commands", id).await;
        let rpc_commands: Vec<_> = response["commands"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|command| {
                command["name"]
                    .as_str()
                    .is_some_and(|name| name.starts_with("inspect-package-origin"))
            })
            .collect();
        assert_eq!(rpc_commands.len(), expected_paths.len(), "{id}");
        for (index, ((sdk, rpc), path)) in
            sdk.iter().zip(rpc_commands).zip(expected_paths).enumerate()
        {
            let name = format!("inspect-package-origin:{}", index + 1);
            let info = json!({
                "path": path, "source": configured_source, "scope": "project", "origin": "package",
            });
            assert_eq!(sdk.command.invocation_name, name, "{id}");
            assert_eq!(
                serde_json::to_value(sdk).unwrap()["sourceInfo"],
                info,
                "{id}"
            );
            assert_eq!(rpc["name"], name, "{id}");
            assert_eq!(rpc["sourceInfo"], info, "{id}");
        }
        rpc.finish().await;
        session.close().await.unwrap();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn selected_package_command_origins_follow_sdk_reload_and_match_rpc() {
    use std::os::unix::fs::symlink;
    use std::sync::Arc;

    use command_fixture::{Rpc, UnusedModel, executable};
    use pi_rs_coding_agent::package_install::{PackageInstallPermissions, PackageSource};
    use pi_rs_coding_agent::package_resources::{
        ConfiguredPackageApproval, PackageSettingsLayer, plan_configured_packages,
        prepare_configured_packages,
    };
    use pi_rs_extensions::{NativeExtensionLoader, NativeExtensionSource};
    use serde_json::{Value, json};

    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let workspace = root.join("workspace");
    let project = workspace.join(".pi");
    let agent = root.join("agent");
    fs::create_dir_all(&project).unwrap();
    fs::create_dir(&agent).unwrap();
    let make_generation = |name| {
        let directory = root.join(name);
        fs::create_dir_all(directory.join("extensions")).unwrap();
        fs::write(
            directory.join("pi-package.json"),
            r#"{"pi":{"extensions":["extensions/native-addon"]}}"#,
        )
        .unwrap();
        executable(&directory.join("extensions/native-addon"), "package-addon");
        directory
    };
    let first = make_generation("first");
    let second = make_generation("second");
    let alias = workspace.join("current");
    symlink(&first, &alias).unwrap();
    let path_only = workspace.join("path-only");
    executable(&path_only, "path-only");

    let user_source = alias.to_str().unwrap();
    let project_source = "../current";
    let user_packages = [
        json!(user_source),
        json!({"source": user_source, "extensions": []}),
    ];
    let project_packages = [
        json!(user_source),
        json!({
            "source": project_source,
            "autoload": false,
            "extensions": [format!("+{}", first.join("extensions/native-addon").display())]
        }),
    ];
    fs::write(
        agent.join("settings.json"),
        json!({"packages": user_packages}).to_string(),
    )
    .unwrap();
    fs::write(
        project.join("settings.json"),
        json!({"packages": project_packages}).to_string(),
    )
    .unwrap();
    let user_settings = PackageSettingsLayer {
        base: &agent,
        packages: &user_packages,
    };
    let project_settings = PackageSettingsLayer {
        base: &project,
        packages: &project_packages,
    };
    let plan = plan_configured_packages(
        user_settings,
        Some(project_settings),
        None,
        &[],
        &[ConfiguredPackageApproval {
            scope: PackageSettingsScope::User,
            configured_source: user_source.into(),
            source: PackageSource::Local(alias.clone()),
        }],
    )
    .unwrap();
    assert_eq!(plan.slots.len(), 3);
    assert_eq!(plan.slots[0].index, 1);
    assert!(plan.excluded.is_empty());

    let stage = async |cache: &Path| {
        fs::create_dir(cache).unwrap();
        let prepared = prepare_configured_packages(
            &plan,
            cache,
            &PackageInstallPermissions::default(),
            |_| true,
        )
        .await
        .unwrap();
        let snapshot = ResourceFactory::default()
            .load_with_prepared_package_command_origins(
                &ResourceReadGrants::default(),
                &[],
                &[],
                &prepared,
                None,
                (user_settings, Some(project_settings)),
            )
            .unwrap();
        assert_eq!(snapshot.snapshot.extension_candidates.len(), 1);
        let source = |path| NativeExtensionSource::Executable {
            path,
            flags: Default::default(),
        };
        let loader = NativeExtensionLoader {
            sources: vec![
                // The host's manual grant precedes the selected package grant.
                source(snapshot.snapshot.extension_candidates[0].clone()),
                source(path_only.clone()),
                source(snapshot.snapshot.extension_candidates[0].clone()),
            ],
            ..Default::default()
        };
        let registry = loader
            .load_with_package_origins(&snapshot.extension_command_origins)
            .await
            .unwrap();
        (snapshot, registry)
    };

    let (mut current, registry) = stage(&root.join("cache-first")).await;
    let mut session = pi_rs::SessionBuilder::new(Arc::new(UnusedModel), "fixture")
        .registry(registry)
        .in_memory()
        .unwrap();
    let assert_sdk_commands = |session: &pi_rs::AgentSession, root: &Path, source: &str, scope| {
        let commands = session.registered_commands_with_source_info();
        assert_eq!(commands.len(), 2);
        assert_eq!(
            commands[0].command.invocation_name,
            "inspect-package-origin:1"
        );
        assert_eq!(
            commands[1].command.invocation_name,
            "inspect-package-origin:2"
        );
        assert!(commands[1].source_info.is_none());
        let path = root.join("extensions/native-addon");
        assert_eq!(commands[0].command.source_path.as_deref(), path.to_str());
        let info = serde_json::to_value(&commands[0]).unwrap()["sourceInfo"].clone();
        assert_eq!(
            info,
            json!({"path":path, "source":source, "scope":scope, "origin":"package"})
        );
        info
    };
    let path_only_info =
        json!({"path":path_only, "source":"local", "scope":"project", "origin":"top-level"});
    let assert_rpc_commands = |data: Value, expected: [&Value; 2]| {
        let mut commands = data["commands"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|command| {
                command["name"]
                    .as_str()
                    .is_some_and(|name| name.starts_with("inspect-package-origin"))
            });
        for (index, source_info) in expected.into_iter().enumerate() {
            let command = commands.next().expect("missing fixture command");
            assert_eq!(
                command["name"],
                format!("inspect-package-origin:{}", index + 1)
            );
            assert_eq!(&command["sourceInfo"], source_info);
        }
        assert!(commands.next().is_none(), "duplicate fixture command");
    };

    let first_info = assert_sdk_commands(&session, &first, project_source, "project");
    let mut separate = Rpc::start(&workspace, &agent, &[&path_only]);
    assert_rpc_commands(
        separate.request("get_commands", "separate").await,
        [&path_only_info, &first_info],
    );
    separate.finish().await;

    // The first CLI entry resolves to the same file as the configured package.
    let cli_package_executable = alias.join("extensions/native-addon");
    let mut same_file = Rpc::start(&workspace, &agent, &[&cli_package_executable, &path_only]);
    assert_rpc_commands(
        same_file.request("get_commands", "same-file").await,
        [&first_info, &path_only_info],
    );

    fs::remove_file(&alias).unwrap();
    symlink(&second, &alias).unwrap();
    let (mut replacement, registry) = stage(&root.join("cache-second")).await;
    let update = replacement
        .snapshot
        .resources
        .reload_update(registry, "fixture", &workspace, None)
        .unwrap();
    session
        .reload_with_host_state(&update, &mut current, &mut replacement)
        .await
        .unwrap();
    let second_info = assert_sdk_commands(&session, &second, user_source, "user");

    // A new RPC session rebuilds the worker and resolves the same CLI spelling again.
    let transition = same_file.request("new_session", "new-session").await;
    assert_eq!(transition["cancelled"], false, "{transition}");
    assert_rpc_commands(
        same_file.request("get_commands", "reloaded").await,
        [&second_info, &path_only_info],
    );
    same_file.finish().await;

    // The project symlink targets the package executable outside the workspace.
    let second_executable = second.join("extensions/native-addon");
    let project_addon = workspace.join("project-addon");
    symlink(&second_executable, &project_addon).unwrap();
    let configure_top_level = |extensions: &[&str]| {
        fs::write(
            project.join("settings.json"),
            json!({
                "packages": project_packages,
                "extensions": extensions,
            })
            .to_string(),
        )
        .unwrap();
    };
    let project_info = json!({
        "path": second_executable,
        "source": "local",
        "scope": "project",
        "origin": "top-level",
    });
    let cli_info = json!({
        "path": second_executable,
        "source": "cli",
        "scope": "temporary",
        "origin": "top-level",
    });
    let cli_package = [path_only.as_path(), cli_package_executable.as_path()];
    let cli_project = [path_only.as_path(), Path::new("./project-addon")];
    let package_entry = "../current/extensions/native-addon";
    let project_entry = "../project-addon";
    let exact_match = [package_entry, "../path-only"];
    let distinct_alias = [project_entry, "../path-only"];
    let later_alias = [package_entry, "../path-only", project_entry];
    let cli_package_first = [cli_package_executable.as_path()];
    let cli_project_first = [Path::new("./project-addon")];
    for (id, configured_paths, cli, expected) in [
        (
            "same-spelling",
            &exact_match[..],
            &[][..],
            [&path_only_info, &second_info],
        ),
        (
            "same-spelling-cli",
            &exact_match[..],
            &cli_package[..],
            [&path_only_info, &second_info],
        ),
        (
            "same-spelling-cli-first",
            &exact_match[..],
            &cli_package_first[..],
            [&second_info, &path_only_info],
        ),
        (
            "distinct-symlinks",
            &distinct_alias[..],
            &[][..],
            [&project_info, &path_only_info],
        ),
        (
            "later-alias",
            &later_alias[..],
            &[][..],
            [&path_only_info, &project_info],
        ),
        (
            "later-alias-cli-first",
            &later_alias[..],
            &cli_project_first[..],
            [&project_info, &path_only_info],
        ),
        (
            "project-symlink-cli",
            &distinct_alias[..],
            &cli_project[..],
            [&path_only_info, &project_info],
        ),
        (
            "package-symlink-cli",
            &distinct_alias[..],
            &cli_package[..],
            [&path_only_info, &cli_info],
        ),
    ] {
        configure_top_level(configured_paths);
        let mut rpc = Rpc::start(&workspace, &agent, cli);
        assert_rpc_commands(rpc.request("get_commands", id).await, expected);
        rpc.finish().await;
    }

    // Using the symlink as the settings directory must preserve the spelling
    // shared by relative package and extension entries.
    let real_agent = workspace.join("agent-real");
    let linked_agent = root.join("agent-link");
    let linked_workspace = root.join("linked-agent-workspace");
    fs::create_dir_all(real_agent.join("extensions")).unwrap();
    fs::create_dir(&linked_workspace).unwrap();
    symlink(&real_agent, &linked_agent).unwrap();
    let addon = real_agent.join("extensions/addon");
    let linked_addon = linked_agent.join("extensions/addon");
    let other = linked_workspace.join("path-only");
    executable(&addon, "linked-agent-addon");
    executable(&other, "linked-agent-path-only");
    let package_source = "./extensions/addon";
    let package_info = json!({
        "path": addon, "source": package_source, "scope": "user", "origin": "package",
    });
    let other_info = json!({
        "path": other, "source": "local", "scope": "project", "origin": "top-level",
    });
    let real_path_info = json!({
        "path": addon, "source": "local", "scope": "user", "origin": "top-level",
    });
    let real_cli_info = json!({
        "path": addon, "source": "cli", "scope": "temporary", "origin": "top-level",
    });
    fs::create_dir_all(linked_workspace.join(".pi")).unwrap();
    fs::write(
        linked_workspace.join(".pi/settings.json"),
        json!({"extensions": ["../path-only"]}).to_string(),
    )
    .unwrap();
    let linked_cli = [other.as_path(), linked_addon.as_path()];
    let real_cli = [other.as_path(), addon.as_path()];
    for (id, entry, cli, expected) in [
        (
            "linked-agent-settings",
            Some(package_source),
            &[][..],
            [&other_info, &package_info],
        ),
        (
            "linked-agent-cli",
            Some(package_source),
            &linked_cli[..],
            [&other_info, &package_info],
        ),
        (
            "linked-agent-glob",
            Some("./extensions/add*"),
            &linked_cli[..],
            [&other_info, &package_info],
        ),
        (
            "linked-agent-discovery",
            None,
            &linked_cli[..],
            [&other_info, &package_info],
        ),
        (
            "linked-agent-absolute-setting",
            Some(addon.to_str().unwrap()),
            &[][..],
            [&other_info, &real_path_info],
        ),
        (
            "linked-agent-real-path-cli",
            Some(package_source),
            &real_cli[..],
            [&other_info, &real_cli_info],
        ),
    ] {
        let entries: Vec<_> = entry.into_iter().collect();
        fs::write(
            linked_agent.join("settings.json"),
            json!({"packages": [package_source], "extensions": entries}).to_string(),
        )
        .unwrap();
        let mut rpc = Rpc::start(&linked_workspace, &linked_agent, cli);
        assert_rpc_commands(rpc.request("get_commands", id).await, expected);
        rpc.finish().await;
    }

    // Normalizing ".." from the two settings bases selects different parents.
    // The loaded spelling uses workspace/current, which is also the SDK package.
    // Isolate this settings root from the auto-discovered addon above.
    let parent_agent = workspace.join("parent-agent");
    let parent_link = root.join("parent-link");
    fs::create_dir(&parent_agent).unwrap();
    symlink(&parent_agent, &parent_link).unwrap();
    let alternate = root.join("current");
    let alternate_info = json!({
        "path": second_executable, "source": "local", "scope": "user", "origin": "top-level",
    });
    for (id, entry, target, expected) in [
        (
            "linked-parent-missing",
            "../current/extensions/native-addon",
            None,
            &second_info,
        ),
        (
            "linked-parent-different-target",
            "../current/extensions/native-*",
            Some(&first),
            &second_info,
        ),
        (
            "linked-parent-same-target",
            "../current/extensions/native-addon",
            Some(&second),
            &alternate_info,
        ),
    ] {
        if let Some(target) = target {
            if alternate.is_symlink() {
                fs::remove_file(&alternate).unwrap();
            }
            symlink(target, &alternate).unwrap();
        }
        fs::write(
            parent_link.join("settings.json"),
            json!({"packages": [user_source], "extensions": [entry]}).to_string(),
        )
        .unwrap();
        let mut rpc = Rpc::start(&linked_workspace, &parent_link, &[]);
        assert_rpc_commands(
            rpc.request("get_commands", id).await,
            [&other_info, expected],
        );
        rpc.finish().await;
    }

    assert_eq!(
        current.snapshot.extension_candidates,
        [second.join("extensions/native-addon")]
    );
    assert_eq!(
        replacement.snapshot.extension_candidates,
        [first.join("extensions/native-addon")]
    );
    session.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn approved_home_overrides_preserve_literal_tilde_extension_sources() {
    use command_fixture::executable;
    use pi_rs_coding_agent::package_install::{
        PackageInstallPermissions, PackageSource, install_or_reuse,
    };
    use pi_rs_coding_agent::package_resources::{
        ConfiguredPackagePlan, ConfiguredPackageSlot, ConfiguredPackageTarget,
        prepare_configured_packages_with_home,
    };
    use serde_json::json;

    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().canonicalize().unwrap();
    let root = home.join("pkg");
    let literal = root.join("~/pkg/bin/run");
    let expanded = root.join("bin/run");
    for path in [&literal, &expanded] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        executable(path, "fixture");
    }

    let source = PackageSource::Local(root.clone());
    let plan = ConfiguredPackagePlan {
        slots: vec![ConfiguredPackageSlot {
            scope: PackageSettingsScope::User,
            index: 0,
            group: 0,
            target: ConfiguredPackageTarget::Install(source.clone()),
            filters: PackageResourceFilters::default(),
        }],
        excluded: Vec::new(),
    };
    let permissions = PackageInstallPermissions::default();
    for (id, exclusion) in [("exact", "-~/pkg/bin/run"), ("glob", "!~/pkg/bin/run")] {
        let cache = home.join(id);
        fs::create_dir(&cache).unwrap();
        fs::write(
            root.join("pi-package.json"),
            json!({"pi": {"extensions": ["~/pkg/bin/run", "bin/run", exclusion]}}).to_string(),
        )
        .unwrap();
        let receipt = install_or_reuse(source.clone(), &cache, &permissions)
            .await
            .unwrap();
        assert_eq!(
            receipt.executable_candidates.as_slice(),
            std::slice::from_ref(&expanded),
            "{id}"
        );

        let prepared = prepare_configured_packages_with_home(
            &plan,
            &cache,
            &permissions,
            Some(&home),
            |installation| {
                assert_eq!(installation, &receipt, "{id}");
                true
            },
        )
        .await
        .unwrap();
        assert_eq!(
            prepared.slots[0].extension_candidates.as_deref(),
            Some(std::slice::from_ref(&literal)),
            "{id}"
        );
        assert_eq!(
            install_or_reuse(source.clone(), &cache, &permissions)
                .await
                .unwrap(),
            receipt,
            "{id}"
        );

        // A literal source restored by the explicit home must keep its
        // declared position even when preparation appended it to the receipt.
        let kept = root.join("bin/keep");
        executable(&kept, "kept");
        let ordered_cache = home.join(format!("{id}-order"));
        fs::create_dir(&ordered_cache).unwrap();
        fs::write(
            root.join("pi-package.json"),
            json!({"pi": {"extensions": ["~/pkg/bin/run", "bin/keep", "bin/run", exclusion]}})
                .to_string(),
        )
        .unwrap();
        let ordered = prepare_configured_packages_with_home(
            &plan,
            &ordered_cache,
            &permissions,
            Some(&home),
            |_| true,
        )
        .await
        .unwrap();
        let (snapshot, _) = ResourceFactory::default()
            .load_with_prepared_package_settings(
                &ResourceReadGrants::default(),
                &[],
                &ordered,
                Some(&home),
            )
            .unwrap();
        assert_eq!(
            snapshot.extension_candidates,
            [literal.clone(), kept],
            "{id}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn approved_local_preparation_refreshes_old_hidden_extension_candidates() {
    use command_fixture::executable;
    use pi_rs_coding_agent::package_install::{
        PackageInstallPermissions, PackageSource, install_or_reuse,
    };
    use pi_rs_coding_agent::package_resources::{
        ConfiguredPackagePlan, ConfiguredPackageSlot, ConfiguredPackageTarget,
        prepare_configured_packages,
    };
    use serde_json::json;

    let fixture = tempfile::tempdir().unwrap();
    let fixture = fixture.path().canonicalize().unwrap();
    let root = fixture.join("package");
    fs::create_dir_all(root.join("bin")).unwrap();
    fs::create_dir(root.join("extensions")).unwrap();
    let stale = root.join("bin/.stale");
    let restored = root.join("bin/.restored");
    for path in [
        &stale,
        &restored,
        &root.join("bin/.new"),
        &root.join("extensions/unlisted"),
    ] {
        executable(path, "fixture");
    }
    let source = PackageSource::Local(root.clone());
    let plan = ConfiguredPackagePlan {
        slots: vec![ConfiguredPackageSlot {
            scope: PackageSettingsScope::User,
            index: 0,
            group: 0,
            target: ConfiguredPackageTarget::Install(source.clone()),
            filters: PackageResourceFilters::default(),
        }],
        excluded: Vec::new(),
    };
    let permissions = PackageInstallPermissions::default();
    let manifest = root.join("pi-package.json");
    for (id, initial, force, expected) in [
        ("stale", "bin/.stale", "-bin/.restored", &[][..]),
        (
            "restore",
            "bin/.stale",
            "+./bin/.restored",
            std::slice::from_ref(&restored),
        ),
        (
            "restore-empty",
            "!bin/.stale",
            "+./bin/.restored",
            std::slice::from_ref(&restored),
        ),
    ] {
        let cache = fixture.join(id);
        fs::create_dir(&cache).unwrap();
        fs::write(
            &manifest,
            json!({"pi": {"extensions": [initial, "!extensions/unlisted"]}}).to_string(),
        )
        .unwrap();
        let receipt = install_or_reuse(source.clone(), &cache, &permissions)
            .await
            .unwrap();
        let old_candidates: &[PathBuf] = if id == "restore-empty" {
            &[]
        } else {
            std::slice::from_ref(&stale)
        };
        assert_eq!(receipt.executable_candidates, old_candidates, "{id}");

        fs::write(
            &manifest,
            json!({"pi": {"extensions": [
                "bin/.stale",
                "bin/.restored",
                "bin/.new",
                "!bin/.@(stale|restored)",
                force,
                "+./extensions/unlisted",
            ]}})
            .to_string(),
        )
        .unwrap();
        let prepared = prepare_configured_packages(&plan, &cache, &permissions, |installation| {
            assert_eq!(installation, &receipt, "{id}");
            true
        })
        .await
        .unwrap();
        assert_eq!(
            prepared.slots[0].extension_candidates.as_deref(),
            Some(expected),
            "{id}"
        );
        assert_eq!(
            install_or_reuse(source.clone(), &cache, &permissions)
                .await
                .unwrap(),
            receipt,
            "{id}"
        );

        fs::write(
            &manifest,
            json!({"pi": {"extensions": ["extensions/unlisted"]}}).to_string(),
        )
        .unwrap();
        let (snapshot, _) = ResourceFactory::default()
            .load_with_prepared_package_settings(
                &ResourceReadGrants::default(),
                &[],
                &prepared,
                None,
            )
            .unwrap();
        assert_eq!(snapshot.extension_candidates, expected, "{id}");
    }

    let kept = root.join("extensions/kept");
    executable(&kept, "fixture");
    fs::remove_file(root.join("extensions/unlisted")).unwrap();
    for (id, current) in [
        (
            "removed-source-override-only",
            json!({"pi": {"extensions": ["!extensions/disabled"]}}),
        ),
        (
            "removed-source-force-only",
            json!({"pi": {"extensions": ["+./bin/.stale"]}}),
        ),
        ("removed-source-glob", json!({"pi": {"extensions": ["**"]}})),
        ("removed-source-no-resources", json!({"version": "1.0.0"})),
    ] {
        let cache = fixture.join(id);
        fs::create_dir(&cache).unwrap();
        fs::write(
            &manifest,
            json!({"pi": {"extensions": ["bin/.stale", "extensions/kept"]}}).to_string(),
        )
        .unwrap();
        let receipt = install_or_reuse(source.clone(), &cache, &permissions)
            .await
            .unwrap();
        assert_eq!(receipt.executable_candidates, [kept.clone(), stale.clone()]);

        fs::write(&manifest, current.to_string()).unwrap();
        let fresh_cache = fixture.join(format!("{id}-fresh"));
        fs::create_dir(&fresh_cache).unwrap();
        let fresh = install_or_reuse(source.clone(), &fresh_cache, &permissions)
            .await
            .unwrap();
        let expected = std::slice::from_ref(&kept);
        assert_eq!(fresh.executable_candidates, expected, "{id}");

        let prepared = prepare_configured_packages(&plan, &cache, &permissions, |installation| {
            assert_eq!(installation, &receipt, "{id}");
            true
        })
        .await
        .unwrap();
        assert_eq!(
            prepared.slots[0].extension_candidates.as_deref(),
            Some(expected),
            "{id}"
        );
        let (snapshot, _) = ResourceFactory::default()
            .load_with_prepared_package_settings(
                &ResourceReadGrants::default(),
                &[],
                &prepared,
                None,
            )
            .unwrap();
        assert_eq!(snapshot.extension_candidates, expected, "{id}");
        assert_eq!(
            install_or_reuse(source.clone(), &cache, &permissions)
                .await
                .unwrap(),
            receipt,
            "{id}"
        );
    }
}
