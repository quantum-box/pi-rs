//! Prepare host-approved package sources for resource discovery.

use std::path::{Path, PathBuf};

use pi_rs::{Error, Result};

use super::{
    ConfiguredPackagePlan, ConfiguredPackageTarget, ExcludedPackageSource, MAX_PATHS,
    PackageReadGrant, PackageSettingsScope, validate_directory_path,
};
use crate::package_install::{
    InstalledPackage, PackageInstallPermissions, PackageSource,
    cli::refresh_local_extension_candidates, install_or_reuse_with_generation, validate_source,
};

/// One prepared declaration in the configured package plan's precedence order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedPackageSlot {
    pub scope: PackageSettingsScope,
    pub index: usize,
    pub group: usize,
    pub grant: PackageReadGrant,
    /// Comparison-only spelling for absolute filters. Reads use the grant directory.
    pub filter_root: Option<PathBuf>,
    /// Installed packages supply the prepared candidates, including an
    /// empty list. A direct local root uses the existing discovery scanner.
    pub extension_candidates: Option<Vec<PathBuf>>,
}

/// Owned staging results to pass to resource discovery after preparation succeeds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PreparedConfiguredPackages {
    pub slots: Vec<PreparedPackageSlot>,
    pub excluded: Vec<ExcludedPackageSource>,
}

/// Prepare each normalized exact install target once per call, preserving slot order.
///
/// For each distinct install target, the host must approve reads from its
/// installed root, including targets reached by following symlinks during
/// resource discovery. That approval applies to all slots reusing the target
/// in this call. The plan already approves reads for direct local roots.
/// Without a supplied home, tilde overrides match package-relative paths.
/// Executable candidates still require separate host authorization to run.
///
/// Slot counts, filters, grant paths and install sources are checked before staging.
/// On failure, no prepared grants are returned. Completed installations remain
/// reusable in the host's cache.
pub async fn prepare_configured_packages(
    plan: &ConfiguredPackagePlan,
    cache: &Path,
    permissions: &PackageInstallPermissions,
    approve_resource_reads: impl FnMut(&InstalledPackage) -> bool,
) -> Result<PreparedConfiguredPackages> {
    prepare_configured_packages_with_home(plan, cache, permissions, None, approve_resource_reads)
        .await
}

/// Prepare configured packages with an optional absolute home supplied by the host.
///
/// After installed-resource read approval, reapply the current manifest to
/// local candidates. The supplied home resolves tilde overrides. Explicitly
/// declared executables inside the installed root can be restored when an
/// override applies. The approval callback receives the original receipt
/// candidates. Discovery uses the prepared candidates, and execution still
/// requires separate host authorization.
pub async fn prepare_configured_packages_with_home(
    plan: &ConfiguredPackagePlan,
    cache: &Path,
    permissions: &PackageInstallPermissions,
    home: Option<&Path>,
    mut approve_resource_reads: impl FnMut(&InstalledPackage) -> bool,
) -> Result<PreparedConfiguredPackages> {
    if let Some(home) = home {
        validate_directory_path(home, "package filter home")?;
    }
    if plan.slots.len() > MAX_PATHS {
        return Err(Error::Config("too many package directories".into()));
    }
    let mut targets = Vec::with_capacity(plan.slots.len());
    for slot in &plan.slots {
        slot.filters.validate().map_err(|error| {
            Error::Config(format!(
                "{:?} package {} invalid filters: {error}",
                slot.scope, slot.index
            ))
        })?;
        let target = match &slot.target {
            ConfiguredPackageTarget::LocalRoot(directory) => {
                validate_directory_path(directory, "package grant").map_err(|error| {
                    Error::Config(format!(
                        "{:?} package {} invalid local grant: {error}",
                        slot.scope, slot.index
                    ))
                })?;
                ConfiguredPackageTarget::LocalRoot(directory.clone())
            }
            ConfiguredPackageTarget::Install(source) => {
                if let PackageSource::Local(path) = source {
                    validate_directory_path(path, "package filter root").map_err(|error| {
                        Error::Config(format!(
                            "{:?} package {} invalid local install path: {error}",
                            slot.scope, slot.index
                        ))
                    })?;
                }
                let source = validate_source(source.clone()).map_err(|error| {
                    Error::Config(format!(
                        "{:?} package {} invalid install source: {error}",
                        slot.scope, slot.index
                    ))
                })?;
                ConfiguredPackageTarget::Install(source)
            }
        };
        targets.push(target);
    }

    let mut installed_sources: Vec<(InstalledPackage, PathBuf)> = Vec::new();
    let mut slots = Vec::with_capacity(plan.slots.len());
    for (slot, target) in plan.slots.iter().zip(&targets) {
        let filter_root = match &slot.target {
            ConfiguredPackageTarget::Install(PackageSource::Local(path)) => Some(path.clone()),
            _ => None,
        };
        let (directory, extension_candidates) = match target {
            ConfiguredPackageTarget::LocalRoot(directory) => (directory.clone(), None),
            ConfiguredPackageTarget::Install(source) => {
                let install_index = if let Some(index) = installed_sources
                    .iter()
                    .position(|(installed, _)| &installed.source == source)
                {
                    index
                } else {
                    let (installed, generation) =
                        install_or_reuse_with_generation(source.clone(), cache, permissions)
                            .await
                            .map_err(|error| {
                                Error::Config(format!(
                                    "{:?} package {} install failed: {error}",
                                    slot.scope, slot.index
                                ))
                            })?;
                    if !approve_resource_reads(&installed) {
                        return Err(Error::Config(format!(
                            "{:?} package {} installed resource read approval denied",
                            slot.scope, slot.index
                        )));
                    }
                    let index = installed_sources.len();
                    installed_sources.push((installed, generation));
                    index
                };
                let (installed, generation) = &installed_sources[install_index];
                let mut candidates = installed.executable_candidates.clone();
                if let Some(filter_root) = filter_root.as_deref() {
                    refresh_local_extension_candidates(
                        &installed.root,
                        generation,
                        filter_root,
                        home,
                        &mut candidates,
                    )
                    .map_err(|error| {
                        Error::Config(format!(
                            "{:?} package {} extension preparation failed: {error}",
                            slot.scope, slot.index
                        ))
                    })?;
                }
                (installed.root.clone(), Some(candidates))
            }
        };
        slots.push(PreparedPackageSlot {
            scope: slot.scope,
            index: slot.index,
            group: slot.group,
            grant: PackageReadGrant {
                directory,
                filters: slot.filters.clone(),
            },
            filter_root,
            extension_candidates,
        });
    }
    Ok(PreparedConfiguredPackages {
        slots,
        excluded: plan.excluded.clone(),
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::package_resources::{
        ConfiguredPackageSlot, PackageResourceFilters, PackageSourceExclusion,
    };

    fn slot(
        scope: PackageSettingsScope,
        index: usize,
        group: usize,
        target: ConfiguredPackageTarget,
    ) -> ConfiguredPackageSlot {
        ConfiguredPackageSlot {
            scope,
            index,
            group,
            target,
            filters: PackageResourceFilters::default(),
        }
    }

    #[tokio::test]
    async fn local_slots_preserve_order_groups_filters_and_exclusions() {
        let fixture = tempfile::tempdir().unwrap();
        let unread_root = fixture.path().join("absent-package");
        let cache = fixture.path().join("absent-cache");
        let mut project = slot(
            PackageSettingsScope::Project,
            4,
            2,
            ConfiguredPackageTarget::LocalRoot(unread_root.clone()),
        );
        project.filters.autoload = false;
        project.filters.prompts = Some(vec!["-hidden.md".into()]);
        let plan = ConfiguredPackagePlan {
            slots: vec![
                project,
                slot(
                    PackageSettingsScope::User,
                    0,
                    2,
                    ConfiguredPackageTarget::LocalRoot(unread_root.clone()),
                ),
            ],
            excluded: vec![ExcludedPackageSource {
                scope: PackageSettingsScope::User,
                index: 2,
                reason: PackageSourceExclusion::UnapprovedRoot,
            }],
        };

        let prepared = prepare_configured_packages(
            &plan,
            &cache,
            &PackageInstallPermissions::default(),
            |_| panic!("a direct local root already has read approval"),
        )
        .await
        .unwrap();
        assert_eq!(prepared.excluded, plan.excluded);
        assert_eq!(prepared.slots.len(), 2);
        for (prepared, configured) in prepared.slots.iter().zip(&plan.slots) {
            assert_eq!(prepared.scope, configured.scope);
            assert_eq!(prepared.index, configured.index);
            assert_eq!(prepared.group, configured.group);
            assert_eq!(prepared.grant.directory, unread_root);
            assert_eq!(prepared.grant.filters, configured.filters);
            assert_eq!(prepared.extension_candidates, None);
            assert_eq!(prepared.filter_root, None);
        }
        assert!(!cache.exists());
    }

    #[tokio::test]
    async fn exact_install_targets_are_approved_once_and_keep_installer_candidates() {
        let cache = tempfile::tempdir().unwrap();
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let extension_dir = first.path().join("extensions");
        fs::create_dir(&extension_dir).unwrap();
        let executable = extension_dir.join("candidate.exe");
        let marker = first.path().join("ran");
        fs::write(
            &executable,
            format!("#!/bin/sh\n: > {:?}\nexit 1\n", marker.as_os_str()),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let first_root = dunce::canonicalize(first.path()).unwrap();
        let second_root = dunce::canonicalize(second.path()).unwrap();
        let candidate = first_root.join("extensions/candidate.exe");
        let install = |root: &Path| {
            ConfiguredPackageTarget::Install(PackageSource::Local(root.to_path_buf()))
        };
        let mut project = slot(PackageSettingsScope::Project, 2, 0, install(&first_root));
        project.filters.extensions = Some(Vec::new());
        let plan = ConfiguredPackagePlan {
            slots: vec![
                project,
                slot(PackageSettingsScope::User, 0, 0, install(&second_root)),
                slot(PackageSettingsScope::User, 4, 0, install(&first_root)),
            ],
            excluded: Vec::new(),
        };

        let mut approved = Vec::new();
        let prepared = prepare_configured_packages(
            &plan,
            cache.path(),
            &PackageInstallPermissions::default(),
            |installed| {
                approved.push(installed.root.clone());
                true
            },
        )
        .await
        .unwrap();
        assert_eq!(approved, [first_root.clone(), second_root.clone()]);
        assert_eq!(prepared.slots[0].grant.directory, first_root);
        assert_eq!(prepared.slots[1].grant.directory, second_root);
        assert_eq!(prepared.slots[2].grant.directory, first_root);
        assert_eq!(
            prepared.slots[0].extension_candidates,
            Some(vec![candidate.clone()])
        );
        assert_eq!(prepared.slots[1].extension_candidates, Some(Vec::new()));
        assert_eq!(
            prepared.slots[2].extension_candidates,
            Some(vec![candidate])
        );
        assert_eq!(prepared.slots[0].grant.filters.extensions, Some(Vec::new()));
        assert_eq!(prepared.slots[2].grant.filters.extensions, None);
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn denied_read_returns_stage_and_position_and_keeps_install_reusable() {
        let cache = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let manifest = root.path().join("pi-package.json");
        fs::write(&manifest, r#"{"version":"1.0.0"}"#).unwrap();
        let plan = ConfiguredPackagePlan {
            slots: vec![
                slot(
                    PackageSettingsScope::Project,
                    0,
                    0,
                    ConfiguredPackageTarget::LocalRoot(root.path().to_path_buf()),
                ),
                slot(
                    PackageSettingsScope::User,
                    5,
                    1,
                    ConfiguredPackageTarget::Install(PackageSource::Local(
                        root.path().to_path_buf(),
                    )),
                ),
            ],
            excluded: Vec::new(),
        };
        let permissions = PackageInstallPermissions::default();

        let error = prepare_configured_packages(&plan, cache.path(), &permissions, |installed| {
            assert_eq!(installed.version.as_deref(), Some("1.0.0"));
            false
        })
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("User package 5 installed resource read approval denied"),
            "{error}"
        );

        fs::write(manifest, "malformed manifest would prevent a fresh install").unwrap();
        let prepared =
            prepare_configured_packages(&plan, cache.path(), &permissions, |installed| {
                assert_eq!(installed.version.as_deref(), Some("1.0.0"));
                true
            })
            .await
            .unwrap();
        assert_eq!(prepared.slots.len(), 2);
        assert_eq!(prepared.slots[0].extension_candidates, None);
        assert_eq!(prepared.slots[1].extension_candidates, Some(Vec::new()));
    }

    #[tokio::test]
    async fn invalid_plans_fail_before_installing_any_slot() {
        let cache = tempfile::tempdir().unwrap();
        let package = tempfile::tempdir().unwrap();
        let install = slot(
            PackageSettingsScope::Project,
            0,
            0,
            ConfiguredPackageTarget::Install(PackageSource::Local(package.path().to_path_buf())),
        );
        let mut invalid_filters = install.clone();
        invalid_filters.scope = PackageSettingsScope::User;
        invalid_filters.index = 3;
        invalid_filters.filters.prompts = Some(vec!["item.md".into(); MAX_PATHS + 1]);
        let invalid_path = slot(
            PackageSettingsScope::Project,
            2,
            1,
            ConfiguredPackageTarget::LocalRoot(package.path().join("parent/../child")),
        );
        fs::create_dir(package.path().join("nested")).unwrap();
        let invalid_install_path = slot(
            PackageSettingsScope::User,
            6,
            1,
            ConfiguredPackageTarget::Install(PackageSource::Local(
                package.path().join("nested/.."),
            )),
        );
        for (slots, message) in [
            (
                vec![invalid_path, install.clone()],
                "Project package 2 invalid local grant",
            ),
            (
                vec![install.clone(), invalid_filters],
                "User package 3 invalid filters",
            ),
            (
                vec![install.clone(), invalid_install_path],
                "User package 6 invalid local install path",
            ),
            (vec![install; MAX_PATHS + 1], "too many package directories"),
        ] {
            let plan = ConfiguredPackagePlan {
                slots,
                excluded: Vec::new(),
            };
            let error = prepare_configured_packages(
                &plan,
                cache.path(),
                &PackageInstallPermissions::default(),
                |_| panic!("an invalid plan cannot reach read approval"),
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
            assert!(fs::read_dir(cache.path()).unwrap().next().is_none());
        }
    }

    #[tokio::test]
    async fn later_invalid_git_pin_prevents_earlier_receipt_and_read_approval() {
        let cache = tempfile::tempdir().unwrap();
        let earlier = tempfile::tempdir().unwrap();
        let plan = ConfiguredPackagePlan {
            slots: vec![
                slot(
                    PackageSettingsScope::Project,
                    0,
                    0,
                    ConfiguredPackageTarget::Install(PackageSource::Local(
                        earlier.path().to_path_buf(),
                    )),
                ),
                slot(
                    PackageSettingsScope::User,
                    9,
                    1,
                    ConfiguredPackageTarget::Install(PackageSource::Git {
                        url: "https://example.invalid/team/package.git".into(),
                        commit: "defaced".into(),
                    }),
                ),
            ],
            excluded: Vec::new(),
        };
        let mut approvals = 0;
        let error = prepare_configured_packages(
            &plan,
            cache.path(),
            &PackageInstallPermissions::default(),
            |_| {
                approvals += 1;
                true
            },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("User package 9 invalid install source"),
            "{error}"
        );
        assert!(error.contains("requires a full commit ID"), "{error}");
        assert_eq!(approvals, 0);
        assert!(fs::read_dir(cache.path()).unwrap().next().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_install_aliases_reuse_the_canonical_root_and_keep_filter_spellings() {
        use std::os::unix::fs::symlink;

        let cache = tempfile::tempdir().unwrap();
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("package");
        let alias = fixture.path().join("alias");
        fs::create_dir(&root).unwrap();
        let root = dunce::canonicalize(root).unwrap();
        symlink(&root, &alias).unwrap();
        let plan = ConfiguredPackagePlan {
            slots: vec![
                slot(
                    PackageSettingsScope::Project,
                    0,
                    0,
                    ConfiguredPackageTarget::Install(PackageSource::Local(alias.clone())),
                ),
                slot(
                    PackageSettingsScope::User,
                    0,
                    0,
                    ConfiguredPackageTarget::Install(PackageSource::Local(root.clone())),
                ),
            ],
            excluded: Vec::new(),
        };
        let mut approvals = 0;
        let prepared = prepare_configured_packages(
            &plan,
            cache.path(),
            &PackageInstallPermissions::default(),
            |installed| {
                assert_eq!(installed.root, root);
                approvals += 1;
                true
            },
        )
        .await
        .unwrap();

        assert_eq!(approvals, 1);
        assert_eq!(prepared.slots[0].grant.directory, root);
        assert_eq!(prepared.slots[1].grant.directory, root);
        assert_eq!(prepared.slots[0].filter_root, Some(alias));
        assert_eq!(prepared.slots[1].filter_root, Some(root));
    }

    #[tokio::test]
    async fn failed_install_keeps_stage_position_and_installer_error() {
        let cache = tempfile::tempdir().unwrap();
        let plan = ConfiguredPackagePlan {
            slots: vec![slot(
                PackageSettingsScope::Project,
                7,
                0,
                ConfiguredPackageTarget::Install(PackageSource::Registry {
                    name: "fixture-crate".into(),
                    version: "1.0.0".into(),
                }),
            )],
            excluded: Vec::new(),
        };
        let error = prepare_configured_packages(
            &plan,
            cache.path(),
            &PackageInstallPermissions::default(),
            |_| panic!("a failed install has no root to approve"),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("Project package 7 install failed"),
            "{error}"
        );
        assert!(error.contains("host fetch approval"), "{error}");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn unrepresentable_local_source_is_rejected_before_any_installation() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let fixture = tempfile::tempdir().unwrap();
        let first = fixture.path().join("first");
        let invalid = fixture
            .path()
            .join(OsString::from_vec(b"invalid-\xff".to_vec()));
        let cache = fixture.path().join("cache");
        for directory in [&first, &invalid, &cache] {
            fs::create_dir(directory).unwrap();
        }
        let plan = ConfiguredPackagePlan {
            slots: vec![
                slot(
                    PackageSettingsScope::User,
                    0,
                    0,
                    ConfiguredPackageTarget::Install(PackageSource::Local(first)),
                ),
                slot(
                    PackageSettingsScope::User,
                    1,
                    1,
                    ConfiguredPackageTarget::Install(PackageSource::Local(invalid)),
                ),
            ],
            excluded: Vec::new(),
        };

        let error = prepare_configured_packages(
            &plan,
            &cache,
            &PackageInstallPermissions::default(),
            |_| panic!("no installation should be prepared"),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("User package 1 invalid install source"),
            "{error}"
        );
        assert!(error.contains("path must be UTF-8"), "{error}");
        assert_eq!(fs::read_dir(cache).unwrap().count(), 0);
    }
}
