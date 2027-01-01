use std::fs;
use std::path::{Path, PathBuf};

use pi_rs_coding_agent::package_resources::{
    ConfiguredPackageTarget, ExcludedPackageSource, PackageReadGrant, PackageResourceFilters,
    PackageResourcePaths, PackageSettingsLayer, PackageSettingsScope, PackageSourceExclusion,
    ResourcePathOrigin, ResourcePathSelection, plan_configured_packages,
    resolve_local_package_grants,
};
use pi_rs_coding_agent::resource_factory::{ResourceFactory, ResourceReadGrants};
use serde_json::{Value, json};

fn write(root: &Path, path: &str, content: &str) -> PathBuf {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, content).unwrap();
    path
}

const THEME: &str = include_str!("../assets/themes/dark.json");

fn package_selection(path: &Path, root: &Path) -> ResourcePathSelection {
    ResourcePathSelection {
        path: path.to_owned(),
        origin: ResourcePathOrigin::Package {
            grant_root: root.to_owned(),
        },
    }
}

fn direct_selection(path: &Path) -> ResourcePathSelection {
    ResourcePathSelection {
        path: path.to_owned(),
        origin: ResourcePathOrigin::DirectFile,
    }
}

fn package_settings_grant(root: &Path, declaration: Value) -> PackageReadGrant {
    PackageReadGrant {
        directory: root.to_owned(),
        filters: PackageResourceFilters::from_settings(&declaration).unwrap(),
    }
}

#[test]
fn configured_package_layers_drive_the_filtered_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("shared");
    let approved = temp.path().join(".").join("shared");
    assert_ne!(approved.as_os_str(), root.as_os_str());
    let kept = write(&approved.join("prompts"), "keep.md", "keep");
    let dropped = write(&approved, "prompts/drop.md", "drop");
    write(
        &temp.path().join("unapproved"),
        "pi-package.json",
        "invalid manifest",
    );
    let user_base = temp.path().join("agent");
    let project_base = temp.path().join("workspace/.pi");
    let user = PackageSettingsLayer {
        base: &user_base,
        packages: &[json!("../shared"), json!("../unapproved")],
    };
    let project = PackageSettingsLayer {
        base: &project_base,
        packages: &[json!({
            "source":"../../shared",
            "autoload":false,
            "prompts":["-prompts/drop.md"]
        })],
    };
    let load = |project| {
        let plan =
            resolve_local_package_grants(user, project, None, std::slice::from_ref(&approved))
                .unwrap();
        assert_eq!(
            plan.excluded,
            [ExcludedPackageSource {
                scope: PackageSettingsScope::User,
                index: 1,
                reason: PackageSourceExclusion::UnapprovedRoot,
            }]
        );
        assert!(
            plan.grants
                .iter()
                .all(|grant| grant.directory.as_os_str() == approved.as_os_str())
        );
        let snapshot = ResourceFactory::default()
            .load_with_package_filters(&ResourceReadGrants::default(), &[], &plan.grants, None)
            .unwrap();
        (plan.grants, snapshot)
    };

    let (grants, (snapshot, provenance)) = load(Some(project));
    assert_eq!(grants.len(), 2);
    assert!(!grants[0].filters.autoload);
    assert!(grants[1].filters.autoload);
    assert_eq!(provenance.prompts, [package_selection(&kept, &approved)]);
    assert_eq!(provenance.prompts[0].path.as_os_str(), kept.as_os_str());
    assert!(matches!(
        &provenance.prompts[0].origin,
        ResourcePathOrigin::Package { grant_root } if grant_root.as_os_str() == approved.as_os_str()
    ));
    assert_eq!(snapshot.resources.templates.len(), 1);

    let (grants, (_, provenance)) = load(None);
    assert_eq!(grants.len(), 1);
    assert_eq!(
        provenance.prompts,
        [
            package_selection(&dropped, &approved),
            package_selection(&kept, &approved)
        ]
    );

    let (grants, (snapshot, provenance)) = load(Some(PackageSettingsLayer {
        base: &project_base,
        packages: &[json!({"source":"../../shared","prompts":[]})],
    }));
    assert_eq!(grants.len(), 1);
    assert!(snapshot.resources.templates.is_empty());
    assert!(provenance.prompts.is_empty());
}

#[test]
fn package_settings_and_manifest_preserve_unicode_spaces() {
    let temp = tempfile::tempdir().unwrap();
    let base = temp.path();
    let root = base.join("local\u{3000}package");
    let leading_space_root = base.join("\u{3000}local\u{3000}package");
    let ascii_root = base.join("local package");
    for other in [&leading_space_root, &ascii_root] {
        fs::create_dir(other).unwrap();
    }
    let kept = write(&root, "prompts/keep\u{3000}this.md", "selected");
    write(&root, "prompts/keep this.md", "different file");
    write(&root, "prompts/missing name.md", "no fallback");
    let manifest = json!({
        "pi": {"prompts": ["prompts/keep\u{3000}this.md", "prompts/missing\u{3000}name.md"]}
    });
    // The SDK reads prompt declarations from the native package manifest.
    write(&root, "pi-package.json", &manifest.to_string());

    let declarations = [
        json!("\u{feff}\u{3000}local\u{3000}package\u{3000}"),
        json!("\u{0085}local\u{3000}package"),
        json!("\u{feff}unapproved"),
    ];
    let layer = PackageSettingsLayer {
        base,
        packages: &declarations,
    };
    let approved = [root.clone(), leading_space_root, ascii_root];
    let plan = resolve_local_package_grants(layer, None, None, &approved).unwrap();
    assert_eq!(
        plan.excluded,
        [1, 2].map(|index| ExcludedPackageSource {
            scope: PackageSettingsScope::User,
            index,
            reason: PackageSourceExclusion::UnapprovedRoot,
        })
    );
    assert_eq!(plan.grants.len(), 1);
    assert_eq!(plan.grants[0].directory, root);
    let configured = plan_configured_packages(layer, None, None, &approved, &[]).unwrap();
    assert_eq!(configured.excluded, plan.excluded);
    assert_eq!(configured.slots.len(), 1);
    assert_eq!(
        configured.slots[0].target,
        ConfiguredPackageTarget::LocalRoot(root.clone())
    );

    let (snapshot, provenance) = ResourceFactory::default()
        .load_with_package_filters(&ResourceReadGrants::default(), &[], &plan.grants, None)
        .unwrap();
    assert_eq!(provenance.prompts, [package_selection(&kept, &root)]);
    assert_eq!(snapshot.resources.templates.len(), 1);
    assert_eq!(snapshot.resources.templates[0].body, "selected");
}

#[test]
fn configured_absolute_filters_match_a_dotted_approved_root() {
    let temp = tempfile::tempdir().unwrap();
    let base = dunce::simplified(temp.path());
    let root = base.join("pkg");
    let approved = base.join(".").join("pkg");
    assert_ne!(approved.as_os_str(), root.as_os_str());
    let kept = write(&approved.join("prompts"), "keep.md", "keep");
    write(&approved, "prompts/drop.md", "drop");

    // Cover exact exclusion, exclusion glob, and an absolute include glob.
    for pattern in [
        format!("-{}", root.join("prompts/drop.md").display()),
        format!("!{}", root.join("prompts/drop*.md").display()),
        root.join("prompts/keep*.md").display().to_string(),
    ] {
        let declarations = [json!({"source":root, "prompts":[&pattern]})];
        let plan = resolve_local_package_grants(
            PackageSettingsLayer {
                base,
                packages: &declarations,
            },
            None,
            None,
            std::slice::from_ref(&approved),
        )
        .unwrap();
        assert!(plan.excluded.is_empty(), "{pattern}");
        assert_eq!(plan.grants[0].directory.as_os_str(), approved.as_os_str());

        let (snapshot, provenance) = ResourceFactory::default()
            .load_with_package_filters(&ResourceReadGrants::default(), &[], &plan.grants, None)
            .unwrap();
        assert_eq!(
            provenance.prompts,
            [package_selection(&kept, &approved)],
            "{pattern}"
        );
        assert_eq!(provenance.prompts[0].path.as_os_str(), kept.as_os_str());
        assert!(matches!(
            &provenance.prompts[0].origin,
            ResourcePathOrigin::Package { grant_root } if grant_root.as_os_str() == approved.as_os_str()
        ));
        assert_eq!(
            snapshot.resources.templates[0].path.as_os_str(),
            kept.as_os_str()
        );
        assert_eq!(snapshot.resources.templates.len(), 1);
    }
}

#[cfg(unix)]
#[test]
fn configured_file_colon_source_selects_a_literal_local_directory() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("file:fixtures");
    let prompt = write(&root, "prompts/demo.md", "fixture");
    let plan = resolve_local_package_grants(
        PackageSettingsLayer {
            base: temp.path(),
            packages: &[json!("file:fixtures")],
        },
        None,
        None,
        std::slice::from_ref(&root),
    )
    .unwrap();
    assert!(plan.excluded.is_empty());
    let (_, provenance) = ResourceFactory::default()
        .load_with_package_filters(&ResourceReadGrants::default(), &[], &plan.grants, None)
        .unwrap();
    assert_eq!(provenance.prompts, [package_selection(&prompt, &root)]);
}

#[test]
fn configured_package_plan_matches_pi_layer_order_without_reading_paths() {
    let temp = tempfile::tempdir().unwrap();
    let user_base = temp.path().join("agent");
    let project_base = temp.path().join("workspace/.pi");
    let shared = temp.path().join("shared package");
    let user_package = user_base.join("package");
    let project_package = project_base.join("package");
    let user_packages = [
        json!({"source":"./package","prompts":["user-first.md"]}),
        json!({"source":"package","prompts":["user-ignored.md"]}),
        json!({"source":"../shared package","prompts":["shared-first.md"]}),
        json!({
            "source":reqwest::Url::from_file_path(&shared).unwrap().to_string(),
            "prompts":["shared-second.md"]
        }),
    ];
    let project_packages = [
        json!("../../shared package"),
        json!("./package"),
        json!({
            "source":"../.././shared package",
            "autoload":false,
            "prompts":["-shared-first.md"]
        }),
    ];
    let approved = [
        shared.clone(),
        user_package.clone(),
        project_package.clone(),
    ];
    assert!(approved.iter().all(|path| !path.exists()));
    let plan = resolve_local_package_grants(
        PackageSettingsLayer {
            base: &user_base,
            packages: &user_packages,
        },
        Some(PackageSettingsLayer {
            base: &project_base,
            packages: &project_packages,
        }),
        None,
        &approved,
    )
    .unwrap();
    assert!(plan.excluded.is_empty());
    let expected = [
        (&shared, Some("-shared-first.md")),
        (&project_package, None),
        (&user_package, Some("user-first.md")),
        (&shared, Some("shared-first.md")),
        (&shared, Some("shared-second.md")),
    ];
    assert_eq!(plan.grants.len(), expected.len());
    for (grant, (root, prompt)) in plan.grants.iter().zip(expected) {
        assert_eq!(grant.directory.as_os_str(), root.as_os_str());
        assert_eq!(
            grant
                .filters
                .prompts
                .as_deref()
                .map(|patterns| patterns[0].as_str()),
            prompt,
        );
    }
}

#[test]
fn configured_package_plan_reports_exclusions_and_rejects_bad_selected_inputs() {
    use PackageSettingsScope::User;
    use PackageSourceExclusion::{HomeRequired, UnapprovedRoot, UnsupportedSource};

    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("host-home");
    let packages = [
        json!({"source":"../elsewhere","prompts":false}),
        json!("npm:package"),
        json!("cargo:package"),
        json!("git@host:repo"),
        json!("https://example.invalid/package"),
        json!("builtin:mcp"),
        json!("~//approved"),
        json!("approved"),
    ];
    let layer = |packages| PackageSettingsLayer {
        base: temp.path(),
        packages,
    };
    let roots = [home.join("approved"), temp.path().join("approved")];
    let excludes = |reasons: &[PackageSourceExclusion]| {
        reasons
            .iter()
            .enumerate()
            .map(|(index, &reason)| ExcludedPackageSource {
                scope: User,
                index,
                reason,
            })
            .collect::<Vec<_>>()
    };
    let remote = [
        UnapprovedRoot,
        UnsupportedSource,
        UnsupportedSource,
        UnsupportedSource,
        UnsupportedSource,
        UnsupportedSource,
    ];
    let plan = resolve_local_package_grants(layer(&packages), None, None, &roots).unwrap();
    assert_eq!(
        plan.excluded,
        excludes(&[&remote[..], &[HomeRequired]].concat())
    );
    assert_eq!(plan.grants.len(), 1);
    assert_eq!(plan.grants[0].directory, roots[1]);

    let plan = resolve_local_package_grants(layer(&packages), None, Some(&home), &roots).unwrap();
    assert_eq!(plan.excluded, excludes(&remote));
    assert_eq!(plan.grants.len(), 2);
    assert_eq!(plan.grants[0].directory, roots[0]);
    for bad in [
        json!({"autoload":false}),
        json!({"source":"   "}),
        json!({"source":"approved","prompts":false}),
        json!("file:///invalid%2Fpath"),
    ] {
        assert!(
            resolve_local_package_grants(
                PackageSettingsLayer {
                    base: temp.path(),
                    packages: &[bad]
                },
                None,
                None,
                &roots,
            )
            .is_err()
        );
    }
    assert!(
        resolve_local_package_grants(
            layer(&packages),
            None,
            Some(Path::new("relative-home")),
            &roots,
        )
        .is_err()
    );
    assert!(
        resolve_local_package_grants(
            layer(&packages),
            None,
            None,
            &[temp.path().join("../unapproved")],
        )
        .is_err()
    );
}

#[cfg(unix)]
#[test]
fn configured_package_plan_preserves_non_utf8_host_home() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join(OsStr::from_bytes(b"home-\xff"));
    let approved = home.join("package");
    let plan = resolve_local_package_grants(
        PackageSettingsLayer {
            base: temp.path(),
            packages: &[json!("~/package")],
        },
        None,
        Some(&home),
        std::slice::from_ref(&approved),
    )
    .unwrap();
    assert!(plan.excluded.is_empty());
    assert_eq!(plan.grants[0].directory.as_os_str(), approved.as_os_str());
}

#[cfg(windows)]
#[test]
fn configured_package_plan_preserves_verbatim_host_root() {
    let approved = PathBuf::from(r"\\?\C:\Packages\Shared");
    let home = Path::new(r"\\?\C:\Packages");
    let plan = resolve_local_package_grants(
        PackageSettingsLayer {
            base: Path::new(r"C:\agent"),
            packages: &[
                json!("C://Packages/Shared"),
                json!("/c/Packages/Shared"),
                json!("~/Shared"),
                json!(r"C:\Packages\shared"),
                json!("C:drive-relative"),
            ],
        },
        None,
        Some(home),
        std::slice::from_ref(&approved),
    )
    .unwrap();
    assert_eq!(plan.grants.len(), 1);
    assert_eq!(plan.grants[0].directory.as_os_str(), approved.as_os_str());
    assert_eq!(
        plan.excluded,
        [
            ExcludedPackageSource {
                scope: PackageSettingsScope::User,
                index: 3,
                reason: PackageSourceExclusion::UnapprovedRoot,
            },
            ExcludedPackageSource {
                scope: PackageSettingsScope::User,
                index: 4,
                reason: PackageSourceExclusion::UnsupportedSource,
            },
        ]
    );
}

#[cfg(windows)]
#[test]
fn configured_package_plan_keeps_verbatim_only_paths_as_exact_names() {
    use PackageSettingsScope::User;
    use PackageSourceExclusion::{UnapprovedRoot, UnsupportedSource};

    let ordinary = PathBuf::from(r"C:\Packages\Name");
    let raw = PathBuf::from(r"\\?\C:\Packages\Name ");
    let raw_base = Path::new(r"\\?\C:\Packages\Base ");
    let packages = [
        json!(r"C:\Packages\Name"),
        json!(concat!("\u{feff}", r"\\?\C:\Packages\Name ")),
        json!(r"\\?\C:\Packages\Name  "),
        json!(r"\\?\C:\Packages\Alias\..\Name"),
        json!(r"\\?\C:\Packages\\Name"),
        json!("../Name"),
        json!("~/../Name"),
    ];
    let plan = resolve_local_package_grants(
        PackageSettingsLayer {
            base: raw_base,
            packages: &packages,
        },
        None,
        Some(raw_base),
        &[ordinary.clone(), raw.clone()],
    )
    .unwrap();
    let roots = plan
        .grants
        .iter()
        .map(|grant| grant.directory.as_os_str())
        .collect::<Vec<_>>();
    assert_eq!(roots, [ordinary.as_os_str(), raw.as_os_str()]);
    assert_eq!(
        plan.excluded,
        [
            UnapprovedRoot,
            UnapprovedRoot,
            UnapprovedRoot,
            UnsupportedSource,
            UnsupportedSource,
        ]
        .into_iter()
        .enumerate()
        .map(|(offset, reason)| ExcludedPackageSource {
            scope: User,
            index: offset + 2,
            reason,
        })
        .collect::<Vec<_>>()
    );
}

#[test]
fn omitted_empty_and_ignore_only_package_settings_cast_distinct_votes() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let prompt = write(root, "prompts/keep.md", "keep");
    let ignored = write(root, "prompts/nested/ignore.md", "ignore");
    let skill = write(root, "skills/example/SKILL.md", "");
    let theme = write(root, "themes/dark.json", THEME);
    #[cfg(any(unix, windows))]
    let executable = write(root, "extensions/fixture.exe", "metadata-only fixture");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let inherited = package_settings_grant(root, json!("the host resolves this separately"));
    assert!(inherited.filters.autoload);
    assert!(inherited.filters.prompts.is_none());
    assert!(inherited.filters.themes.is_none());
    let default_paths = PackageResourcePaths::discover_filtered_with_provenance(
        std::slice::from_ref(&inherited),
        None,
    )
    .unwrap();
    assert_eq!(
        default_paths.prompts,
        [
            package_selection(&prompt, root),
            package_selection(&ignored, root),
        ]
    );
    assert_eq!(default_paths.themes, [package_selection(&theme, root)]);
    #[cfg(any(unix, windows))]
    assert_eq!(
        default_paths.extension_candidates,
        [package_selection(&executable, root)]
    );

    let masked = package_settings_grant(
        root,
        json!({"extensions": [], "prompts": ["!ignore.md"], "themes": []}),
    );
    assert!(masked.filters.themes.as_ref().is_some_and(Vec::is_empty));
    assert!(masked.filters.skills.is_none());
    let filtered =
        PackageResourcePaths::discover_filtered_with_provenance(&[masked, inherited], None)
            .unwrap();
    assert_eq!(filtered.prompts, [package_selection(&prompt, root)]);
    assert_eq!(filtered.skills, [package_selection(&skill, root)]);
    assert!(filtered.themes.is_empty());
    assert!(filtered.extension_candidates.is_empty());
}

#[test]
fn package_settings_apply_include_ignore_and_exact_overrides_to_manifest_candidates() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    write(
        root,
        "pi-package.json",
        r#"{"pi":{"prompts":["prompts","!manifest-ignored.md"]}}"#,
    );
    let forced = write(root, "prompts/forced.md", "forced");
    let kept = write(root, "prompts/included/keep.md", "keep");
    let restored = write(root, "prompts/included/restore.md", "restore");
    write(root, "prompts/included/ignored.md", "ignored");
    write(root, "prompts/included/removed.md", "removed");
    write(root, "prompts/not-included.md", "outside the include rule");
    write(
        root,
        "prompts/manifest-ignored.md",
        "outside the manifest selection",
    );

    let grant = package_settings_grant(
        root,
        json!({"prompts": [
            "-prompts/included/removed.md",
            "+prompts/included/removed.md",
            "+prompts/included/restore.md",
            "!restore.md",
            "!ignored.md",
            "prompts/included/*.md",
            "+prompts/forced.md",
            "+prompts/manifest-ignored.md"
        ]}),
    );
    let selected = PackageResourcePaths::discover_filtered_with_provenance(&[grant], None).unwrap();
    assert_eq!(
        selected.prompts,
        [
            package_selection(&forced, root),
            package_selection(&kept, root),
            package_selection(&restored, root),
        ]
    );
}

#[test]
fn package_deltas_keep_first_match_order_and_mask_later_defaults_for_the_same_root() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let alpha = write(root, "prompts/alpha.md", "alpha");
    let zeta = write(root, "prompts/zeta.md", "zeta");
    let untouched = write(root, "prompts/untouched.md", "later default");
    write(root, "prompts/nested/ignored.md", "masked by the delta");
    write(root, "prompts/removed.md", "removed by the delta");

    let delta = package_settings_grant(
        root,
        json!({"autoload": false, "prompts": [
            "-prompts/zeta.md",
            "prompts/alpha*.md",
            "+prompts/zeta.md",
            "!ignored.md",
            "+prompts/removed.md",
            "-prompts/removed.md"
        ]}),
    );
    assert!(!delta.filters.autoload);
    let selected =
        PackageResourcePaths::discover_filtered_with_provenance(std::slice::from_ref(&delta), None)
            .unwrap();
    assert_eq!(
        selected.prompts,
        [
            package_selection(&zeta, root),
            package_selection(&alpha, root)
        ]
    );

    let selected = PackageResourcePaths::discover_filtered_with_provenance(
        &[
            package_settings_grant(root, json!({"autoload": false})),
            package_settings_grant(root, json!({"autoload": false, "prompts": []})),
            delta,
            package_settings_grant(root, json!({})),
        ],
        None,
    )
    .unwrap();
    assert_eq!(
        selected.prompts,
        [
            package_selection(&zeta, root),
            package_selection(&alpha, root),
            package_selection(&untouched, root),
        ]
    );
}

#[test]
fn malformed_package_filter_file_url_returns_a_configuration_error() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    write(root, "prompts/example.md", "candidate for the file URL");
    let grant = PackageReadGrant {
        directory: root.to_owned(),
        filters: PackageResourceFilters {
            prompts: Some(vec!["!*".into(), "+./file:///bad%2Fpath.md".into()]),
            ..PackageResourceFilters::default()
        },
    };
    let error =
        PackageResourcePaths::discover_filtered_with_provenance(&[grant], None).unwrap_err();
    assert!(matches!(error, pi_rs::Error::Config(_)), "{error}");
}

#[test]
fn package_filters_match_host_paths_without_reading_unrelated_files() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("granted");
    let ungranted = temp.path().join("ungranted");
    let kept = write(&root, "themes/keep.json", THEME);
    write(&root, "themes/filtered-out.json", "{");
    write(&ungranted, "pi-package.json", "{");
    let outside = write(&ungranted, "themes/outside.json", "{");
    let outside_url = reqwest::Url::from_file_path(&outside).unwrap();

    let grant = package_settings_grant(
        &root,
        json!({
            "source": ungranted,
            "themes": ["~/granted/themes/keep.json", format!("+{outside_url}")]
        }),
    );
    let (snapshot, provenance) = ResourceFactory::default()
        .load_with_package_filters(
            &ResourceReadGrants::default(),
            &[],
            &[grant],
            Some(temp.path()),
        )
        .unwrap();
    assert_eq!(provenance.themes, [package_selection(&kept, &root)]);
    assert_eq!(snapshot.resources.themes.themes().len(), 1);
    assert_eq!(snapshot.resources.themes.themes()[0].path(), kept);
}

#[test]
fn direct_file_grants_stay_first_and_independent_of_layered_package_filters() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("package");
    let standalone = write(temp.path(), "host/standalone.md", "host");
    let overlapping = write(
        &root,
        "prompts/overlap.md",
        "direct and selected by package",
    );
    let masked = write(
        &root,
        "prompts/direct-only.md",
        "direct despite the package mask",
    );
    let fallback = write(&root, "prompts/fallback.md", "later package default");
    write(
        &root,
        "prompts/disabled.md",
        "package mask with no direct grant",
    );

    let packages = [
        package_settings_grant(
            &root,
            json!({"autoload": false, "prompts": [
                "+prompts/overlap.md",
                "-prompts/direct-only.md",
                "-prompts/disabled.md"
            ]}),
        ),
        package_settings_grant(&root, json!({})),
    ];
    let mut grants = ResourceReadGrants::default();
    grants.templates.files = vec![standalone.clone(), overlapping.clone(), masked.clone()];
    let (snapshot, provenance) = ResourceFactory::default()
        .load_with_package_filters(&grants, &[], &packages, None)
        .unwrap();
    assert_eq!(
        provenance.prompts,
        [
            direct_selection(&standalone),
            direct_selection(&overlapping),
            direct_selection(&masked),
            package_selection(&fallback, &root),
        ]
    );
    assert_eq!(
        snapshot
            .resources
            .templates
            .iter()
            .map(|template| &template.path)
            .collect::<Vec<_>>(),
        [&standalone, &overlapping, &masked, &fallback]
    );
}

#[test]
fn inert_package_deltas_skip_missing_roots_and_malformed_manifests() {
    let temp = tempfile::tempdir().unwrap();
    let missing = temp.path().join("missing");
    let malformed = temp.path().join("malformed");
    write(&malformed, "pi-package.json", "{");
    let active = temp.path().join("active");
    let kept = write(&active, "prompts/keep.md", "active package");

    let selected = PackageResourcePaths::discover_filtered_with_provenance(
        &[
            package_settings_grant(&missing, json!({"autoload": false})),
            package_settings_grant(
                &malformed,
                json!({"autoload": false, "extensions": [], "skills": [], "prompts": [], "themes": []}),
            ),
            package_settings_grant(&active, json!({})),
        ],
        None,
    )
    .unwrap();
    assert_eq!(selected.prompts, [package_selection(&kept, &active)]);
}

#[test]
fn repeated_package_grants_share_one_candidate_scan_budget() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let kept = write(root, "prompts/keep.md", "selected by the default grant");
    let prompts = root.join("prompts");
    // One listing fits the 10,000-entry limit. A second listing would exceed it.
    for index in 0..5_001 {
        fs::write(prompts.join(format!("{index}.txt")), b"").unwrap();
    }

    let selected = PackageResourcePaths::discover_filtered_with_provenance(
        &[
            package_settings_grant(
                root,
                json!({"autoload": false, "prompts": ["-prompts/not-present.md"]}),
            ),
            package_settings_grant(root, json!({})),
        ],
        None,
    )
    .unwrap();
    assert_eq!(selected.prompts, [package_selection(&kept, root)]);
}

#[test]
fn package_grant_cache_preserves_raw_root_spelling_for_exact_filters() {
    let temp = tempfile::tempdir().unwrap();
    let root = dunce::simplified(temp.path()).join("pkg");
    let dotted = root.join(".");
    assert_eq!(root, dotted);
    assert_ne!(root.as_os_str(), dotted.as_os_str());

    write(&root, "themes/nested/picked.json", THEME);
    let theme = dotted.join("themes").join("nested").join("picked.json");
    let filter = json!({"autoload": false, "themes": [format!("+{}", theme.display())]});
    let grants = [
        package_settings_grant(&root, filter.clone()),
        package_settings_grant(&dotted, filter),
    ];
    let discover = |grants: &[PackageReadGrant]| {
        PackageResourcePaths::discover_filtered_with_provenance(grants, None)
            .unwrap()
            .themes
    };

    assert!(discover(&grants[..1]).is_empty());
    for (case, grants) in [
        ("dotted grant alone", &grants[1..]),
        ("dotted grant after the plain grant", &grants[..]),
    ] {
        let selected = discover(grants);
        assert_eq!(selected.len(), 1, "{case}");
        assert_eq!(selected[0].path.as_os_str(), theme.as_os_str(), "{case}");
    }
}

#[cfg(windows)]
#[test]
fn windows_package_masks_and_direct_grants_share_equivalent_path_keys() {
    let temp = tempfile::tempdir().unwrap();
    let verbatim = fs::canonicalize(temp.path()).unwrap();
    let root = dunce::simplified(&verbatim);
    assert_ne!(verbatim, root, "expected a local Windows drive path");
    write(root, "prompts/masked.md", "masked by the verbatim grant");
    write(root, "prompts/overlap.md", "available to both grants");
    let fallback = write(root, "prompts/fallback.md", "package only");
    let direct = verbatim.join("prompts").join("overlap.md");

    let packages = [
        package_settings_grant(
            &verbatim,
            json!({"autoload": false, "prompts": ["-prompts/masked.md"]}),
        ),
        package_settings_grant(root, json!({})),
    ];
    let mut grants = ResourceReadGrants::default();
    grants.templates.files.push(direct.clone());
    let (snapshot, provenance) = ResourceFactory::default()
        .load_with_package_filters(&grants, &[], &packages, None)
        .unwrap();

    assert_eq!(
        provenance.prompts,
        [
            direct_selection(&direct),
            package_selection(&fallback, root)
        ]
    );
    assert_eq!(
        snapshot
            .resources
            .templates
            .iter()
            .map(|template| &template.path)
            .collect::<Vec<_>>(),
        [&direct, &fallback]
    );
}

#[test]
fn snapshots_merge_grants_and_honor_native_manifest_filters() {
    let temp = tempfile::tempdir().unwrap();
    let package = temp.path().join("package");
    let manifest = write(
        &package,
        "pi-package.json",
        &json!({"pi": {
            "skills": ["guide/*"],
            "prompts": ["snippets/**/*.md", "!**/excluded.md", "+.saved/rescued.md", "-snippets/deleted.md"],
            "themes": ["custom/dark.json"]
        }})
        .to_string(),
    );
    let skill = write(
        &package,
        "guide/example/SKILL.md",
        "---\nname: example\ndescription: Example instructions\n---\n",
    );
    let theme = write(&package, "custom/dark.json", THEME);
    write(&package, "themes/ignored.json", "malformed");
    let excluded = write(&package, "snippets/deep/excluded.md", "excluded");
    write(&package, "snippets/deleted.md", "deleted");
    write(&package, "snippets/.hidden.md", "hidden");
    let kept = write(&package, "snippets/deep/kept.md", "kept");
    let rescued = write(&package, ".saved/rescued.md", "rescued");
    let host = write(temp.path(), "standalone/host.md", "from the host");
    let fallback = write(temp.path(), "other/prompts/other.md", "another package");
    let roots = [package, temp.path().join("other")];
    let mut grants = ResourceReadGrants::default();
    grants.templates.files = vec![host.clone(), kept.clone(), excluded.clone()];

    let factory = ResourceFactory::default();
    let (snapshot, provenance) = factory
        .load_with_package_provenance(&grants, &[], &roots)
        .unwrap();
    assert_eq!(
        snapshot,
        factory.load_with_packages(&grants, &[], &roots).unwrap()
    );
    assert_eq!(
        provenance.prompts,
        [
            direct_selection(&host),
            direct_selection(&kept),
            direct_selection(&excluded),
            package_selection(&rescued, &roots[0]),
            package_selection(&fallback, &roots[1]),
        ]
    );
    assert_eq!(provenance.skills, [package_selection(&skill, &roots[0])]);
    assert_eq!(provenance.themes, [package_selection(&theme, &roots[0])]);
    assert!(provenance.extension_candidates.is_empty());
    assert_eq!(
        snapshot
            .resources
            .templates
            .iter()
            .map(|t| &t.path)
            .collect::<Vec<_>>(),
        [&host, &kept, &excluded, &rescued, &fallback]
    );
    assert_eq!(snapshot.resources.skills.skills[0].path, skill);
    assert_eq!(snapshot.resources.themes.themes()[0].path(), theme);
    assert!(snapshot.extension_candidates.is_empty());

    fs::write(&manifest, r#"{"pi":{"prompts":[]}}"#).unwrap();
    let reload = factory.load_with_packages(&grants, &[], &roots).unwrap();
    assert_eq!(reload.resources.templates.len(), 4);
    assert!(reload.resources.themes.themes().is_empty());
    fs::write(manifest, "{").unwrap();
    assert!(factory.load_with_packages(&grants, &[], &roots).is_err());
    assert_eq!(snapshot.resources.templates.len(), 5);
    assert_eq!(snapshot.resources.themes.themes().len(), 1);
}

#[test]
fn package_provenance_uses_first_selecting_grant_and_preserves_discovery_order() {
    let temp = tempfile::tempdir().unwrap();
    let outer = temp.path();
    let inner = outer.join("nested");
    write(
        outer,
        "pi-package.json",
        r#"{"pi":{"prompts":["nested/prompts","prompts","!inner-only.md","!never.md"]}}"#,
    );
    write(
        &inner,
        "pi-package.json",
        r#"{"pi":{"prompts":["prompts","!never.md"]}}"#,
    );
    let z = write(&inner, "prompts/z.md", "z");
    let a = write(&inner, "prompts/a.md", "a");
    let inner_only = write(&inner, "prompts/inner-only.md", "inner only");
    write(&inner, "prompts/never.md", "excluded by both manifests");
    let outer_only = write(outer, "prompts/outer.md", "outer only");

    let roots = [outer.to_owned(), inner.clone(), outer.to_owned()];
    let provenance = PackageResourcePaths::discover_with_provenance(&roots).unwrap();
    assert_eq!(
        provenance.prompts,
        [
            package_selection(&a, outer),
            package_selection(&z, outer),
            package_selection(&outer_only, outer),
            package_selection(&inner_only, &inner),
        ]
    );
    assert_eq!(
        PackageResourcePaths::discover(&roots).unwrap().prompts,
        [
            a.as_path(),
            z.as_path(),
            outer_only.as_path(),
            inner_only.as_path()
        ]
    );
    let reversed =
        PackageResourcePaths::discover_with_provenance(&[inner.clone(), outer.into()]).unwrap();
    assert_eq!(
        reversed.prompts,
        [
            package_selection(&a, &inner),
            package_selection(&inner_only, &inner),
            package_selection(&z, &inner),
            package_selection(&outer_only, outer),
        ]
    );
}

#[test]
fn override_only_lists_keep_default_candidates_and_exclude_basenames_and_directories() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let manifest = write(root, "pi-package.json", "{}");
    let kept = write(root, "prompts/kept.md", "kept");
    let excluded = write(root, "prompts/nested/draft.md", "excluded by basename");
    let other = write(root, "prompts/nested/other.md", "excluded by directory");
    let rescued = write(root, ".saved/rescued.md", "forced");
    let discover = |patterns: &[&str]| {
        fs::write(&manifest, json!({"pi": {"prompts": patterns}}).to_string()).unwrap();
        PackageResourcePaths::discover(&[root.to_owned()])
            .unwrap()
            .prompts
    };

    assert_eq!(
        discover(&["+.saved/rescued.md"]),
        [rescued.clone(), kept.clone(), excluded, other.clone()]
    );
    assert_eq!(discover(&["prompts", "!draft.md"]), [kept.clone(), other]);
    assert_eq!(
        discover(&["!prompts/nested", "+.saved/rescued.md"]),
        [rescued, kept]
    );
}

#[cfg(any(unix, windows))]
#[test]
fn extension_discovery_uses_native_candidates_and_stem_overrides() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let manifest = root.join("pi-package.json");
    let executable = |name: &str| {
        let path = write(root, name, "metadata-only fixture");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        path
    };
    let helper = executable("extensions/helper.exe");
    let runner = executable("extensions/runner.exe");
    let nested = executable("extensions/nested/tool.exe");
    let elsewhere = executable("tools/worker.exe");
    #[cfg(windows)]
    executable("extensions/no-executable-suffix");

    let candidates = || {
        PackageResourcePaths::discover(&[root.to_owned()])
            .unwrap()
            .extension_candidates
    };
    assert_eq!(candidates(), [helper.clone(), runner.clone()]);

    let discover = |patterns: &[&str]| {
        fs::write(&manifest, json!({"pi":{"extensions":patterns}}).to_string()).unwrap();
        candidates()
    };
    assert_eq!(discover(&["!helper"]), std::slice::from_ref(&runner));
    assert_eq!(
        discover(&["!helper", "+helper"]),
        [helper.clone(), runner.clone()]
    );
    assert_eq!(
        discover(&["!helper", "+helper", "-helper"]),
        std::slice::from_ref(&runner)
    );
    assert!(discover(&["+tools/worker.exe", "!*.exe"]).is_empty());
    assert_eq!(
        discover(&[
            "extensions/*.exe",
            "!helper",
            "extensions/nested/tool.exe",
            "tools/worker.exe"
        ]),
        [runner.clone(), nested.clone(), elsewhere.clone()]
    );
    // Matching the same files in a different source order changes command precedence.
    assert_eq!(
        discover(&[
            "tools/worker.exe",
            "extensions/nested/tool.exe",
            "extensions/*.exe",
            "!helper"
        ]),
        [elsewhere, nested, runner.clone()]
    );
    assert_eq!(
        discover(&["extensions/@(helper|runner).exe"]),
        [helper.clone(), runner]
    );
    #[cfg(unix)]
    {
        let helper = executable("extensions/helper");
        let runner = executable("extensions/runner");
        assert_eq!(discover(&["extensions/@(helper|runner)"]), [helper, runner]);
    }
    assert_eq!(discover(&["helper"]), {
        #[cfg(unix)]
        {
            [root.join("extensions/helper"), helper].to_vec()
        }
        #[cfg(windows)]
        {
            vec![helper]
        }
    });
    assert!(discover(&[]).is_empty());
}

#[test]
fn skill_patterns_match_containing_directories_and_exact_overrides() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let manifest = root.join("pi-package.json");
    let public = write(root, "skills/public/SKILL.md", "");
    let internal = write(root, "skills/internal-guide/SKILL.md", "");
    let outside = write(root, "docs/additional/SKILL.md", "");
    fs::create_dir(root.join("public")).unwrap();
    let discover = |patterns: &[&str]| {
        fs::write(&manifest, json!({"pi":{"skills":patterns}}).to_string()).unwrap();
        PackageResourcePaths::discover(&[root.to_owned()])
            .unwrap()
            .skills
    };

    assert_eq!(
        discover(&["skills", "!skills/internal-*"]),
        std::slice::from_ref(&public)
    );
    assert_eq!(
        discover(&["skills/*", "!internal-*"]),
        std::slice::from_ref(&public)
    );
    assert_eq!(discover(&["public"]), std::slice::from_ref(&public));
    let nested = write(root, "skills/public-guide/internal/SKILL.md", "");
    assert!(discover(&["skills/public-*"]).is_empty());
    assert_eq!(
        discover(&["skills/public-guide"]),
        std::slice::from_ref(&nested)
    );
    fs::remove_file(nested).unwrap();
    assert_eq!(
        discover(&["!internal-*"]),
        [outside.clone(), public.clone()]
    );
    assert_eq!(
        discover(&["skills", "!internal-*", "+skills/internal-guide"]),
        [internal, public.clone()]
    );
    assert_eq!(
        discover(&[
            "skills",
            "!internal-*",
            "+skills/internal-guide",
            "-skills/internal-guide",
            "+docs/additional"
        ]),
        [outside, public]
    );
}

#[test]
fn package_wide_matching_preserves_the_sdk_depth_limit() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let depth = std::iter::repeat_n("d", 65).collect::<Vec<_>>().join("/");
    write(root, &format!("other/{depth}/SKILL.md"), "");
    let skill = write(root, "skills/chosen/SKILL.md", "");
    let manifest = write(
        root,
        "pi-package.json",
        r#"{"pi":{"skills":["skills/chosen"]}}"#,
    );
    let discover = || PackageResourcePaths::discover(&[root.to_owned()]);
    assert_eq!(discover().unwrap().skills, [skill]);
    fs::write(manifest, r#"{"pi":{"skills":["**/SKILL.md"]}}"#).unwrap();
    assert!(
        discover()
            .unwrap_err()
            .to_string()
            .contains("package directory scan limit exceeded")
    );
}

#[test]
fn validates_package_grants_and_manifest_paths() {
    let temp = tempfile::tempdir().unwrap();
    let package = temp.path().join("package");
    let outside = write(temp.path(), "outside.md", "outside the grant");
    let manifest = write(
        &package,
        "Cargo.toml",
        "[package.metadata.pi]\nprompts = []\n",
    );
    for path in [
        "../outside.md".to_owned(),
        r"+..\outside.md".to_owned(),
        outside.display().to_string(),
        "file:///outside.md".to_owned(),
        r"C:outside.md".to_owned(),
    ] {
        fs::write(
            &manifest,
            format!("[package.metadata.pi]\nprompts = [{}]\n", json!(path)),
        )
        .unwrap();
        let error = PackageResourcePaths::discover(std::slice::from_ref(&package)).unwrap_err();
        assert!(error.to_string().contains("must be relative"), "{error}");
    }
    for path in [
        PathBuf::from("relative"),
        package.join("../package"),
        outside,
    ] {
        assert!(PackageResourcePaths::discover(&[path]).is_err());
    }
}

#[test]
fn uses_cargo_metadata_and_keeps_pi_package_json_theme_compatibility() {
    let temp = tempfile::tempdir().unwrap();
    let package = temp.path();
    let cargo = write(
        package,
        "Cargo.toml",
        r#"[package.metadata.pi]
prompts = ["listed.md"]
"#,
    );
    let template = write(package, "listed.md", "from Cargo metadata");
    let theme = write(package, "custom/dark.json", THEME);
    write(
        package,
        "package.json",
        r#"{"pi":{"prompts":["listed.md"],"themes":["custom/dark.json"]}}"#,
    );
    let discover = || PackageResourcePaths::discover(&[package.into()]).unwrap();
    assert_eq!(discover().prompts, [template]);
    assert!(discover().themes.is_empty());
    fs::remove_file(cargo).unwrap();
    let paths = discover();
    assert!(paths.prompts.is_empty());
    assert_eq!(paths.themes, [theme]);
}

#[cfg(unix)]
#[tokio::test]
async fn package_read_never_describes_executables_until_explicitly_authorized() {
    use pi_rs_extensions::{NativeExtensionLoader, NativeExtensionSource};
    use std::os::unix::fs::{PermissionsExt, symlink};

    let temp = tempfile::tempdir().unwrap();
    let package = temp.path().join("package");
    let marker = temp.path().join("described");
    let executable = write(
        &package,
        "extensions/fixture",
        &format!(
            r#"#!/bin/sh
IFS= read -r request
touch '{}'
printf '%s\n' '{{"version":1,"response":{{"Ok":{{"id":"fixture","dependencies":[],"commands":["check"],"tools":[]}}}}}}'
"#,
            marker.display()
        ),
    );
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).unwrap();
    write(&package, "extensions/not-executable", "plain text");
    let unrelated = write(temp.path(), "ungranted/extensions/unrelated", "plain text");
    fs::set_permissions(unrelated, fs::Permissions::from_mode(0o755)).unwrap();
    let linked = write(temp.path(), "elsewhere/linked.md", "linked template");
    fs::create_dir(package.join("prompts")).unwrap();
    symlink(linked, package.join("prompts/linked.md")).unwrap();
    symlink(
        temp.path().join("elsewhere"),
        package.join("prompts/folder"),
    )
    .unwrap();

    let granted_root = temp.path().join("package-alias");
    symlink(&package, &granted_root).unwrap();
    let executable = granted_root.join("extensions/fixture");
    let (snapshot, provenance) = ResourceFactory::default()
        .load_with_package_provenance(
            &ResourceReadGrants::default(),
            &[],
            std::slice::from_ref(&granted_root),
        )
        .unwrap();
    assert_eq!(
        provenance.extension_candidates,
        [package_selection(&executable, &granted_root)]
    );
    assert_eq!(
        provenance.prompts,
        [package_selection(
            &granted_root.join("prompts/linked.md"),
            &granted_root
        )]
    );
    assert_eq!(snapshot.extension_candidates, [executable]);
    assert_eq!(snapshot.resources.templates.len(), 1);
    assert_eq!(snapshot.resources.templates[0].body, "linked template");
    assert!(!marker.exists());

    let registry = NativeExtensionLoader {
        sources: vec![NativeExtensionSource::Executable {
            path: snapshot.extension_candidates[0].clone(),
            flags: Default::default(),
        }],
        ..Default::default()
    }
    .load()
    .await
    .unwrap();
    assert!(marker.is_file());
    assert_eq!(registry.registered_commands()[0].extension_id, "fixture");
}

#[cfg(unix)]
#[tokio::test]
async fn manual_and_package_grants_describe_the_same_executable_once_per_load() {
    use std::os::unix::fs::PermissionsExt;

    use pi_rs::ExtensionFlagValue;
    use pi_rs_extensions::{NativeExtensionLoader, NativeExtensionSource};

    let temp = tempfile::tempdir().unwrap();
    let executable = write(
        temp.path(),
        "extensions/fixture",
        r#"#!/bin/sh
IFS= read -r request
printf '%s\n' described >> "$0.describes"
printf '%s\n' '{"version":1,"response":{"Ok":{"id":"fixture","dependencies":[],"commands":["check"],"tools":[]}}}'
"#,
    );
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).unwrap();
    let descriptions = executable.with_extension("describes");
    let snapshot = ResourceFactory::default()
        .load_with_packages(
            &ResourceReadGrants::default(),
            &[],
            &[temp.path().to_path_buf()],
        )
        .unwrap();
    assert_eq!(
        snapshot.extension_candidates.as_slice(),
        std::slice::from_ref(&executable)
    );
    assert!(!descriptions.exists());

    let mut loader = NativeExtensionLoader {
        sources: vec![
            NativeExtensionSource::Executable {
                path: executable.clone(),
                flags: Default::default(),
            },
            NativeExtensionSource::Executable {
                path: snapshot.extension_candidates[0].clone(),
                flags: Default::default(),
            },
        ],
        ..Default::default()
    };
    for count in 1..=2 {
        let commands = loader.load().await.unwrap().registered_commands();
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0].extension_id, "fixture");
        assert_eq!(
            fs::read_to_string(&descriptions).unwrap().lines().count(),
            count
        );
    }

    loader.sources[1] = NativeExtensionSource::Executable {
        path: executable,
        flags: [("custom".into(), ExtensionFlagValue::Boolean(true))].into(),
    };
    assert!(matches!(
        loader.load().await,
        Err(pi_rs::Error::Config(message)) if message.contains("conflicting flags")
    ));
    assert_eq!(
        fs::read_to_string(&descriptions).unwrap(),
        "described\ndescribed\n"
    );
}

#[test]
fn granted_package_themes_accept_integral_json_palette_numbers() {
    let package = tempfile::tempdir().unwrap();
    let root = package.path();
    write(
        root,
        "package.json",
        r#"{"name":"palette-theme","pi":{"themes":["custom/palette.json"]}}"#,
    );
    let mut theme = serde_json::from_str::<serde_json::Value>(THEME).unwrap();
    theme["colors"]["text"] = json!("paletteIndex");
    theme["colors"]["accent"] = json!("DIRECT_INDEX");
    theme["vars"]["paletteIndex"] = json!("VARIABLE_INDEX");
    let document = theme
        .to_string()
        .replace("\"DIRECT_INDEX\"", "2.55e2")
        .replace("\"VARIABLE_INDEX\"", "16.0");
    let path = write(root, "custom/palette.json", &document);
    let factory = ResourceFactory::default();
    let grants = ResourceReadGrants::default();
    let roots = [root.to_owned()];
    let (snapshot, provenance) = factory
        .load_with_package_provenance(&grants, &[], &roots)
        .unwrap();
    let theme = &snapshot.resources.themes.themes()[0];
    assert_eq!(
        theme.colors()["text"],
        crossterm::style::Color::AnsiValue(16)
    );
    assert_eq!(
        theme.colors()["accent"],
        crossterm::style::Color::AnsiValue(255)
    );
    assert_eq!(provenance.themes, [package_selection(&path, root)]);

    fs::write(&path, document.replace("16.0", "-0.0")).unwrap();
    let reloaded = factory.load_with_packages(&grants, &[], &roots).unwrap();
    assert_eq!(
        reloaded.resources.themes.themes()[0].colors()["text"],
        crossterm::style::Color::AnsiValue(0)
    );

    for invalid in ["16.5", "-1.0", "256.0"] {
        fs::write(&path, document.replace("16.0", invalid)).unwrap();
        assert!(factory.load_with_packages(&grants, &[], &roots).is_err());
    }
}
