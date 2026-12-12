use pi_rs_workbench::package_install::{
    PackageInstallPermissions, PackageSource, install_or_reuse,
};
use std::fs;

#[tokio::test]
async fn approved_local_directory_needs_no_tools() {
    let cache = tempfile::tempdir().unwrap();
    let package = tempfile::tempdir().unwrap();
    fs::write(
        package.path().join("pi-package.json"),
        r#"{"version":"1.0.0","pi":{"prompts":["prompts"]}}"#,
    )
    .unwrap();
    let source = PackageSource::Local(package.path().to_path_buf());
    let permissions = PackageInstallPermissions::default();
    let result = install_or_reuse(source.clone(), cache.path(), &permissions)
        .await
        .unwrap();
    assert_eq!(result.root, dunce::canonicalize(package.path()).unwrap());
    assert_eq!(result.version.as_deref(), Some("1.0.0"));
    assert!(result.executable_candidates.is_empty());
    assert_eq!(
        result,
        install_or_reuse(source, cache.path(), &permissions)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn scoped_install_rejects_oversized_manifests() {
    use pi_rs_workbench::package_manifest::MAX_PACKAGE_MANIFEST_BYTES;

    let cache = tempfile::tempdir().unwrap();
    for name in ["pi-package.json", "Cargo.toml", "package.json"] {
        let root = tempfile::tempdir().unwrap();
        fs::File::create(root.path().join(name))
            .unwrap()
            .set_len(MAX_PACKAGE_MANIFEST_BYTES + 1)
            .unwrap();
        let error = install_or_reuse(
            PackageSource::Local(root.path().to_path_buf()),
            cache.path(),
            &PackageInstallPermissions::default(),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            error.contains(name) && error.contains("manifest size limit"),
            "{error}"
        );
    }
}

#[cfg(unix)]
mod unix {
    use super::*;
    use pi_rs_workbench::package_install::PackageTool;
    use std::collections::BTreeMap;
    use std::ffi::OsString;
    use std::future::Future;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(15);

    fn write_executable(path: &Path, script: &str) {
        fs::write(path, script).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    struct Registry {
        _fixture: tempfile::TempDir,
        cache: PathBuf,
        events: PathBuf,
        approved: PackageInstallPermissions,
    }

    impl Registry {
        fn new() -> Self {
            let fixture = tempfile::tempdir().unwrap();
            let cache = fixture.path().join("cache");
            let events = fixture.path().join("events");
            let source = fixture.path().join("registry");
            for path in [&cache, &events, &source] {
                fs::create_dir(path).unwrap();
            }
            fs::write(
                source.join("Cargo.toml"),
                "[package]\nname = \"example\"\nversion = \"1.2.3\"\n",
            )
            .unwrap();
            let cargo = fixture.path().join("synthetic-cargo");
            write_executable(
                &cargo,
                r#"#!/bin/sh
set -eu
case "$1" in
  install)
    test "$2" = example
    shift 2
    test "$1" = --locked
    test "$2" = --force
    test "$3" = --message-format=json
    test "$4" = --root
    root="$5"
    shift 5
    test "$1 $2 $3 $4 $5" = "--version =1.2.3 --registry crates-io --target-dir"
    test "$6" = "$TMPDIR/target"
    test "$TMPDIR" = "$TMP" && test "$TMPDIR" = "$TEMP"
    /bin/mkdir -p "$6"
    : > "$6/build-scratch"
    printf '%s' "$TMPDIR" > "$EVENTS/scratch-path"
    printf '%s\n' install >> "$EVENTS/calls"
    : > "$EVENTS/entered"
    while [ ! -f "$EVENTS/release" ]; do /bin/sleep 0.02; done
    /bin/mkdir -p "$root/bin"
    printf '#!/bin/sh\n: > "%s/described"\n' "$EVENTS" > "$root/bin/example"
    /bin/chmod +x "$root/bin/example"
    printf '{"reason":"compiler-artifact","manifest_path":"%s/Cargo.toml","executable":"%s/bin/example"}\n' "$SOURCE" "$root"
    ;;
  metadata)
    printf '{"packages":[{"manifest_path":"%s/Cargo.toml","name":"example","version":"1.2.3"}]}\n' "$SOURCE"
    ;;
  *) exit 1 ;;
esac
"#,
            );
            let approved = PackageInstallPermissions {
                allow_fetch: true,
                cargo: Some(PackageTool {
                    program: cargo,
                    environment: BTreeMap::from([
                        (OsString::from("EVENTS"), events.clone().into_os_string()),
                        (OsString::from("SOURCE"), source.into_os_string()),
                    ]),
                }),
                ..Default::default()
            };
            Self {
                _fixture: fixture,
                cache,
                events,
                approved,
            }
        }

        fn source() -> PackageSource {
            PackageSource::Registry {
                name: "example".into(),
                version: "1.2.3".into(),
            }
        }

        async fn wait_until_build_staged(&self, install: impl Future) {
            tokio::select! {
                _ = install => panic!("install completed before the fixture released the build"),
                result = tokio::time::timeout(TIMEOUT, async {
                    while !self.events.join("entered").exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }) => result.expect("synthetic Cargo was not called"),
            }
        }

        fn release(&self) {
            fs::write(self.events.join("release"), "").unwrap();
        }

        fn source_directory(&self) -> PathBuf {
            fs::read_dir(&self.cache)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path()
        }
    }

    #[tokio::test]
    async fn concurrent_registry_install_reuses_one_generation_without_running_extensions() {
        let fixture = Registry::new();
        let denied = PackageInstallPermissions::default();
        let error = install_or_reuse(Registry::source(), &fixture.cache, &denied)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("fetch approval"), "{error}");
        assert!(!fixture.events.join("calls").exists());

        let first = install_or_reuse(Registry::source(), &fixture.cache, &fixture.approved);
        tokio::pin!(first);
        fixture.wait_until_build_staged(&mut first).await;
        let second = install_or_reuse(Registry::source(), &fixture.cache, &denied);
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(!fixture.source_directory().join("receipt.json").exists());
        fixture.release();
        let (first, second) = tokio::time::timeout(TIMEOUT, async { tokio::join!(first, second) })
            .await
            .expect("concurrent installs did not complete");
        let first = first.unwrap();
        assert_eq!(first, second.unwrap());
        assert_eq!(first.version.as_deref(), Some("1.2.3"));
        assert!(first.root.join("Cargo.toml").is_file());
        assert_eq!(first.executable_candidates.len(), 1);
        assert!(first.executable_candidates[0].is_file());
        assert_eq!(
            first,
            install_or_reuse(Registry::source(), &fixture.cache, &denied)
                .await
                .unwrap()
        );
        assert_eq!(
            fs::read_to_string(fixture.events.join("calls")).unwrap(),
            "install\n"
        );
        assert!(!fixture.events.join("described").exists());
    }

    #[tokio::test]
    async fn failed_receipt_publish_cleans_staging_and_releases_lock() {
        let fixture = Registry::new();
        let result = {
            let install = install_or_reuse(Registry::source(), &fixture.cache, &fixture.approved);
            tokio::pin!(install);
            fixture.wait_until_build_staged(&mut install).await;
            let receipt_path = fixture.source_directory().join("receipt.json");
            fs::create_dir(&receipt_path).unwrap();
            fixture.release();
            let result = tokio::time::timeout(TIMEOUT, install).await.unwrap();
            assert!(receipt_path.is_dir());
            fs::remove_dir(receipt_path).unwrap();
            result
        };
        assert!(result.is_err());
        assert!(
            fs::read_dir(fixture.source_directory())
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == "install.lock")
        );
        let result = tokio::time::timeout(
            TIMEOUT,
            install_or_reuse(Registry::source(), &fixture.cache, &fixture.approved),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.executable_candidates[0].is_file());
        assert!(!fixture.events.join("described").exists());
    }

    #[tokio::test]
    async fn canceled_registry_install_removes_target_and_temp_artifacts() {
        let fixture = Registry::new();
        let scratch = {
            let install = install_or_reuse(Registry::source(), &fixture.cache, &fixture.approved);
            tokio::pin!(install);
            fixture.wait_until_build_staged(&mut install).await;
            let scratch =
                PathBuf::from(fs::read_to_string(fixture.events.join("scratch-path")).unwrap());
            assert!(scratch.join("target/build-scratch").is_file());
            scratch
        };
        assert!(!scratch.exists());
        assert!(
            fs::read_dir(fixture.source_directory())
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == "install.lock")
        );
    }

    #[tokio::test]
    async fn executable_discovery_denies_off_root_directory_and_literal_paths() {
        use std::os::unix::fs::symlink;

        let cache = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("tool"), "off-root data").unwrap();
        for (directory, patterns, rejected) in [
            ("extensions", r#"[]"#, "extension path extensions"),
            ("alias", r#"["alias/tool"]"#, "extension path alias/tool"),
        ] {
            let package = tempfile::tempdir().unwrap();
            symlink(outside.path(), package.path().join(directory)).unwrap();
            fs::write(
                package.path().join("pi-package.json"),
                format!(r#"{{"pi":{{"extensions":{patterns}}}}}"#),
            )
            .unwrap();
            let error = install_or_reuse(
                PackageSource::Local(package.path().to_path_buf()),
                cache.path(),
                &PackageInstallPermissions::default(),
            )
            .await
            .unwrap_err()
            .to_string();
            assert!(error.contains(rejected), "{error}");
        }
    }

    #[tokio::test]
    async fn scoped_install_denies_off_root_manifest_symlinks() {
        use std::os::unix::fs::symlink;

        let cache = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        for (name, bytes) in [
            ("pi-package.json", r#"{"version":"1.0.0"}"#),
            (
                "Cargo.toml",
                "[package]\nname = \"other\"\nversion = \"1.0.0\"\n",
            ),
            ("package.json", r#"{"version":"1.0.0"}"#),
        ] {
            let root = tempfile::tempdir().unwrap();
            let target = outside.path().join(name);
            fs::write(&target, bytes).unwrap();
            symlink(target, root.path().join(name)).unwrap();
            let error = install_or_reuse(
                PackageSource::Local(root.path().to_path_buf()),
                cache.path(),
                &PackageInstallPermissions::default(),
            )
            .await
            .unwrap_err()
            .to_string();
            assert!(error.contains(name), "{error}");
        }
        assert!(
            fs::read_dir(cache.path())
                .unwrap()
                .all(|entry| { !entry.unwrap().path().join("receipt.json").exists() })
        );
    }

    fn init_local_crate(package: &Path) {
        fs::create_dir_all(package.join("src")).unwrap();
        fs::write(
            package.join("pi-package.json"),
            r#"{"pi":{"extensions":["sdk-package-fixture*"]}}"#,
        )
        .unwrap();
        fs::write(
            package.join("Cargo.toml"),
            "[package]\nname = \"sdk-package-fixture\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        fs::write(
            package.join("Cargo.lock"),
            "version = 4\n\n[[package]]\nname = \"sdk-package-fixture\"\nversion = \"0.1.0\"\n",
        )
        .unwrap();
        fs::write(
            package.join("src/main.rs"),
            "fn main() { panic!(\"the installer must never execute this fixture\"); }",
        )
        .unwrap();
    }

    fn approve_cargo() -> PackageInstallPermissions {
        let cargo = PathBuf::from(env!("CARGO"));
        PackageInstallPermissions {
            cargo: Some(PackageTool {
                program: cargo.clone(),
                environment: BTreeMap::from([
                    (
                        "RUSTC".into(),
                        cargo.with_file_name("rustc").into_os_string(),
                    ),
                    ("PATH".into(), "/usr/bin:/bin".into()),
                ]),
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn local_cargo_build_is_offline_and_reusable() {
        let fixture = tempfile::tempdir().unwrap();
        let package = fixture.path().join("crate");
        let cache = fixture.path().join("cache");
        fs::create_dir(&cache).unwrap();
        init_local_crate(&package);
        let source = PackageSource::Local(package.clone());
        let denied = PackageInstallPermissions::default();
        let error = install_or_reuse(source.clone(), &cache, &denied)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("host approval for Cargo"),
            "{error}"
        );
        let approved = approve_cargo();
        let result =
            tokio::time::timeout(TIMEOUT, install_or_reuse(source.clone(), &cache, &approved))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(result.version.as_deref(), Some("0.1.0"));
        assert_eq!(result.executable_candidates.len(), 1);
        assert!(result.executable_candidates[0].is_file());
        assert!(!package.join("target").exists());
        assert_eq!(
            result,
            install_or_reuse(source, &cache, &denied).await.unwrap()
        );
    }

    #[tokio::test]
    async fn cargo_ancestor_config_requires_explicit_approval() {
        let fixture = tempfile::tempdir().unwrap();
        let package = fixture.path().join("crate");
        let ambient = fixture.path().join("ambient");
        let cache = ambient.join("cache");
        let marker = fixture.path().join("wrapper-ran");
        let wrapper = fixture.path().join("rustc-wrapper");
        let work_config = ambient.join(".cargo/config.toml");
        let source_config = package.join(".cargo/config");
        fs::create_dir_all(&cache).unwrap();
        init_local_crate(&package);
        for config in [&work_config, &source_config] {
            fs::create_dir_all(config.parent().unwrap()).unwrap();
            fs::write(config, format!("[build]\nrustc-wrapper = {:?}\n", wrapper)).unwrap();
        }
        write_executable(
            &wrapper,
            r#"#!/bin/sh
set -eu
: > "$WRAPPER_MARKER"
exec "$@"
"#,
        );
        let mut permissions = approve_cargo();
        permissions
            .cargo
            .as_mut()
            .unwrap()
            .environment
            .insert("WRAPPER_MARKER".into(), marker.clone().into_os_string());
        let source = PackageSource::Local(package);
        for config in [&source_config, &work_config] {
            let error = install_or_reuse(source.clone(), &cache, &permissions)
                .await
                .unwrap_err()
                .to_string();
            let config = dunce::canonicalize(config).unwrap();
            assert!(
                error.contains("Cargo ancestor configuration requires host approval"),
                "{error}"
            );
            assert!(error.contains(config.to_str().unwrap()), "{error}");
            assert!(!marker.exists());
            permissions.cargo_ancestor_configs.push(config);
        }
        let result = tokio::time::timeout(
            TIMEOUT,
            install_or_reuse(source.clone(), &cache, &permissions),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(marker.is_file());
        assert!(result.executable_candidates[0].is_file());
        assert_eq!(
            result,
            install_or_reuse(source, &cache, &PackageInstallPermissions::default())
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn git_checkout_uses_exact_commit_and_reuses_without_git() {
        let fixture = tempfile::tempdir().unwrap();
        let home = fixture.path().join("home");
        let repository = fixture.path().join("repo");
        let cache = fixture.path().join("cache");
        for path in [&home, &repository, &cache] {
            fs::create_dir(path).unwrap();
        }
        let git = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .filter(|path| path.is_absolute())
            .map(|path| path.join("git"))
            .find(|path| path.is_file())
            .expect("Git is required for the local Git fixture");
        let environment = BTreeMap::from([
            (OsString::from("HOME"), home.clone().into_os_string()),
            (OsString::from("GIT_CONFIG_NOSYSTEM"), OsString::from("1")),
            (
                OsString::from("GIT_CONFIG_GLOBAL"),
                home.join("gitconfig").into_os_string(),
            ),
        ]);
        let git_init = |args: &[&str]| {
            let output = Command::new(&git)
                .env_clear()
                .envs(&environment)
                .current_dir(&repository)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        };
        git_init(&["init", "-q", "--template="]);
        fs::write(repository.join("pi-package.json"), r#"{"version":"1.0.0"}"#).unwrap();
        git_init(&["add", "pi-package.json"]);
        let commit = || {
            git_init(&[
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-qm",
                "fixture",
            ])
        };
        commit();
        let first = git_init(&["rev-parse", "HEAD"]);
        fs::write(repository.join("pi-package.json"), r#"{"version":"2.0.0"}"#).unwrap();
        git_init(&["add", "pi-package.json"]);
        commit();

        let source = PackageSource::Git {
            url: reqwest::Url::from_file_path(dunce::canonicalize(&repository).unwrap())
                .unwrap()
                .to_string(),
            commit: first.clone(),
        };
        let approved = PackageInstallPermissions {
            allow_fetch: true,
            git: Some(PackageTool {
                program: git,
                environment,
            }),
            ..Default::default()
        };
        let result =
            tokio::time::timeout(TIMEOUT, install_or_reuse(source.clone(), &cache, &approved))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(result.commit.as_deref(), Some(first.as_str()));
        assert_eq!(result.version.as_deref(), Some("1.0.0"));
        assert_eq!(
            result,
            install_or_reuse(source, &cache, &PackageInstallPermissions::default())
                .await
                .unwrap()
        );
    }
}
