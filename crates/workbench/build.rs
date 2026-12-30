use std::path::PathBuf;
use std::process::Command;

mod build_version;

fn main() {
    build_version::emit();
    const PROBE: &str = "tests/fixtures/native_libtest.rs";
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed={PROBE}");
    println!("cargo:rustc-check-cfg=cfg(libtest_unstable)");
    println!("cargo:rustc-check-cfg=cfg(libtest_fail_fast)");
    if !std::env::var("CARGO_CFG_TARGET_FAMILY")
        .unwrap_or_default()
        .split(',')
        .any(|family| family == "unix")
    {
        return;
    }

    // Use the active toolchain's host libtest, including for cross-builds.
    // Nightlies with the same release number can have different options.
    let mut probe =
        PathBuf::from(std::env::var_os("OUT_DIR").expect("OUT_DIR")).join("native-libtest");
    if cfg!(windows) {
        probe.set_extension("exe");
    }
    let host = std::env::var_os("HOST").expect("HOST");
    let native = std::env::var_os("TARGET").as_ref() == Some(&host);
    // Let Cargo apply host target configuration and compiler wrappers.
    let project = probe.with_file_name("native-libtest-project");
    std::fs::create_dir_all(project.join("src")).expect("create probe project");
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname = \"native-libtest-probe\"\nversion = \"0.0.0\"\nedition = \"2024\"\n[workspace]\n",
    ).expect("write probe manifest");
    std::fs::copy(PROBE, project.join("src/main.rs")).expect("copy probe source");
    let mut cargo = Command::new(std::env::var_os("CARGO").expect("CARGO"));
    if native {
        // Keep the native compiler and linker flags, but always build a
        // normal unwinding libtest even if the outer build uses panic=abort.
        let mut flags = std::env::var_os("CARGO_ENCODED_RUSTFLAGS").unwrap_or_default();
        if !flags.is_empty() {
            flags.push("\x1f");
        }
        flags.push("-Cpanic=unwind");
        cargo.env("CARGO_ENCODED_RUSTFLAGS", flags);
    } else {
        // Cargo exports the outer target's effective rustflags to build scripts.
        // Let nested Cargo resolve settings for the host target. Supplying a
        // matching target flag bypasses [build].rustflags in Cargo config while
        // keeping host-specific target flags and linker settings.
        cargo
            .env_remove("CARGO_ENCODED_RUSTFLAGS")
            .env_remove("CARGO_BUILD_RUSTFLAGS")
            .env_remove("RUSTFLAGS")
            .env_remove("RUSTC_LINKER")
            .args([
                "--config",
                "target.'cfg(all())'.rustflags=['-Cpanic=unwind']",
            ]);
    }
    // Cargo exposes the effective target linker to build scripts, including
    // values supplied through its --config command-line option.
    if native && let Some(linker) = std::env::var_os("RUSTC_LINKER") {
        let key = format!(
            "CARGO_TARGET_{}_LINKER",
            host.to_string_lossy()
                .replace('-', "_")
                .to_ascii_uppercase()
        );
        cargo.env(key, linker);
    }
    let build_dir = project.join("target");
    cargo
        .args([
            "test",
            "--offline",
            "--no-run",
            "--message-format=json",
            "--manifest-path",
        ])
        .arg(project.join("Cargo.toml"))
        .arg("--target")
        .arg(&host)
        // Keep the nested Cargo invocation off the outer Cargo's build locks.
        .env("CARGO_TARGET_DIR", &build_dir)
        .env("CARGO_BUILD_BUILD_DIR", &build_dir);
    let mut output = cargo.output().expect("build native libtest probe");
    if !output.status.success() && !native {
        // Cargo can consult global config flags during its initial rustc
        // query, before it knows which cfg selectors match the host. Retry
        // with explicit probe flags, keeping the host linker and wrappers.
        cargo.env("CARGO_ENCODED_RUSTFLAGS", "-Cpanic=unwind");
        output = cargo.output().expect("retry native libtest probe flags");

        // During cross builds Cargo exposes the target linker, but not host
        // linker settings supplied by --config. Allow an explicit HOST_CC.
        let key = format!(
            "CARGO_TARGET_{}_LINKER",
            host.to_string_lossy()
                .replace('-', "_")
                .to_ascii_uppercase()
        );
        if !output.status.success()
            && std::env::var_os(&key).is_none()
            && let Some(linker) = std::env::var_os("HOST_CC")
        {
            cargo.env(key, linker);
            output = cargo.output().expect("retry native libtest probe linker");
        }
    }
    assert!(
        output.status.success(),
        "build native libtest probe: {}\n{}",
        String::from_utf8_lossy(&output.stderr),
        String::from_utf8_lossy(&output.stdout)
    );
    let binary = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find_map(|message| {
            if message["reason"] == "compiler-artifact" && message["profile"]["test"] == true {
                message["executable"].as_str().map(PathBuf::from)
            } else {
                None
            }
        })
        .expect("native libtest executable");
    std::fs::copy(binary, &probe).expect("copy native libtest executable");

    for (cfg, args) in [
        ("libtest_unstable", ["--list", "-Zunstable-options"]),
        ("libtest_fail_fast", ["--help", "--fail-fast"]),
    ] {
        let output = Command::new(&probe)
            .env_remove("RUSTC_BOOTSTRAP")
            .args(args)
            .output()
            .expect("run native libtest probe");
        match output.status.code() {
            Some(0) => println!("cargo:rustc-cfg={cfg}"),
            Some(101) => {}
            _ => panic!("native libtest probe {cfg}: {}", output.status),
        }
    }

    if native {
        println!("cargo:rustc-env=PI_RS_NATIVE_LIBTEST={}", probe.display());
    }
}
