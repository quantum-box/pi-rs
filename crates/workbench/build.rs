use std::path::PathBuf;
use std::process::Command;

fn main() {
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
    let status = Command::new(std::env::var_os("RUSTC").expect("RUSTC"))
        .args([
            "--test",
            "--edition=2024",
            "--crate-name",
            "native_libtest",
            "--target",
        ])
        .arg(&host)
        .arg(PROBE)
        .arg("-o")
        .arg(&probe)
        .status()
        .expect("compile native libtest probe");
    assert!(status.success(), "compile native libtest probe: {status}");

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

    if std::env::var_os("TARGET").as_ref() == Some(&host) {
        println!("cargo:rustc-env=PI_RS_NATIVE_LIBTEST={}", probe.display());
    }
}
