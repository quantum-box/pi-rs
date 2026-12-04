use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=RUSTC_BOOTSTRAP");
    println!("cargo:rustc-check-cfg=cfg(libtest_unstable)");
    let rustc = std::env::var_os("RUSTC").expect("RUSTC is set by Cargo");
    let version = Command::new(rustc)
        .arg("--version")
        .output()
        .expect("run rustc");
    let version = String::from_utf8_lossy(&version.stdout);
    let bootstrap = std::env::var("RUSTC_BOOTSTRAP").is_ok_and(|value| value != "0");
    if version.contains("nightly") || version.contains("dev") || bootstrap {
        println!("cargo:rustc-cfg=libtest_unstable");
    }
}
