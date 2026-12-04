use std::process::Command;

fn main() {
    println!("cargo:rustc-check-cfg=cfg(libtest_unstable)");
    println!("cargo:rustc-check-cfg=cfg(libtest_fail_fast)");
    let rustc = std::env::var_os("RUSTC").expect("RUSTC is set by Cargo");
    let version = Command::new(rustc)
        .arg("--version")
        .output()
        .expect("run rustc");
    let version = String::from_utf8_lossy(&version.stdout);
    let release = version.split_whitespace().nth(1).expect("rustc release");
    if release.ends_with("-nightly") || release.ends_with("-dev") {
        println!("cargo:rustc-cfg=libtest_unstable");
    }
    // libtest added the --fail-fast option in Rust 1.92, on every channel.
    let mut components = release.split('.');
    let major: u32 = components.next().unwrap().parse().expect("rustc major");
    let minor: u32 = components.next().unwrap().parse().expect("rustc minor");
    if (major, minor) >= (1, 92) {
        println!("cargo:rustc-cfg=libtest_fail_fast");
    }
}
