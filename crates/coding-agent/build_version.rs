//! Resolve the revision of the code being built, never the user's runtime cwd.
use std::path::Path;
use std::process::Command;

fn git(root: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .current_dir(root)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .args(args)
        .output()
        .ok()?;
    output.status.success().then(|| {
        String::from_utf8_lossy(&output.stdout)
            .trim_end()
            .to_owned()
    })
}

fn watch(root: &Path, name: &str) {
    if let Some(path) = git(root, &["rev-parse", "--git-path", name]) {
        let path = root.join(path);
        if path.exists() {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
}

// Cargo's private checkout has only HEAD. For an explicit --git --tag
// install, Cargo fetches the tag into its sibling bare repository.
fn cargo_tag(root: &Path, version: &str, head: &str) -> Option<bool> {
    if !root.join(".cargo-ok").is_file() {
        return None;
    }
    let root = root.canonicalize().ok()?;
    let checkout = root.parent()?;
    let checkouts = checkout.parent()?;
    if checkouts.file_name()? != "checkouts" {
        return None;
    }
    // Cargo ignores mtimes inside its Git cache. A deliberately absent
    // input makes --git installs recheck HEAD with a shared target dir.
    let out = std::env::var("OUT_DIR").ok()?;
    println!("cargo:rerun-if-changed={out}/always-check-git-revision");
    let db = checkouts.parent()?.join("db").join(checkout.file_name()?);
    let tag = format!("refs/remotes/origin/tags/v{version}^{{commit}}");
    Some(git(&db, &["rev-parse", "--verify", &tag]).as_deref() == Some(head))
}

fn development_version(root: &Path, version: &str) -> Option<String> {
    // A source archive unpacked inside some other repository must not
    // inherit that repository's identity.
    if !root.join(".git").exists() {
        return None;
    }
    if root.join(".git").is_file() {
        println!("cargo:rerun-if-changed=../../.git");
    }
    let head = git(root, &["rev-parse", "--verify", "HEAD"])?;
    if !matches!(head.len(), 40 | 64) || !head.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    // HEAD itself does not change when advancing a branch. --git-path
    // accounts for linked worktrees, where refs and HEAD live separately.
    watch(root, "HEAD");
    watch(root, "refs/heads");
    watch(root, "refs/tags");
    watch(root, "packed-refs");
    let tag = format!("refs/tags/v{version}^{{commit}}");
    if git(root, &["rev-parse", "--verify", &tag]).as_deref() == Some(&head)
        || cargo_tag(root, version, &head) == Some(true)
    {
        return None;
    }
    Some(format!("{version}+dev.{}", &head[..12]))
}

pub fn emit() {
    println!("cargo:rerun-if-changed=build_version.rs");
    println!("cargo:rerun-if-changed=Cargo.toml");
    // Cargo runs build.rs from crates/coding-agent. Relative paths follow
    // the current checkout even with a shared target directory.
    let version = env!("CARGO_PKG_VERSION");
    let dev = development_version(Path::new("../.."), version);
    println!(
        "cargo:rustc-env=PI_RS_CLI_VERSION={}",
        dev.as_deref().unwrap_or(version)
    );
}
