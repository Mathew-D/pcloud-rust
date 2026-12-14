//! Embeds a build stamp (short git sha + dirty flag) so running daemons
//! can be identified. Nix/sandbox builds may lack `.git` — `unknown` then,
//! or set PCLOUDRS_GIT_SHA explicitly.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    Command::new("git")
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
}

fn main() {
    let sha = std::env::var("PCLOUDRS_GIT_SHA")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| git(&["rev-parse", "--short=9", "HEAD"]));
    let dirty = git(&["status", "--porcelain"])
        .map(|s| !s.is_empty())
        .unwrap_or(false);
    let build = match sha {
        Some(s) => format!("{}{}", s, if dirty { "-dirty" } else { "" }),
        None => "unknown".to_string(),
    };
    println!("cargo:rustc-env=PCLOUDRS_BUILD={}", build);
    println!("cargo:rerun-if-env-changed=PCLOUDRS_GIT_SHA");
    println!("cargo:rerun-if-changed=build.rs");
}
