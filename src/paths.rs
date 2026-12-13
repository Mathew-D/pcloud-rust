//! Filesystem locations used by pcloudrs.
//!
//! Mirrors the C client's layout: everything lives under `~/.pcloud/`.

use std::path::{Path, PathBuf};

/// Root config/data directory (`~/.pcloud`).
pub fn pcloud_dir() -> Option<PathBuf> {
    let home = home_dir()?;
    let dir = home.join(".pcloud");
    if !dir.exists() {
        std::fs::create_dir_all(&dir).ok()?;
    }
    Some(dir)
}

/// SQLite database path (`~/.pcloud/data.db`).
pub fn db_path() -> Option<PathBuf> {
    pcloud_dir().map(|d| d.join("data.db"))
}

/// Local RPC socket path (`~/.pcloud/prpc.sock`).
pub fn rpc_sock_path() -> Option<PathBuf> {
    pcloud_dir().map(|d| d.join("prpc.sock"))
}

/// Debug log path (`~/.pcloud/debug.log`, overridable via PCLOUD_LOG_PATH).
pub fn log_path() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("PCLOUD_LOG_PATH") {
        if !p.is_empty() {
            return Some(PathBuf::from(p));
        }
    }
    pcloud_dir().map(|d| d.join("debug.log"))
}

/// Default FUSE cache directory (`~/.pcloud/Cache`).
pub fn cache_dir() -> Option<PathBuf> {
    pcloud_dir().map(|d| d.join("Cache"))
}

/// Temporary directory (`~/.pcloud/temp`).
pub fn tmp_dir() -> Option<PathBuf> {
    pcloud_dir().map(|d| d.join("temp"))
}

/// Daemon pidfile (`~/.pcloud/pcloudrs.pid`).
pub fn pid_path() -> Option<PathBuf> {
    pcloud_dir().map(|d| d.join("pcloudrs.pid"))
}

pub fn home_dir() -> Option<PathBuf> {
    if let Ok(h) = std::env::var("HOME") {
        let p = PathBuf::from(h);
        if p.is_dir() {
            return Some(p);
        }
    }
    // Fall back to passwd entry.
    unsafe {
        let pw = libc::getpwuid(libc::getuid());
        if !pw.is_null() && !(*pw).pw_dir.is_null() {
            let s = std::ffi::CStr::from_ptr((*pw).pw_dir);
            return Some(PathBuf::from(s.to_string_lossy().into_owned()));
        }
    }
    None
}

/// Expand `~` at the start of a path.
pub fn expand_tilde(path: &str) -> PathBuf {
    if path == "~" {
        if let Some(home) = home_dir() {
            return home;
        }
    }
    if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = home_dir() {
            return home.join(rest);
        }
    }
    PathBuf::from(path)
}

/// Canonicalize-ish: absolute path without requiring existence.
pub fn absolutize(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|c| c.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    }
}
