//! Runtime settings — CLI flags + `setting` table + env vars.
//!
//! Mirrors the option handling in `main.cpp` / `pclsync_lib.cpp`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};


pub const DEFAULT_API_BASE: &str = crate::api::API_US;

/// User-facing sync type for a folder (mirrors pcloudrs `--type` values).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncType {
    /// Two-way sync.
    Sync,
    /// Upload-only.
    Upload,
    /// Download-only.
    Download,
}

impl SyncType {
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "sync" => Some(Self::Sync),
            "upload" => Some(Self::Upload),
            "download" => Some(Self::Download),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sync => "sync",
            Self::Upload => "upload",
            Self::Download => "download",
        }
    }
}

/// Global runtime configuration. Built once at startup from CLI/env/db.
#[derive(Debug, Clone)]
pub struct Config {
    pub username: Option<String>,
    pub password: Option<String>,
    pub auth_token: Option<String>,
    /// 2FA code supplied at startup (`-t`).
    pub tfa_code: Option<String>,
    /// Trust this device across logins (`-r`).
    pub trusted_device: bool,
    pub api_base: String,
    pub cache_size_mb: u64,
    pub log_level: String,
    pub log_path: Option<PathBuf>,
    pub fs_event_log: Option<PathBuf>,
    pub fuse_opts: Vec<String>,
    pub mount_point: Option<PathBuf>,
    pub crypt_password: Option<String>,
    /// Whether to run the FUSE mount.
    pub mount: bool,
    /// Command-mode flag (control socket client).
    pub command_mode: bool,
    /// Foreground flag.
    pub foreground: bool,
    /// Sync-type flag for `sync add`.
    pub sync_type: SyncType,
    /// Whether to confirm deletions interactively (`-y` disables).
    pub no_confirm: bool,
    /// Save the account password in the DB after login (`-s`).
    pub save_password: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            username: std::env::var("PCLOUD_USER").ok(),
            password: std::env::var("PCLOUD_PASS").ok(),
            auth_token: std::env::var("PCLOUD_AUTH").ok(),
            tfa_code: std::env::var("PCLOUD_TFA_CODE").ok(),
            trusted_device: false,
            api_base: std::env::var("PCLOUD_API_BASE")
                .unwrap_or_else(|_| DEFAULT_API_BASE.to_string()),
            cache_size_mb: std::env::var("PCLOUD_CACHE_SIZE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1024),
            log_level: std::env::var("PCLOUD_LOG_LEVEL")
                .ok()
                .unwrap_or_else(|| "info".into()),
            log_path: std::env::var("PCLOUD_LOG_PATH")
                .ok()
                .map(PathBuf::from),
            fs_event_log: std::env::var("PCLOUD_FS_EVENT_LOG")
                .ok()
                .map(PathBuf::from),
            fuse_opts: std::env::var("PCLOUD_FUSE_OPTS")
                .map(|s| s.split_whitespace().map(|x| x.to_string()).collect())
                .unwrap_or_default(),
            mount_point: None,
            crypt_password: std::env::var("PCLOUD_CRYPTO_PASSWORD").ok(),
            mount: true,
            command_mode: false,
            foreground: false,
            sync_type: SyncType::Sync,
            no_confirm: false,
            save_password: false,
        }
    }
}

/// Global flags the sync engine reads.
pub struct Flags {
    /// Set when the user requests pause (SYNCPAUSE).
    pub pause_requested: AtomicBool,
    /// Set when the user requests resume (SYNCRESUME).
    pub resume_requested: AtomicBool,
}

impl Default for Flags {
    fn default() -> Self {
        Self {
            pause_requested: AtomicBool::new(false),
            resume_requested: AtomicBool::new(false),
        }
    }
}

impl Flags {
    pub fn request_pause(&self) {
        self.pause_requested.store(true, Ordering::Relaxed);
    }
    pub fn request_resume(&self) {
        self.resume_requested.store(true, Ordering::Relaxed);
    }
    pub fn take_pause(&self) -> bool {
        self.pause_requested.swap(false, Ordering::Relaxed)
    }
    pub fn take_resume(&self) -> bool {
        self.resume_requested.swap(false, Ordering::Relaxed)
    }
}
