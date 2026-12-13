//! Client state machine — mirrors `pstatus.h` / `pclsync_lib.cpp`.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// Not connected / not started.
    Idle,
    /// Authenticating.
    Auth,
    /// Loading remote state (initial listfolder/diff).
    Loading,
    /// Two-factor auth required, code sent.
    Tfa,
    /// Connected and idle, waiting for diffs.
    Connected,
    /// Actively syncing (upload/download tasks in flight).
    Syncing,
    /// Paused by user.
    Paused,
    /// Fatal error; check log.
    Error,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Idle => "idle",
            Status::Auth => "authenticating",
            Status::Loading => "loading",
            Status::Tfa => "2fa-required",
            Status::Connected => "connected",
            Status::Syncing => "syncing",
            Status::Paused => "paused",
            Status::Error => "error",
        }
    }

    pub fn from_str(s: &str) -> Option<Status> {
        Some(match s {
            "idle" => Status::Idle,
            "authenticating" | "auth" => Status::Auth,
            "loading" => Status::Loading,
            "2fa-required" | "tfa" => Status::Tfa,
            "connected" => Status::Connected,
            "syncing" => Status::Syncing,
            "paused" => Status::Paused,
            "error" => Status::Error,
            _ => return None,
        })
    }
}
