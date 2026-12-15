//! Sync engine: owns the API client, DB, diff loop, and transfer queue.

use std::collections::{HashMap, HashSet};
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rusqlite::OptionalExtension;
use tokio::sync::RwLock;

use crate::api::{Client, DiffEntry, Metadata};
use crate::db::Db;
use crate::settings::{Config, Flags, SyncType};
use crate::status::Status;
use crate::{debug, error, info, warn};

use super::ignore::{self, IgnoreRules};
use super::local;
use super::remote;

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;

const DIFF_LIMIT: u64 = 500_000;

/// Prompt for a 2FA code on the controlling terminal.
/// Returns None when stdin isn't a tty — daemon/piped runs use `cmd tfa`.
async fn prompt_tfa_code() -> Option<String> {
    if !std::io::stdin().is_terminal() {
        return None;
    }
    tokio::task::spawn_blocking(|| {
        use std::io::Write;
        eprint!("2FA code: ");
        let _ = std::io::stderr().flush();
        let mut s = String::new();
        std::io::stdin().read_line(&mut s).ok()?;
        let t = s.trim().to_string();
        (!t.is_empty()).then_some(t)
    })
    .await
    .ok()
    .flatten()
}

/// Result of checking whether a path the scanner should have seen still
/// exists on disk.
enum LocalPathState {
    Exists,
    Missing,
    Unknown,
}

/// A queued remote→local download.
#[derive(Clone)]
struct DownloadJob {
    fileid: u64,
    /// Absolute destination path.
    path: PathBuf,
    /// Sync folder id this belongs to.
    syncid: i64,
    /// Remote folderid of the file's parent.
    remote_parent: u64,
    name: String,
    size: u64,
    mtime: i64,
    /// Bytes actually transferred so far (progress indicator).
    done: Arc<AtomicU64>,
}

/// A queued local→remote upload.
#[derive(Clone)]
struct UploadJob {
    path: PathBuf,
    syncid: i64,
    /// File size in bytes (for the queued-bytes progress indicator).
    size: u64,
    /// Bytes actually transferred so far (progress indicator).
    done: Arc<AtomicU64>,
}

/// Result delivered to a FUSE fsync waiter: the new remote fileid.
pub type FuseUploadResult = Result<u64, String>;

/// Everything needed to upload one FUSE-staged file. The target folder
/// and name are resolved by the filesystem at enqueue time — it owns the
/// inode → remote-folder mapping.
#[derive(Clone)]
pub struct FuseUploadSpec {
    /// Staging file to upload (`Cache/fs/tmp/…`).
    pub path: PathBuf,
    /// FUSE inode that produced the write (for wait lookups).
    pub ino: u64,
    pub parent_fid: u64,
    pub name: String,
    /// Existing remote file being overwritten, if any.
    pub remote_fileid: Option<u64>,
    /// Rename-if-exists semantics for brand-new files.
    pub no_overwrite: bool,
    /// Staging file size in bytes (progress indicator).
    pub size: u64,
}

/// A queued or in-flight FUSE upload — one job per staging path.
/// Enqueues arriving while a pass runs bump `enqueued` and trigger a
/// rerun, since the upload reads the file live and may have missed the
/// newest writes.
struct FuseUploadJob {
    spec: FuseUploadSpec,
    /// Total enqueues seen for this path.
    enqueued: u64,
    running: bool,
    /// Set once a worker has begun driving this job — prevents a second
    /// driver from racing the same path.
    started: bool,
    /// Latest staging size — remaining bytes are computed from this.
    bytes: u64,
    /// Bytes actually transferred so far this pass (progress indicator).
    done: Arc<AtomicU64>,
    /// (enqueue serial, waiter) — resolved once a pass covers the serial.
    waiters: Vec<(u64, tokio::sync::oneshot::Sender<FuseUploadResult>)>,
    /// Set by flush/fsync/release enqueues — the driver commits the
    /// upload session with upload_save once caught up. Streaming
    /// enqueues (mid-write) leave this clear so chunks flow without
    /// committing a remote file.
    finalize: bool,
    /// Open pCloud upload session, once create_upload has run.
    session: Option<u64>,
}

/// Post-upload bookkeeping handed back to the filesystem. The FUSE side
/// applies it lazily on subsequent ops via `take_fuse_done` — the engine
/// can't touch FUSE inode state directly.
pub enum FuseUploadDone {
    Ok {
        path: PathBuf,
        old_fileid: Option<u64>,
        fileid: u64,
        remote_mtime: Option<i64>,
    },
    Err {
        path: PathBuf,
        error: String,
    },
}

/// One queued or in-flight transfer, for status display.
pub struct PendingTransfer {
    /// "upload" or "download".
    pub direction: &'static str,
    /// "fuse" (write-through mount) or "sync" (sync folder).
    pub kind: &'static str,
    /// Display name — remote name for fuse uploads, file name otherwise.
    pub name: String,
    pub size: u64,
    /// Bytes already transferred for this job.
    pub done: u64,
}

pub struct Engine {
    cfg: Config,
    db: Arc<Db>,
    flags: Arc<Flags>,
    client: RwLock<Option<Client>>,
    status: Arc<RwLock<Status>>,
    diffid: RwLock<u64>,
    pending_downloads: RwLock<HashMap<u64, DownloadJob>>,
    pending_uploads: RwLock<HashMap<PathBuf, UploadJob>>,
    /// FUSE-triggered uploads keyed by staging path. std Mutex — only
    /// ever held for map operations, never across .await.
    fuse_uploads: std::sync::Mutex<HashMap<PathBuf, FuseUploadJob>>,
    /// Completed FUSE uploads awaiting application by the filesystem.
    fuse_done: std::sync::Mutex<std::collections::VecDeque<FuseUploadDone>>,
    pending: AtomicU64,
    ignore: IgnoreRules,
    shutdown: tokio::sync::Notify,
    /// Wakes the transfer loop as soon as a job is queued (no poll delay).
    transfer_notify: tokio::sync::Notify,
    /// Pending 2FA login (binapi token + credentials) awaiting a code.
    pending_tfa: RwLock<Option<TfaPending>>,
}

/// State held while waiting for a 2FA code.
struct TfaPending {
    /// Some = binapi 2FA token; None = JSON-API 2FA (retry login + `code`).
    token: Option<String>,
    username: String,
    password: String,
    save_password: bool,
    dev: crate::binapi::DeviceInfo,
    /// binapi host that issued the token (unused for JSON 2FA).
    host: String,
}

impl Engine {
    pub fn new(cfg: Config, db: Arc<Db>, flags: Arc<Flags>) -> Self {
        // Load ignore rules from settings if present.
        let ignore = {
            let mut pats = db
                .get_setting("ignorepatterns")
                .ok()
                .flatten()
                .unwrap_or_else(|| ignore::DEFAULT_PATTERNS.to_string());
            // In-progress download temps must never upload as new files,
            // even when the user overrides the ignore patterns.
            pats.push_str(";*.pcloudrs-partial");
            let paths = db
                .get_setting("ignorepaths")
                .ok()
                .flatten()
                .unwrap_or_else(|| ignore::DEFAULT_PATHS.to_string());
            IgnoreRules::from_settings(&pats, &paths)
        };
        Self {
            cfg,
            db,
            flags,
            client: RwLock::new(None),
            status: Arc::new(RwLock::new(Status::Idle)),
            diffid: RwLock::new(0),
            pending_downloads: RwLock::new(HashMap::new()),
            pending_uploads: RwLock::new(HashMap::new()),
            fuse_uploads: std::sync::Mutex::new(HashMap::new()),
            fuse_done: std::sync::Mutex::new(std::collections::VecDeque::new()),
            pending: AtomicU64::new(0),
            ignore,
            shutdown: tokio::sync::Notify::new(),
            transfer_notify: tokio::sync::Notify::new(),
            pending_tfa: RwLock::new(None),
        }
    }

    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    /// Expose the client slot for one-shot CLI commands.
    pub fn client_slot(&self) -> &RwLock<Option<Client>> {
        &self.client
    }

    // -----------------------------------------------------------------
    // FUSE upload queue
    // -----------------------------------------------------------------

    /// Queue an upload of a FUSE staging file. Returns a receiver that
    /// resolves with the new remote fileid once an upload pass covering
    /// this enqueue completes. Safe to call from the FUSE dispatch
    /// thread — never blocks.
    pub fn enqueue_fuse_upload(
        &self,
        spec: FuseUploadSpec,
    ) -> tokio::sync::oneshot::Receiver<FuseUploadResult> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        {
            let mut map = self.fuse_uploads.lock().unwrap();
            let job = map.entry(spec.path.clone()).or_insert_with(|| {
                FuseUploadJob {
                    spec: spec.clone(),
                    enqueued: 0,
                    running: false,
                    started: false,
                    bytes: 0,
                    done: Arc::new(AtomicU64::new(0)),
                    waiters: Vec::new(),
                    finalize: false,
                    session: None,
                }
            });
            job.bytes = spec.size;
            job.enqueued += 1;
            job.finalize = true;
            job.waiters.push((job.enqueued, tx));
        }
        self.transfer_notify.notify_one();
        rx
    }

    /// Ensure a streaming (non-finalizing) upload job exists for
    /// `spec`'s path. Unlike `enqueue_fuse_upload` this adds no waiter
    /// and does not request `upload_save` — the driver keeps the
    /// session open, appending chunks as the staging file grows,
    /// until a real enqueue finalizes it.
    pub fn ensure_fuse_stream(&self, spec: FuseUploadSpec) {
        {
            let mut map = self.fuse_uploads.lock().unwrap();
            let job = map.entry(spec.path.clone()).or_insert_with(|| {
                FuseUploadJob {
                    spec: spec.clone(),
                    enqueued: 0,
                    running: false,
                    started: false,
                    bytes: 0,
                    done: Arc::new(AtomicU64::new(0)),
                    waiters: Vec::new(),
                    finalize: false,
                    session: None,
                }
            });
            job.bytes = job.bytes.max(spec.size);
        }
        self.transfer_notify.notify_one();
    }

    /// Bytes of `path`'s upload already acknowledged by pCloud — the
    /// FUSE write path uses this for backpressure.
    pub fn fuse_uploaded_for(&self, path: &Path) -> u64 {
        self.fuse_uploads
            .lock()
            .unwrap()
            .get(path)
            .map(|j| j.done.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Mark an existing streaming upload as ready to commit — the
    /// driver saves the session and resolves waiters on its next pass.
    /// No-op when no job exists for `path`.
    pub fn fuse_request_finalize(&self, path: &Path) {
        if let Some(j) = self.fuse_uploads.lock().unwrap().get_mut(path) {
            j.finalize = true;
        }
    }

    /// Attach a waiter to the in-flight/queued upload for `path`, if one
    /// exists. Used by fsync on a clean handle and by unlink/rename to
    /// wait out an upload before deleting the inode.
    pub fn fuse_wait_for_path(
        &self,
        path: &Path,
    ) -> Option<tokio::sync::oneshot::Receiver<FuseUploadResult>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut map = self.fuse_uploads.lock().unwrap();
        let job = map.get_mut(path)?;
        job.waiters.push((job.enqueued, tx));
        Some(rx)
    }

    /// Staging path of any queued/running upload produced by `ino`.
    pub fn fuse_upload_path_for_ino(&self, ino: u64) -> Option<PathBuf> {
        self.fuse_uploads
            .lock()
            .unwrap()
            .values()
            .find(|j| j.spec.ino == ino)
            .map(|j| j.spec.path.clone())
    }

    /// Force-remove a fuse upload job after a panic — resolves waiters
    /// with an error and releases its counted bytes.
    fn abort_fuse_upload(&self, path: &Path) {
        let job = self
            .fuse_uploads
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(path);
        if let Some(job) = job {
            for (_, tx) in job.waiters {
                let _ = tx.send(Err("upload aborted".to_string()));
            }
        }
    }

    /// Terminal failure for a fuse upload job: resolve waiters with the
    /// error, report it to the filesystem via fuse_done, and remove the
    /// job so its staging path is no longer "active".
    fn fail_fuse_upload(&self, path: &Path, error: String) {
        let job = self.fuse_uploads.lock().unwrap().remove(path);
        if let Some(job) = job {
            for (_, tx) in job.waiters {
                let _ = tx.send(Err(error.clone()));
            }
            self.fuse_done
                .lock()
                .unwrap()
                .push_back(FuseUploadDone::Err {
                    path: path.to_path_buf(),
                    error,
                });
        }
    }

    /// Whether an upload for `path` is queued or in flight — the FUSE
    /// side must not delete the staging file while this is true.
    pub fn fuse_upload_active(&self, path: &Path) -> bool {
        self.fuse_uploads.lock().unwrap().contains_key(path)
    }

    /// Whether a completed upload for `path` is still waiting in the
    /// done queue — the filesystem must not delete the staging file
    /// until it has been drained (the drain copies it into the cache).
    pub fn fuse_done_pending(&self, path: &Path) -> bool {
        self.fuse_done.lock().unwrap().iter().any(|d| {
            matches!(d, FuseUploadDone::Ok { path: p, .. } if p == path)
        })
    }

    /// Fileid of the most recent completed upload for `path` that the
    /// filesystem hasn't drained yet, if any.
    fn fuse_done_fileid(&self, path: &Path) -> Option<u64> {
        self.fuse_done
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find_map(|d| match d {
                FuseUploadDone::Ok {
                    path: p, fileid, ..
                } if p == path => Some(*fileid),
                _ => None,
            })
    }

    /// Drain completed FUSE uploads for the filesystem to apply.
    pub fn take_fuse_done(&self) -> Vec<FuseUploadDone> {
        self.fuse_done
            .lock()
            .unwrap()
            .drain(..)
            .collect()
    }

    pub fn status(&self) -> Arc<RwLock<Status>> {
        self.status.clone()
    }

    pub fn pending_count(&self) -> u64 {
        self.pending.load(Ordering::Relaxed)
    }

    /// Bytes currently queued or in flight across all transfer types.
    /// Bytes still to transfer across all queued/in-flight jobs —
    /// each job's size minus what its stream has already sent.
    pub async fn transfer_remaining(&self) -> u64 {
        let mut remaining = 0u64;
        for j in self.pending_downloads.read().await.values() {
            remaining += j.size.saturating_sub(j.done.load(Ordering::Relaxed));
        }
        for j in self.pending_uploads.read().await.values() {
            remaining += j.size.saturating_sub(j.done.load(Ordering::Relaxed));
        }
        for j in self.fuse_uploads.lock().unwrap().values() {
            remaining += j.bytes.saturating_sub(j.done.load(Ordering::Relaxed));
        }
        remaining
    }

    /// Snapshot of every queued/in-flight transfer across downloads,
    /// sync uploads, and FUSE uploads — for the tray detail view.
    pub async fn pending_transfers(&self) -> Vec<PendingTransfer> {
        let mut out = Vec::new();
        for j in self.pending_downloads.read().await.values() {
            out.push(PendingTransfer {
                direction: "download",
                kind: "sync",
                name: j.name.clone(),
                size: j.size,
                done: j.done.load(Ordering::Relaxed),
            });
        }
        for (path, j) in self.pending_uploads.read().await.iter() {
            out.push(PendingTransfer {
                direction: "upload",
                kind: "sync",
                name: path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| path.display().to_string()),
                size: j.size,
                done: j.done.load(Ordering::Relaxed),
            });
        }
        for j in self.fuse_uploads.lock().unwrap().values() {
            out.push(PendingTransfer {
                direction: "upload",
                kind: "fuse",
                name: j.spec.name.clone(),
                size: j.bytes,
                done: j.done.load(Ordering::Relaxed),
            });
        }
        out
    }

    async fn recount_pending(&self) {
        let dl = self.pending_downloads.read().await.len();
        let ul = self.pending_uploads.read().await.len();
        let fuse = self.fuse_uploads.lock().unwrap().len();
        self.pending.store((dl + ul + fuse) as u64, Ordering::Relaxed);
    }

    pub async fn pause(&self) {
        *self.status.write().await = Status::Paused;
    }

    pub async fn resume(&self) {
        let mut st = self.status.write().await;
        if *st == Status::Paused {
            *st = Status::Connected;
        }
    }

    /// Main loop: authenticate (retrying), then poll diff + scan local folders.
    pub async fn run(self: Arc<Self>) -> anyhow::Result<()> {
        *self.status.write().await = Status::Auth;
        'auth: loop {
            match remote::authenticate(&self.cfg, &self.db).await {
                Ok(remote::AuthResult::Client(c)) => {
                    info!("authenticated with pCloud");
                    *self.client.write().await = Some(c);
                    *self.pending_tfa.write().await = None;
                    break 'auth;
                }
                Ok(remote::AuthResult::NeedTfa {
                    token,
                    username,
                    password,
                    dev,
                    host,
                }) => {
                    info!("2FA code required — waiting for 'pcloudrs cmd tfa <code>'");
                    *self.pending_tfa.write().await = Some(TfaPending {
                        token,
                        username,
                        password,
                        save_password: self.cfg.save_password,
                        dev,
                        host,
                    });
                    *self.status.write().await = Status::Tfa;
                    // Auto-submit -t/PCLOUD_TFA_CODE, or prompt on a tty.
                    // Non-interactive runs fall through to `cmd tfa`.
                    let mut next_code = self.cfg.tfa_code.clone();
                    loop {
                        let code = match next_code.take() {
                            Some(c) => c,
                            None => match prompt_tfa_code().await {
                                Some(c) => c,
                                None => break,
                            },
                        };
                        match self.submit_tfa(&code).await {
                            Ok(()) => break,
                            Err(e) => {
                                warn!("2FA code rejected: {}", e);
                                if self.client.read().await.is_some()
                                    || self.pending_tfa.read().await.is_none()
                                    || !std::io::stdin().is_terminal()
                                {
                                    break;
                                }
                            }
                        }
                    }
                    // Wait for submit_tfa to fill self.client.
                    loop {
                        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                        if self.client.read().await.is_some() {
                            break;
                        }
                        // Allow credential changes via `auth` command to retry.
                        if self.pending_tfa.read().await.is_none() {
                            break;
                        }
                    }
                    if self.client.read().await.is_some() {
                        *self.status.write().await = Status::Connected;
                        break 'auth;
                    }
                    // pending cleared without a client → retry auth loop.
                    *self.status.write().await = Status::Auth;
                }
                Err(e) => {
                    error!("authentication failed (retrying in 15s): {}", e);
                    *self.status.write().await = Status::Error;
                    tokio::time::sleep(std::time::Duration::from_secs(15)).await;
                }
            }
        }

        let stored = self.db.get_setting_uint("diffid", u64::MAX);
        *self.diffid.write().await = stored;

        if stored == u64::MAX {
            *self.status.write().await = Status::Loading;
            let client = self.client.read().await.clone().unwrap();
            self.initial_load(&client).await;
            *self.diffid.write().await = self.db.get_setting_uint("diffid", 0);
        } else {
            info!("resuming from diffid {}", stored);
        }

        *self.status.write().await = Status::Connected;

        let engine = self.clone();
        let diff_task = tokio::spawn(async move { engine.diff_loop().await });
        let scan_task = {
            let e = self.clone();
            tokio::spawn(async move { e.local_scan_loop().await })
        };
        let work_task = {
            let e = self.clone();
            tokio::spawn(async move { e.transfer_loop().await })
        };
        let quota_task = {
            let e = self.clone();
            tokio::spawn(async move { e.quota_loop().await })
        };
        tokio::spawn(async move { Self::tmp_sweep_loop().await });

        tokio::select! {
            _ = self.shutdown.notified() => {
                info!("engine shutdown requested");
            }
            r = diff_task => { warn!("diff loop exited: {:?}", r); }
            r = scan_task => { warn!("scan loop exited: {:?}", r); }
            r = work_task => { warn!("transfer loop exited: {:?}", r); }
            r = quota_task => { warn!("quota loop exited: {:?}", r); }
        }
        Ok(())
    }

    /// Refresh account quota figures (`quota`/`usedquota`/`freequota`) from
    /// `userinfo` — first tick shortly after start (picks up accounts that
    /// logged in before these fields were persisted), then every 30 min.
    async fn quota_loop(self: &Arc<Self>) {
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        loop {
            let client = self.client.read().await.clone();
            let token = self.db.get_setting("auth").ok().flatten();
            if let (Some(client), Some(token)) = (client, token) {
                match client.check_auth(&token).await {
                    Ok(info) => remote::store_quota(&self.db, &info),
                    Err(e) => debug!("quota refresh failed: {}", e),
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(30 * 60)).await;
        }
    }

    /// Periodically remove FUSE staging files older than 24h. Orphans
    /// arise when an upload completes but no further filesystem op
    /// drains the done queue; in-flight uploads are always fresh, so
    /// age alone is a safe guard.
    async fn tmp_sweep_loop() {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(30 * 60)).await;
            let Some(dir) = crate::paths::cache_dir().map(|d| d.join("fs").join("tmp")) else {
                continue;
            };
            let Ok(rd) = std::fs::read_dir(&dir) else {
                continue;
            };
            let cutoff = std::time::SystemTime::now()
                .checked_sub(std::time::Duration::from_secs(24 * 3600));
            let Some(cutoff) = cutoff else { continue };
            for entry in rd.flatten() {
                let path = entry.path();
                if !path.is_file() {
                    continue;
                }
                let old = entry
                    .metadata()
                    .and_then(|m| m.modified())
                    .map(|mt| mt < cutoff)
                    .unwrap_or(false);
                if old {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
    }

    /// The startup configuration (read-only view for subsystems like FUSE).
    pub fn config(&self) -> &Config {
        &self.cfg
    }

    pub fn shutdown(&self) {
        self.shutdown.notify_waiters();
    }

    /// Initial population of the remote cache via recursive listfolder.
    async fn initial_load(&self, client: &Client) {
        info!("performing initial remote listing");
        let mut stack = vec![0u64];
        let mut count = 0u64;
        let mut failed = false;
        while let Some(fid) = stack.pop() {
            match client.list_folder(Some(fid), false).await {
                Ok(items) => {
                    for md in items {
                        if let Err(e) = remote::upsert_metadata(&self.db, &md) {
                            warn!("upsert_metadata failed: {}", e);
                        }
                        if md.is_folder() {
                            if let Some(sub) = md.folder_id() {
                                stack.push(sub);
                            }
                        }
                        count += 1;
                    }
                }
                Err(e) => {
                    warn!("listfolder {} failed: {}", fid, e);
                    failed = true;
                }
            }
            if count > 500_000 {
                warn!("initial listing truncated at 500k entries");
                failed = true;
                break;
            }
        }
        // Only checkpoint the diffid when the listing was complete — otherwise
        // folders we failed to list would stay invisible until their next
        // diff event.
        if !failed {
            // Get current diffid (omitting diffid param returns latest).
            if let Ok(d) = client.diff(u64::MAX, 1, false).await {
                self.db.set_setting_uint("diffid", d.diffid);
            }
        }
        info!("initial listing complete: {} entries", count);
    }

    /// Poll the diff endpoint and apply changes.
    async fn diff_loop(self: &Arc<Self>) {
        loop {
            if self.flags.take_pause() {
                self.pause().await;
            }
            if self.flags.take_resume() {
                self.resume().await;
            }
            if matches!(*self.status.read().await, Status::Paused | Status::Tfa) {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                continue;
            }

            let client = {
                let guard = self.client.read().await;
                match guard.clone() {
                    Some(c) => c,
                    None => {
                        // Try to (re)authenticate — handles token refresh and 2FA.
                        match remote::authenticate(&self.cfg, &self.db).await {
                            Ok(remote::AuthResult::Client(c)) => {
                                *self.client.write().await = Some(c.clone());
                                *self.status.write().await = Status::Connected;
                                c
                            }
                            Ok(remote::AuthResult::NeedTfa {
                                token,
                                username,
                                password,
                                dev,
                                host,
                            }) => {
                                *self.pending_tfa.write().await = Some(TfaPending {
                                    token,
                                    username,
                                    password,
                                    save_password: self.cfg.save_password,
                                    dev,
                                    host,
                                });
                                *self.status.write().await = Status::Tfa;
                                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                                continue;
                            }
                            Err(e) => {
                                warn!("re-auth failed: {}", e);
                                *self.status.write().await = Status::Error;
                                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                                continue;
                            }
                        }
                    }
                }
            };

            let diffid = *self.diffid.read().await;
            match client.diff(diffid, DIFF_LIMIT, false).await {
                Ok(res) => {
                    if res.diffid != diffid {
                        *self.diffid.write().await = res.diffid;
                        let _ = self.db.set_setting_uint("diffid", res.diffid);
                    }
                    if !res.entries.is_empty() {
                        self.apply_diff(&res.entries).await;
                    }
                    if res.entries.len() as u64 >= DIFF_LIMIT {
                        continue;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }
                Err(e) => {
                    warn!("diff failed: {}", e);
                    let msg = e.to_string();
                    if msg.contains("401")
                        || msg.contains("1000")
                        || msg.contains("2000")
                        || msg.contains("Log in")
                    {
                        *self.client.write().await = None;
                        *self.status.write().await = Status::Auth;
                        // Next loop iteration re-authenticates via the
                        // no-client branch above.
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                }
            }
        }
    }

    // -----------------------------------------------------------------
    // Diff application
    // -----------------------------------------------------------------

    async fn apply_diff(&self, entries: &[DiffEntry]) {
        let folders = local::load_sync_folders(&self.db);
        for e in entries {
            let Some(md) = &e.metadata else { continue };
            match e.event.as_str() {
                "new" | "modify" | "undelete" => {
                    if let Err(e) = remote::upsert_metadata(&self.db, md) {
                        warn!("upsert_metadata failed: {}", e);
                    }
                    if md.is_folder() {
                        self.on_remote_folder_event(md, &folders).await;
                    } else {
                        self.on_remote_file_event(md, &folders).await;
                    }
                }
                "delete" | "delete_children" => {
                    self.on_remote_delete(md, &folders).await;
                    if let Some(fid) = md.file_id() {
                        let _ = remote::delete_file(&self.db, fid);
                    } else if let Some(fid) = md.folder_id() {
                        let _ = remote::delete_folder_tree(&self.db, fid);
                    }
                }
                "move" | "rename" => {
                    if let Err(e) = remote::upsert_metadata(&self.db, md) {
                        warn!("upsert_metadata failed: {}", e);
                    }
                    self.on_remote_move(md, &folders).await;
                }
                _ => {}
            }
        }
    }

    /// Remote folder appeared/changed: create local dir for download/sync types.
    async fn on_remote_folder_event(&self, md: &Metadata, folders: &[local::SyncFolderRow]) {
        let Some(fid) = md.folder_id() else { return };
        let name = md.name.clone().unwrap_or_default();
        let mtime = md.modified.unwrap_or(0);
        for sf in folders {
            let st = Self::sync_type_of(sf);
            if st == SyncType::Upload {
                continue;
            }
            let Some(root) = sf.folderid else { continue };
            if fid == root {
                continue; // sync root itself
            }
            if !self.folder_is_within(fid, root).await {
                continue;
            }
            let _ = self.ensure_sync_dir_chain(sf, fid, Some(name.as_str()), mtime);
        }
    }

    /// Remote file appeared/changed: enqueue download if needed.
    async fn on_remote_file_event(&self, md: &Metadata, folders: &[local::SyncFolderRow]) {
        if md.is_folder() {
            return;
        }
        let (Some(fid), Some(parent)) = (md.file_id(), md.parentfolderid) else {
            return;
        };
        let name = md.name.clone().unwrap_or_default();
        let size = md.size.unwrap_or(0);
        let mtime = md.modified.unwrap_or(0);
        for sf in folders {
            let st = Self::sync_type_of(sf);
            if st == SyncType::Upload {
                continue;
            }
            let Some(root) = sf.folderid else { continue };
            if !self.folder_is_within(parent, root).await {
                continue;
            }
            // Skip if localfile row already matches (size+mtime+fileid).
            if self.local_file_matches(sf.id, parent, root, &name, fid, size, mtime) {
                continue;
            }
            // Compute destination path.
            let Some((localdir, lfid)) =
                self.sync_dir_path(sf, parent, root).await
            else {
                continue;
            };
            let dest = localdir.join(&name);
            // Conflict check: if a local file occupies `dest` and its
            // on-disk state differs from the recorded sync state, the user
            // edited it locally — don't clobber it with a download. The
            // local scanner will queue an upload instead.
            if self.local_file_locally_modified(sf, lfid, &name, &dest) {
                info!(
                    "local/remote conflict on {} — keeping local version",
                    dest.display()
                );
                continue;
            }
            let mut map = self.pending_downloads.write().await;
            map.entry(fid).or_insert(DownloadJob {
                fileid: fid,
                path: dest,
                syncid: sf.id,
                remote_parent: parent,
                name: name.clone(),
                size,
                mtime,
                done: Arc::new(AtomicU64::new(0)),
            });
        }
        self.transfer_notify.notify_one();
        self.recount_pending().await;
    }

    /// Remote delete: propagate to local copies for download/sync types.
    async fn on_remote_delete(&self, md: &Metadata, folders: &[local::SyncFolderRow]) {
        if let Some(fid) = md.file_id() {
            let parent = md.parentfolderid.unwrap_or(0);
            for sf in folders {
                let st = Self::sync_type_of(sf);
                if st == SyncType::Upload {
                    continue;
                }
                let Some(root) = sf.folderid else { continue };
                if !self.folder_is_within(parent, root).await {
                    continue;
                }
                self.delete_local_file(sf, parent, root, fid).await;
            }
        } else if let Some(fid) = md.folder_id() {
            for sf in folders {
                let st = Self::sync_type_of(sf);
                if st == SyncType::Upload {
                    continue;
                }
                let Some(root) = sf.folderid else { continue };
                if fid == root {
                    continue;
                }
                if !self.folder_is_within(fid, root).await {
                    continue;
                }
                self.delete_local_dir(sf, fid, root).await;
            }
        }
    }

    /// Remote move/rename: update local path if we can resolve it.
    async fn on_remote_move(&self, md: &Metadata, folders: &[local::SyncFolderRow]) {
        // Metadata reflects the NEW location.
        let (Some(fid), Some(parent)) = (md.file_id().or(md.folder_id()), md.parentfolderid)
        else {
            return;
        };
        let name = md.name.clone().unwrap_or_default();
        let mtime = md.modified.unwrap_or(0);
        for sf in folders {
            let st = Self::sync_type_of(sf);
            if st == SyncType::Upload {
                continue;
            }
            let Some(root) = sf.folderid else { continue };
            if md.is_folder() {
                if fid == root {
                    continue; // the sync root itself moved — leave it alone
                }
                self.on_remote_folder_move(sf, fid, parent, root, &name, mtime)
                    .await;
            } else if self.folder_is_within(parent, root).await {
                // Find existing localfile row by fileid in this sync.
                if let Some((_lfid, old_parent_lfid, old_name)) =
                    self.find_local_file_by_fileid(sf.id, fid)
                {
                    // Move local file to new location.
                    if let Some((newdir, new_lfid)) =
                        self.sync_dir_path(sf, parent, root).await
                    {
                        let newpath = newdir.join(&name);
                        // Find old path via old parent chain.
                        if let Some(oldpath) =
                            self.local_path_for(sf, old_parent_lfid, &old_name)
                        {
                            if oldpath != newpath {
                                if let Some(par) = newpath.parent() {
                                    let _ = std::fs::create_dir_all(par);
                                }
                                let _ = std::fs::rename(&oldpath, &newpath);
                            }
                            // Update localfile row name/parent.
                            let _ = self.db.execute(
                                "UPDATE localfile SET localparentfolderid=?1, name=?2 WHERE syncid=?3 AND fileid=?4",
                                rusqlite::params![new_lfid, name, sf.id, fid as i64],
                            );
                        }
                    }
                } else {
                    // Unknown file — treat as new.
                    self.on_remote_file_event(md, folders).await;
                }
            } else {
                // File moved out of this sync's scope — drop the local copy.
                self.remove_local_file_by_fileid(sf, fid).await;
            }
        }
    }

    /// Remove the local copy + localfile row for a fileid (used when a remote
    /// move takes a file out of the sync's scope, where the new parent can't
    /// be resolved to a local dir).
    async fn remove_local_file_by_fileid(&self, sf: &local::SyncFolderRow, fid: u64) {
        // Returns (localfile id, parent localfolder id, name).
        if let Some((_id, parent_lfid, name)) = self.find_local_file_by_fileid(sf.id, fid) {
            if let Some(oldpath) = self.local_path_for(sf, parent_lfid, &name) {
                let _ = std::fs::remove_file(&oldpath);
            }
            let _ = local::remove_local_file(&self.db, sf.id, parent_lfid, &name);
        }
    }

    /// Propagate a remote folder move/rename to the local dir + localfolder row.
    async fn on_remote_folder_move(
        &self,
        sf: &local::SyncFolderRow,
        fid: u64,
        parent: u64,
        root: u64,
        name: &str,
        mtime: i64,
    ) {
        let lfid = self
            .db
            .with_conn(|c| {
                c.query_row(
                    "SELECT id FROM localfolder WHERE syncid=?1 AND folderid=?2",
                    rusqlite::params![sf.id, fid as i64],
                    |r| r.get::<_, i64>(0),
                )
                .optional()
            })
            .ok()
            .flatten();

        if self.folder_is_within(parent, root).await {
            // New location is inside this sync — ensure the parent chain and
            // move/rename the local dir.
            let Some((new_parent_lfid, new_parent_dir)) =
                self.ensure_sync_dir_chain(sf, parent, Some(name), mtime)
            else {
                return;
            };
            let newpath = new_parent_dir.join(name);
            match lfid {
                Some(lfid) => {
                    if let Some(oldpath) = self.local_path_for_lfid(sf, lfid) {
                        if oldpath != newpath {
                            if let Some(par) = newpath.parent() {
                                let _ = std::fs::create_dir_all(par);
                            }
                            if oldpath.is_dir() {
                                let _ = std::fs::rename(&oldpath, &newpath);
                            }
                        }
                    }
                    let _ = local::update_local_dir(
                        &self.db,
                        lfid,
                        new_parent_lfid,
                        name,
                        mtime,
                    );
                }
                None => {
                    // Folder moved into scope — create the full chain.
                    let _ = self.ensure_sync_dir_chain(sf, fid, Some(name), mtime);
                }
            }
        } else if lfid.is_some() {
            // Moved out of this sync's scope — remove the local copy.
            self.delete_local_dir(sf, fid, root).await;
        }
    }

    /// Delete the local copy of a remote file inside a sync folder.
    async fn delete_local_file(
        &self,
        sf: &local::SyncFolderRow,
        remote_parent: u64,
        root: u64,
        fileid: u64,
    ) {
        // Resolve local dir + name via localfile row.
        if let Some((localdir, lfid)) = self.sync_dir_path(sf, remote_parent, root).await {
            // Find the localfile row to get the local name.
            let name = self
                .db
                .with_conn(|c| {
                    c.query_row(
                        "SELECT name FROM localfile WHERE syncid=?1 AND localparentfolderid=?2 AND fileid=?3",
                        rusqlite::params![sf.id, lfid, fileid as i64],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()
                })
                .ok()
                .flatten();
            if let Some(name) = name {
                let p = localdir.join(&name);
                let _ = std::fs::remove_file(&p);
                let _ = local::remove_local_file(&self.db, sf.id, lfid, &name);
                info!("deleted local {}", p.display());
            }
        }
    }

    /// Delete the local dir tree for a removed remote folder.
    async fn delete_local_dir(
        &self,
        sf: &local::SyncFolderRow,
        remote_fid: u64,
        _root: u64,
    ) {
        // Find localfolder row for this remote folder.
        let lfid = self
            .db
            .with_conn(|c| {
                c.query_row(
                    "SELECT id FROM localfolder WHERE syncid=?1 AND folderid=?2",
                    rusqlite::params![sf.id, remote_fid as i64],
                    |r| r.get::<_, i64>(0),
                )
                .optional()
            })
            .ok()
            .flatten();
        if let Some(lfid) = lfid {
            // Compute local path from row chain.
            if let Some(path) = self.local_path_for_lfid(sf, lfid) {
                if path.starts_with(&sf.localpath) {
                    let _ = std::fs::remove_dir_all(&path);
                    info!("deleted local dir {}", path.display());
                }
            }
            let _ = local::remove_local_dir_tree(&self.db, lfid);
        }
    }

    // -----------------------------------------------------------------
    // Path mapping helpers
    // -----------------------------------------------------------------

    fn sync_type_of(sf: &local::SyncFolderRow) -> SyncType {
        match sf.synctype {
            1 => SyncType::Upload,
            2 => SyncType::Download,
            _ => SyncType::Sync,
        }
    }

    /// Ensure the localfolder row chain + on-disk dirs for `remote_folderid`
    /// exist under sync folder `sf`. Returns (leaf_lfid, local_abs_dir).
    fn ensure_sync_dir_chain(
        &self,
        sf: &local::SyncFolderRow,
        remote_folderid: u64,
        _name_hint: Option<&str>,
        mtime: i64,
    ) -> Option<(i64, PathBuf)> {
        let root = sf.folderid?;
        if remote_folderid == root {
            let lfid = self.sync_root_lfid(sf)?;
            return Some((lfid, PathBuf::from(&sf.localpath)));
        }
        // Chain of (name, folderid) from just below root down to target.
        let chain = self.remote_ancestor_chain(remote_folderid, root)?;
        let mut lfid = self.sync_root_lfid(sf)?;
        let mut dir = PathBuf::from(&sf.localpath);
        for (comp_name, comp_fid) in chain {
            lfid = local::ensure_local_dir(
                &self.db,
                sf.id,
                lfid,
                &comp_name,
                Some(comp_fid),
                mtime,
            )
            .ok()?;
            dir = dir.join(&comp_name);
            let _ = std::fs::create_dir_all(&dir);
        }
        Some((lfid, dir))
    }

    /// Resolve (localdir, lfid) for a remote folder WITHOUT creating dirs —
    /// used for downloads where we want the path even before creating.
    async fn sync_dir_path(
        &self,
        sf: &local::SyncFolderRow,
        remote_folderid: u64,
        root: u64,
    ) -> Option<(PathBuf, i64)> {
        if remote_folderid == root {
            let lfid = self.sync_root_lfid(sf)?;
            return Some((PathBuf::from(&sf.localpath), lfid));
        }
        let chain = self.remote_ancestor_chain(remote_folderid, root)?;
        let mut lfid = self.sync_root_lfid(sf)?;
        let mut dir = PathBuf::from(&sf.localpath);
        for (comp_name, comp_fid) in chain {
            lfid = local::ensure_local_dir(
                &self.db,
                sf.id,
                lfid,
                &comp_name,
                Some(comp_fid),
                0,
            )
            .ok()?;
            dir = dir.join(&comp_name);
            let _ = std::fs::create_dir_all(&dir);
        }
        Some((dir, lfid))
    }

    /// The root localfolder row for a sync folder.
    fn sync_root_lfid(&self, sf: &local::SyncFolderRow) -> Option<i64> {
        let base = PathBuf::from(&sf.localpath);
        let root_name = base
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "root".into());
        let mtime = std::fs::metadata(&base)
            .ok()
            .and_then(|m| {
                use std::os::unix::fs::MetadataExt;
                Some(m.mtime())
            })
            .unwrap_or(0);
        local::ensure_local_dir(
            &self.db,
            sf.id,
            0,
            &root_name,
            sf.folderid,
            mtime,
        )
        .ok()
    }

    /// Components (name, folderid) from `ancestor` (exclusive) down to
    /// `folderid` (inclusive), ordered top-down.
    fn remote_ancestor_chain(&self, folderid: u64, ancestor: u64) -> Option<Vec<(String, u64)>> {
        let mut rev = Vec::new();
        let mut cur = folderid;
        for _ in 0..128 {
            if cur == ancestor {
                break;
            }
            let row = self
                .db
                .with_conn(|c| {
                    c.query_row(
                        "SELECT name, parentfolderid FROM folder WHERE id=?1",
                        rusqlite::params![cur],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<u64>>(1)?)),
                    )
                    .optional()
                })
                .ok()
                .flatten()?;
            rev.push((row.0, cur));
            match row.1 {
                Some(p) => cur = p,
                None => return None,
            }
        }
        if cur != ancestor {
            return None;
        }
        rev.reverse();
        Some(rev)
    }

    async fn folder_is_within(&self, folderid: u64, ancestor: u64) -> bool {
        if folderid == ancestor || ancestor == 0 {
            return true;
        }
        let mut cur = folderid;
        for _ in 0..128 {
            let parent = self
                .db
                .with_conn(|c| {
                    c.query_row(
                        "SELECT parentfolderid FROM folder WHERE id=?1",
                        rusqlite::params![cur],
                        |r| r.get::<_, Option<u64>>(0),
                    )
                    .optional()
                })
                .ok()
                .flatten()
                .flatten();
            match parent {
                Some(p) => {
                    if p == ancestor {
                        return true;
                    }
                    cur = p;
                }
                None => return false,
            }
        }
        false
    }


    /// Does the localfile row for this remote file already match?
    fn local_file_matches(
        &self,
        syncid: i64,
        remote_parent: u64,
        root: u64,
        name: &str,
        fileid: u64,
        size: u64,
        mtime: i64,
    ) -> bool {
        // Resolve local parent lfid synchronously (db only).
        let Some(leaf_lfid) = self.lfid_for_remote_folder(syncid, remote_parent, root) else {
            return false;
        };
        match local::get_local_file(&self.db, syncid, leaf_lfid, name) {
            Some(record) => {
                record.fileid.map(|f| f as u64) == Some(fileid)
                    && record.size == size as i64
                    && record.mtime == mtime
            }
            None => false,
        }
    }

    /// lfid for a remote folder without creating dirs (read-only resolve).
    fn lfid_for_remote_folder(
        &self,
        syncid: i64,
        remote_folderid: u64,
        root: u64,
    ) -> Option<i64> {
        if remote_folderid == root {
            // Root lfid: find by syncid + folderid=root.
            return self
                .db
                .with_conn(|c| {
                    c.query_row(
                        "SELECT id FROM localfolder WHERE syncid=?1 AND folderid=?2 AND localparentfolderid=0",
                        rusqlite::params![syncid, root as i64],
                        |r| r.get(0),
                    )
                    .optional()
                })
                .ok()
                .flatten();
        }
        let chain = self.remote_ancestor_chain(remote_folderid, root)?;
        let mut lfid = self
            .db
            .with_conn(|c| {
                c.query_row(
                    "SELECT id FROM localfolder WHERE syncid=?1 AND folderid=?2 AND localparentfolderid=0",
                    rusqlite::params![syncid, root as i64],
                    |r| r.get::<_, i64>(0),
                )
                .optional()
            })
            .ok()
            .flatten()?;
        for (comp_name, comp_fid) in chain {
            lfid = local::find_local_dir(&self.db, syncid, lfid, &comp_name)?;
            let _ = comp_fid;
        }
        Some(lfid)
    }

    /// Find localfile row by remote fileid within a sync.
    fn find_local_file_by_fileid(
        &self,
        syncid: i64,
        fileid: u64,
    ) -> Option<(i64, i64, String)> {
        self.db
            .with_conn(|c| {
                c.query_row(
                    "SELECT id, localparentfolderid, name FROM localfile WHERE syncid=?1 AND fileid=?2",
                    rusqlite::params![syncid, fileid as i64],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
            })
            .ok()
            .flatten()
    }

    /// Absolute local path for a localfile row (parent lfid + name).
    fn local_path_for(&self, sf: &local::SyncFolderRow, parent_lfid: i64, name: &str) -> Option<PathBuf> {
        let dir = self.local_path_for_lfid(sf, parent_lfid)?;
        Some(dir.join(name))
    }

    /// Absolute local dir path for a localfolder id (walk parents).
    fn local_path_for_lfid(&self, sf: &local::SyncFolderRow, lfid: i64) -> Option<PathBuf> {
        // Walk up collecting names.
        let mut names = Vec::new();
        let mut cur = lfid;
        for _ in 0..128 {
            let row = self
                .db
                .with_conn(|c| {
                    c.query_row(
                        "SELECT name, localparentfolderid FROM localfolder WHERE id=?1",
                        rusqlite::params![cur],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
                    )
                    .optional()
                })
                .ok()
                .flatten()?;
            if row.1 == 0 {
                break;
            }
            names.push(row.0);
            cur = row.1;
        }
        names.reverse();
        let mut p = PathBuf::from(&sf.localpath);
        for n in names {
            p = p.join(n);
        }
        Some(p)
    }

    // -----------------------------------------------------------------
    // Local scan
    // -----------------------------------------------------------------

    /// Periodically scan local sync folders for changes.
    async fn local_scan_loop(self: &Arc<Self>) {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            if matches!(*self.status.read().await, Status::Paused | Status::Tfa) {
                continue;
            }
            let folders = local::load_sync_folders(&self.db);
            for sf in folders {
                let st = Self::sync_type_of(&sf);
                if st == SyncType::Download {
                    continue;
                }
                self.scan_local_folder(&sf).await;
            }
        }
    }

    async fn scan_local_folder(&self, sf: &local::SyncFolderRow) {
        let root = PathBuf::from(&sf.localpath);
        if !root.is_dir() {
            return;
        }
        let snap = match local::scan(&root) {
            Ok(s) => s,
            Err(_) => return,
        };
        // Track which localfile/localfolder rows we see, for delete detection.
        let mut seen_files: HashSet<(i64, String)> = HashSet::new(); // (lfid, name)
        let mut seen_dirs: HashSet<i64> = HashSet::new(); // lfid

        for f in snap.files {
            let rel = match f.path.strip_prefix(&root) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let parent_rel = rel.parent().unwrap_or(std::path::Path::new(""));
            let name = rel
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();
            if name.is_empty() {
                continue;
            }
            // Resolve/create localfolder chain for parent dir.
            let Some(lfid) = self.lfid_for_local_dir(sf, parent_rel) else {
                continue;
            };
            // Mark seen BEFORE the ignore check: an ignored file still exists
            // locally and must never trigger a remote delete.
            seen_files.insert((lfid, name.clone()));
            if self.ignore.ignores(&f.path) {
                // Sweep partial downloads orphaned by a crash (>24h stale).
                if name.ends_with(".pcloudrs-partial") {
                    if let Ok(md) = std::fs::metadata(&f.path) {
                        use std::os::unix::fs::MetadataExt;
                        let age = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs() as i64 - md.mtime())
                            .unwrap_or(0);
                        if age > 86_400 {
                            let _ = std::fs::remove_file(&f.path);
                        }
                    }
                }
                continue;
            }

            let needs_upload = match local::get_local_file(&self.db, sf.id, lfid, &name) {
                Some(record) => match local::file_changed_since_sync(
                    &self.db,
                    &record,
                    &f.path,
                    f.size,
                    f.mtime,
                    f.change_time,
                ) {
                    Ok(changed) => changed,
                    Err(error) => {
                        warn!(
                            "cannot verify local change for {}: {}",
                            f.path.display(),
                            error
                        );
                        true
                    }
                },
                None => true,
            };
            if needs_upload {
                let mut ups = self.pending_uploads.write().await;
                ups.entry(f.path.clone()).or_insert(UploadJob {
                    path: f.path.clone(),
                    syncid: sf.id,
                    size: f.size,
                    done: Arc::new(AtomicU64::new(0)),
                });
                self.transfer_notify.notify_one();
            }
        }
        // Local dirs seen on disk — protects their localfolder rows from
        // delete detection (and creates rows for empty local dirs).
        for d in &snap.dirs {
            let rel = match d.path.strip_prefix(&root) {
                Ok(r) => r,
                Err(_) => continue,
            };
            if rel.as_os_str().is_empty() {
                continue;
            }
            if let Some(lfid) = self.lfid_for_local_dir(sf, rel) {
                seen_dirs.insert(lfid);
            }
        }
        // Deleted local files/dirs → propagate deletes for upload/sync types.
        self.detect_local_deletes(sf, &seen_files, &seen_dirs).await;
        self.recount_pending().await;
    }

    /// lfid for a local dir path relative to sync root (creates rows as needed).
    fn lfid_for_local_dir(&self, sf: &local::SyncFolderRow, rel: &Path) -> Option<i64> {
        let mut lfid = self.sync_root_lfid(sf)?;
        if rel.as_os_str().is_empty() {
            return Some(lfid);
        }
        for comp in rel.components() {
            let name = comp.as_os_str().to_string_lossy().to_string();
            lfid = local::ensure_local_dir(&self.db, sf.id, lfid, &name, None, 0).ok()?;
        }
        Some(lfid)
    }

    /// True when `dest` holds a local file whose on-disk (size, mtime)
    /// differs from the recorded localfile state — i.e. the user modified
    /// it locally and a remote change must not overwrite it.
    fn local_file_locally_modified(
        &self,
        sf: &local::SyncFolderRow,
        lfid: i64,
        name: &str,
        dest: &Path,
    ) -> bool {
        let Ok(md) = std::fs::metadata(dest) else {
            return false; // nothing local — safe to download
        };
        if !md.is_file() {
            return true; // a dir/symlink squats on the name — don't clobber
        }
        use std::os::unix::fs::MetadataExt;
        let disk_size = md.size();
        let disk_mtime = md.mtime();
        match local::get_local_file(&self.db, sf.id, lfid, name) {
            // No record but a file exists → untracked local file, keep it.
            None => true,
            Some(record) => match local::file_changed_since_sync(
                &self.db,
                &record,
                dest,
                disk_size,
                disk_mtime,
                local::FileChangeTime::from_metadata(&md),
            ) {
                Ok(changed) => changed,
                Err(error) => {
                    warn!(
                        "cannot verify local conflict for {}: {}",
                        dest.display(),
                        error
                    );
                    true
                }
            }
        }
    }

    /// On-disk state of a path we expected the scanner to have seen.
    /// `Missing` means the path genuinely does not exist (safe to treat as a
    /// local delete); any other outcome (exists, permission error, …) means
    /// we can't be sure and must not propagate deletes.
    fn local_path_state(path: &Path) -> LocalPathState {
        match std::fs::symlink_metadata(path) {
            Ok(_) => LocalPathState::Exists,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => LocalPathState::Missing,
            Err(_) => LocalPathState::Unknown,
        }
    }

    /// Find localfile/localfolder rows for this sync that weren't seen in the
    /// scan → propagate deletes for upload/sync types. Rows whose local dir
    /// still exists on disk but wasn't scanned (unreadable, mid-scan race)
    /// are left alone to avoid deleting remote data on a false positive.
    async fn detect_local_deletes(
        &self,
        sf: &local::SyncFolderRow,
        seen_files: &HashSet<(i64, String)>,
        seen_dirs: &HashSet<i64>,
    ) {
        let st = Self::sync_type_of(sf);
        if st == SyncType::Download {
            return;
        }
        let root_lfid = self.sync_root_lfid(sf);
        let dir_was_scanned = |lfid: i64| lfid == root_lfid.unwrap_or(-1) || seen_dirs.contains(&lfid);

        // All localfile rows for this sync.
        let rows: Vec<(i64, i64, Option<u64>, String)> = self
            .db
            .with_conn(|c| {
                let mut st = c.prepare(
                    "SELECT lf.id, lf.localparentfolderid, lf.fileid, lf.name FROM localfile lf WHERE lf.syncid=?1",
                )?;
                let v = st
                    .query_map(rusqlite::params![sf.id], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                    })?
                    .flatten()
                    .collect();
                Ok(v)
            })
            .unwrap_or_default();
        for (_id, lfid, fileid, name) in rows {
            if seen_files.contains(&(lfid, name.clone())) {
                continue;
            }
            let Some(fid) = fileid else {
                // Never uploaded — just drop the stale row.
                let _ = local::remove_local_file(&self.db, sf.id, lfid, &name);
                continue;
            };
            // Decide whether this is a real local delete:
            // - parent dir was scanned this pass → file vanished from a
            //   healthy dir → delete.
            // - parent dir row exists but wasn't scanned → only delete if the
            //   dir is genuinely gone from disk (local dir delete); if it
            //   still exists it was unreadable/racing → keep.
            let dir_ok = if dir_was_scanned(lfid) {
                true
            } else {
                match self
                    .local_path_for_lfid(sf, lfid)
                    .map(|p| Self::local_path_state(&p))
                {
                    Some(LocalPathState::Missing) => true,
                    _ => false,
                }
            };
            if !dir_ok {
                continue;
            }
            // Deleted locally → delete remote file (upload & sync types).
            let client = match self.client.read().await.clone() {
                Some(c) => c,
                None => continue,
            };
            info!("local delete detected, removing remote file {}", fid);
            let _ = client.delete_file(fid as u64).await;
            let _ = remote::delete_file(&self.db, fid as u64);
            let _ = local::remove_local_file(&self.db, sf.id, lfid, &name);
        }

        // Local dir deletes: localfolder rows not seen this scan whose path
        // is genuinely gone → remove remote folder + row tree.
        let dir_rows: Vec<(i64, i64, Option<u64>, String)> = self
            .db
            .with_conn(|c| {
                let mut st = c.prepare(
                    "SELECT id, localparentfolderid, folderid, name FROM localfolder WHERE syncid=?1",
                )?;
                let v = st
                    .query_map(rusqlite::params![sf.id], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                    })?
                    .flatten()
                    .collect();
                Ok(v)
            })
            .unwrap_or_default();
        let mut removed: HashSet<i64> = HashSet::new();
        for &(lfid, parent, folderid, ref _name) in &dir_rows {
            if lfid == root_lfid.unwrap_or(-1) || seen_dirs.contains(&lfid) || removed.contains(&lfid)
            {
                continue;
            }
            // Skip if an ancestor was already removed (recursive delete covers it).
            let mut anc = parent;
            let mut covered = false;
            for _ in 0..128 {
                if removed.contains(&anc) {
                    covered = true;
                    break;
                }
                match dir_rows.iter().find(|(id, _, _, _)| *id == anc) {
                    Some((_, p, _, _)) if *p != 0 => anc = *p,
                    _ => break,
                }
            }
            if covered {
                continue;
            }
            let state = self
                .local_path_for_lfid(sf, lfid)
                .map(|p| Self::local_path_state(&p));
            if !matches!(state, Some(LocalPathState::Missing)) {
                continue;
            }
            if let Some(rfid) = folderid {
                if let Some(client) = self.client.read().await.clone() {
                    info!("local dir delete detected, removing remote folder {}", rfid);
                    let _ = client.delete_folder(rfid as u64, true).await;
                    // Remove remote metadata rows for the subtree.
                    let _ = remote::delete_folder_tree(&self.db, rfid as u64);
                }
            }
            let _ = local::remove_local_dir_tree(&self.db, lfid);
            removed.insert(lfid);
        }
    }

    // -----------------------------------------------------------------
    // Transfer workers
    // -----------------------------------------------------------------

    /// Transfers in flight at once (downloads, FUSE uploads, and sync
    /// uploads share the budget). Downloads get priority when slots are
    /// scarce, then FUSE uploads, then sync-folder uploads.
    fn max_inflight(&self) -> usize {
        self.cfg.max_inflight.max(1)
    }

    async fn transfer_loop(self: &Arc<Self>) {
        let mut inflight = tokio::task::JoinSet::new();
        loop {
            if matches!(*self.status.read().await, Status::Paused | Status::Tfa) {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                continue;
            }
            // Reap finished transfers.
            while inflight.try_join_next().is_some() {}
            // Fill free slots — downloads first, then FUSE uploads, then
            // sync-folder uploads.
            while inflight.len() < self.max_inflight() {
                let dl = {
                    let mut map = self.pending_downloads.write().await;
                    let item = map.iter().next().map(|(k, v)| (*k, v.clone()));
                    if let Some((fid, job)) = item {
                        map.remove(&fid);
                        Some(job)
                    } else {
                        None
                    }
                };
                if let Some(job) = dl {
                    self.mark_syncing().await;
                    let this = self.clone();
                    inflight.spawn(async move {
                        // catch_unwind: a panic must not leak the job's
                        // bytes — the job is already out of the map, so a
                        // panicked task has reached a terminal state.
                        let _done = futures_util::FutureExt::catch_unwind(
                            std::panic::AssertUnwindSafe(this.do_download(&job)),
                        )
                        .await;
                        this.recount_pending().await;
                    });
                    continue;
                }
                // Next queued FUSE upload (one per staging path).
                let fuse_path = {
                    let mut map = self.fuse_uploads.lock().unwrap();
                    map.iter_mut()
                        .find(|(_, j)| !j.running)
                        .map(|(p, j)| {
                            j.running = true;
                            p.clone()
                        })
                };
                if let Some(path) = fuse_path {
                    self.mark_syncing().await;
                    let this = self.clone();
                    inflight.spawn(async move {
                        let res = futures_util::FutureExt::catch_unwind(
                            std::panic::AssertUnwindSafe(this.run_fuse_upload(path.clone())),
                        )
                        .await;
                        if res.is_err() {
                            // Panic outside the protected upload pass —
                            // force the job out of the map so it can't
                            // wedge the queue or leak its bytes.
                            warn!("fuse upload {} panicked", path.display());
                            this.abort_fuse_upload(&path);
                        }
                        this.recount_pending().await;
                    });
                    continue;
                }
                let ul = {
                    let mut map = self.pending_uploads.write().await;
                    let item = map.iter().next().map(|(k, v)| (k.clone(), v.clone()));
                    if let Some((path, job)) = item {
                        map.remove(&path);
                        Some(job)
                    } else {
                        None
                    }
                };
                if let Some(job) = ul {
                    self.mark_syncing().await;
                    let this = self.clone();
                    inflight.spawn(async move {
                        let _done = futures_util::FutureExt::catch_unwind(
                            std::panic::AssertUnwindSafe(this.do_upload(&job)),
                        )
                        .await;
                        this.recount_pending().await;
                    });
                    continue;
                }
                break;
            }
            if inflight.is_empty() {
                let dl_empty = self.pending_downloads.read().await.is_empty();
                let ul_empty = self.pending_uploads.read().await.is_empty();
                if dl_empty && ul_empty {
                    // Nothing queued or running — drop back to connected
                    // and sleep until a job arrives or the poll fires.
                    let mut st = self.status.write().await;
                    if *st == Status::Syncing {
                        *st = Status::Connected;
                    }
                    drop(st);
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(200),
                        self.transfer_notify.notified(),
                    )
                    .await;
                    continue;
                }
            }
            // Slots full or a just-requeued job — yield so finished tasks
            // are reaped and new jobs get picked up promptly.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Reflect active transfers in the reported status.
    async fn mark_syncing(&self) {
        let mut st = self.status.write().await;
        if *st == Status::Connected {
            *st = Status::Syncing;
        }
    }

    /// Returns false when the job was requeued (still pending), true when
    /// it reached a terminal state and its bytes should be released.
    async fn do_download(&self, job: &DownloadJob) -> bool {
        let client = {
            let g = self.client.read().await;
            match g.clone() {
                Some(c) => c,
                None => {
                    // Requeue — the transfer restarts, so reset progress.
                    job.done.store(0, Ordering::Relaxed);
                    self.pending_downloads
                        .write()
                        .await
                        .insert(job.fileid, job.clone());
                    self.transfer_notify.notify_one();
                    return false;
                }
            }
        };
        if let Some(parent) = job.path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = job.path.with_extension("pcloudrs-partial");
        let file = match tokio::fs::File::create(&tmp).await {
            Ok(f) => f,
            Err(e) => {
                warn!("download {}: create failed: {}", job.path.display(), e);
                return true;
            }
        };
        let writer = tokio::io::BufWriter::new(file);
        match client
            .download_to(job.fileid, writer, Some(job.done.clone()))
            .await
        {
            Ok(n) => {
                if job.size != 0 && n != job.size {
                    warn!(
                        "download {}: size mismatch (got {} bytes, expected {})",
                        job.path.display(),
                        n,
                        job.size
                    );
                    let _ = tokio::fs::remove_file(&tmp).await;
                    let _ = tokio::fs::remove_file(&job.path).await;
                    return true;
                }
                let _ = tokio::fs::rename(&tmp, &job.path).await;
                // Set the remote mtime so the local scanner doesn't see a
                // phantom modification and re-upload the file we just got.
                if let Err(e) = local::set_file_mtime(&job.path, job.mtime) {
                    warn!("download {}: set mtime failed: {}", job.path.display(), e);
                }
                info!("downloaded {} bytes -> {}", n, job.path.display());
                let metadata = match std::fs::metadata(&job.path) {
                    Ok(metadata) => metadata,
                    Err(error) => {
                        warn!(
                            "download {}: cannot read local metadata: {}",
                            job.path.display(),
                            error
                        );
                        return true;
                    }
                };
                // Record localfile row.
                let sf = local::load_sync_folders(&self.db)
                    .into_iter()
                    .find(|s| s.id == job.syncid);
                if let Some(sf) = sf {
                    if let Some((_, lfid)) = self
                        .sync_dir_path(&sf, job.remote_parent, sf.folderid.unwrap_or(0))
                        .await
                    {
                        let checksum = local::file_sha1(&job.path).ok();
                        let _ = local::record_local_file(
                            &self.db,
                            job.syncid,
                            lfid,
                            &job.name,
                            Some(job.fileid),
                            0,
                            job.size as i64,
                            job.mtime,
                            checksum.as_deref(),
                            local::FileChangeTime::from_metadata(&metadata),
                        );
                    }
                }
            }
            Err(e) => {
                warn!("download {} failed: {}", job.path.display(), e);
                let _ = tokio::fs::remove_file(&tmp).await;
            }
        }
        true
    }

    /// Returns false when the job was requeued (still pending), true when
    /// it reached a terminal state and its bytes should be released.
    async fn do_upload(&self, job: &UploadJob) -> bool {
        let client = {
            let g = self.client.read().await;
            match g.clone() {
                Some(c) => c,
                None => {
                    job.done.store(0, Ordering::Relaxed);
                    self.pending_uploads
                        .write()
                        .await
                        .insert(job.path.clone(), job.clone());
                    self.transfer_notify.notify_one();
                    return false;
                }
            }
        };
        let name = job
            .path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        let Some(folderid) = self.upload_target_folder(&job.path, job.syncid).await else {
            // Couldn't resolve/create the remote folder chain — uploading to
            // folderid 0 would dump the file at the account root. Drop the
            // job; the next local scan re-queues it.
            warn!(
                "upload {}: cannot resolve remote folder, skipping",
                job.path.display()
            );
            return true;
        };
        let metadata = match std::fs::metadata(&job.path) {
            Ok(m) => m,
            Err(e) => {
                warn!("upload {}: stat failed: {}", job.path.display(), e);
                return true;
            }
        };
        use std::os::unix::fs::MetadataExt;
        let mtime = Some(metadata.mtime());
        let ctime = mtime;
        // Chunked session upload — resumable, streamed, per-chunk progress.
        match client
            .upload_file_session(
                folderid,
                &name,
                &job.path,
                mtime,
                ctime,
                false,
                Some(job.done.clone()),
            )
            .await
        {
            Ok(md) => {
                info!("uploaded {}", job.path.display());
                if let Err(e) = remote::upsert_metadata(&self.db, &md) {
                    warn!("upsert_metadata failed: {}", e);
                }
                // Record localfile row.
                self.record_uploaded(job, &md).await;
            }
            Err(e) => {
                warn!("upload {} failed: {}", job.path.display(), e);
                // Requeue once on transient errors? Keep simple: drop, next scan retries.
            }
        }
        true
    }

    /// Record a successful upload in localfile (so scanner skips it).
    async fn record_uploaded(&self, job: &UploadJob, md: &Metadata) {
        let sf = match local::load_sync_folders(&self.db)
            .into_iter()
            .find(|s| s.id == job.syncid)
        {
            Some(s) => s,
            None => return,
        };
        let root = match sf.folderid {
            Some(r) => r,
            None => return,
        };
        // Local parent dir of the file.
        let local_dir = job.path.parent().unwrap_or(Path::new(""));
        let rel = match local_dir.strip_prefix(&sf.localpath) {
            Ok(r) => r.to_path_buf(),
            Err(_) => PathBuf::new(),
        };
        let Some(lfid) = self.lfid_for_local_dir(&sf, &rel) else {
            return;
        };
        let size = md.size.unwrap_or(0) as i64;
        let metadata = match std::fs::metadata(&job.path) {
            Ok(metadata) => metadata,
            Err(error) => {
                warn!(
                    "upload {}: cannot read local metadata: {}",
                    job.path.display(),
                    error
                );
                return;
            }
        };
        use std::os::unix::fs::MetadataExt;
        let mtime = metadata.mtime();
        let change_time = local::FileChangeTime::from_metadata(&metadata);
        let checksum = local::file_sha1(&job.path).ok();
        let _ = local::record_local_file(
            &self.db,
            job.syncid,
            lfid,
            &job.path
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default(),
            md.file_id(),
            md.hash.map(|h| h as i64).unwrap_or(0),
            size,
            mtime,
            checksum.as_deref(),
            change_time,
        );
        let _ = root;
    }

    /// Drive one FUSE upload job. While `finalize` is clear the driver
    /// streams chunks into an open pCloud session as the staging file
    /// grows; once set (flush/fsync/release enqueues) it commits the
    /// session with upload_save once caught up, then reruns as an
    /// overwrite if enqueues arrived mid-commit.
    pub(crate) async fn run_fuse_upload(self: &Arc<Self>, path: PathBuf) {
        {
            let mut map = self.fuse_uploads.lock().unwrap();
            match map.get_mut(&path) {
                Some(j) => {
                    if j.started {
                        return;
                    }
                    j.started = true;
                    j.running = true;
                }
                None => return,
            }
        }
        /// Chunk size for streaming upload_write calls.
        const CHUNK: usize = 4 * 1024 * 1024;
        loop {
            let (mut spec, covered, finalize, mut session, done) = {
                let map = self.fuse_uploads.lock().unwrap();
                match map.get(&path) {
                    Some(j) => (
                        j.spec.clone(),
                        j.enqueued,
                        j.finalize,
                        j.session,
                        j.done.clone(),
                    ),
                    None => return,
                }
            };
            // A completed earlier upload for this path may sit undrained
            // in fuse_done — retarget as an overwrite of that file so we
            // don't create a "name (1)" duplicate.
            if spec.remote_fileid.is_none() {
                if let Some(fid) = self.fuse_done_fileid(&path) {
                    spec.remote_fileid = Some(fid);
                    spec.no_overwrite = false;
                    if let Some(j) = self.fuse_uploads.lock().unwrap().get_mut(&path) {
                        j.spec.remote_fileid = Some(fid);
                        j.spec.no_overwrite = false;
                    }
                }
            }
            let client = match self.client.read().await.clone() {
                Some(c) => c,
                None => {
                    self.fail_fuse_upload(&path, "not authenticated".to_string());
                    return;
                }
            };
            // Live size — the staging file may still be growing.
            let fmeta = match std::fs::metadata(&path) {
                Ok(m) => m,
                Err(e) => {
                    self.fail_fuse_upload(&path, format!("stat {}: {e}", path.display()));
                    return;
                }
            };
            let size = fmeta.len();
            {
                let mut map = self.fuse_uploads.lock().unwrap();
                let Some(j) = map.get_mut(&path) else {
                    return;
                };
                j.bytes = size;
                // Truncated below bytes already sent — the open session
                // holds a stale tail; restart it from zero.
                if size < done.load(Ordering::Relaxed) {
                    j.session = None;
                    done.store(0, Ordering::Relaxed);
                    session = None;
                }
            }
            // Ensure an upload session exists.
            let uploadid = match session {
                Some(id) => id,
                None => match client.create_upload().await {
                    Ok(id) => {
                        let mut map = self.fuse_uploads.lock().unwrap();
                        let Some(j) = map.get_mut(&path) else {
                            return;
                        };
                        j.session = Some(id);
                        id
                    }
                    Err(e) => {
                        self.fail_fuse_upload(
                            &path,
                            format!("upload {}: {e}", path.display()),
                        );
                        return;
                    }
                },
            };
            // Stream chunks for [done, size). Positional reads keep this
            // safe while writes continue appending.
            let mut off = done.load(Ordering::Relaxed);
            if off < size {
                use std::os::unix::fs::FileExt;
                let file = match std::fs::File::open(&path) {
                    Ok(f) => f,
                    Err(e) => {
                        self.fail_fuse_upload(
                            &path,
                            format!("open {}: {e}", path.display()),
                        );
                        return;
                    }
                };
                let mut buf = vec![0u8; CHUNK];
                while off < size {
                    let want = std::cmp::min(CHUNK as u64, size - off) as usize;
                    let n = match file.read_at(&mut buf[..want], off) {
                        Ok(0) => break, // truncated mid-read
                        Ok(n) => n,
                        Err(e) => {
                            self.fail_fuse_upload(
                                &path,
                                format!("read {}: {e}", path.display()),
                            );
                            return;
                        }
                    };
                    if let Err(e) = client.upload_write_chunk(uploadid, off, &buf[..n]).await {
                        self.fail_fuse_upload(
                            &path,
                            format!("upload {}: {e}", path.display()),
                        );
                        return;
                    }
                    off += n as u64;
                    done.store(off, Ordering::Relaxed);
                }
            }
            // Re-stat: growth means another pass of chunks; a shrink
            // means truncation (handled at the top of the loop).
            let size2 = match std::fs::metadata(&path) {
                Ok(m) => m.len(),
                Err(e) => {
                    self.fail_fuse_upload(&path, format!("stat {}: {e}", path.display()));
                    return;
                }
            };
            if size2 != off {
                continue;
            }
            if !finalize {
                // Caught up but the file is still open for writing —
                // poll for growth or a finalize request.
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                continue;
            }
            // Commit the session.
            use std::os::unix::fs::MetadataExt;
            let mtime = Some(fmeta.mtime());
            let saved = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
                client.upload_save(
                    uploadid,
                    spec.parent_fid,
                    &spec.name,
                    mtime,
                    mtime,
                    spec.no_overwrite,
                ),
            ))
            .await
            .unwrap_or_else(|_| {
                Err(crate::api::ApiError::Api {
                    code: -1,
                    message: "upload_save panicked".into(),
                })
            });
            let md = match saved {
                Ok(md) => md,
                Err(e) => {
                    self.fail_fuse_upload(&path, format!("upload {}: {e}", path.display()));
                    return;
                }
            };
            let fid = match md.file_id() {
                Some(f) => f,
                None => {
                    self.fail_fuse_upload(&path, "upload response missing file id".into());
                    return;
                }
            };
            if md.name.as_deref() != Some(spec.name.as_str()) {
                self.fail_fuse_upload(
                    &path,
                    format!(
                        "upload name conflict; uploaded copy retained as {:?}",
                        md.name
                    ),
                );
                return;
            }
            if let Err(e) = remote::upsert_metadata(&self.db, &md) {
                warn!("upsert_metadata failed: {e}");
            }
            info!("fuse uploaded {} -> fileid {}", path.display(), fid);
            {
                let mut map = self.fuse_uploads.lock().unwrap();
                let Some(job) = map.get_mut(&path) else {
                    return;
                };
                // Resolve waiters covered by this commit — enqueues
                // that arrived mid-pass keep their waiters for the
                // rerun below.
                let mut i = 0;
                while i < job.waiters.len() {
                    if job.waiters[i].0 <= covered {
                        let (_, tx) = job.waiters.remove(i);
                        let _ = tx.send(Ok(fid));
                    } else {
                        i += 1;
                    }
                }
                self.fuse_done
                    .lock()
                    .unwrap()
                    .push_back(FuseUploadDone::Ok {
                        path: path.clone(),
                        old_fileid: spec.remote_fileid,
                        fileid: fid,
                        remote_mtime: md.modified.filter(|m| *m > 0).or(mtime),
                    });
                if job.enqueued > covered {
                    // Enqueues landed during the commit — their writes
                    // may postdate the saved bytes. Re-upload everything
                    // as an overwrite of the file we just created.
                    job.spec.remote_fileid = Some(fid);
                    job.spec.no_overwrite = false;
                    job.session = None;
                    done.store(0, Ordering::Relaxed);
                    // finalize stays set — the next pass commits again.
                } else {
                    map.remove(&path);
                    return;
                }
            }
        }
    }

    /// Remote folderid that a local path inside sync `syncid` maps to.
    async fn upload_target_folder(&self, local_path: &Path, syncid: i64) -> Option<u64> {
        let sf = local::load_sync_folders(&self.db)
            .into_iter()
            .find(|s| s.id == syncid)?;
        let root = PathBuf::from(&sf.localpath);
        // folderid is NULL when the remote root was deleted (FK SET NULL) —
        // uploading to id 0 would scatter files at the account root.
        let base = sf.folderid?;
        if !local_path.starts_with(&root) {
            return Some(base);
        }
        let parent = local_path.parent()?;
        let rel = parent.strip_prefix(&root).ok()?;
        if rel.as_os_str().is_empty() {
            return Some(base);
        }
        self.ensure_remote_path(base, rel).await
    }

    /// Ensure a chain of remote folders exists; returns leaf folderid.
    async fn ensure_remote_path(&self, base: u64, rel: &Path) -> Option<u64> {
        let client = self.client.read().await.clone()?;
        let mut current = base;
        for comp in rel.components() {
            let name = comp.as_os_str().to_string_lossy().to_string();
            let existing = self
                .db
                .with_conn(|c| {
                    c.query_row(
                        "SELECT id FROM folder WHERE parentfolderid=?1 AND name=?2",
                        rusqlite::params![current, name],
                        |r| r.get::<_, u64>(0),
                    )
                    .optional()
                })
                .ok()
                .flatten();
            if let Some(id) = existing {
                current = id;
            } else {
                match client.create_folder_if_not_exists(current, &name).await {
                    Ok(md) => {
                        if let Err(e) = remote::upsert_metadata(&self.db, &md) {
                            warn!("upsert_metadata failed: {}", e);
                        }
                        current = md.folder_id()?;
                    }
                    Err(_) => return None,
                }
            }
        }
        Some(current)
    }

    // -----------------------------------------------------------------
    // RPC-exposed operations
    // -----------------------------------------------------------------

    pub async fn list_sync_folders(&self) -> Vec<String> {
        local::load_sync_folders(&self.db)
            .into_iter()
            .map(|sf| {
                format!(
                    "{} -> {} ({})",
                    sf.localpath,
                    sf.folderid.map(|f| f.to_string()).unwrap_or_else(|| "?".into()),
                    match sf.synctype {
                        1 => "upload",
                        2 => "download",
                        _ => "sync",
                    }
                )
            })
            .collect()
    }

    pub async fn add_sync_folder(&self, spec: &str) -> anyhow::Result<()> {
        // Preferred spec: JSON {"local","remote","type"} — safe for paths
        // containing commas. Legacy "local,remote" is still accepted.
        #[derive(serde::Deserialize)]
        struct Spec {
            local: String,
            remote: Option<String>,
            #[serde(rename = "type")]
            sync_type: Option<String>,
        }
        let (local_path, remote_part, type_override) =
            match serde_json::from_str::<Spec>(spec) {
                Ok(s) => (s.local, s.remote, s.sync_type),
                Err(_) => {
                    let parts: Vec<&str> = spec.splitn(2, ',').collect();
                    (
                        parts[0].trim().to_string(),
                        parts.get(1).map(|s| s.trim().to_string()),
                        None,
                    )
                }
            };
        let local_path = local_path.as_str();
        let remote_part = remote_part.as_deref();

        let local = crate::paths::absolutize(Path::new(local_path));
        if !local.is_dir() {
            anyhow::bail!("not a directory: {}", local.display());
        }

        let folderid = if let Some(rp) = remote_part {
            if let Ok(id) = rp.parse::<u64>() {
                Some(id)
            } else {
                let client = remote::ensure_client(&self.client, &self.cfg, &self.db).await?;
                let md = client.stat_path(rp).await?;
                md.folder_id()
            }
        } else {
            let client = remote::ensure_client(&self.client, &self.cfg, &self.db).await?;
            let name = local
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| "sync".into());
            let md = client.create_folder_if_not_exists(0, &name).await?;
            if let Err(e) = remote::upsert_metadata(&self.db, &md) {
                warn!("upsert_metadata failed: {}", e);
            }
            md.folder_id()
        };

        // Per-folder type from the spec wins over the daemon-wide flag.
        let synctype = match type_override
            .as_deref()
            .and_then(SyncType::parse)
            .unwrap_or(self.cfg.sync_type)
        {
            SyncType::Upload => 1,
            SyncType::Download => 2,
            SyncType::Sync => 0,
        };
        local::add_sync_folder(
            &self.db,
            folderid,
            &local.to_string_lossy(),
            synctype,
        )?;
        info!("added sync folder: {} -> {:?}", local.display(), folderid);
        Ok(())
    }

    pub async fn stop_sync_folder(&self, target: &str) -> anyhow::Result<()> {
        if local::remove_sync_folder(&self.db, target)? {
            info!("removed sync folder: {}", target);
            Ok(())
        } else {
            anyhow::bail!("sync folder not found: {}", target)
        }
    }

    /// `tfa <code>`: complete a pending 2FA login — JSON `code` param or
    /// binapi `tfa_login`, depending on which flow produced the challenge.
    pub async fn submit_tfa(&self, code: &str) -> anyhow::Result<()> {
        let pending = self.pending_tfa.write().await.take();
        let Some(p) = pending else {
            anyhow::bail!("no pending 2FA login");
        };
        if p.token.is_none() {
            return self.submit_tfa_json(p, code).await;
        }
        // Try normal code first; if the server says it's a recovery-code
        // flow, retry with tfa_loginwithrecoverycode.
        let mut outcome = crate::binapi::tfa_login(
            &p.dev,
            &p.host,
            p.token.as_deref().unwrap_or(""),
            code,
            false,
            self.cfg.trusted_device,
        )
        .await
        .map_err(|e| anyhow::anyhow!("tfa_login failed: {}", e))?;

        // Some tfatypes require the recovery-code command instead.
        if let crate::binapi::AuthOutcome::Error { code: c, .. } = &outcome {
            if *c == 2304 || *c == 2305 {
                outcome = crate::binapi::tfa_login(
                    &p.dev,
                    &p.host,
                    p.token.as_deref().unwrap_or(""),
                    code,
                    true,
                    self.cfg.trusted_device,
                )
                .await
                .map_err(|e| anyhow::anyhow!("tfa_loginwithrecoverycode failed: {}", e))?;
            }
        }

        match outcome {
            crate::binapi::AuthOutcome::Success {
                auth,
                userid,
                apiserver,
            } => {
                let _ = self.db.set_setting("auth", &auth);
                let _ = self.db.set_setting("userid", &userid.to_string());
                // Build the JSON API client with the new token.
                let c = Client::new(&self.cfg.api_base)
                    .map_err(|e| anyhow::anyhow!("api client: {}", e))?;
                let mut tc = c;
                tc.set_auth(Some(auth));
                if let Some(api) = apiserver.as_deref() {
                    let base = remote::api_base_url(api);
                    let _ = self.db.set_setting("apibase", &base);
                    tc.set_base(&base);
                }
                // Sanity-check the token against the JSON API.
                match tc.userinfo(None, None, None).await {
                    Ok(r) if r.result == 0 => {}
                    _ => {
                        anyhow::bail!(
                            "2FA login succeeded but token rejected by json api"
                        )
                    }
                }
                if p.save_password {
                    self.db.set_setting("password", &p.password)?;
                    self.db.set_setting("savepassword", "1")?;
                }
                *self.client.write().await = Some(tc);
                *self.status.write().await = Status::Connected;
                info!("2FA login complete");
                Ok(())
            }
            crate::binapi::AuthOutcome::NeedTfa { token, host, .. } => {
                // Put the (possibly rotated) token back and report bad code.
                *self.pending_tfa.write().await = Some(TfaPending {
                    token: Some(token),
                    username: p.username,
                    password: p.password,
                    save_password: p.save_password,
                    dev: p.dev,
                    host,
                });
                anyhow::bail!("invalid 2FA code — try again")
            }
            crate::binapi::AuthOutcome::Error { code, message } => {
                // Restore pending so user can retry.
                *self.pending_tfa.write().await = Some(TfaPending {
                    token: p.token,
                    username: p.username,
                    password: p.password,
                    save_password: p.save_password,
                    dev: p.dev,
                    host: p.host,
                });
                if matches!(code, 2012 | 2064 | 2074 | 2092) {
                    anyhow::bail!("invalid 2FA code");
                }
                anyhow::bail!("tfa error {}: {}", code, message)
            }
            other => {
                *self.pending_tfa.write().await = Some(TfaPending {
                    token: p.token,
                    username: p.username,
                    password: p.password,
                    save_password: p.save_password,
                    dev: p.dev,
                    host: p.host,
                });
                anyhow::bail!("unexpected tfa outcome: {:?}", other)
            }
        }
    }

    /// JSON-API 2FA: retry `login` with the `code` param.
    async fn submit_tfa_json(&self, p: TfaPending, code: &str) -> anyhow::Result<()> {
        let c = Client::new(&self.cfg.api_base)
            .map_err(|e| anyhow::anyhow!("api client: {}", e))?;
        match c.login(&p.username, &p.password, Some(code)).await {
            Ok((info, auth)) => {
                let _ = self.db.set_setting("auth", &auth);
                if let Some(uid) = info.userid {
                    let _ = self.db.set_setting("userid", &uid.to_string());
                }
                remote::store_quota(&self.db, &info);
                if p.save_password {
                    self.db.set_setting("password", &p.password)?;
                    self.db.set_setting("savepassword", "1")?;
                }
                let mut tc = c;
                tc.set_auth(Some(auth));
                *self.client.write().await = Some(tc);
                *self.status.write().await = Status::Connected;
                info!("2FA login complete (json api)");
                Ok(())
            }
            Err(e) => {
                // Restore pending so the user can retry.
                *self.pending_tfa.write().await = Some(p);
                anyhow::bail!("2FA failed: {}", e)
            }
        }
    }

    /// Send the pending 2FA code via SMS (`tfa_sendcodeviasms`).
    pub async fn tfa_send_sms(&self) -> anyhow::Result<()> {
        let (token, host) = self
            .pending_tfa
            .read()
            .await
            .as_ref()
            .map(|p| (p.token.clone(), p.host.clone()))
            .ok_or_else(|| anyhow::anyhow!("no pending 2FA login"))?;
        let Some(token) = token else {
            anyhow::bail!("current 2FA challenge has no SMS channel");
        };
        let code = crate::binapi::tfa_send_sms(&host, &token).await.map_err(|e| anyhow::anyhow!("{}", e))?;
        if code == 0 {
            info!("2FA code sent via SMS");
            Ok(())
        } else {
            anyhow::bail!("tfa_sendcodeviasms error {}", code)
        }
    }

    /// Push the 2FA code to logged-in devices (`tfa_sendcodeviasysnotification`).
    pub async fn tfa_send_notification(&self) -> anyhow::Result<()> {
        let (token, host) = self
            .pending_tfa
            .read()
            .await
            .as_ref()
            .map(|p| (p.token.clone(), p.host.clone()))
            .ok_or_else(|| anyhow::anyhow!("no pending 2FA login"))?;
        let Some(token) = token else {
            anyhow::bail!("current 2FA challenge has no push channel");
        };
        let code = crate::binapi::tfa_send_notification(&host, &token).await.map_err(|e| anyhow::anyhow!("{}", e))?;
        if code == 0 {
            info!("2FA code pushed to devices");
            Ok(())
        } else {
            anyhow::bail!("tfa_sendcodeviasysnotification error {}", code)
        }
    }

    /// `auth`/`authsave`: the arg is the account *password*; run the full
    /// auth sequence (JSON → binapi/2FA) with it. `save` persists the
    /// password for future daemon restarts.
    pub async fn submit_password(&self, password: &str, save: bool) -> anyhow::Result<()> {
        let mut cfg = self.cfg.clone();
        cfg.password = Some(password.to_string());
        cfg.save_password = save;
        match remote::authenticate(&cfg, &self.db).await {
            Ok(remote::AuthResult::Client(c)) => {
                if save {
                    self.db.set_setting("password", password)?;
                    self.db.set_setting("savepassword", "1")?;
                }
                *self.client.write().await = Some(c);
                *self.status.write().await = Status::Connected;
                Ok(())
            }
            Ok(remote::AuthResult::NeedTfa {
                token,
                username,
                password,
                dev,
                host,
            }) => {
                *self.pending_tfa.write().await = Some(TfaPending {
                    token,
                    username,
                    password,
                    save_password: save,
                    dev,
                    host,
                });
                *self.status.write().await = Status::Tfa;
                anyhow::bail!("2FA required — run 'pcloudrs cmd tfa <code>'")
            }
            Err(e) => anyhow::bail!("{}", e),
        }
    }
}
