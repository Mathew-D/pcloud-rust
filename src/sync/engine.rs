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
use crate::{error, info, warn};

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
}

/// A queued local→remote upload.
#[derive(Clone)]
struct UploadJob {
    path: PathBuf,
    syncid: i64,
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
    pending: AtomicU64,
    ignore: IgnoreRules,
    shutdown: tokio::sync::Notify,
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
            let pats = db
                .get_setting("ignorepatterns")
                .ok()
                .flatten()
                .unwrap_or_else(|| ignore::DEFAULT_PATTERNS.to_string());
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
            pending: AtomicU64::new(0),
            ignore,
            shutdown: tokio::sync::Notify::new(),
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

    pub fn status(&self) -> Arc<RwLock<Status>> {
        self.status.clone()
    }

    pub fn pending_count(&self) -> u64 {
        self.pending.load(Ordering::Relaxed)
    }

    fn recount_pending(&self) {
        // Called from sync contexts; approximate with current queue sizes.
        let dl = self.pending_downloads.try_read().map(|m| m.len()).unwrap_or(0);
        let ul = self.pending_uploads.try_read().map(|m| m.len()).unwrap_or(0);
        self.pending.store((dl + ul) as u64, Ordering::Relaxed);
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

        tokio::select! {
            _ = self.shutdown.notified() => {
                info!("engine shutdown requested");
            }
            r = diff_task => { warn!("diff loop exited: {:?}", r); }
            r = scan_task => { warn!("scan loop exited: {:?}", r); }
            r = work_task => { warn!("transfer loop exited: {:?}", r); }
        }
        Ok(())
    }

    pub fn shutdown(&self) {
        self.shutdown.notify_waiters();
    }

    /// Initial population of the remote cache via recursive listfolder.
    async fn initial_load(&self, client: &Client) {
        info!("performing initial remote listing");
        let mut stack = vec![0u64];
        let mut count = 0u64;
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
                }
            }
            if count > 500_000 {
                warn!("initial listing truncated at 500k entries");
                break;
            }
        }
        // Get current diffid (omitting diffid param returns latest).
        if let Ok(d) = client.diff(u64::MAX, 1, false).await {
            let _ = self.db.set_setting_uint("diffid", d.diffid);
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
            let Some((localdir, _lfid)) =
                self.sync_dir_path(sf, parent, root).await
            else {
                continue;
            };
            let dest = localdir.join(&name);
            let mut map = self.pending_downloads.write().await;
            map.entry(fid).or_insert(DownloadJob {
                fileid: fid,
                path: dest,
                syncid: sf.id,
                remote_parent: parent,
                name: name.clone(),
                size,
                mtime,
            });
        }
        self.recount_pending();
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
        // Metadata reflects the NEW location. Find the localfile row by fileid
        // and move the local file.
        if md.is_folder() {
            return; // folder moves are rarer; cache rows already updated
        }
        let (Some(fid), Some(parent)) = (md.file_id(), md.parentfolderid) else {
            return;
        };
        let name = md.name.clone().unwrap_or_default();
        for sf in folders {
            let st = Self::sync_type_of(sf);
            if st == SyncType::Upload {
                continue;
            }
            let Some(root) = sf.folderid else { continue };
            if !self.folder_is_within(parent, root).await {
                continue;
            }
            // Find existing localfile row by fileid in this sync.
            if let Some((_lfid, old_parent_lfid, old_name)) =
                self.find_local_file_by_fileid(sf.id, fid)
            {
                // Move local file to new location.
                if let Some((newdir, new_lfid)) =
                    self.sync_dir_path(sf, parent, root).await
                {
                    let newpath = newdir.join(&name);
                    // Find old path via old parent chain — approximate: search
                    // localfolder rows for old parent.
                    if let Some(oldpath) = self.local_path_for(sf, old_parent_lfid, &old_name) {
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
            Some((_id, fid, lsize, lmtime)) => {
                fid.map(|f| f as u64) == Some(fileid) && lsize == size as i64 && lmtime == mtime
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
        // Track which localfile rows we see, for delete detection.
        let mut seen: HashSet<(i64, String)> = HashSet::new(); // (lfid, name)

        for f in snap.files {
            if self.ignore.ignores(&f.path) {
                continue;
            }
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
            seen.insert((lfid, name.clone()));

            let known = local::get_local_file(&self.db, sf.id, lfid, &name);
            let needs_upload = match known {
                Some((_id, _fid, size, mtime)) => {
                    size != f.size as i64 || mtime != f.mtime
                }
                None => true,
            };
            if needs_upload {
                let mut ups = self.pending_uploads.write().await;
                ups.entry(f.path.clone()).or_insert(UploadJob {
                    path: f.path.clone(),
                    syncid: sf.id,
                });
            }
        }
        // Deleted local files → propagate deletes for upload/sync types.
        self.detect_local_deletes(sf, &seen).await;
        self.recount_pending();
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

    /// Find localfile rows for this sync that weren't seen in the scan →
    /// the local file was deleted; propagate remote delete for upload/sync.
    async fn detect_local_deletes(&self, sf: &local::SyncFolderRow, seen: &HashSet<(i64, String)>) {
        let st = Self::sync_type_of(sf);
        if st == SyncType::Download {
            return;
        }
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
            if seen.contains(&(lfid, name.clone())) {
                continue;
            }
            // Deleted locally → delete remote file (upload & sync types).
            if let Some(fid) = fileid {
                let client = match self.client.read().await.clone() {
                    Some(c) => c,
                    None => continue,
                };
                info!("local delete detected, removing remote file {}", fid);
                let _ = client.delete_file(fid as u64).await;
                let _ = remote::delete_file(&self.db, fid as u64);
                let _ = local::remove_local_file(&self.db, sf.id, lfid, &name);
            }
        }
    }

    // -----------------------------------------------------------------
    // Transfer workers
    // -----------------------------------------------------------------

    async fn transfer_loop(self: &Arc<Self>) {
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            if matches!(*self.status.read().await, Status::Paused | Status::Tfa) {
                continue;
            }
            // Download first (higher priority), then upload.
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
                self.do_download(&job).await;
                self.recount_pending();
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
                self.do_upload(&job).await;
                self.recount_pending();
            }
        }
    }

    async fn do_download(&self, job: &DownloadJob) {
        let client = {
            let g = self.client.read().await;
            match g.clone() {
                Some(c) => c,
                None => {
                    // Requeue.
                    self.pending_downloads
                        .write()
                        .await
                        .insert(job.fileid, job.clone());
                    return;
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
                return;
            }
        };
        let writer = tokio::io::BufWriter::new(file);
        match client.download_to(job.fileid, writer).await {
            Ok(n) => {
                let _ = tokio::fs::rename(&tmp, &job.path).await;
                info!("downloaded {} bytes -> {}", n, job.path.display());
                // Record localfile row + set mtime.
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
                        );
                    }
                }
            }
            Err(e) => {
                warn!("download {} failed: {}", job.path.display(), e);
                let _ = tokio::fs::remove_file(&tmp).await;
            }
        }
    }

    async fn do_upload(&self, job: &UploadJob) {
        let client = {
            let g = self.client.read().await;
            match g.clone() {
                Some(c) => c,
                None => {
                    self.pending_uploads
                        .write()
                        .await
                        .insert(job.path.clone(), job.clone());
                    return;
                }
            }
        };
        let data = match tokio::fs::read(&job.path).await {
            Ok(d) => d,
            Err(e) => {
                warn!("upload {}: read failed: {}", job.path.display(), e);
                return;
            }
        };
        let name = job
            .path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        let folderid = self.upload_target_folder(&job.path, job.syncid).await;
        let mtime = std::fs::metadata(&job.path).ok().and_then(|m| {
            use std::os::unix::fs::MetadataExt;
            Some(m.mtime())
        });
        let ctime = mtime;
        match client
            .upload_file(folderid.unwrap_or(0), &name, data, mtime, ctime)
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
        let mtime = std::fs::metadata(&job.path)
            .ok()
            .and_then(|m| {
                use std::os::unix::fs::MetadataExt;
                Some(m.mtime())
            })
            .unwrap_or(0);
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
        );
        let _ = root;
    }

    /// Remote folderid that a local path inside sync `syncid` maps to.
    async fn upload_target_folder(&self, local_path: &Path, syncid: i64) -> Option<u64> {
        let sf = local::load_sync_folders(&self.db)
            .into_iter()
            .find(|s| s.id == syncid)?;
        let root = PathBuf::from(&sf.localpath);
        let base = sf.folderid.unwrap_or(0);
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
        let parts: Vec<&str> = spec.splitn(2, ',').collect();
        let local_path = parts[0].trim();
        let remote_part = parts.get(1).map(|s| s.trim());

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

        let synctype = match self.cfg.sync_type {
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
            crate::binapi::AuthOutcome::Success { auth, userid } => {
                let _ = self.db.set_setting("auth", &auth);
                let _ = self.db.set_setting("userid", &userid.to_string());
                // Build the JSON API client with the new token.
                let c = Client::new(&self.cfg.api_base)
                    .map_err(|e| anyhow::anyhow!("api client: {}", e))?;
                let mut tc = c;
                tc.set_auth(Some(auth));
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
                if let Some(q) = info.quota {
                    let _ = self.db.set_setting("quota", &q.to_string());
                }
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
