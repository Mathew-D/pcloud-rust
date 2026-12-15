//! FUSE filesystem exposing the pCloud remote tree, read-write.
//!
//! - Metadata is served from the SQLite cache DB (kept fresh by diff polling).
//! - File content is cached under `~/.pcloud/Cache/fs/`:
//!   remote files download on first read-open; writes go to a temp file and
//!   upload on flush/release.
//! - Inode space: bit63 = remote file, bit62 = remote folder,
//!   bit61 = local file; low bits = remote id or counter.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::future::Future;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{
    FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate, ReplyData,
    ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, ReplyXattr,
    Request, TimeOrNow,
};
use rusqlite::OptionalExtension;

use crate::db::Db;
use crate::sync::engine::{Engine, FuseUploadDone, FuseUploadResult, FuseUploadSpec};
use crate::{debug, info, warn};

const TTL: Duration = Duration::from_secs(30);
const BLKSIZE: u32 = 4096;
const ROOT_INO: u64 = 1;

/// Once a staged FUSE file has this many bytes not yet acknowledged by
/// pCloud, further writes are deferred and paced to the upload rate —
/// write backpressure that makes file-manager progress reflect the
/// real upload instead of local-disk speed.
const FUSE_WRITE_HIGH_WATER: u64 = 64 * 1024 * 1024;
/// Staging files larger than this get an early streaming upload
/// session so chunks flow while the file is still being written.
const FUSE_STREAM_THRESHOLD: u64 = 8 * 1024 * 1024;
/// Poll interval while a deferred write waits for the upload to drain.
const FUSE_WRITE_POLL: Duration = Duration::from_millis(250);
/// Failsafe so a permanently stalled upload can't block writes forever.
const FUSE_WRITE_WAIT_MAX: Duration = Duration::from_secs(600);

const FILE_BIT: u64 = 1 << 63;
const FOLDER_BIT: u64 = 1 << 62;
const LOCAL_FILE_BIT: u64 = 1 << 61;
const LOCAL_INO_BASE: u64 = 1 << 40;

fn file_ino(fileid: u64) -> u64 {
    FILE_BIT | fileid
}
fn folder_ino(folderid: u64) -> u64 {
    FOLDER_BIT | folderid
}
fn local_file_ino(n: u64) -> u64 {
    LOCAL_FILE_BIT | LOCAL_INO_BASE | n
}
fn ino_is_dir(ino: u64) -> bool {
    ino == ROOT_INO || ino & FOLDER_BIT != 0
}

#[derive(Clone, Copy)]
enum InoKind {
    Root,
    Folder(u64),
    File(u64),
    LocalFile,
}

/// Unsynced local object awaiting upload.
enum LocalObj {
    NewFile {
        cache: PathBuf,
        parent_folderid: u64,
        name: String,
        size: u64,
        mtime: i64,
    },
}

struct Handle {
    path: PathBuf,
    remote_fileid: Option<u64>,
    dirty: bool,
    upload_error: Option<String>,
    /// Serializes deferred writes for this handle so each is admitted
    /// only while it keeps the un-uploaded tail under the high-water
    /// mark — writes then release at the upload rate instead of in
    /// bursts when the queue drains.
    write_gate: Arc<std::sync::Mutex<()>>,
}

#[derive(Clone)]
pub struct PcloudFs {
    engine: Arc<Engine>,
    db: Arc<Db>,
    cache_root: PathBuf,
    ino_map: Arc<Mutex<HashMap<u64, InoKind>>>,
    file_inodes: Arc<Mutex<HashMap<u64, u64>>>,
    local_objs: Arc<Mutex<HashMap<u64, LocalObj>>>,
    local_children: Arc<Mutex<HashMap<u64, Vec<(u64, String, bool)>>>>,
    handles: Arc<Mutex<HashMap<u64, Handle>>>,
    /// Per-fileid locks so concurrent opens of the same uncached file don't
    /// interleave writes into the same .part tmp file.
    dl_locks: Arc<Mutex<HashMap<u64, Arc<std::sync::Mutex<()>>>>>,
    /// Max bytes for `files/` cache; 0 = unlimited.
    cache_limit: u64,
    /// Last time cache enforcement ran (unix secs) — throttles directory scans.
    last_enforce: Arc<AtomicU64>,
    next_local_ino: Arc<AtomicU64>,
    next_handle: Arc<AtomicU64>,
}

impl PcloudFs {
    pub fn new(engine: Arc<Engine>, db: Arc<Db>) -> Self {
        let cache_root = crate::paths::cache_dir()
            .map(|d| d.join("fs"))
            .unwrap_or_else(|| PathBuf::from("/tmp/pcloudrs-cache"));
        Self::with_cache_root(engine, db, cache_root)
    }

    fn with_cache_root(engine: Arc<Engine>, db: Arc<Db>, cache_root: PathBuf) -> Self {
        let _ = std::fs::create_dir_all(cache_root.join("files"));
        let _ = std::fs::create_dir_all(cache_root.join("tmp"));
        // Staging files from a previous run are unreachable — handles and
        // local_objs are in-memory — so sweep them now rather than letting
        // them linger until the 24h cleaner.
        if let Ok(rd) = std::fs::read_dir(cache_root.join("tmp")) {
            for entry in rd.flatten() {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        crate::log::init_fs_events(engine.config().fs_event_log.clone());
        let cache_limit = engine.config().cache_size_mb.saturating_mul(1024 * 1024);
        let mut ino_map = HashMap::new();
        ino_map.insert(ROOT_INO, InoKind::Root);
        Self {
            engine,
            db,
            cache_root,
            ino_map: Arc::new(Mutex::new(ino_map)),
            file_inodes: Arc::new(Mutex::new(HashMap::new())),
            local_objs: Arc::new(Mutex::new(HashMap::new())),
            local_children: Arc::new(Mutex::new(HashMap::new())),
            handles: Arc::new(Mutex::new(HashMap::new())),
            dl_locks: Arc::new(Mutex::new(HashMap::new())),
            cache_limit,
            last_enforce: Arc::new(AtomicU64::new(0)),
            next_local_ino: Arc::new(AtomicU64::new(1)),
            next_handle: Arc::new(AtomicU64::new(1)),
        }
    }

    fn kind_of(&self, ino: u64) -> Option<InoKind> {
        self.ino_map.lock().unwrap().get(&ino).copied()
    }

    fn remember(&self, ino: u64, kind: InoKind) {
        self.ino_map.lock().unwrap().insert(ino, kind);
    }

    fn remote_file_ino(&self, fid: u64) -> u64 {
        self.file_inodes
            .lock()
            .unwrap()
            .get(&fid)
            .copied()
            .unwrap_or_else(|| file_ino(fid))
    }

    fn client(&self) -> anyhow::Result<crate::api::Client> {
        self.engine
            .client_slot()
            .try_read()
            .map_err(|e| anyhow::anyhow!("API client unavailable: {e}"))?
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not authenticated"))
    }

    fn run_remote<F: Future>(&self, future: F) -> anyhow::Result<F::Output> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        Ok(rt.block_on(future))
    }

    /// `deletefolder` with retries — pCloud's remote folder listing lags
    /// a just-completed rename/delete by a few seconds, so an immediate
    /// rmdir can hit "Folder is not empty" (2006) on a directory that is
    /// actually empty. File managers hit this constantly after a copy
    /// (move out of temp dir → rmdir temp dir) and report the transfer
    /// as partial when it fails.
    fn delete_folder_when_empty(
        &self,
        client: &crate::api::Client,
        fid: u64,
    ) -> anyhow::Result<()> {
        for attempt in 0..6 {
            match self.run_remote(client.delete_folder(fid, false)) {
                Ok(Ok(())) => return Ok(()),
                Ok(Err(e)) => {
                    let msg = e.to_string();
                    let not_empty = msg.contains("not empty") || msg.contains("2006");
                    if !not_empty || attempt == 5 {
                        return Err(e.into());
                    }
                }
                Err(e) => return Err(e),
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        unreachable!()
    }

    fn create_remote_folder(&self, parent: u64, name: &str) -> anyhow::Result<u64> {
        let client = self.client()?;
        let md = self.run_remote(client.create_folder(parent, name))??;
        let fid = md
            .folder_id()
            .ok_or_else(|| anyhow::anyhow!("create folder response missing folder id"))?;
        crate::sync::remote::upsert_metadata(&self.db, &md)?;
        Ok(fid)
    }

    fn rename_remote(
        &self,
        kind: InoKind,
        name: &str,
        parent: u64,
        no_replace: bool,
    ) -> anyhow::Result<()> {
        let client = self.client()?;
        let md = match kind {
            InoKind::File(fid) if no_replace => {
                let (_, _, _, mtime) = self
                    .file_row(fid)
                    .ok_or_else(|| anyhow::anyhow!("source file {fid} is missing from the index"))?;
                let md =
                    self.run_remote(client.copy_file_no_overwrite(fid, parent, name, mtime))??;
                let new_fid = md
                    .file_id()
                    .ok_or_else(|| anyhow::anyhow!("copy response missing file id"))?;
                crate::sync::remote::upsert_metadata(&self.db, &md)?;
                let old_cache = self.cache_path_for(fid);
                if old_cache.exists() {
                    let new_cache = self.cache_path_for(new_fid);
                    std::fs::copy(&old_cache, &new_cache)?;
                    if let Some(mt) = md.modified.filter(|m| *m > 0) {
                        let _ = crate::sync::local::set_file_mtime(&new_cache, mt);
                    }
                }
                if let Err(e) = self.run_remote(client.delete_file(fid))? {
                    anyhow::bail!(
                        "destination copied, but source file {fid} could not be removed: {e}"
                    );
                }
                self.db.execute("DELETE FROM file WHERE id=?1", &[&fid])?;
                self.promote_local(&old_cache, Some(fid), new_fid);
                return Ok(());
            }
            InoKind::File(fid) => self.run_remote(client.rename_file(fid, name, Some(parent)))??,
            InoKind::Folder(fid) => {
                self.run_remote(client.rename_folder(fid, name, Some(parent)))??
            }
            _ => anyhow::bail!("cannot rename non-remote inode"),
        };
        crate::sync::remote::upsert_metadata(&self.db, &md)?;
        Ok(())
    }

    fn cache_path_for(&self, fileid: u64) -> PathBuf {
        self.cache_root.join("files").join(fileid.to_string())
    }

    fn tmp_path(&self) -> PathBuf {
        let n = self.next_local_ino.fetch_add(1, Ordering::Relaxed);
        self.cache_root
            .join("tmp")
            .join(format!("{}-{}", std::process::id(), n))
    }

    // ---- DB helpers ----

    fn folder_row(&self, folderid: u64) -> Option<(Option<u64>, i64)> {
        self.db
            .with_conn(|c| {
                c.query_row(
                    "SELECT parentfolderid, mtime FROM folder WHERE id=?1",
                    rusqlite::params![folderid],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
            })
            .ok()
            .flatten()
    }

    fn file_row(&self, fileid: u64) -> Option<(u64, String, i64, i64)> {
        self.db
            .with_conn(|c| {
                c.query_row(
                    "SELECT parentfolderid, name, size, mtime FROM file WHERE id=?1",
                    rusqlite::params![fileid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .optional()
            })
            .ok()
            .flatten()
    }

    fn child_id(&self, parent_folderid: u64, name: &str, want_dir: bool) -> Option<u64> {
        let row = if want_dir {
            self.db.with_conn(|c| {
                c.query_row(
                    "SELECT id FROM folder WHERE parentfolderid=?1 AND name=?2",
                    rusqlite::params![parent_folderid, name],
                    |r| r.get::<_, u64>(0),
                )
                .optional()
            })
        } else {
            self.db.with_conn(|c| {
                c.query_row(
                    "SELECT id FROM file WHERE parentfolderid=?1 AND name=?2",
                    rusqlite::params![parent_folderid, name],
                    |r| r.get::<_, u64>(0),
                )
                .optional()
            })
        };
        row.ok().flatten()
    }

    fn attr_for(&self, ino: u64) -> Option<FileAttr> {
        let kind = self.kind_of(ino)?;
        let is_dir = ino_is_dir(ino);
        let mut attr = FileAttr {
            ino,
            size: 0,
            blocks: 0,
            atime: SystemTime::now(),
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            crtime: UNIX_EPOCH,
            kind: if is_dir {
                FileType::Directory
            } else {
                FileType::RegularFile
            },
            perm: if is_dir { 0o755 } else { 0o644 },
            nlink: if is_dir { 2 } else { 1 },
            uid: unsafe { libc::getuid() },
            gid: unsafe { libc::getgid() },
            rdev: 0,
            blksize: BLKSIZE,
            flags: 0,
        };
        match kind {
            InoKind::Root => {
                attr.size = 4096;
                attr.blocks = 8;
            }
            InoKind::Folder(fid) => {
                if let Some((_, mt)) = self.folder_row(fid) {
                    attr.mtime = ts(mt);
                    attr.atime = attr.mtime;
                    attr.ctime = attr.mtime;
                }
                attr.size = 4096;
                attr.blocks = 8;
            }
            InoKind::File(fid) => {
                let (_, _, size, mt) = self.file_row(fid)?;
                attr.size = size.max(0) as u64;
                attr.blocks = attr.size.div_ceil(512);
                attr.mtime = ts(mt);
                attr.atime = attr.mtime;
                attr.ctime = attr.mtime;
            }
            InoKind::LocalFile => {
                if let Some(LocalObj::NewFile { size, mtime, .. }) =
                    self.local_objs.lock().unwrap().get(&ino)
                {
                    attr.size = *size;
                    attr.mtime = ts(*mtime);
                    attr.atime = attr.mtime;
                    attr.ctime = attr.mtime;
                }
            }
        }
        Some(attr)
    }

    fn lookup_child(&self, parent_ino: u64, name: &OsStr) -> Option<u64> {
        let name_str = name.to_string_lossy();
        if name_str == "." {
            return Some(parent_ino);
        }
        if name_str == ".." {
            return Some(self.parent_ino(parent_ino).unwrap_or(ROOT_INO));
        }

        // Local (unsynced) children first.
        {
            let locals = self.local_children.lock().unwrap();
            if let Some(kids) = locals.get(&parent_ino) {
                for (ino, n, _) in kids {
                    if n == name_str.as_ref() {
                        return Some(*ino);
                    }
                }
            }
        }

        let parent_fid = match self.kind_of(parent_ino)? {
            InoKind::Root => 0,
            InoKind::Folder(f) => f,
            _ => return None,
        };

        if let Some(fid) = self.child_id(parent_fid, &name_str, true) {
            let ino = folder_ino(fid);
            self.remember(ino, InoKind::Folder(fid));
            return Some(ino);
        }
        if let Some(fid) = self.child_id(parent_fid, &name_str, false) {
            let ino = self.remote_file_ino(fid);
            self.remember(ino, InoKind::File(fid));
            return Some(ino);
        }
        None
    }

    fn parent_ino(&self, ino: u64) -> Option<u64> {
        match self.kind_of(ino)? {
            InoKind::Root => None,
            InoKind::Folder(fid) => {
                let (parent, _) = self.folder_row(fid)?;
                let p = parent.unwrap_or(0);
                Some(if p == 0 { ROOT_INO } else { folder_ino(p) })
            }
            InoKind::File(fid) => {
                let (parent, _, _, _) = self.file_row(fid)?;
                Some(if parent == 0 { ROOT_INO } else { folder_ino(parent) })
            }
            InoKind::LocalFile => {
                let locals = self.local_children.lock().unwrap();
                for (pino, kids) in locals.iter() {
                    if kids.iter().any(|(i, _, _)| *i == ino) {
                        return Some(*pino);
                    }
                }
                None
            }
        }
    }

    /// Download remote file content into the cache; returns cache path.
    /// A cached file is fresh only while its size+mtime match the `file`
    /// row — remote "modify" diff events update that row, so a mismatch
    /// means the cache holds pre-change bytes.
    fn cache_is_fresh(&self, fileid: u64, path: &Path) -> bool {
        let Some((_, _, size, mtime)) = self.file_row(fileid) else {
            return false;
        };
        let Ok(md) = std::fs::metadata(path) else {
            return false;
        };
        use std::os::unix::fs::MetadataExt;
        md.size() == size.max(0) as u64 && md.mtime() == mtime
    }

    fn ensure_cached(&self, fileid: u64) -> Option<PathBuf> {
        let path = self.cache_path_for(fileid);
        if path.exists() {
            if self.cache_is_fresh(fileid, &path) {
                return Some(path);
            }
            let _ = std::fs::remove_file(&path);
        }
        // Serialize downloads per fileid; the loser re-checks and reuses the
        // winner's cache file instead of writing to the same .part path.
        let lock = self
            .dl_locks
            .lock()
            .unwrap()
            .entry(fileid)
            .or_insert_with(|| Arc::new(std::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().unwrap();
        if path.exists() {
            if self.cache_is_fresh(fileid, &path) {
                return Some(path);
            }
            let _ = std::fs::remove_file(&path);
        }
        let client = self
            .engine
            .client_slot()
            .try_read()
            .ok()?
            .as_ref()
            .cloned()?;
        // Unique tmp name — safe even if a stale .part from a crashed run
        // or an unexpected second writer exists.
        let tmp = self.tmp_path();
        let dest = path.clone();
        let dest2 = dest.clone();
        let res = std::thread::spawn(move || -> Option<()> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .ok()?;
            rt.block_on(async {
                let f = tokio::fs::File::create(&tmp).await.ok()?;
                let writer = tokio::io::BufWriter::new(f);
                client.download_to(fileid, writer, None).await.ok()?;
                tokio::fs::rename(&tmp, &dest2).await.ok()?;
                Some(())
            })
        })
        .join()
        .ok()??;
        let _ = res;
        // Stamp the cache with the remote mtime so cache_is_fresh can
        // detect later remote modifications.
        if let Some((_, _, _, mtime)) = self.file_row(fileid) {
            if mtime > 0 {
                let _ = crate::sync::local::set_file_mtime(&dest, mtime);
            }
        }
        debug!("cached remote file {}", fileid);
        self.enforce_cache_limit();
        Some(dest)
    }

    /// Evict least-recently-used cache files when `files/` exceeds
    /// `cache_limit`. Throttled to once a minute; never evicts files with
    /// open handles.
    fn enforce_cache_limit(&self) {
        if self.cache_limit == 0 {
            return;
        }
        let now = now_unix().max(0) as u64;
        let last = self.last_enforce.load(Ordering::Relaxed);
        if now.saturating_sub(last) < 60
            || self
                .last_enforce
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        let dir = self.cache_root.join("files");
        let mut entries: Vec<(PathBuf, u64, i64)> = Vec::new();
        let mut total = 0u64;
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for e in rd.flatten() {
                let p = e.path();
                let Ok(md) = e.metadata() else { continue };
                if !md.is_file() {
                    continue;
                }
                use std::os::unix::fs::MetadataExt;
                let (size, mtime) = (md.size(), md.mtime());
                total += size;
                entries.push((p, size, mtime));
            }
        }
        if total <= self.cache_limit {
            return;
        }
        // Oldest first; target 90% of the limit to avoid thrash.
        entries.sort_by_key(|(_, _, mt)| *mt);
        let target = self.cache_limit * 9 / 10;
        let open_paths: std::collections::HashSet<PathBuf> = self
            .handles
            .lock()
            .unwrap()
            .values()
            .map(|h| h.path.clone())
            .collect();
        let mut freed = 0u64;
        for (p, size, _) in entries {
            if total - freed <= target {
                break;
            }
            if open_paths.contains(&p) {
                continue;
            }
            if std::fs::remove_file(&p).is_ok() {
                freed += size;
            }
        }
        if freed > 0 {
            info!(
                "cache limit enforced: evicted {} MiB (limit {} MiB)",
                freed / (1024 * 1024),
                self.cache_limit / (1024 * 1024)
            );
        }
        // Also drop stale tmp files (>1 day old) from interrupted writes.
        let tmp = self.cache_root.join("tmp");
        if let Ok(rd) = std::fs::read_dir(&tmp) {
            for e in rd.flatten() {
                let p = e.path();
                if let Ok(md) = e.metadata() {
                    use std::os::unix::fs::MetadataExt;
                    if md.mtime() < now as i64 - 86_400 {
                        let _ = std::fs::remove_file(&p);
                    }
                }
            }
        }
    }

    /// Resolve the remote destination for an upload of `path`.
    /// Returns (parent_folderid, name, no_overwrite).
    fn resolve_upload_target(
        &self,
        path: &Path,
        remote_fileid: Option<u64>,
    ) -> anyhow::Result<(u64, String, bool)> {
        if let Some(fid) = remote_fileid {
            match self.file_row(fid) {
                Some((p, n, _, _)) => Ok((p, n, false)),
                None => anyhow::bail!("remote file {fid} is missing from the index"),
            }
        } else {
            let mut found = None;
            {
                let objs = self.local_objs.lock().unwrap();
                for obj in objs.values() {
                    let LocalObj::NewFile {
                        cache,
                        parent_folderid,
                        name,
                        ..
                    } = obj;
                    if cache == path {
                        found = Some((*parent_folderid, name.clone()));
                        break;
                    }
                }
            }
            match found {
                Some((p, n)) => Ok((p, n, true)),
                None => anyhow::bail!("local upload is missing from the index"),
            }
        }
    }

    /// Queue an async upload of `path` on the engine's transfer workers.
    /// Returns a receiver resolving with the new remote fileid.
    fn enqueue_upload_path(
        &self,
        path: &Path,
        remote_fileid: Option<u64>,
        ino: u64,
    ) -> anyhow::Result<tokio::sync::oneshot::Receiver<FuseUploadResult>> {
        let (parent_fid, name, no_overwrite) =
            self.resolve_upload_target(path, remote_fileid)?;
        let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        Ok(self.engine.enqueue_fuse_upload(FuseUploadSpec {
            path: path.to_path_buf(),
            ino,
            parent_fid,
            name,
            remote_fileid,
            no_overwrite,
            size,
        }))
    }

    /// Take the dirty flag off `fh` and queue its upload. Returns the
    /// completion receiver, or None when the handle wasn't dirty.
    fn enqueue_handle_upload(
        &self,
        fh: u64,
        ino: u64,
    ) -> anyhow::Result<Option<tokio::sync::oneshot::Receiver<FuseUploadResult>>> {
        let Some((path, remote_fileid)) = self.take_dirty(fh) else {
            return Ok(None);
        };
        self.enqueue_upload_path(&path, remote_fileid, ino).map(Some)
    }

    /// Record an enqueue failure on the handle so later ops see EIO.
    fn fail_handle(&self, fh: u64, e: &anyhow::Error) {
        if let Some(h) = self.handles.lock().unwrap().get_mut(&fh) {
            h.upload_error = Some(e.to_string());
        }
    }

    /// Remove a staging tmp file once no handle or local object still
    /// references it. Restricted to `tmp/` so cache files are never hit.
    /// Skipped while a completed upload for the path sits undrained —
    /// the drain still needs the file to populate the cache.
    fn cleanup_staging(&self, path: &Path) {
        let tmp_dir = self.cache_root.join("tmp");
        if !path.starts_with(&tmp_dir) {
            return;
        }
        if self.engine.fuse_done_pending(path) {
            return;
        }
        let referenced = self
            .handles
            .lock()
            .unwrap()
            .values()
            .any(|o| o.path == path)
            || self.local_objs.lock().unwrap().values().any(|o| {
                matches!(o, LocalObj::NewFile { cache, .. } if *cache == path)
            });
        if !referenced {
            let _ = std::fs::remove_file(path);
        }
    }

    /// Apply completed FUSE uploads reported by the engine: copy the
    /// staging file into the `files/` cache, fix up inode mappings, and
    /// surface failures on open handles. Called at the top of FUSE ops.
    fn drain_fuse_done(&self) {
        for done in self.engine.take_fuse_done() {
            match done {
                FuseUploadDone::Ok {
                    path,
                    old_fileid,
                    fileid,
                    remote_mtime,
                } => {
                    let remote_cache = self.cache_path_for(fileid);
                    if path != remote_cache {
                        // Staging and cache live on the same filesystem —
                        // hard-linking publishes the bytes instantly with
                        // no copy (a 2026-07 multi-hundred-MB copy here
                        // froze every FUSE op). Open handles keep reading
                        // the tmp path; cleanup_staging unlinks it once
                        // unreferenced. Falls back to copy if linking
                        // fails (e.g. cache on another device).
                        if std::fs::hard_link(&path, &remote_cache).is_err() {
                            if let Err(e) = std::fs::copy(&path, &remote_cache) {
                                warn!(
                                    "fuse upload cache copy {} -> {}: {}",
                                    path.display(),
                                    remote_cache.display(),
                                    e
                                );
                            }
                        }
                    }
                    if let Some(mt) = remote_mtime {
                        let _ = crate::sync::local::set_file_mtime(&remote_cache, mt);
                    }
                    if let Some(old) = old_fileid.filter(|o| *o != fileid) {
                        let _ = self
                            .db
                            .execute("DELETE FROM file WHERE id=?1", &[&old]);
                        let _ = std::fs::remove_file(self.cache_path_for(old));
                    }
                    self.promote_local(&path, old_fileid, fileid);
                    self.enforce_cache_limit();
                    self.cleanup_staging(&path);
                }
                FuseUploadDone::Err { path, error } => {
                    for h in self.handles.lock().unwrap().values_mut() {
                        if h.path == path {
                            h.upload_error = Some(error.clone());
                        }
                    }
                }
            }
        }
    }

    /// If `ino` has an upload queued or in flight, wait for it and apply
    /// the result. Prevents unlink/rename from racing an upload into a
    /// zombie remote file.
    fn wait_upload_for_ino(&self, ino: u64) {
        let Some(path) = self.engine.fuse_upload_path_for_ino(ino) else {
            return;
        };
        // A streaming upload only commits on finalize — request it so
        // the waiter below resolves instead of hanging.
        self.engine.fuse_request_finalize(&path);
        if let Some(rx) = self.engine.fuse_wait_for_path(&path) {
            let _ = self.run_remote(rx);
        }
        self.drain_fuse_done();
    }

    /// Keep the inode returned by create valid after the upload.
    fn promote_local(&self, cache_path: &Path, old_fileid: Option<u64>, fileid: u64) {
        let mut victim = None;
        {
            let mut objs = self.local_objs.lock().unwrap();
            for (ino, obj) in objs.iter() {
                let LocalObj::NewFile { cache, .. } = obj;
                if cache == cache_path {
                    victim = Some(*ino);
                    break;
                }
            }
            if let Some(ino) = victim {
                objs.remove(&ino);
            }
        }
        if let Some(ino) = victim {
            self.remember(ino, InoKind::File(fileid));
            self.file_inodes.lock().unwrap().insert(fileid, ino);
            for children in self.local_children.lock().unwrap().values_mut() {
                children.retain(|(child, _, _)| *child != ino);
            }
        }
        if let Some(old) = old_fileid {
            let mut inodes = self.file_inodes.lock().unwrap();
            let ino = inodes.remove(&old).unwrap_or_else(|| file_ino(old));
            inodes.insert(fileid, ino);
            drop(inodes);
            for kind in self.ino_map.lock().unwrap().values_mut() {
                if matches!(kind, InoKind::File(fid) if *fid == old) {
                    *kind = InoKind::File(fileid);
                }
            }
        }
        for handle in self.handles.lock().unwrap().values_mut() {
            if handle.path == cache_path
                || (old_fileid.is_some() && handle.remote_fileid == old_fileid)
            {
                handle.remote_fileid = Some(fileid);
            }
        }
    }

    /// Delete an inode's backing object (remote file/folder or local upload
    /// staging file). Used by rename-replace and mirrors unlink/rmdir.
    fn destroy_inode(&self, ino: u64) -> anyhow::Result<()> {
        self.wait_upload_for_ino(ino);
        match self.kind_of(ino) {
            Some(InoKind::File(fid)) => {
                let client = self.client()?;
                self.run_remote(client.delete_file(fid))??;
                self.db.execute("DELETE FROM file WHERE id=?1", &[&fid])?;
                self.file_inodes.lock().unwrap().remove(&fid);
                let _ = std::fs::remove_file(self.cache_path_for(fid));
            }
            Some(InoKind::LocalFile) => {
                if let Some(LocalObj::NewFile { cache, .. }) =
                    self.local_objs.lock().unwrap().remove(&ino)
                {
                    let _ = std::fs::remove_file(cache);
                }
            }
            Some(InoKind::Folder(fid)) => {
                let has_local_kids = self
                    .local_children
                    .lock()
                    .unwrap()
                    .get(&ino)
                    .map(|v| !v.is_empty())
                    .unwrap_or(false);
                let has_remote_kids = self
                    .db
                    .with_conn(|c| {
                        c.query_row(
                            "SELECT (SELECT COUNT(*) FROM folder WHERE parentfolderid=?1) + \
                             (SELECT COUNT(*) FROM file WHERE parentfolderid=?1)",
                            rusqlite::params![fid],
                            |r| r.get::<_, i64>(0),
                        )
                    })
                    .unwrap_or(1)
                    > 0;
                if has_local_kids || has_remote_kids {
                    anyhow::bail!("directory not empty");
                }
                let client = self.client()?;
                self.delete_folder_when_empty(&client, fid)?;
                self.db.execute("DELETE FROM folder WHERE id=?1", &[&fid])?;
            }
            _ => anyhow::bail!("cannot remove inode"),
        }
        Ok(())
    }

    /// Take the dirty flag off a handle; returns (path, remote_fileid) if dirty.
    fn take_dirty(&self, fh: u64) -> Option<(PathBuf, Option<u64>)> {
        let mut handles = self.handles.lock().unwrap();
        let h = handles.get_mut(&fh)?;
        if !h.dirty {
            return None;
        }
        h.dirty = false;
        Some((h.path.clone(), h.remote_fileid))
    }
    fn do_setattr(
        &self,
        ino: u64,
        fh: Option<u64>,
        size: Option<u64>,
        mtime: Option<TimeOrNow>,
    ) -> Result<FileAttr, i32> {
        if let Some(new_size) = size {
            // Prefer open handle.
            let mut handled = false;
            {
                let mut handles = self.handles.lock().unwrap();
                if let Some(h) = handles.get_mut(&fh.unwrap_or(0)) {
                    // If the handle points at the shared cache file, stage
                    // the truncation in tmp — a failed upload must not
                    // corrupt the cache.
                    let is_cache = h.remote_fileid.is_some()
                        && h.path.starts_with(self.cache_root.join("files"));
                    if is_cache {
                        let tmp = self.tmp_path();
                        if std::fs::copy(&h.path, &tmp).is_ok() {
                            let _ = set_path_len(&tmp, new_size);
                            h.path = tmp;
                        }
                    } else {
                        let _ = std::fs::OpenOptions::new()
                            .write(true)
                            .open(&h.path)
                            .and_then(|f| f.set_len(new_size));
                    }
                    h.dirty = true;
                    handled = true;
                }
            }
            if !handled {
                match self.kind_of(ino) {
                    Some(InoKind::LocalFile) => {
                        if let Some(LocalObj::NewFile { cache, size: s, .. }) =
                            self.local_objs.lock().unwrap().get_mut(&ino)
                        {
                            let _ = set_path_len(cache.as_path(), new_size);
                            *s = new_size;
                        }
                    }
                    Some(InoKind::File(fid)) => {
                        if let Some(cache) = self.ensure_cached(fid) {
                            // Stage in tmp — truncating the cache in place
                            // would corrupt it if the upload fails.
                            let tmp = self.tmp_path();
                            if std::fs::copy(&cache, &tmp).is_ok()
                                && set_path_len(&tmp, new_size).is_ok()
                            {
                                // Queue the truncation upload — it lands
                                // asynchronously like any other write.
                                if let Err(e) =
                                    self.enqueue_upload_path(&tmp, Some(fid), ino)
                                {
                                    warn!("truncate upload failed: {e}");
                                    let _ = std::fs::remove_file(&tmp);
                                    return Err(libc::EIO);
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        if let Some(mt) = mtime {
            let secs = time_or_now_unix(&mt);
            // Apply to the backing file when we already have one locally —
            // never trigger a download just to set an mtime.
            let mut target: Option<PathBuf> = fh.and_then(|f| {
                self.handles
                    .lock()
                    .unwrap()
                    .get(&f)
                    .map(|h| h.path.clone())
            });
            if target.is_none() {
                target = match self.kind_of(ino) {
                    Some(InoKind::LocalFile) => self
                        .local_objs
                        .lock()
                        .unwrap()
                        .get(&ino)
                        .and_then(|o| match o {
                            LocalObj::NewFile { cache, .. } => Some(cache.clone()),
                        }),
                    Some(InoKind::File(fid)) => {
                        let p = self.cache_path_for(fid);
                        p.exists().then_some(p)
                    }
                    _ => None,
                };
            }
            if let Some(p) = target {
                let _ = crate::sync::local::set_file_mtime(&p, secs);
            }
            // Reflect in the metadata stores so getattr reports it.
            match self.kind_of(ino) {
                Some(InoKind::File(fid)) => {
                    let _ = self.db.execute(
                        "UPDATE file SET mtime=?1 WHERE id=?2",
                        rusqlite::params![secs, fid as i64],
                    );
                }
                Some(InoKind::Folder(fid)) => {
                    let _ = self.db.execute(
                        "UPDATE folder SET mtime=?1 WHERE id=?2",
                        rusqlite::params![secs, fid as i64],
                    );
                }
                Some(InoKind::LocalFile) => {
                    if let Some(LocalObj::NewFile { mtime: m, .. }) =
                        self.local_objs.lock().unwrap().get_mut(&ino)
                    {
                        *m = secs;
                    }
                }
                _ => {}
            }
        }
        match self.attr_for(ino) {
            Some(attr) => Ok(attr),
            None => Err(libc::ENOENT),
        }
    }

    fn do_unlink(&self, parent: u64, name: &OsStr) -> Result<(), i32> {
        let Some(child) = self.lookup_child(parent, name) else {
            return Err(libc::ENOENT);
        };
        // A pending upload must land (or fail) before we delete —
        // otherwise the remote file would be recreated after the delete.
        self.wait_upload_for_ino(child);
        match self.kind_of(child) {
            Some(InoKind::File(fid)) => {
                let result = (|| -> anyhow::Result<()> {
                    let client = self.client()?;
                    self.run_remote(client.delete_file(fid))??;
                    self.db.execute("DELETE FROM file WHERE id=?1", &[&fid])?;
                    Ok(())
                })();
                if let Err(e) = result {
                    warn!("delete file failed: {e}");
                    return Err(libc::EIO);
                }
                self.file_inodes.lock().unwrap().remove(&fid);
                let _ = std::fs::remove_file(self.cache_path_for(fid));
            }
            Some(InoKind::LocalFile) => {
                if let Some(LocalObj::NewFile { cache, .. }) =
                    self.local_objs.lock().unwrap().remove(&child)
                {
                    let _ = std::fs::remove_file(cache);
                }
            }
            _ => return Err(libc::EPERM),
        }
        self.local_children
            .lock()
            .unwrap()
            .entry(parent)
            .or_default()
            .retain(|(i, _, _)| *i != child);
        self.ino_map.lock().unwrap().remove(&child);
        crate::fs_event!("UNLINK", &name.to_string_lossy());
        Ok(())
    }

    /// rmdir body — runs on a helper thread since deletefolder can
    /// block for seconds on the not-empty retries. Returns an errno.
    fn do_rmdir(&self, parent: u64, name: &OsStr) -> Result<(), i32> {
        let Some(child) = self.lookup_child(parent, name) else {
            return Err(libc::ENOENT);
        };
        match self.kind_of(child) {
            Some(InoKind::Folder(fid)) => {
                let has_remote_kids = self
                    .db
                    .with_conn(|c| {
                        c.query_row(
                            "SELECT (SELECT COUNT(*) FROM folder WHERE parentfolderid=?1) + \
                             (SELECT COUNT(*) FROM file WHERE parentfolderid=?1)",
                            rusqlite::params![fid],
                            |r| r.get::<_, i64>(0),
                        )
                    })
                    .unwrap_or(1)
                    > 0;
                let has_local_kids = self
                    .local_children
                    .lock()
                    .unwrap()
                    .get(&child)
                    .map(|v| !v.is_empty())
                    .unwrap_or(false);
                if has_remote_kids || has_local_kids {
                    return Err(libc::ENOTEMPTY);
                }
                let result = (|| -> anyhow::Result<()> {
                    let client = self.client()?;
                    self.delete_folder_when_empty(&client, fid)?;
                    self.db.execute("DELETE FROM folder WHERE id=?1", &[&fid])?;
                    Ok(())
                })();
                if let Err(e) = result {
                    warn!("delete folder failed: {e}");
                    return Err(libc::EIO);
                }
            }
            _ => return Err(libc::ENOTDIR),
        }
        self.local_children
            .lock()
            .unwrap()
            .entry(parent)
            .or_default()
            .retain(|(i, _, _)| *i != child);
        self.ino_map.lock().unwrap().remove(&child);
        crate::fs_event!("RMDIR", &name.to_string_lossy());
        Ok(())
    }

    fn do_rename(
        &self,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
    ) -> Result<(), i32> {
        if flags & !(libc::RENAME_NOREPLACE as u32) != 0 {
            return Err(libc::EINVAL);
        }
        let Some(child) = self.lookup_child(parent, name) else {
            return Err(libc::ENOENT);
        };
        // Wait out any in-flight upload so the rename applies to the
        // promoted remote file (or the still-local object) — never to a
        // stale pre-upload state.
        self.wait_upload_for_ino(child);
        let new_name = newname.to_string_lossy().to_string();
        if let Some(existing) = self.lookup_child(newparent, newname) {
            if existing == child {
                return Ok(()); // rename onto itself — no-op
            }
            if flags & libc::RENAME_NOREPLACE as u32 != 0 {
                return Err(libc::EEXIST);
            }
            // POSIX rename replaces the destination — remove it first.
            match self.destroy_inode(existing) {
                Ok(()) => {
                    self.local_children
                        .lock()
                        .unwrap()
                        .entry(newparent)
                        .or_default()
                        .retain(|(i, _, _)| *i != existing);
                    self.ino_map.lock().unwrap().remove(&existing);
                }
                Err(e) => {
                    return Err(if e.to_string().contains("not empty") {
                        libc::ENOTEMPTY
                    } else {
                        libc::EIO
                    });
                }
            }
        }
        let new_parent_fid = match self.kind_of(newparent) {
            Some(InoKind::Root) => 0,
            Some(InoKind::Folder(f)) => f,
            _ => return Err(libc::ENOENT),
        };
        let is_dir = ino_is_dir(child);
        let local = matches!(self.kind_of(child), Some(InoKind::LocalFile));
        match self.kind_of(child) {
            Some(kind @ (InoKind::File(_) | InoKind::Folder(_))) => {
                if let Err(e) = self.rename_remote(
                    kind,
                    &new_name,
                    new_parent_fid,
                    flags & libc::RENAME_NOREPLACE as u32 != 0,
                ) {
                    warn!("rename failed: {e}");
                    return Err(match e.downcast_ref::<crate::api::ApiError>() {
                        Some(crate::api::ApiError::Api { code: 2004, .. }) => libc::EEXIST,
                        _ => libc::EIO,
                    });
                }
            }
            Some(InoKind::LocalFile) => {
                let mut objs = self.local_objs.lock().unwrap();
                if let Some(obj) = objs.get_mut(&child) {
                    match obj {
                        LocalObj::NewFile {
                            name,
                            parent_folderid,
                            ..
                        } => {
                            *name = new_name.clone();
                            *parent_folderid = new_parent_fid;
                        }
                    }
                }
            }
            _ => return Err(libc::EXDEV),
        }
        if local {
            let mut children = self.local_children.lock().unwrap();
            children
                .entry(parent)
                .or_default()
                .retain(|(i, _, _)| *i != child);
            children
                .entry(newparent)
                .or_default()
                .push((child, new_name, is_dir));
        }
        crate::fs_event!(
            "RENAME",
            &format!("{} -> {}", name.to_string_lossy(), newname.to_string_lossy())
        );
        Ok(())
    }

    fn do_open(&self, ino: u64, flags: i32) -> Result<u64, i32> {
        const O_TRUNC: i32 = 0o1000;
        let write = flags & 0b11 != 0; // O_WRONLY|O_RDWR low bits
        let trunc = flags & O_TRUNC != 0;

        if ino_is_dir(ino) {
            return Err(libc::EISDIR);
        }
        let kind = match self.kind_of(ino) {
            Some(k) => k,
            None => return Err(libc::ENOENT),
        };
        let (path, remote_fileid) = match kind {
            InoKind::File(fid) => {
                if write {
                    // Stage ALL write opens in a tmp file — never mutate the
                    // shared cache in place. A failed upload or crash would
                    // otherwise leave the cache corrupt while the remote is
                    // unchanged, and reads would serve bad data forever.
                    let p = self.tmp_path();
                    let staged = if trunc {
                        std::fs::File::create(&p).is_ok()
                    } else {
                        match self.ensure_cached(fid) {
                            Some(cache) => std::fs::copy(&cache, &p).is_ok(),
                            None => false,
                        }
                    };
                    if !staged {
                        return Err(libc::EIO);
                    }
                    (p, Some(fid))
                } else {
                    let cache = match self.ensure_cached(fid) {
                        Some(p) => p,
                        None => return Err(libc::EIO),
                    };
                    (cache, Some(fid))
                }
            }
            InoKind::LocalFile => {
                let cache = match self.local_objs.lock().unwrap().get(&ino) {
                    Some(LocalObj::NewFile { cache, .. }) => cache.clone(),
                    _ => return Err(libc::ENOENT),
                };
                (cache, None)
            }
            _ => return Err(libc::ENOENT),
        };
        if trunc {
            let _ = set_path_len(&path, 0);
        }
        // For write opens ensure the file exists.
        if write {
            if let Err(e) = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
            {
                warn!("open {}: {}", path.display(), e);
                return Err(libc::EIO);
            }
        }
        let fh = self.next_handle.fetch_add(1, Ordering::Relaxed);
        self.handles.lock().unwrap().insert(
            fh,
            Handle {
                path,
                remote_fileid,
                dirty: write && trunc,
                upload_error: None,
                write_gate: Arc::new(std::sync::Mutex::new(())),
            },
        );
        Ok(fh)
    }

    /// pwrite `data` at `offset` into the staging file and refresh the
    /// local-object size/mtime. Shared by the inline and deferred write
    /// paths — each call uses its own fd, so concurrent writes at
    /// distinct offsets can't corrupt each other.
    fn write_staged(
        &self,
        ino: u64,
        path: &Path,
        is_local_file: bool,
        offset: u64,
        data: &[u8],
    ) -> std::io::Result<()> {
        let mut f = std::fs::OpenOptions::new().write(true).open(path)?;
        f.seek(SeekFrom::Start(offset))?;
        f.write_all(data)?;
        if is_local_file {
            let new_size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            if let Some(LocalObj::NewFile { size, mtime, .. }) =
                self.local_objs.lock().unwrap().get_mut(&ino)
            {
                *size = new_size;
                *mtime = now_unix();
            }
        }
        Ok(())
    }

    /// Deferred write used when a file's un-uploaded tail exceeds the
    /// high-water mark: wait for the streaming upload to drain, then
    /// perform the write on this helper thread so the FUSE dispatch
    /// loop stays responsive. The kernel's inflight-request window
    /// bounds how many of these can pile up. Writes are serialized
    /// per handle and each is admitted only while it keeps the
    /// un-uploaded tail under the high-water mark, so the file
    /// manager sees a steady upload-rate stream instead of bursts.
    #[allow(clippy::too_many_arguments)]
    fn deferred_write(
        &self,
        ino: u64,
        fh: u64,
        path: PathBuf,
        is_local_file: bool,
        offset: i64,
        data: Vec<u8>,
        reply: ReplyWrite,
    ) {
        let gate = {
            let handles = self.handles.lock().unwrap();
            match handles.get(&fh) {
                None => {
                    reply.error(libc::EBADF);
                    return;
                }
                Some(h) if h.upload_error.is_some() => {
                    reply.error(libc::EIO);
                    return;
                }
                Some(h) => h.write_gate.clone(),
            }
        };
        let _gate = gate.lock().unwrap();
        let deadline = std::time::Instant::now() + FUSE_WRITE_WAIT_MAX;
        loop {
            {
                let handles = self.handles.lock().unwrap();
                match handles.get(&fh) {
                    None => {
                        reply.error(libc::EBADF);
                        return;
                    }
                    Some(h) if h.upload_error.is_some() => {
                        reply.error(libc::EIO);
                        return;
                    }
                    _ => {}
                }
            }
            let pending = std::fs::metadata(&path)
                .map(|m| m.len())
                .unwrap_or(0)
                .saturating_sub(self.engine.fuse_uploaded_for(&path));
            if pending + data.len() as u64 <= FUSE_WRITE_HIGH_WATER
                || !self.engine.fuse_upload_active(&path)
                || std::time::Instant::now() >= deadline
            {
                break;
            }
            std::thread::sleep(FUSE_WRITE_POLL);
        }
        match self.write_staged(ino, &path, is_local_file, offset as u64, &data) {
            Ok(()) => {
                // A flush that ran while we waited may have consumed the
                // dirty flag — re-mark so release/flush enqueue this
                // tail for upload.
                if let Some(h) = self.handles.lock().unwrap().get_mut(&fh) {
                    h.dirty = true;
                }
                self.maybe_stream_upload(ino, fh, &path);
                reply.written(data.len() as u32);
            }
            Err(e) => {
                warn!("write {}: {}", path.display(), e);
                reply.error(libc::EIO);
            }
        }
    }

    /// Once a staging file grows past the stream threshold, ensure the
    /// engine has a streaming upload job for it — chunks then flow to
    /// pCloud while the file is still being written. No-op for small
    /// files and when a job already exists.
    fn maybe_stream_upload(&self, ino: u64, fh: u64, path: &Path) {
        let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        if size < FUSE_STREAM_THRESHOLD || self.engine.fuse_upload_active(path) {
            return;
        }
        let remote_fileid = self
            .handles
            .lock()
            .unwrap()
            .get(&fh)
            .and_then(|h| h.remote_fileid);
        let Ok((parent_fid, name, no_overwrite)) =
            self.resolve_upload_target(path, remote_fileid)
        else {
            return;
        };
        self.engine.ensure_fuse_stream(FuseUploadSpec {
            path: path.to_path_buf(),
            ino,
            parent_fid,
            name,
            remote_fileid,
            no_overwrite,
            size,
        });
    }
}

/// Truncate/extend a file at `path` to `len` bytes.
fn set_path_len(path: &Path, len: u64) -> std::io::Result<()> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?
        .set_len(len)
}

fn ts(unix: i64) -> SystemTime {
    if unix > 0 {
        UNIX_EPOCH + Duration::from_secs(unix as u64)
    } else {
        UNIX_EPOCH
    }
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn time_or_now_unix(t: &TimeOrNow) -> i64 {
    let st = match t {
        TimeOrNow::SpecificTime(s) => *s,
        TimeOrNow::Now => SystemTime::now(),
    };
    st.duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------
// FUSE ops
// ---------------------------------------------------------------------

impl Filesystem for PcloudFs {
    fn lookup(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEntry) {
        self.drain_fuse_done();
        match self.lookup_child(parent, name) {
            Some(ino) => match self.attr_for(ino) {
                Some(attr) => reply.entry(&TTL, &attr, 0),
                None => reply.error(libc::ENOENT),
            },
            None => reply.error(libc::ENOENT),
        }
    }

    fn getattr(&mut self, _req: &Request, ino: u64, reply: ReplyAttr) {
        self.drain_fuse_done();
        match self.attr_for(ino) {
            Some(attr) => reply.attr(&TTL, &attr),
            None => reply.error(libc::ENOENT),
        }
    }

    fn access(&mut self, _req: &Request, ino: u64, _mask: i32, reply: ReplyEmpty) {
        self.drain_fuse_done();
        // Single-user FUSE mount — existence is the only check we can do.
        if self.attr_for(ino).is_some() {
            reply.ok();
        } else {
            reply.error(libc::ENOENT);
        }
    }

    /// Apply a setattr and return the resulting attr, or an errno.
    /// Size changes on remote files can trigger a full download +
    /// staging copy — callers on the dispatch thread should defer.
    fn setattr(
        &mut self,
        _req: &Request,
        ino: u64,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        self.drain_fuse_done();
        // A size change on a remote file may download + copy the whole
        // file — defer to a helper thread so the mount stays responsive.
        // mtime/atime-only changes are cheap and stay on the dispatch
        // thread.
        if size.is_some() {
            let fs = self.clone();
            std::thread::spawn(move || match fs.do_setattr(ino, fh, size, mtime) {
                Ok(attr) => reply.attr(&TTL, &attr),
                Err(errno) => reply.error(errno),
            });
            return;
        }
        match self.do_setattr(ino, fh, size, mtime) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(errno) => reply.error(errno),
        }
    }

    fn readdir(
        &mut self,
        _req: &Request,
        ino: u64,
        _fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        self.drain_fuse_done();
        let mut entries: Vec<(u64, FileType, String)> = vec![
            (ino, FileType::Directory, ".".into()),
            (self.parent_ino(ino).unwrap_or(ROOT_INO), FileType::Directory, "..".into()),
        ];

        let parent_fid = match self.kind_of(ino) {
            Some(InoKind::Root) => Some(0),
            Some(InoKind::Folder(f)) => Some(f),
            _ => None,
        };
        let local_names: std::collections::HashSet<String> = self
            .local_children
            .lock()
            .unwrap()
            .get(&ino)
            .into_iter()
            .flatten()
            .map(|(_, name, _)| name.clone())
            .collect();
        if let Some(pfid) = parent_fid {
            if let Ok(rows) = self.db.with_conn(|c| {
                let mut st = c.prepare("SELECT id, name FROM folder WHERE parentfolderid=?1")?;
                let v: Vec<(u64, String)> = st
                    .query_map(rusqlite::params![pfid], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?
                    .flatten()
                    .collect();
                Ok(v)
            }) {
                for (fid, name) in rows {
                    if local_names.contains(&name) {
                        continue;
                    }
                    let cino = folder_ino(fid);
                    self.remember(cino, InoKind::Folder(fid));
                    entries.push((cino, FileType::Directory, name));
                }
            }
            if let Ok(rows) = self.db.with_conn(|c| {
                let mut st = c.prepare("SELECT id, name FROM file WHERE parentfolderid=?1")?;
                let v: Vec<(u64, String)> = st
                    .query_map(rusqlite::params![pfid], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?
                    .flatten()
                    .collect();
                Ok(v)
            }) {
                for (fid, name) in rows {
                    if local_names.contains(&name) {
                        continue;
                    }
                    let cino = self.remote_file_ino(fid);
                    self.remember(cino, InoKind::File(fid));
                    entries.push((cino, FileType::RegularFile, name));
                }
            }
        }

        {
            let locals = self.local_children.lock().unwrap();
            if let Some(kids) = locals.get(&ino) {
                for (cino, name, is_dir) in kids {
                    entries.push((
                        *cino,
                        if *is_dir {
                            FileType::Directory
                        } else {
                            FileType::RegularFile
                        },
                        name.clone(),
                    ));
                }
            }
        }

        for (i, (eino, kind, name)) in entries.into_iter().enumerate().skip(offset as usize) {
            if reply.add(eino, (i + 1) as i64, kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn create(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        self.drain_fuse_done();
        let name_str = name.to_string_lossy().to_string();
        let existing = self.lookup_child(parent, name);
        const O_TRUNC: i32 = 0o1000;
        if let Some(ino) = existing {
            // O_TRUNC on existing file: allow, mark dirty on open.
            if flags & O_TRUNC != 0 && matches!(self.kind_of(ino), Some(InoKind::File(_))) {
                // Fall through to open below via attr reply.
            } else {
                reply.error(libc::EEXIST);
                return;
            }
        }
        let parent_fid = match self.kind_of(parent) {
            Some(InoKind::Root) => 0,
            Some(InoKind::Folder(f)) => f,
            _ => {
                reply.error(libc::ENOENT);
                return;
            }
        };
        let ino = if let Some(eino) = existing {
            eino
        } else {
            let cache = self.tmp_path();
            if let Err(e) = std::fs::File::create(&cache) {
                warn!("create {}: {}", cache.display(), e);
                reply.error(libc::EIO);
                return;
            }
            let n = self.next_local_ino.fetch_add(1, Ordering::Relaxed);
            let ino = local_file_ino(n);
            self.local_objs.lock().unwrap().insert(
                ino,
                LocalObj::NewFile {
                    cache,
                    parent_folderid: parent_fid,
                    name: name_str.clone(),
                    size: 0,
                    mtime: now_unix(),
                },
            );
            self.remember(ino, InoKind::LocalFile);
            self.local_children
                .lock()
                .unwrap()
                .entry(parent)
                .or_default()
                .push((ino, name_str.clone(), false));
            ino
        };
        match self.attr_for(ino) {
            Some(attr) => {
                let fh = self.next_handle.fetch_add(1, Ordering::Relaxed);
                let path = match self.kind_of(ino) {
                    Some(InoKind::LocalFile) => match self
                        .local_objs
                        .lock()
                        .unwrap()
                        .get(&ino)
                    {
                        Some(LocalObj::NewFile { cache, .. }) => cache.clone(),
                        _ => {
                            reply.error(libc::ENOENT);
                            return;
                        }
                    },
                    Some(InoKind::File(fid)) => {
                        if flags & O_TRUNC != 0 {
                            // Truncating — don't pay for a full download.
                            let p = self.tmp_path();
                            match std::fs::File::create(&p) {
                                Ok(_) => p,
                                Err(e) => {
                                    warn!("create truncate tmp {}: {}", p.display(), e);
                                    reply.error(libc::EIO);
                                    return;
                                }
                            }
                        } else {
                            match self.ensure_cached(fid) {
                                Some(p) => p,
                                None => {
                                    reply.error(libc::EIO);
                                    return;
                                }
                            }
                        }
                    }
                    _ => {
                        reply.error(libc::EISDIR);
                        return;
                    }
                };
                if flags & O_TRUNC != 0 {
                    let _ = set_path_len(&path, 0);
                }
                let remote_fileid = match self.kind_of(ino) {
                    Some(InoKind::File(fid)) => Some(fid),
                    _ => None,
                };
                self.handles.lock().unwrap().insert(
                    fh,
                    Handle {
                        path,
                        remote_fileid,
                        dirty: existing.is_none() || flags & O_TRUNC != 0,
                        upload_error: None,
                        write_gate: Arc::new(std::sync::Mutex::new(())),
                    },
                );
                if existing.is_none() {
                    crate::fs_event!("CREATE", &name_str);
                }
                reply.created(&TTL, &attr, 0, fh, 0);
            }
            None => reply.error(libc::ENOENT),
        }
    }

    fn mkdir(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        self.drain_fuse_done();
        let name_str = name.to_string_lossy().to_string();
        if self.lookup_child(parent, name).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let parent_fid = match self.kind_of(parent) {
            Some(InoKind::Root) => 0,
            Some(InoKind::Folder(f)) => f,
            _ => {
                reply.error(libc::ENOENT);
                return;
            }
        };
        let fid = match self.create_remote_folder(parent_fid, &name_str) {
            Ok(fid) => fid,
            Err(e) => {
                warn!("create folder failed: {e}");
                reply.error(libc::EIO);
                return;
            }
        };
        let ino = folder_ino(fid);
        self.remember(ino, InoKind::Folder(fid));
        crate::fs_event!("MKDIR", &name_str);
        match self.attr_for(ino) {
            Some(attr) => reply.entry(&TTL, &attr, 0),
            None => reply.error(libc::ENOENT),
        }
    }

    /// Unlink `name` under `parent`; returns an errno on failure.
    /// Waits out in-flight uploads — callers on the dispatch thread
    /// should defer this to a helper thread.
    fn unlink(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.drain_fuse_done();
        let name = name.to_os_string();
        let fs = self.clone();
        std::thread::spawn(move || match fs.do_unlink(parent, &name) {
            Ok(()) => reply.ok(),
            Err(errno) => reply.error(errno),
        });
    }

    fn rmdir(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        self.drain_fuse_done();
        let name = name.to_os_string();
        let fs = self.clone();
        // deletefolder can block for seconds with the not-empty retries —
        // keep it off the dispatch thread like unlink/rename.
        std::thread::spawn(move || match fs.do_rmdir(parent, &name) {
            Ok(()) => reply.ok(),
            Err(errno) => reply.error(errno),
        });
    }

    /// Rename `name` under `parent` to `newname` under `newparent`;
    /// returns an errno on failure. Waits out in-flight uploads —
    /// callers on the dispatch thread should defer to a helper thread.
    fn rename(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        self.drain_fuse_done();
        let name = name.to_os_string();
        let newname = newname.to_os_string();
        let fs = self.clone();
        std::thread::spawn(move || match fs.do_rename(parent, &name, newparent, &newname, flags) {
            Ok(()) => reply.ok(),
            Err(errno) => reply.error(errno),
        });
    }

    /// Open a file and return its handle number, or an errno.
    /// Runs the (potentially slow) cache staging/download — callers on
    /// the FUSE dispatch thread should defer this to a helper thread.
    fn open(&mut self, _req: &Request, ino: u64, flags: i32, reply: ReplyOpen) {
        self.drain_fuse_done();
        // Opening a remote file may require a full download + staging
        // copy (hundreds of MB) — far too slow for the single dispatch
        // thread. The reply sender is Send + 'static, so a helper thread
        // does the work and replies when done.
        let fs = self.clone();
        std::thread::spawn(move || match fs.do_open(ino, flags) {
            Ok(fh) => reply.opened(fh, 0),
            Err(errno) => reply.error(errno),
        });
    }

    fn read(
        &mut self,
        _req: &Request,
        _ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        self.drain_fuse_done();
        let handles = self.handles.lock().unwrap();
        let Some(h) = handles.get(&fh) else {
            reply.error(libc::EBADF);
            return;
        };
        let mut f = match std::fs::File::open(&h.path) {
            Ok(f) => f,
            Err(_) => {
                reply.error(libc::EIO);
                return;
            }
        };
        if f.seek(SeekFrom::Start(offset as u64)).is_err() {
            reply.error(libc::EIO);
            return;
        }
        let mut buf = vec![0u8; size as usize];
        match f.read(&mut buf) {
            Ok(n) => {
                buf.truncate(n);
                reply.data(&buf);
            }
            Err(_) => reply.error(libc::EIO),
        }
    }

    fn write(
        &mut self,
        _req: &Request,
        ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        self.drain_fuse_done();
        debug!(
            "fuse write: ino={} fh={} offset={} len={}",
            ino,
            fh,
            offset,
            data.len()
        );
        let (path, is_local_file) = {
            let mut handles = self.handles.lock().unwrap();
            let Some(h) = handles.get_mut(&fh) else {
                reply.error(libc::EBADF);
                return;
            };
            if h.upload_error.is_some() {
                reply.error(libc::EIO);
                return;
            }
            h.dirty = true;
            (h.path.clone(), h.remote_fileid.is_none())
        };
        // Backpressure: once this file has more than HIGH_WATER bytes
        // staged but not yet uploaded, pace writes to the upload rate
        // so the file manager's progress reflects the real upload.
        let staged = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let pending = staged.saturating_sub(self.engine.fuse_uploaded_for(&path));
        if pending > FUSE_WRITE_HIGH_WATER {
            let fs = self.clone();
            let data = data.to_vec();
            std::thread::spawn(move || {
                fs.deferred_write(ino, fh, path, is_local_file, offset, data, reply);
            });
            return;
        }
        match self.write_staged(ino, &path, is_local_file, offset as u64, data) {
            Ok(()) => {
                if staged.saturating_add(data.len() as u64) > FUSE_STREAM_THRESHOLD {
                    self.maybe_stream_upload(ino, fh, &path);
                }
                reply.written(data.len() as u32);
            }
            Err(e) => {
                warn!("write {}: {}", path.display(), e);
                reply.error(libc::EIO);
            }
        }
    }

    fn flush(&mut self, _req: &Request, _ino: u64, fh: u64, _lock_owner: u64, reply: ReplyEmpty) {
        debug!("fuse flush: ino={} fh={}", _ino, fh);
        self.drain_fuse_done();
        // Queue the upload and return — close() is not a durability point.
        match self.enqueue_handle_upload(fh, _ino) {
            Ok(_) => reply.ok(),
            Err(e) => {
                warn!("flush upload failed: {e}");
                self.fail_handle(fh, &e);
                reply.error(libc::EIO);
            }
        }
    }

    fn fsync(
        &mut self,
        _req: &Request,
        _ino: u64,
        fh: u64,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        self.drain_fuse_done();
        {
            let handles = self.handles.lock().unwrap();
            if let Some(h) = handles.get(&fh) {
                if let Some(error) = &h.upload_error {
                    warn!("fsync upload failed: {error}");
                    reply.error(libc::EIO);
                    return;
                }
            }
        }
        // Dirty handle → queue and wait. Clean handle → an earlier flush
        // may still have an upload in flight for the same staging path;
        // attach a waiter so fsync stays a real durability point.
        let rx = match self.enqueue_handle_upload(fh, _ino) {
            Ok(Some(rx)) => Some(rx),
            Ok(None) => {
                // Clean handle — an earlier flush may still have an
                // upload in flight (possibly still streaming). Finalize
                // it so the session commits, then attach a waiter.
                let path = self
                    .handles
                    .lock()
                    .unwrap()
                    .get(&fh)
                    .map(|h| h.path.clone());
                path.and_then(|p| {
                    self.engine.fuse_request_finalize(&p);
                    self.engine.fuse_wait_for_path(&p)
                })
            }
            Err(e) => {
                warn!("fsync upload failed: {e}");
                self.fail_handle(fh, &e);
                reply.error(libc::EIO);
                return;
            }
        };
        if let Some(rx) = rx {
            // fsync must wait for the upload, but blocking the single FUSE
            // dispatch thread for a whole-file upload freezes every other
            // op (an 800 MiB file at ~4 MiB/s = minutes of "loading" in
            // the file manager). The reply sender is Send + 'static, so a
            // helper thread can wait and reply later while the dispatch
            // loop keeps serving requests. Upload errors still surface on
            // the handle via the fuse_done drain.
            std::thread::spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        warn!("fsync runtime failed: {e}");
                        reply.error(libc::EIO);
                        return;
                    }
                };
                match rt.block_on(rx) {
                    Ok(Ok(_)) => reply.ok(),
                    Ok(Err(e)) => {
                        warn!("fsync upload failed: {e}");
                        reply.error(libc::EIO);
                    }
                    Err(_) => reply.error(libc::EIO),
                }
            });
            return;
        }
        reply.ok();
    }

    fn release(
        &mut self,
        _req: &Request,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        self.drain_fuse_done();
        let handle = self.handles.lock().unwrap().remove(&fh);
        debug!("fuse release: ino={} fh={} dirty={:?}", _ino, fh, handle.as_ref().map(|h| h.dirty));
        if let Some(h) = handle {
            if h.dirty {
                // Queue the upload — the engine uploads asynchronously.
                // The staging file stays until the upload finishes (see
                // fuse_upload_active below); failures surface via
                // upload_error on sibling handles and the fuse_done drain.
                if let Err(e) = self.enqueue_upload_path(&h.path, h.remote_fileid, _ino) {
                    warn!("release upload failed: {e}");
                    self.cleanup_staging(&h.path);
                    reply.error(libc::EIO);
                    return;
                }
            }
            // The staging tmp is redundant once the handle is gone and no
            // upload is reading it. While an upload is queued/running the
            // engine still needs the file — drain_fuse_done cleans up
            // after completion.
            if !self.engine.fuse_upload_active(&h.path) {
                self.cleanup_staging(&h.path);
            }
        }
        reply.ok();
    }

    fn opendir(&mut self, _req: &Request, ino: u64, _flags: i32, reply: ReplyOpen) {
        if !ino_is_dir(ino) {
            reply.error(libc::ENOTDIR);
            return;
        }
        let fh = self.next_handle.fetch_add(1, Ordering::Relaxed);
        reply.opened(fh, 0);
    }

    fn releasedir(
        &mut self,
        _req: &Request,
        _ino: u64,
        _fh: u64,
        _flags: i32,
        reply: ReplyEmpty,
    ) {
        reply.ok();
    }

    fn statfs(&mut self, _req: &Request, _ino: u64, reply: ReplyStatfs) {
        // Report real account quota when known (persisted by the engine's
        // quota refresh); fall back to generous values otherwise.
        let (_used, total, free) = self.db.quota_info();
        if total > 0 {
            let bs = u64::from(BLKSIZE);
            reply.statfs(
                total.div_ceil(bs),
                free.div_ceil(bs),
                free.div_ceil(bs),
                u64::MAX,
                u64::MAX,
                BLKSIZE,
                255,
                BLKSIZE,
            );
        } else {
            reply.statfs(
                u64::MAX / 512,
                u64::MAX / 512,
                u64::MAX / 512,
                u64::MAX,
                u64::MAX,
                BLKSIZE,
                255,
                BLKSIZE,
            );
        }
    }

    fn listxattr(&mut self, _req: &Request, _ino: u64, size: u32, reply: ReplyXattr) {
        // size==0 → report list size; size>0 → caller gave a buffer, send data.
        if size == 0 {
            reply.size(0);
        } else {
            reply.data(&[]);
        }
    }

    fn getxattr(
        &mut self,
        _req: &Request,
        _ino: u64,
        _name: &OsStr,
        _size: u32,
        reply: ReplyXattr,
    ) {
        reply.error(libc::ENODATA);
    }
}

/// Mount the filesystem at `mountpoint`. Blocks until unmounted.
pub fn mount(
    mountpoint: &Path,
    engine: Arc<Engine>,
    db: Arc<Db>,
    opts: Vec<String>,
) -> anyhow::Result<()> {
    let fs = PcloudFs::new(engine, db);
    let mut options: Vec<MountOption> = Vec::new();
    for o in opts {
        match o.as_str() {
            "ro" => options.push(MountOption::RO),
            "rw" => options.push(MountOption::RW),
            "nosuid" => options.push(MountOption::NoSuid),
            "suid" => options.push(MountOption::Suid),
            "nodev" => options.push(MountOption::NoDev),
            "dev" => options.push(MountOption::Dev),
            "noexec" => options.push(MountOption::NoExec),
            "exec" => options.push(MountOption::Exec),
            "noatime" => options.push(MountOption::NoAtime),
            "atime" => options.push(MountOption::Atime),
            "allow_other" => options.push(MountOption::AllowOther),
            "allow_root" => options.push(MountOption::AllowRoot),
            "default_permissions" => options.push(MountOption::DefaultPermissions),
            "auto_unmount" => options.push(MountOption::AutoUnmount),
            _ => {
                if let Some((k, v)) = o.split_once('=') {
                    options.push(MountOption::FSName(format!("{}_{}", k, v)));
                }
            }
        }
    }
    if options.is_empty() {
        options = vec![
            MountOption::RW,
            MountOption::NoSuid,
            MountOption::NoDev,
            MountOption::AutoUnmount,
        ];
    }
    fuser::mount2(fs, mountpoint, &options)?;
    Ok(())
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod mock_api;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::Metadata;
    use crate::settings::Config;
    use crate::sync::engine::Engine;
    use crate::sync::remote::upsert_metadata;
    use std::sync::Arc;

    fn tempdir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "pcloudrs-fs-test-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn make_fs() -> (PcloudFs, Arc<Db>, PathBuf) {
        let dir = tempdir("fs");
        let db = Arc::new(Db::open(&dir.join("data.db")).unwrap());
        let engine = Arc::new(Engine::new(
            Config::default(),
            db.clone(),
            Arc::new(crate::settings::Flags::default()),
        ));
        (PcloudFs::with_cache_root(engine, db.clone(), dir.join("cache")), db, dir)
    }

    fn md_file(parent: u64, name: &str, fid: u64, size: u64) -> Metadata {
        Metadata {
            fileid: Some(fid),
            parentfolderid: Some(parent),
            name: Some(name.to_string()),
            isfolder: Some(false),
            size: Some(size),
            hash: Some(u64::MAX), // exercise the >i64::MAX path
            created: Some(1000),
            modified: Some(2000),
            ..Default::default()
        }
    }

    fn md_folder(parent: u64, name: &str, fid: u64) -> Metadata {
        Metadata {
            folderid: Some(fid),
            parentfolderid: Some(parent),
            name: Some(name.to_string()),
            isfolder: Some(true),
            created: Some(1000),
            modified: Some(2000),
            ..Default::default()
        }
    }

    #[test]
    fn lookup_finds_db_file_and_folder() {
        let (fs, db, _dir) = make_fs();
        upsert_metadata(&db, &md_folder(0, "docs", 42)).unwrap();
        upsert_metadata(&db, &md_file(42, "a.txt", 777, 1234)).unwrap();
        upsert_metadata(&db, &md_file(0, "root.txt", 888, 5)).unwrap();

        // Root children.
        let ino = fs.lookup_child(ROOT_INO, OsStr::new("root.txt")).unwrap();
        assert_eq!(ino, file_ino(888));
        assert!(matches!(fs.kind_of(ino), Some(InoKind::File(888))));

        // Folder child.
        let fino = fs.lookup_child(ROOT_INO, OsStr::new("docs")).unwrap();
        assert_eq!(fino, folder_ino(42));
        let fino2 = fs.lookup_child(fino, OsStr::new("a.txt")).unwrap();
        assert_eq!(fino2, file_ino(777));

        // Missing name -> None.
        assert!(fs.lookup_child(ROOT_INO, OsStr::new("nope")).is_none());
        // Dot entries.
        assert_eq!(fs.lookup_child(ROOT_INO, OsStr::new(".")).unwrap(), ROOT_INO);
    }

    #[test]
    fn local_file_lifecycle_promote() {
        let (fs, db, dir) = make_fs();
        // Remote row that the local file will become.
        upsert_metadata(&db, &md_file(0, "new.txt", 999, 11)).unwrap();

        // Simulate create(): local obj + child entry + ino_map.
        let cache = dir.join("cache-new");
        std::fs::write(&cache, b"hello world").unwrap();
        let lino = local_file_ino(1);
        fs.local_objs.lock().unwrap().insert(
            lino,
            LocalObj::NewFile {
                cache: cache.clone(),
                parent_folderid: 0,
                name: "new.txt".into(),
                size: 11,
                mtime: 1,
            },
        );
        fs.remember(lino, InoKind::LocalFile);
        fs.local_children
            .lock()
            .unwrap()
            .entry(ROOT_INO)
            .or_default()
            .push((lino, "new.txt".into(), false));

        // Local entry shadows remote until promoted.
        assert_eq!(fs.lookup_child(ROOT_INO, OsStr::new("new.txt")).unwrap(), lino);
        assert_eq!(fs.parent_ino(lino), Some(ROOT_INO));

        fs.promote_local(&cache, None, 999);

        // The inode returned to the kernel remains valid after promotion.
        assert!(fs.local_objs.lock().unwrap().is_empty());
        assert_eq!(fs.lookup_child(ROOT_INO, OsStr::new("new.txt")).unwrap(), lino);
        assert!(matches!(fs.kind_of(lino), Some(InoKind::File(999))));
        assert_eq!(fs.attr_for(lino).unwrap().size, 11);
    }

    #[test]
    fn staged_file_is_published_without_overwriting() {
        use super::mock_api::{MockResponse, MockServer};
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let server = rt.block_on(MockServer::spawn(Arc::new(|req| {
            let md = match req.endpoint.as_str() {
                "/createfolder" => serde_json::json!({
                    "folderid": 42, "parentfolderid": 0, "name": "stage",
                    "isfolder": true, "modified": 100
                }),
                "/upload_create" => {
                    return MockResponse::ok_json(&serde_json::json!({"uploadid": 555}))
                }
                "/upload_write" => return MockResponse::ok_json(&serde_json::json!({})),
                "/upload_save" => {
                    assert_eq!(req.q("renameifexists"), Some("1"));
                    if req.q("name") == Some("bad") {
                        return MockResponse::ok_json(&serde_json::json!({"result": 2008, "error": "quota"}));
                    }
                    return MockResponse::ok_json(&serde_json::json!({"metadata": [{
                        "fileid": 100, "parentfolderid": 42, "name": "item",
                        "isfolder": false, "size": 5, "modified": 100
                    }]}));
                }
                "/copyfile" => {
                    assert_eq!(req.q("noover"), Some("1"));
                    assert_eq!(req.q("toname"), Some("result"));
                    if req.q("tofolderid") == Some("99") {
                        return MockResponse::ok_json(&serde_json::json!({"result": 2004, "error": "exists"}));
                    }
                    serde_json::json!({
                        "fileid": 101, "parentfolderid": 0, "name": "result",
                        "isfolder": false, "size": 5, "modified": 100
                    })
                }
                "/deletefile" => return MockResponse::ok_json(&serde_json::json!({})),
                _ => panic!("unexpected endpoint {}", req.endpoint),
            };
            MockResponse::ok_json(&serde_json::json!({"metadata": md}))
        })));
        let (fs, _db, dir) = make_fs();
        *fs.engine.client_slot().try_write().unwrap() =
            Some(crate::api::Client::with_auth(&format!("http://{}", server.addr), "test").unwrap());
        let folder = fs.create_remote_folder(0, "stage").unwrap();
        assert_eq!(folder, 42);
        let parent = folder_ino(folder);
        fs.remember(parent, InoKind::Folder(folder));
        let cache = dir.join("item");
        std::fs::write(&cache, b"hello").unwrap();
        let ino = local_file_ino(1);
        fs.local_objs.lock().unwrap().insert(ino, LocalObj::NewFile {
            cache: cache.clone(), parent_folderid: folder, name: "item".into(), size: 5, mtime: 100,
        });
        fs.remember(ino, InoKind::LocalFile);
        fs.local_children.lock().unwrap().entry(parent).or_default().push((ino, "item".into(), false));
        let engine = fs.engine.clone();
        let rx = fs.enqueue_upload_path(&cache, None, ino).unwrap();
        let res = rt.block_on(async {
            engine.run_fuse_upload(cache.clone()).await;
            rx.await
        });
        assert!(matches!(res, Ok(Ok(100))));
        fs.drain_fuse_done();
        assert!(matches!(fs.kind_of(ino), Some(InoKind::File(100))));
        assert_eq!(fs.lookup_child(parent, OsStr::new("item")), Some(ino));
        assert!(fs.rename_remote(InoKind::File(100), "result", 99, true).is_err());
        assert!(fs.file_row(100).is_some());
        assert!(!server.seen().iter().any(|r| r.endpoint == "/deletefile"));
        fs.rename_remote(InoKind::File(100), "result", 0, true).unwrap();
        assert!(matches!(fs.kind_of(ino), Some(InoKind::File(101))));
        assert_eq!(fs.attr_for(ino).unwrap().size, 5);
        assert!(fs.file_row(100).is_none());
        assert_eq!(fs.file_row(101).unwrap().1, "result");
        assert_eq!(std::fs::read(fs.cache_path_for(101)).unwrap(), b"hello");

        let failed_cache = dir.join("bad");
        std::fs::write(&failed_cache, b"hello").unwrap();
        let failed_ino = local_file_ino(2);
        fs.local_objs.lock().unwrap().insert(failed_ino, LocalObj::NewFile {
            cache: failed_cache.clone(), parent_folderid: folder, name: "bad".into(), size: 5, mtime: 100,
        });
        let bad_path = dir.join("bad");
        fs.handles.lock().unwrap().insert(7, Handle {
            path: bad_path.clone(), remote_fileid: None, dirty: true, upload_error: None,
            write_gate: Arc::new(std::sync::Mutex::new(())),
        });
        let rx = fs.enqueue_upload_path(&bad_path, None, failed_ino).unwrap();
        let res = rt.block_on(async {
            engine.run_fuse_upload(bad_path.clone()).await;
            rx.await
        });
        assert!(matches!(res, Ok(Err(_))));
        fs.drain_fuse_done();
        assert!(fs.handles.lock().unwrap().get(&7).unwrap().upload_error.is_some());
        assert!(fs.local_objs.lock().unwrap().contains_key(&failed_ino));
        assert_eq!(server.seen().iter().filter(|r| r.endpoint == "/upload_save" && r.q("name") == Some("bad")).count(), 1);
    }

    #[test]
    fn take_dirty_semantics() {
        let (fs, _db, dir) = make_fs();
        let p = dir.join("f");
        std::fs::write(&p, b"x").unwrap();
        fs.handles.lock().unwrap().insert(
            7,
            Handle { path: p.clone(), remote_fileid: None, dirty: true, upload_error: None,
                write_gate: Arc::new(std::sync::Mutex::new(())) },
        );
        fs.handles.lock().unwrap().insert(
            8,
            Handle { path: p.clone(), remote_fileid: Some(5), dirty: false, upload_error: None,
                write_gate: Arc::new(std::sync::Mutex::new(())) },
        );
        let (path, fid) = fs.take_dirty(7).unwrap();
        assert_eq!(path, p);
        assert_eq!(fid, None);
        assert!(fs.take_dirty(7).is_none()); // consumed
        assert!(fs.take_dirty(8).is_none()); // never dirty
        assert!(fs.take_dirty(99).is_none()); // unknown fh
    }

    #[test]
    fn attr_for_reports_size_and_type() {
        let (fs, db, _dir) = make_fs();
        upsert_metadata(&db, &md_file(0, "sized.bin", 500, 4096)).unwrap();
        upsert_metadata(&db, &md_folder(0, "d", 501)).unwrap();

        let fino = fs.lookup_child(ROOT_INO, OsStr::new("sized.bin")).unwrap();
        let a = fs.attr_for(fino).unwrap();
        assert_eq!(a.size, 4096);
        assert_eq!(a.kind, FileType::RegularFile);

        let dino = fs.lookup_child(ROOT_INO, OsStr::new("d")).unwrap();
        let a = fs.attr_for(dino).unwrap();
        assert_eq!(a.kind, FileType::Directory);
        assert_eq!(fs.parent_ino(dino), Some(ROOT_INO));
    }

    #[test]
    fn folder_shadows_file_on_name_collision() {
        let (fs, db, _dir) = make_fs();
        upsert_metadata(&db, &md_folder(0, "same", 600)).unwrap();
        upsert_metadata(&db, &md_file(0, "same", 601, 1)).unwrap();
        // want_dir is checked first -> folder wins.
        let ino = fs.lookup_child(ROOT_INO, OsStr::new("same")).unwrap();
        assert_eq!(ino, folder_ino(600));
    }

    #[test]
    fn lookup_child_stress() {
        let (fs, db, _dir) = make_fs();
        const N: u64 = 2000;
        for i in 0..N {
            upsert_metadata(&db, &md_file(0, &format!("f{}.dat", i), 10_000 + i, i)).unwrap();
        }
        let t = std::time::Instant::now();
        for i in 0..N {
            let ino = fs
                .lookup_child(ROOT_INO, OsStr::new(&format!("f{}.dat", i)))
                .unwrap_or_else(|| panic!("missing f{}", i));
            assert_eq!(ino, file_ino(10_000 + i));
        }
        // 2000 sqlite lookups should be fast; generous bound for slow CI.
        assert!(t.elapsed().as_secs() < 10, "lookup stress too slow: {:?}", t.elapsed());
    }
}
