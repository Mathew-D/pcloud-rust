//! FUSE filesystem exposing the pCloud remote tree, read-write.
//!
//! - Metadata is served from the SQLite cache DB (kept fresh by diff polling).
//! - File content is cached under `~/.pcloud/Cache/fs/`:
//!   remote files download on first read-open; writes go to a temp file and
//!   upload on flush/release.
//! - Inode space: bit63 = remote file, bit62 = remote folder,
//!   bit61 = local file, bit60 = local dir; low bits = remote id or counter.

use std::collections::HashMap;
use std::ffi::OsStr;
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
use crate::sync::engine::Engine;
use crate::{debug, info, warn};

const TTL: Duration = Duration::from_secs(30);
const BLKSIZE: u32 = 4096;
const ROOT_INO: u64 = 1;

const FILE_BIT: u64 = 1 << 63;
const FOLDER_BIT: u64 = 1 << 62;
const LOCAL_FILE_BIT: u64 = 1 << 61;
const LOCAL_DIR_BIT: u64 = 1 << 60;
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
fn local_dir_ino(n: u64) -> u64 {
    LOCAL_DIR_BIT | LOCAL_INO_BASE | n
}
fn ino_is_dir(ino: u64) -> bool {
    ino == ROOT_INO || ino & (FOLDER_BIT | LOCAL_DIR_BIT) != 0
}

#[derive(Clone, Copy)]
enum InoKind {
    Root,
    Folder(u64),
    File(u64),
    LocalFile,
    LocalDir,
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
    NewDir {
        parent_folderid: u64,
        name: String,
    },
}

struct Handle {
    path: PathBuf,
    remote_fileid: Option<u64>,
    dirty: bool,
}

pub struct PcloudFs {
    engine: Arc<Engine>,
    db: Arc<Db>,
    cache_root: PathBuf,
    ino_map: Mutex<HashMap<u64, InoKind>>,
    local_objs: Mutex<HashMap<u64, LocalObj>>,
    local_children: Mutex<HashMap<u64, Vec<(u64, String, bool)>>>,
    handles: Mutex<HashMap<u64, Handle>>,
    next_local_ino: AtomicU64,
    next_handle: AtomicU64,
}

impl PcloudFs {
    pub fn new(engine: Arc<Engine>, db: Arc<Db>) -> Self {
        let cache_root = crate::paths::cache_dir()
            .map(|d| d.join("fs"))
            .unwrap_or_else(|| PathBuf::from("/tmp/pcloudrs-cache"));
        let _ = std::fs::create_dir_all(cache_root.join("files"));
        let _ = std::fs::create_dir_all(cache_root.join("tmp"));
        let mut ino_map = HashMap::new();
        ino_map.insert(ROOT_INO, InoKind::Root);
        Self {
            engine,
            db,
            cache_root,
            ino_map: Mutex::new(ino_map),
            local_objs: Mutex::new(HashMap::new()),
            local_children: Mutex::new(HashMap::new()),
            handles: Mutex::new(HashMap::new()),
            next_local_ino: AtomicU64::new(1),
            next_handle: AtomicU64::new(1),
        }
    }

    fn kind_of(&self, ino: u64) -> Option<InoKind> {
        self.ino_map.lock().unwrap().get(&ino).copied()
    }

    fn remember(&self, ino: u64, kind: InoKind) {
        self.ino_map.lock().unwrap().insert(ino, kind);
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
                if let Some((_, _, size, mt)) = self.file_row(fid) {
                    attr.size = size.max(0) as u64;
                    attr.blocks = attr.size.div_ceil(512);
                    attr.mtime = ts(mt);
                    attr.atime = attr.mtime;
                    attr.ctime = attr.mtime;
                }
            }
            InoKind::LocalDir => {
                attr.size = 4096;
                attr.blocks = 8;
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
            let ino = file_ino(fid);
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
            InoKind::LocalDir | InoKind::LocalFile => {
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
    fn ensure_cached(&self, fileid: u64) -> Option<PathBuf> {
        let path = self.cache_path_for(fileid);
        if path.exists() {
            return Some(path);
        }
        let client = self
            .engine
            .client_slot()
            .try_read()
            .ok()?
            .as_ref()
            .cloned()?;
        let dest = path.clone();
        let tmp = dest.with_extension("part");
        let dest2 = dest.clone();
        let res = std::thread::spawn(move || -> Option<()> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .ok()?;
            rt.block_on(async {
                let f = tokio::fs::File::create(&tmp).await.ok()?;
                let writer = tokio::io::BufWriter::new(f);
                client.download_to(fileid, writer).await.ok()?;
                tokio::fs::rename(&tmp, &dest2).await.ok()?;
                Some(())
            })
        })
        .join()
        .ok()??;
        let _ = res;
        debug!("cached remote file {}", fileid);
        Some(dest)
    }

    /// Run an async upload on a private current-thread runtime.
    fn upload_blocking(&self, path: &Path, remote_fileid: Option<u64>) {
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(e) => {
                warn!("upload runtime: {}", e);
                return;
            }
        };
        rt.block_on(self.upload_cache(path, remote_fileid));
    }

    /// Upload `path` to pCloud and update the DB.
    async fn upload_cache(&self, path: &Path, remote_fileid: Option<u64>) {
        // Resolve target folder + name.
        let (parent_fid, name) = if let Some(fid) = remote_fileid {
            match self.file_row(fid) {
                Some((p, n, _, _)) => (p, n),
                None => return,
            }
        } else {
            let mut found = None;
            {
                let objs = self.local_objs.lock().unwrap();
                for obj in objs.values() {
                    if let LocalObj::NewFile {
                        cache,
                        parent_folderid,
                        name,
                        ..
                    } = obj
                    {
                        if cache == path {
                            found = Some((*parent_folderid, name.clone()));
                            break;
                        }
                    }
                }
            }
            match found {
                Some(v) => v,
                None => return,
            }
        };
        let data = match std::fs::read(path) {
            Ok(d) => d,
            Err(e) => {
                warn!("upload read {}: {}", path.display(), e);
                return;
            }
        };
        let mtime = std::fs::metadata(path).ok().and_then(|m| {
            use std::os::unix::fs::MetadataExt;
            Some(m.mtime())
        });
        let client = match self
            .engine
            .client_slot()
            .try_read()
            .ok()
            .and_then(|g| g.as_ref().cloned())
        {
            Some(c) => c,
            None => {
                warn!("upload: no api client");
                return;
            }
        };
        if let Some(old_fid) = remote_fileid {
            // pCloud API has no in-place content update: delete + re-upload.
            let _ = client.delete_file(old_fid).await;
            let _ = self.db.execute("DELETE FROM file WHERE id=?1", &[&old_fid]);
        }
        info!(
            "upload_cache: path={} parent_fid={} name={:?} bytes={}",
            path.display(),
            parent_fid,
            name,
            data.len()
        );
        match client
            .upload_file(parent_fid, &name, data, mtime, mtime)
            .await
        {
            Ok(md) => {
                info!("upload_cache ok: size={:?}", md.size);
                if let Err(e) = crate::sync::remote::upsert_metadata(&self.db, &md) {
                    warn!("upsert_metadata failed: {}", e);
                }
                self.promote_local(path);
            }
            Err(e) => warn!("upload {} failed: {}", path.display(), e),
        }
    }

    /// After a local file uploads successfully, drop its pending markers so
    /// the next lookup resolves via the DB.
    fn promote_local(&self, cache_path: &Path) {
        let mut victim = None;
        {
            let mut objs = self.local_objs.lock().unwrap();
            for (ino, obj) in objs.iter() {
                if let LocalObj::NewFile { cache, .. } = obj {
                    if cache == cache_path {
                        victim = Some(*ino);
                        break;
                    }
                }
            }
            if let Some(ino) = victim {
                objs.remove(&ino);
            }
        }
        if let Some(ino) = victim {
            if let Some(p) = self.parent_ino(ino) {
                self.local_children
                    .lock()
                    .unwrap()
                    .entry(p)
                    .or_default()
                    .retain(|(i, _, _)| *i != ino);
            }
            self.ino_map.lock().unwrap().remove(&ino);
        }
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
}

/// Truncate/extend a file at `path` to `len` bytes.
fn set_path_len(path: &Path, len: u64) -> std::io::Result<()> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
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

// ---------------------------------------------------------------------
// FUSE ops
// ---------------------------------------------------------------------

impl Filesystem for PcloudFs {
    fn lookup(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEntry) {
        match self.lookup_child(parent, name) {
            Some(ino) => match self.attr_for(ino) {
                Some(attr) => reply.entry(&TTL, &attr, 0),
                None => reply.error(libc::ENOENT),
            },
            None => reply.error(libc::ENOENT),
        }
    }

    fn getattr(&mut self, _req: &Request, ino: u64, reply: ReplyAttr) {
        match self.attr_for(ino) {
            Some(attr) => reply.attr(&TTL, &attr),
            None => reply.error(libc::ENOENT),
        }
    }

    fn setattr(
        &mut self,
        _req: &Request,
        ino: u64,
        _mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        _mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        if let Some(new_size) = size {
            // Prefer open handle.
            let mut handled = false;
            {
                let mut handles = self.handles.lock().unwrap();
                if let Some(h) = handles.get_mut(&fh.unwrap_or(0)) {
                    let _ = std::fs::OpenOptions::new()
                        .write(true)
                        .open(&h.path)
                        .and_then(|f| f.set_len(new_size));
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
                            let _ = set_path_len(cache.as_path(), new_size);
                            self.upload_blocking(&cache, Some(fid));
                        }
                    }
                    _ => {}
                }
            }
        }
        match self.attr_for(ino) {
            Some(attr) => reply.attr(&TTL, &attr),
            None => reply.error(libc::ENOENT),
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
        let mut entries: Vec<(u64, FileType, String)> = vec![
            (ino, FileType::Directory, ".".into()),
            (self.parent_ino(ino).unwrap_or(ROOT_INO), FileType::Directory, "..".into()),
        ];

        let parent_fid = match self.kind_of(ino) {
            Some(InoKind::Root) => Some(0),
            Some(InoKind::Folder(f)) => Some(f),
            _ => None,
        };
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
                    let cino = file_ino(fid);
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
                .push((ino, name_str, false));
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
                    Some(InoKind::File(fid)) => match self.ensure_cached(fid) {
                        Some(p) => p,
                        None => {
                            reply.error(libc::EIO);
                            return;
                        }
                    },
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
                        dirty: flags & O_TRUNC != 0,
                    },
                );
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
        let n = self.next_local_ino.fetch_add(1, Ordering::Relaxed);
        let ino = local_dir_ino(n);
        self.local_objs.lock().unwrap().insert(
            ino,
            LocalObj::NewDir {
                parent_folderid: parent_fid,
                name: name_str.clone(),
            },
        );
        self.remember(ino, InoKind::LocalDir);
        self.local_children
            .lock()
            .unwrap()
            .entry(parent)
            .or_default()
            .push((ino, name_str, true));
        match self.attr_for(ino) {
            Some(attr) => reply.entry(&TTL, &attr, 0),
            None => reply.error(libc::ENOENT),
        }
    }

    fn unlink(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let Some(child) = self.lookup_child(parent, name) else {
            reply.error(libc::ENOENT);
            return;
        };
        match self.kind_of(child) {
            Some(InoKind::File(fid)) => {
                let client = self
                    .engine
                    .client_slot()
                    .try_read()
                    .ok()
                    .and_then(|g| g.as_ref().cloned());
                if let Some(client) = client {
                    std::thread::spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let _ = rt.block_on(client.delete_file(fid));
                    });
                }
                let _ = self.db.execute("DELETE FROM file WHERE id=?1", &[&fid]);
                let _ = std::fs::remove_file(self.cache_path_for(fid));
            }
            Some(InoKind::LocalFile) => {
                if let Some(LocalObj::NewFile { cache, .. }) =
                    self.local_objs.lock().unwrap().remove(&child)
                {
                    let _ = std::fs::remove_file(cache);
                }
            }
            _ => {
                reply.error(libc::EPERM);
                return;
            }
        }
        self.local_children
            .lock()
            .unwrap()
            .entry(parent)
            .or_default()
            .retain(|(i, _, _)| *i != child);
        self.ino_map.lock().unwrap().remove(&child);
        reply.ok();
    }

    fn rmdir(&mut self, _req: &Request, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let Some(child) = self.lookup_child(parent, name) else {
            reply.error(libc::ENOENT);
            return;
        };
        match self.kind_of(child) {
            Some(InoKind::Folder(fid)) => {
                // Promote pending local dir first if any children are local.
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
                    reply.error(libc::ENOTEMPTY);
                    return;
                }
                let client = self
                    .engine
                    .client_slot()
                    .try_read()
                    .ok()
                    .and_then(|g| g.as_ref().cloned());
                if let Some(client) = client {
                    std::thread::spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let _ = rt.block_on(client.delete_folder(fid, false));
                    });
                }
                let _ = self.db.execute("DELETE FROM folder WHERE id=?1", &[&fid]);
            }
            Some(InoKind::LocalDir) => {
                let has_kids = self
                    .local_children
                    .lock()
                    .unwrap()
                    .get(&child)
                    .map(|v| !v.is_empty())
                    .unwrap_or(false);
                if has_kids {
                    reply.error(libc::ENOTEMPTY);
                    return;
                }
                self.local_objs.lock().unwrap().remove(&child);
            }
            _ => {
                reply.error(libc::ENOTDIR);
                return;
            }
        }
        self.local_children
            .lock()
            .unwrap()
            .entry(parent)
            .or_default()
            .retain(|(i, _, _)| *i != child);
        self.ino_map.lock().unwrap().remove(&child);
        reply.ok();
    }

    fn rename(
        &mut self,
        _req: &Request,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        _flags: u32,
        reply: ReplyEmpty,
    ) {
        let Some(child) = self.lookup_child(parent, name) else {
            reply.error(libc::ENOENT);
            return;
        };
        let new_name = newname.to_string_lossy().to_string();
        if self.lookup_child(newparent, newname).is_some() {
            reply.error(libc::EEXIST);
            return;
        }
        let new_parent_fid = match self.kind_of(newparent) {
            Some(InoKind::Root) => 0,
            Some(InoKind::Folder(f)) => f,
            _ => {
                reply.error(libc::ENOENT);
                return;
            }
        };
        let is_dir = ino_is_dir(child);
        match self.kind_of(child) {
            Some(InoKind::File(fid)) => {
                let client = self
                    .engine
                    .client_slot()
                    .try_read()
                    .ok()
                    .and_then(|g| g.as_ref().cloned());
                if let Some(client) = client {
                    let nn = new_name.clone();
                    std::thread::spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let _ = rt.block_on(client.rename_file(fid, &nn, Some(new_parent_fid)));
                    });
                }
                let _ = self.db.execute(
                    "UPDATE file SET name=?1, parentfolderid=?2 WHERE id=?3",
                    rusqlite::params![new_name, new_parent_fid, fid],
                );
            }
            Some(InoKind::Folder(fid)) => {
                let client = self
                    .engine
                    .client_slot()
                    .try_read()
                    .ok()
                    .and_then(|g| g.as_ref().cloned());
                if let Some(client) = client {
                    let nn = new_name.clone();
                    std::thread::spawn(move || {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let _ = rt.block_on(client.rename_folder(fid, &nn, Some(new_parent_fid)));
                    });
                }
                let _ = self.db.execute(
                    "UPDATE folder SET name=?1, parentfolderid=?2 WHERE id=?3",
                    rusqlite::params![new_name, new_parent_fid, fid],
                );
            }
            Some(InoKind::LocalFile) | Some(InoKind::LocalDir) => {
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
                        LocalObj::NewDir {
                            name,
                            parent_folderid,
                        } => {
                            *name = new_name.clone();
                            *parent_folderid = new_parent_fid;
                        }
                    }
                }
            }
            _ => {
                reply.error(libc::EXDEV);
                return;
            }
        }
        self.local_children
            .lock()
            .unwrap()
            .entry(parent)
            .or_default()
            .retain(|(i, _, _)| *i != child);
        self.local_children
            .lock()
            .unwrap()
            .entry(newparent)
            .or_default()
            .push((child, new_name, is_dir));
        reply.ok();
    }

    fn open(&mut self, _req: &Request, ino: u64, flags: i32, reply: ReplyOpen) {
        const O_TRUNC: i32 = 0o1000;
        let write = flags & 0b11 != 0; // O_WRONLY|O_RDWR low bits
        let trunc = flags & O_TRUNC != 0;

        if ino_is_dir(ino) {
            reply.error(libc::EISDIR);
            return;
        }
        let kind = match self.kind_of(ino) {
            Some(k) => k,
            None => {
                reply.error(libc::ENOENT);
                return;
            }
        };
        let (path, remote_fileid) = match kind {
            InoKind::File(fid) => {
                let cache = match self.ensure_cached(fid) {
                    Some(p) => p,
                    None => {
                        reply.error(libc::EIO);
                        return;
                    }
                };
                (cache, Some(fid))
            }
            InoKind::LocalFile => {
                let cache = match self.local_objs.lock().unwrap().get(&ino) {
                    Some(LocalObj::NewFile { cache, .. }) => cache.clone(),
                    _ => {
                        reply.error(libc::ENOENT);
                        return;
                    }
                };
                (cache, None)
            }
            _ => {
                reply.error(libc::ENOENT);
                return;
            }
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
                .open(&path)
            {
                warn!("open {}: {}", path.display(), e);
                reply.error(libc::EIO);
                return;
            }
        }
        let fh = self.next_handle.fetch_add(1, Ordering::Relaxed);
        self.handles.lock().unwrap().insert(
            fh,
            Handle {
                path,
                remote_fileid,
                dirty: write && trunc,
            },
        );
        reply.opened(fh, 0);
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
            h.dirty = true;
            (h.path.clone(), h.remote_fileid.is_none())
        };
        let mut f = match std::fs::OpenOptions::new().write(true).open(&path) {
            Ok(f) => f,
            Err(e) => {
                warn!("write open {}: {}", path.display(), e);
                reply.error(libc::EIO);
                return;
            }
        };
        if f.seek(SeekFrom::Start(offset as u64)).is_err() || f.write_all(data).is_err() {
            reply.error(libc::EIO);
            return;
        }
        if is_local_file {
            let new_size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            if let Some(LocalObj::NewFile { size, mtime, .. }) =
                self.local_objs.lock().unwrap().get_mut(&ino)
            {
                *size = new_size;
                *mtime = now_unix();
            }
        }
        reply.written(data.len() as u32);
    }

    fn flush(&mut self, _req: &Request, _ino: u64, fh: u64, _lock_owner: u64, reply: ReplyEmpty) {
        // flush() fires on every close() of a file description and can arrive
        // before pending writeback writes; it is advisory only. Uploads happen
        // on fsync() and release() (last close), when all writes have landed.
        debug!("fuse flush: ino={} fh={}", _ino, fh);
        reply.ok();
    }

    fn fsync(
        &mut self,
        _req: &Request,
        _ino: u64,
        fh: u64,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        if let Some((path, remote_fileid)) = self.take_dirty(fh) {
            self.upload_blocking(&path, remote_fileid);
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
        let handle = self.handles.lock().unwrap().remove(&fh);
        debug!("fuse release: ino={} fh={} dirty={:?}", _ino, fh, handle.as_ref().map(|h| h.dirty));
        if let Some(h) = handle {
            if h.dirty {
                // Synchronous upload on last close.
                self.upload_blocking(&h.path, h.remote_fileid);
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
        // Report generous values; quota is enforced server-side.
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
        // Point the FUSE cache at the temp HOME so PcloudFs::new doesn't touch ~/.pcloud.
        std::env::set_var("HOME", &dir);
        let db = Arc::new(Db::open(&dir.join("data.db")).unwrap());
        let engine = Arc::new(Engine::new(
            Config::default(),
            db.clone(),
            Arc::new(crate::settings::Flags::default()),
        ));
        (PcloudFs::new(engine, db.clone()), db, dir)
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

        fs.promote_local(&cache);

        // After promotion the local markers are gone and lookup resolves remote.
        assert!(fs.local_objs.lock().unwrap().is_empty());
        assert!(fs
            .local_children
            .lock()
            .unwrap()
            .get(&ROOT_INO)
            .map(|v| v.is_empty())
            .unwrap_or(true));
        assert_eq!(fs.lookup_child(ROOT_INO, OsStr::new("new.txt")).unwrap(), file_ino(999));
    }

    #[test]
    fn take_dirty_semantics() {
        let (fs, _db, dir) = make_fs();
        let p = dir.join("f");
        std::fs::write(&p, b"x").unwrap();
        fs.handles.lock().unwrap().insert(
            7,
            Handle { path: p.clone(), remote_fileid: None, dirty: true },
        );
        fs.handles.lock().unwrap().insert(
            8,
            Handle { path: p.clone(), remote_fileid: Some(5), dirty: false },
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
