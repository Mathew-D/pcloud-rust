//! Local filesystem scanning — walks sync folders and compares against
//! the `localfolder`/`localfile` cache tables.

use std::path::{Path, PathBuf};

use rusqlite::OptionalExtension;

use crate::db::Db;

/// A local file discovered during scan.
#[derive(Debug, Clone)]
pub struct LocalFile {
    pub path: PathBuf,
    pub name: String,
    pub size: u64,
    pub mtime: i64,
    pub inode: u64,
}

/// A local directory discovered during scan.
#[derive(Debug, Clone)]
pub struct LocalDir {
    pub path: PathBuf,
    pub name: String,
    pub mtime: i64,
    pub inode: u64,
}

/// Snapshot of a local directory tree.
#[derive(Default)]
pub struct LocalSnapshot {
    pub dirs: Vec<LocalDir>,
    pub files: Vec<LocalFile>,
}

/// Walk `root` recursively, collecting dirs and files.
/// Skips hidden files, symlinks, and the pcloud cache dir.
pub fn scan(root: &Path) -> std::io::Result<LocalSnapshot> {
    let mut snap = LocalSnapshot::default();
    scan_dir(root, root, &mut snap, 0)?;
    Ok(snap)
}

fn scan_dir(
    root: &Path,
    dir: &Path,
    snap: &mut LocalSnapshot,
    depth: usize,
) -> std::io::Result<()> {
    if depth > 64 {
        return Ok(());
    }
    let rd = match std::fs::read_dir(dir) {
        Ok(r) => r,
        Err(_) => return Ok(()),
    };
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        // Skip hidden and the sync control files.
        if name.starts_with('.') {
            continue;
        }
        let ft = match entry.file_type() {
            Ok(t) => t,
            Err(_) => continue,
        };
        let path = entry.path();
        if ft.is_symlink() {
            continue;
        }
        if ft.is_dir() {
            let md = entry.metadata().ok();
            let (mtime, inode) = md
                .as_ref()
                .map(|m| {
                    use std::os::unix::fs::MetadataExt;
                    (
                        m.mtime(),
                        m.ino(),
                    )
                })
                .unwrap_or((0, 0));
            snap.dirs.push(LocalDir {
                path: path.clone(),
                name,
                mtime,
                inode,
            });
            scan_dir(root, &path, snap, depth + 1)?;
        } else if ft.is_file() {
            let md = match entry.metadata() {
                Ok(m) => m,
                Err(_) => continue,
            };
            use std::os::unix::fs::MetadataExt;
            snap.files.push(LocalFile {
                path,
                name,
                size: md.size(),
                mtime: md.mtime(),
                inode: md.ino(),
            });
        }
    }
    Ok(())
}

/// Sync folder row from the `syncfolder` table.
#[derive(Debug, Clone)]
pub struct SyncFolderRow {
    pub id: i64,
    pub folderid: Option<u64>,
    pub localpath: String,
    pub synctype: i64, // 0=sync, 1=upload, 2=download (matches C)
    pub flags: i64,
    pub inode: i64,
    pub deviceid: i64,
}

/// Load all configured sync folders.
pub fn load_sync_folders(db: &Db) -> Vec<SyncFolderRow> {
    db.with_conn(|c| {
        let mut st = c.prepare(
            "SELECT id, folderid, localpath, synctype, flags, inode, deviceid FROM syncfolder",
        )?;
        let rows = st.query_map([], |r| {
            Ok(SyncFolderRow {
                id: r.get(0)?,
                folderid: r.get::<_, Option<u64>>(1)?,
                localpath: r.get(2)?,
                synctype: r.get(3)?,
                flags: r.get(4)?,
                inode: r.get(5)?,
                deviceid: r.get(6)?,
            })
        })?;
        Ok(rows.flatten().collect())
    })
    .unwrap_or_default()
}

/// Add a sync folder to the DB; returns its id.
pub fn add_sync_folder(
    db: &Db,
    folderid: Option<u64>,
    localpath: &str,
    synctype: i64,
) -> rusqlite::Result<i64> {
    db.with_conn(|c| {
        c.execute(
            "INSERT INTO syncfolder (folderid, localpath, synctype, flags, inode, deviceid) \
             VALUES (?1,?2,?3,0,0,0)",
            rusqlite::params![folderid, localpath, synctype],
        )?;
        Ok(c.last_insert_rowid())
    })
}

/// Remove a sync folder by local path or id.
pub fn remove_sync_folder(db: &Db, target: &str) -> rusqlite::Result<bool> {
    // Try numeric id first.
    if let Ok(id) = target.parse::<i64>() {
        let n = db.execute("DELETE FROM syncfolder WHERE id=?1", &[&id])?;
        if n > 0 {
            return Ok(true);
        }
    }
    let n = db.execute(
        "DELETE FROM syncfolder WHERE localpath=?1",
        &[&target],
    )?;
    Ok(n > 0)
}

/// Compute sha1 hex of a file (used for upload checksums / change detect).
pub fn file_sha1(path: &Path) -> std::io::Result<String> {
    use sha1::{Digest, Sha1};
    let mut f = std::fs::File::open(path)?;
    let mut h = Sha1::new();
    std::io::copy(&mut f, &mut h)?;
    Ok(hex::encode(h.finalize()))
}

// ---------------------------------------------------------------------
// localfolder / localfile bookkeeping
// ---------------------------------------------------------------------

/// Get-or-create a `localfolder` row for (syncid, parent, name).
/// Returns the row id. `folderid`/`mtime` are updated on conflict.
pub fn ensure_local_dir(
    db: &Db,
    syncid: i64,
    local_parent_id: i64,
    name: &str,
    folderid: Option<u64>,
    mtime: i64,
) -> rusqlite::Result<i64> {
    db.with_conn(|c| {
        // Existing row for this sync+parent+name?
        let existing: Option<i64> = c
            .query_row(
                "SELECT id FROM localfolder WHERE syncid=?1 AND localparentfolderid=?2 AND name=?3",
                rusqlite::params![syncid, local_parent_id, name],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = existing {
            c.execute(
                "UPDATE localfolder SET folderid=?1, mtime=?2 WHERE id=?3",
                rusqlite::params![folderid, mtime, id],
            )?;
            return Ok(id);
        }
        c.execute(
            "INSERT INTO localfolder (localparentfolderid, folderid, syncid, inode, deviceid, mtime, mtimenative, flags, taskcnt, name) \
             VALUES (?1,?2,?3,0,0,?4,?4,0,0,?5)",
            rusqlite::params![local_parent_id, folderid, syncid, mtime, name],
        )?;
        Ok(c.last_insert_rowid())
    })
}

/// Get-or-create a `localfile` row recording a synced file.
/// Returns the row id.
pub fn record_local_file(
    db: &Db,
    syncid: i64,
    local_parent_id: i64,
    name: &str,
    fileid: Option<u64>,
    hash: i64,
    size: i64,
    mtime: i64,
    checksum: Option<&str>,
) -> rusqlite::Result<i64> {
    db.with_conn(|c| {
        let existing: Option<i64> = c
            .query_row(
                "SELECT id FROM localfile WHERE syncid=?1 AND localparentfolderid=?2 AND name=?3",
                rusqlite::params![syncid, local_parent_id, name],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = existing {
            c.execute(
                "UPDATE localfile SET fileid=?1, hash=?2, size=?3, mtime=?4, checksum=?5 WHERE id=?6",
                rusqlite::params![fileid, hash, size, mtime, checksum, id],
            )?;
            return Ok(id);
        }
        c.execute(
            "INSERT INTO localfile (localparentfolderid, fileid, hash, syncid, size, inode, mtime, mtimenative, name, checksum) \
             VALUES (?1,?2,?3,?4,?5,0,?6,?6,?7,?8)",
            rusqlite::params![local_parent_id, fileid, hash, syncid, size, mtime, name, checksum],
        )?;
        Ok(c.last_insert_rowid())
    })
}

/// Look up a synced local file row: returns (id, fileid, size, mtime).
pub fn get_local_file(
    db: &Db,
    syncid: i64,
    local_parent_id: i64,
    rel_name: &str,
) -> Option<(i64, Option<u64>, i64, i64)> {
    db.with_conn(|c| {
        c.query_row(
            "SELECT id, fileid, size, mtime FROM localfile \
             WHERE syncid=?1 AND localparentfolderid=?2 AND name=?3",
            rusqlite::params![syncid, local_parent_id, rel_name],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
    })
    .ok()
    .flatten()
}

/// Remove a localfile row by sync+parent+name.
pub fn remove_local_file(
    db: &Db,
    syncid: i64,
    local_parent_id: i64,
    name: &str,
) -> rusqlite::Result<()> {
    db.execute(
        "DELETE FROM localfile WHERE syncid=?1 AND localparentfolderid=?2 AND name=?3",
        &[&syncid as &dyn rusqlite::types::ToSql, &local_parent_id, &name],
    )?;
    Ok(())
}

/// Remove a localfolder row (and its subtree of local rows) by id.
pub fn remove_local_dir_tree(db: &Db, localfolder_id: i64) -> rusqlite::Result<()> {
    db.execute(
        "DELETE FROM localfile WHERE localparentfolderid IN \
         (WITH RECURSIVE t(id) AS (SELECT ?1 UNION ALL \
          SELECT lf.id FROM localfolder lf JOIN t ON lf.localparentfolderid=t.id) SELECT id FROM t)",
        &[&localfolder_id as &dyn rusqlite::types::ToSql],
    )?;
    db.execute(
        "DELETE FROM localfolder WHERE id IN \
         (WITH RECURSIVE t(id) AS (SELECT ?1 UNION ALL \
          SELECT lf.id FROM localfolder lf JOIN t ON lf.localparentfolderid=t.id) SELECT id FROM t)",
        &[&localfolder_id],
    )?;
    Ok(())
}

/// Set a file's mtime (atime left unchanged). Used after downloads so the
/// scanner doesn't see a phantom local modification and re-upload.
pub fn set_file_mtime(path: &Path, mtime: i64) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let c_path = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains NUL"))?;
    let times = [
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: mtime,
            tv_nsec: 0,
        },
    ];
    // SAFETY: c_path is a valid NUL-terminated path; times is a valid
    // two-element timespec array.
    let rc = unsafe {
        libc::utimensat(
            libc::AT_FDCWD,
            c_path.as_ptr(),
            times.as_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Update a localfolder row's parent/name/mtime after a remote move/rename.
pub fn update_local_dir(
    db: &Db,
    lfid: i64,
    new_parent_lfid: i64,
    name: &str,
    mtime: i64,
) -> rusqlite::Result<()> {
    db.execute(
        "UPDATE localfolder SET localparentfolderid=?1, name=?2, mtime=?3 WHERE id=?4",
        rusqlite::params![new_parent_lfid, name, mtime, lfid],
    )?;
    Ok(())
}

/// Find the localfolder id for (syncid, name) under parent; None if absent.
pub fn find_local_dir(
    db: &Db,
    syncid: i64,
    local_parent_id: i64,
    name: &str,
) -> Option<i64> {
    db.with_conn(|c| {
        c.query_row(
            "SELECT id FROM localfolder WHERE syncid=?1 AND localparentfolderid=?2 AND name=?3",
            rusqlite::params![syncid, local_parent_id, name],
            |r| r.get(0),
        )
        .optional()
    })
    .ok()
    .flatten()
}

/// All localfolder rows for a sync id (id, localparentfolderid, folderid, name).
pub fn sync_local_dirs(db: &Db, syncid: i64) -> Vec<(i64, i64, Option<u64>, String)> {
    db.with_conn(|c| {
        let mut st = c.prepare(
            "SELECT id, localparentfolderid, folderid, name FROM localfolder WHERE syncid=?1",
        )?;
        let rows = st
            .query_map(rusqlite::params![syncid], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?
            .flatten()
            .collect();
        Ok(rows)
    })
    .unwrap_or_default()
}
