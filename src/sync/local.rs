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
    pub change_time: FileChangeTime,
    pub inode: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileChangeTime {
    seconds: i64,
    nanoseconds: i64,
}

impl FileChangeTime {
    pub fn from_metadata(metadata: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            seconds: metadata.ctime(),
            nanoseconds: metadata.ctime_nsec(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LocalFileRecord {
    pub id: i64,
    pub fileid: Option<u64>,
    pub size: i64,
    pub mtime: i64,
    pub checksum: Option<String>,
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
                change_time: FileChangeTime::from_metadata(&md),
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
    change_time: FileChangeTime,
) -> rusqlite::Result<i64> {
    db.with_conn(|c| {
        let existing: Option<i64> = c
            .query_row(
                "SELECT id FROM localfile WHERE syncid=?1 AND localparentfolderid=?2 AND name=?3",
                rusqlite::params![syncid, local_parent_id, name],
                |r| r.get(0),
            )
            .optional()?;
        let id = if let Some(id) = existing {
            c.execute(
                "UPDATE localfile SET fileid=?1, hash=?2, size=?3, mtime=?4, checksum=?5 WHERE id=?6",
                rusqlite::params![fileid, hash, size, mtime, checksum, id],
            )?;
            id
        } else {
            c.execute(
                "INSERT INTO localfile (localparentfolderid, fileid, hash, syncid, size, inode, mtime, mtimenative, name, checksum) \
                 VALUES (?1,?2,?3,?4,?5,0,?6,?6,?7,?8)",
                rusqlite::params![local_parent_id, fileid, hash, syncid, size, mtime, name, checksum],
            )?;
            c.last_insert_rowid()
        };
        c.execute(
            "INSERT INTO pcloudrs_localfile_state (localfile_id, ctime_sec, ctime_nsec) \
             VALUES (?1,?2,?3) ON CONFLICT(localfile_id) DO UPDATE SET \
             ctime_sec=excluded.ctime_sec, ctime_nsec=excluded.ctime_nsec",
            rusqlite::params![id, change_time.seconds, change_time.nanoseconds],
        )?;
        Ok(id)
    })
}

/// Look up a synced local file row.
pub fn get_local_file(
    db: &Db,
    syncid: i64,
    local_parent_id: i64,
    rel_name: &str,
) -> Option<LocalFileRecord> {
    db.with_conn(|c| {
        c.query_row(
            "SELECT id, fileid, size, mtime, checksum FROM localfile \
             WHERE syncid=?1 AND localparentfolderid=?2 AND name=?3",
            rusqlite::params![syncid, local_parent_id, rel_name],
            |r| {
                Ok(LocalFileRecord {
                    id: r.get(0)?,
                    fileid: r.get(1)?,
                    size: r.get(2)?,
                    mtime: r.get(3)?,
                    checksum: r.get(4)?,
                })
            },
        )
        .optional()
    })
    .ok()
    .flatten()
}

pub fn file_changed_since_sync(
    db: &Db,
    record: &LocalFileRecord,
    path: &Path,
    size: u64,
    mtime: i64,
    change_time: FileChangeTime,
) -> anyhow::Result<bool> {
    if record.size != size as i64 || record.mtime != mtime {
        return Ok(true);
    }

    let stored_change_time = db.with_conn(|c| {
        c.query_row(
            "SELECT ctime_sec, ctime_nsec FROM pcloudrs_localfile_state WHERE localfile_id=?1",
            rusqlite::params![record.id],
            |r| {
                Ok(FileChangeTime {
                    seconds: r.get(0)?,
                    nanoseconds: r.get(1)?,
                })
            },
        )
        .optional()
    })?;
    if let Some(stored) = stored_change_time {
        return Ok(stored != change_time);
    }

    let Some(checksum) = record.checksum.as_deref() else {
        return Ok(true);
    };
    if file_sha1(path)? != checksum {
        return Ok(true);
    }

    db.with_conn(|c| {
        c.execute(
            "INSERT OR REPLACE INTO pcloudrs_localfile_state (localfile_id, ctime_sec, ctime_nsec) \
             VALUES (?1,?2,?3)",
            rusqlite::params![record.id, change_time.seconds, change_time.nanoseconds],
        )?;
        Ok(())
    })?;
    Ok(false)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    fn add_test_sync_rows(db: &Db) {
        db.with_conn(|c| {
            c.execute(
                "INSERT INTO syncfolder (id, localpath, synctype, flags, inode, deviceid) \
                 VALUES (1, '/tmp', 0, 0, 0, 0)",
                [],
            )?;
            c.execute(
                "INSERT INTO localfolder (id, syncid, mtime, mtimenative, flags, taskcnt, name) \
                 VALUES (1, 1, 0, 0, 0, 0, 'root')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn same_size_same_mtime_edit_is_detected_by_change_time() {
        let db = Db::open_memory().unwrap();
        add_test_sync_rows(&db);
        let dir = std::env::temp_dir().join(format!(
            "pcloudrs-local-change-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("item");
        std::fs::write(&path, b"before").unwrap();
        set_file_mtime(&path, 1_700_000_000).unwrap();
        let original = std::fs::metadata(&path).unwrap();
        let original_change_time = FileChangeTime::from_metadata(&original);
        let id = record_local_file(
            &db,
            1,
            1,
            "item",
            Some(42),
            0,
            original.len() as i64,
            original.mtime(),
            Some(&file_sha1(&path).unwrap()),
            original_change_time,
        )
        .unwrap();
        let record = get_local_file(&db, 1, 1, "item").unwrap();
        assert_eq!(record.id, id);

        // Rows created by older versions have no ctime entry; checksum lets
        // us verify their content once and seed the new metadata safely.
        db.with_conn(|c| {
            c.execute(
                "DELETE FROM pcloudrs_localfile_state WHERE localfile_id=?1",
                rusqlite::params![id],
            )?;
            Ok(())
        })
        .unwrap();
        assert!(!file_changed_since_sync(
            &db,
            &record,
            &path,
            original.len(),
            original.mtime(),
            original_change_time,
        )
        .unwrap());

        std::fs::write(&path, b"change").unwrap();
        set_file_mtime(&path, original.mtime()).unwrap();
        let changed = std::fs::metadata(&path).unwrap();
        let changed_time = FileChangeTime::from_metadata(&changed);
        assert_eq!(changed.len(), original.len());
        assert_eq!(changed.mtime(), original.mtime());
        assert_ne!(changed_time, original_change_time);
        assert!(file_changed_since_sync(
            &db,
            &record,
            &path,
            changed.len(),
            changed.mtime(),
            changed_time,
        )
        .unwrap());

        // If a legacy row has no ctime entry and its contents changed, use
        // the stored checksum rather than treating the new ctime as baseline.
        db.with_conn(|c| {
            c.execute(
                "DELETE FROM pcloudrs_localfile_state WHERE localfile_id=?1",
                rusqlite::params![id],
            )?;
            Ok(())
        })
        .unwrap();
        assert!(file_changed_since_sync(
            &db,
            &record,
            &path,
            changed.len(),
            changed.mtime(),
            changed_time,
        )
        .unwrap());

        std::fs::remove_dir_all(&dir).unwrap();
    }
}
