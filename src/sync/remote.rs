//! Remote-side state: the `folder`/`file` cache tables + diff application.

use std::collections::HashMap;

use crate::api::{ApiError, Client, Metadata, Result};
use crate::db::Db;
use crate::settings::Config;

/// In-memory index over the `file`/`folder` tables for fast lookup.
#[derive(Default)]
pub struct RemoteIndex {
    /// folderid -> parent folderid
    pub folder_parent: HashMap<u64, u64>,
    /// folderid -> name
    pub folder_name: HashMap<u64, String>,
    /// (parentfolderid, name) -> fileid
    pub file_by_name: HashMap<(u64, String), u64>,
    /// fileid -> (parent, name, size, hash, mtime)
    pub files: HashMap<u64, FileRow>,
}

#[derive(Debug, Clone)]
pub struct FileRow {
    pub parent: u64,
    pub name: String,
    pub size: u64,
    pub hash: u64,
    pub mtime: i64,
}

/// Persist account quota figures (`quota`/`usedquota`/`freequota`, bytes)
/// reported by `userinfo` into the setting table.
pub fn store_quota(db: &Db, info: &crate::api::UserInfo) {
    for (key, val) in [
        ("quota", info.quota),
        ("usedquota", info.usedquota),
        ("freequota", info.freequota),
    ] {
        if let Some(v) = val {
            let _ = db.set_setting(key, &v.to_string());
        }
    }
}

/// Apply a metadata record to the cache DB.
pub fn upsert_metadata(db: &Db, md: &Metadata) -> rusqlite::Result<()> {
    // pCloud ids/hashes are u64; SQLite INTEGER is i64. Cast bit-preserving —
    // the read side already does `as u64` (remote.rs load_cache_files).
    let parent = md.parentfolderid.unwrap_or(0) as i64;
    let name = md.name.clone().unwrap_or_default();
    let ctime = md.created.unwrap_or(0);
    let mtime = md.modified.unwrap_or(0);
    let size = md.size.unwrap_or(0) as i64;
    let hash = md.hash.unwrap_or(0) as i64;
    let userid = md.userid.unwrap_or(0) as i64;

    if md.is_folder() {
        let fid = md.folder_id().unwrap_or(0) as i64;
        if fid == 0 {
            return Ok(());
        }
        db.execute(
            "INSERT INTO folder (id, parentfolderid, userid, name, ctime, mtime) \
             VALUES (?1,?2,?3,?4,?5,?6) \
             ON CONFLICT(id) DO UPDATE SET parentfolderid=?2, name=?4, mtime=?6",
            &[
                &fid as &dyn rusqlite::types::ToSql,
                &parent,
                &userid,
                &name,
                &ctime,
                &mtime,
            ],
        )?;
    } else {
        let fid = md.file_id().unwrap_or(0) as i64;
        if fid == 0 {
            return Ok(());
        }
        db.execute(
            "INSERT INTO file (id, parentfolderid, userid, name, size, hash, ctime, mtime, category, \
             width, height, duration, fps, rotate) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14) \
             ON CONFLICT(id) DO UPDATE SET parentfolderid=?2, name=?4, size=?5, hash=?6, mtime=?8",
            &[
                &fid,
                &parent,
                &userid,
                &name,
                &size,
                &hash,
                &ctime,
                &mtime,
                &md.category.unwrap_or(-1),
                &md.width.unwrap_or(0),
                &md.height.unwrap_or(0),
                &md.duration.unwrap_or(0.0),
                &md.fps.unwrap_or(0.0),
                &md.rotate.unwrap_or(0),
            ],
        )?;
    }
    Ok(())
}

/// Remove a folder and everything under it from the cache.
pub fn delete_folder_tree(db: &Db, folderid: u64) -> rusqlite::Result<()> {
    db.execute(
        "DELETE FROM file WHERE parentfolderid IN \
         (WITH RECURSIVE tree(id) AS (SELECT ?1 UNION ALL \
          SELECT f.id FROM folder f JOIN tree t ON f.parentfolderid=t.id) SELECT id FROM tree)",
        &[&folderid as &dyn rusqlite::types::ToSql],
    )?;
    db.execute(
        "DELETE FROM folder WHERE id IN \
         (WITH RECURSIVE tree(id) AS (SELECT ?1 UNION ALL \
          SELECT f.id FROM folder f JOIN tree t ON f.parentfolderid=t.id) SELECT id FROM tree)",
        &[&folderid],
    )?;
    Ok(())
}

/// Delete a single file row.
pub fn delete_file(db: &Db, fileid: u64) -> rusqlite::Result<()> {
    db.execute("DELETE FROM file WHERE id=?1", &[&fileid])?;
    Ok(())
}

/// Build the in-memory index from DB (used at startup and after bulk changes).
pub fn load_index(db: &Db) -> rusqlite::Result<RemoteIndex> {
    let mut idx = RemoteIndex::default();
    db.with_conn(|c| {
        let mut st = c.prepare("SELECT id, parentfolderid, name FROM folder")?;
        let rows = st.query_map([], |r| {
            Ok((r.get::<_, u64>(0)?, r.get::<_, u64>(1)?, r.get::<_, String>(2)?))
        })?;
        for row in rows.flatten() {
            idx.folder_parent.insert(row.0, row.1);
            idx.folder_name.insert(row.0, row.2);
        }
        let mut st = c.prepare("SELECT id, parentfolderid, name, size, hash, mtime FROM file")?;
        let rows = st.query_map([], |r| {
            Ok((
                r.get::<_, u64>(0)?,
                FileRow {
                    parent: r.get(1)?,
                    name: r.get(2)?,
                    size: r.get::<_, i64>(3)? as u64,
                    hash: r.get::<_, i64>(4)? as u64,
                    mtime: r.get(5)?,
                },
            ))
        })?;
        for row in rows.flatten() {
            idx.file_by_name.insert((row.1.parent, row.1.name.clone()), row.0);
            idx.files.insert(row.0, row.1);
        }
        Ok(())
    })
    .map(|_| idx)
}

/// Resolve a remote path like "/Photos/2024" to a folderid using the index.
pub fn resolve_folder(idx: &RemoteIndex, path: &str) -> Option<u64> {
    let parts: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if parts.is_empty() {
        return Some(0);
    }
    // Walk down from root.
    let mut current = 0u64;
    for part in parts {
        // find child folder of `current` named `part`
        let mut found = None;
        for (&fid, &parent) in &idx.folder_parent {
            if parent == current && idx.folder_name.get(&fid).map(|n| n == part).unwrap_or(false) {
                found = Some(fid);
                break;
            }
        }
        current = found?;
    }
    Some(current)
}

/// Normalize a binapi `apiserver` value into a JSON API base URL.
pub fn api_base_url(apiserver: &str) -> String {
    let s = apiserver.trim().trim_end_matches('/');
    if s.starts_with("http://") || s.starts_with("https://") {
        s.to_string()
    } else {
        format!("https://{}", s)
    }
}

/// Error helper for API calls in sync code.
pub fn api_err(e: ApiError) -> String {
    e.to_string()
}

/// Result of a full authentication attempt.
pub enum AuthResult {
    /// Authenticated — ready-to-use JSON API client.
    Client(Client),
    /// 2FA code required.
    /// `token` is Some for the binapi flow (result 2297); None means the
    /// JSON API asked for `code` (result 1022) — retry login with it.
    NeedTfa {
        token: Option<String>,
        username: String,
        password: String,
        dev: crate::binapi::DeviceInfo,
        /// binapi host that issued the token (unused for JSON 2FA).
        host: String,
    },
}

/// Full auth sequence: stored token → JSON user/pass login → binapi
/// digest login (handles 2FA accounts the JSON API can't).
pub async fn authenticate(
    cfg: &Config,
    db: &Db,
) -> std::result::Result<AuthResult, String> {
    // Prefer an explicit PCLOUD_API_BASE; otherwise reuse the regional API
    // host learned from a previous binapi login (EU accounts live on
    // eapi.pcloud.com).
    let base = if std::env::var_os("PCLOUD_API_BASE").is_some() {
        cfg.api_base.clone()
    } else {
        db.get_setting("apibase")
            .ok()
            .flatten()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| cfg.api_base.clone())
    };
    let c = Client::new(&base)
        .map_err(|e| format!("api client: {}", e))?;

    // 1. Stored auth token.
    let auth = cfg
        .auth_token
        .clone()
        .or_else(|| db.get_setting("auth").ok().flatten());
    if let Some(a) = auth {
        let mut tc = c.clone();
        tc.set_auth(Some(a.clone()));
        match tc.userinfo(None, None, None).await {
            Ok(r) if r.result == 0 => {
                crate::info!("authenticated via stored token");
                if let Some(uid) = r.fields.get("userid").and_then(|v| v.as_u64()) {
                    let _ = db.set_setting("userid", &uid.to_string());
                }
                return Ok(AuthResult::Client(tc));
            }
            _ => crate::warn!("stored auth token invalid"),
        }
    }

    // 2. username/password via JSON API.
    let password = cfg
        .password
        .clone()
        .or_else(|| db.get_setting("password").ok().flatten());
    // Username falls back to the db so headless launchers (tray/GUI) can
    // spawn the daemon without -u once an account has authenticated.
    let user = cfg
        .username
        .clone()
        .or_else(|| db.get_setting("username").ok().flatten());
    let (user, pass) = match (user, password) {
        (Some(u), Some(p)) if !u.is_empty() && !p.is_empty() => (u, p),
        _ => {
            return Err(
                "no credentials: set -u/-p, PCLOUD_USER/PCLOUD_PASS, or auth token".into(),
            )
        }
    };
    let _ = db.set_setting("username", &user);
    match c.login(&user, &pass, None).await {
        Ok((info, auth)) => {
            let _ = db.set_setting("auth", &auth);
            if let Some(uid) = info.userid {
                let _ = db.set_setting("userid", &uid.to_string());
            }
            store_quota(db, &info);
            if cfg.save_password {
                let _ = db.set_setting("password", &pass);
                let _ = db.set_setting("savepassword", "1");
            }
            let mut tc = c.clone();
            tc.set_auth(Some(auth));
            crate::info!("authenticated via password (json api)");
            return Ok(AuthResult::Client(tc));
        }
        Err(e) => {
            // 2000 = bad login; 1022 = pCloud's "unrecognized client, provide
            // 2FA code" gate. Both are ambiguous over JSON — binapi sorts it
            // out (2297 = real 2FA challenge, 2000 = bad credentials).
            let is_login_fail = matches!(
                &e,
                ApiError::Api { code: 2000 | 1022, .. }
            );
            if !is_login_fail {
                return Err(e.to_string());
            }
            crate::info!("json login failed ({}), trying binapi", e);
        }
    }

    // 3. binapi digest login — the only path that supports 2FA.
    let dev = crate::binapi::DeviceInfo::load_or_create(db);
    match crate::binapi::login(&dev, &user, &pass).await {
        Ok(crate::binapi::AuthOutcome::Success {
            auth,
            userid,
            apiserver,
        }) => {
            let _ = db.set_setting("auth", &auth);
            let _ = db.set_setting("userid", &userid.to_string());
            if cfg.save_password {
                let _ = db.set_setting("password", &pass);
                let _ = db.set_setting("savepassword", "1");
            }
            // Verify the binapi token works on the JSON API — pointed at the
            // account's regional API host when the server reports one.
            let mut tc = c.clone();
            tc.set_auth(Some(auth));
            if let Some(api) = apiserver.as_deref() {
                let base = api_base_url(api);
                let _ = db.set_setting("apibase", &base);
                tc.set_base(&base);
            }
            match tc.userinfo(None, None, None).await {
                Ok(r) if r.result == 0 => {
                    crate::info!("authenticated via binapi (token works on json api)");
                    return Ok(AuthResult::Client(tc));
                }
                _ => {
                    return Err(
                        "binapi login succeeded but token rejected by json api — \
                         full binapi backend not yet implemented"
                            .into(),
                    )
                }
            }
        }
        Ok(crate::binapi::AuthOutcome::NeedTfa {
            token, host, ..
        }) => {
            crate::info!("binapi login: 2FA code required");
            return Ok(AuthResult::NeedTfa {
                token: Some(token),
                username: user,
                password: pass,
                dev,
                host,
            });
        }
        Ok(crate::binapi::AuthOutcome::Error { code, message }) => {
            return Err(format!("binapi login error {}: {}", code, message));
        }
        Ok(crate::binapi::AuthOutcome::Relocated { .. }) => {
            return Err("account relocated to a different pCloud region".into());
        }
        Ok(crate::binapi::AuthOutcome::NeedVerify { .. }) => {
            return Err("email verification required before login".into());
        }
        Err(e) => return Err(format!("binapi login failed: {}", e)),
    }
}

/// Ensure an authenticated client exists; used by engine ops.
pub async fn ensure_client(
    client_slot: &tokio::sync::RwLock<Option<Client>>,
    cfg: &crate::settings::Config,
    db: &Db,
) -> Result<Client> {
    // Fast path.
    if let Some(c) = client_slot.read().await.clone() {
        return Ok(c);
    }
    match authenticate(cfg, db).await {
        Ok(AuthResult::Client(c)) => {
            let mut slot = client_slot.write().await;
            *slot = Some(c.clone());
            Ok(c)
        }
        Ok(AuthResult::NeedTfa { .. }) => Err(ApiError::Api {
            code: 2297,
            message: "2FA code required — run the daemon and use 'pcloudrs cmd tfa <code>'"
                .into(),
        }),
        Err(e) => Err(ApiError::Api {
            code: -1,
            message: e.to_string(),
        }),
    }
}
