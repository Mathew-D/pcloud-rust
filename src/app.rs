//! Application wiring: DB open, engine start, RPC server, FUSE mount.

use std::sync::Arc;

use crate::db::Db;
use crate::rpc::{self, server::RpcState};
use crate::settings::{Config, Flags, SyncType};
use crate::sync::engine::Engine;
use crate::{info, warn};

/// Full client run: authenticate, sync, serve RPC, optionally mount FUSE.
pub async fn run(cfg: &Config) -> anyhow::Result<()> {
    let db_path = crate::paths::db_path()
        .ok_or_else(|| anyhow::anyhow!("cannot resolve ~/.pcloud/data.db"))?;
    let db = Arc::new(Db::open(&db_path)?);
    info!("opened database {}", db_path.display());

    // Record our pid so tools/GUI can find the daemon (covers -f too —
    // daemonize() writes it for the forked path).
    if let Some(p) = crate::paths::pid_path() {
        let _ = std::fs::write(&p, std::process::id().to_string());
    }

    let flags = Arc::new(Flags::default());
    let engine = Arc::new(Engine::new(cfg.clone(), db.clone(), flags.clone()));
    let status = engine.status();
    let mount_point = if cfg.mount {
        mount_point(cfg, &db)
    } else {
        None
    };

    // RPC server.
    let rpc_state = Arc::new(RpcState {
        engine: engine.clone(),
        flags: flags.clone(),
        status: status.clone(),
        mount_point: mount_point.clone(),
    });
    let rpc_task = tokio::spawn(async move { rpc::server::serve(rpc_state).await });

    // Engine.
    let engine_task = {
        let e = engine.clone();
        tokio::spawn(async move { e.run().await })
    };

    // FUSE mount (if enabled).
    let fuse_task = match mount_point {
        Some(mp) => {
            info!("mounting FUSE at {}", mp.display());
            let e = engine.clone();
            let db2 = db.clone();
            let opts = cfg.fuse_opts.clone();
            Some(tokio::task::spawn_blocking(move || {
                crate::fs::mount(&mp, e, db2, opts)
            }))
        }
        None => {
            if cfg.mount {
                info!("no mount point configured; running headless");
            }
            None
        }
    };

    // Wait for engine or rpc to exit. A FUSE mount failure is NOT fatal —
    // the daemon keeps running headless (sync + RPC still work).
    if let Some(t) = fuse_task {
        tokio::spawn(async move {
            match t.await {
                Ok(Ok(())) => info!("fuse unmounted"),
                Ok(Err(e)) => warn!("fuse mount failed: {}", e),
                Err(e) => warn!("fuse task panicked: {:?}", e),
            }
        });
    }

    tokio::select! {
        r = engine_task => {
            if let Err(e) = r {
                warn!("engine task failed: {:?}", e);
            }
        }
        r = rpc_task => {
            warn!("rpc server exited: {:?}", r);
        }
    }
    Ok(())
}

fn mount_point(cfg: &Config, db: &Db) -> Option<std::path::PathBuf> {
    if let Some(m) = &cfg.mount_point {
        let _ = std::fs::create_dir_all(m);
        return Some(m.clone());
    }
    // `fsroot` setting written by the C client; default ~/pCloudDrive.
    let p = db
        .get_setting("fsroot")
        .ok()
        .flatten()
        .filter(|s| !s.is_empty())
        .map(std::path::PathBuf::from)
        .or_else(|| {
            let home = std::env::var("HOME").ok()?;
            Some(std::path::PathBuf::from(home).join("pCloudDrive"))
        })?;
    let _ = std::fs::create_dir_all(&p);
    Some(p)
}

/// `pcloudrs status` — one-shot status query.
pub async fn status_command(cfg: &Config) -> anyhow::Result<()> {
    // Prefer asking a running daemon.
    if crate::rpc::client::daemon_running() {
        match crate::rpc::client::call("status", None).await {
            Ok(data) => {
                let st = data["status"].as_str().unwrap_or("unknown");
                let pending = data["pending"].as_u64().unwrap_or(0);
                println!("status: {} ({} pending)", st, pending);
                return Ok(());
            }
            Err(e) => {
                println!("status: daemon error ({})", e);
                return Ok(());
            }
        }
    }
    let db = open_db()?;
    let flags = Arc::new(Flags::default());
    let engine = Engine::new(cfg.clone(), db, flags);
    let client = crate::sync::remote::ensure_client(engine.client_slot(), cfg, engine.db()).await;
    match client {
        Ok(_) => println!("status: connected"),
        Err(e) => println!("status: error ({})", e),
    }
    Ok(())
}

/// Open the DB, or return an error if another client holds it exclusively.
fn open_db() -> anyhow::Result<Arc<Db>> {
    let db_path = crate::paths::db_path()
        .ok_or_else(|| anyhow::anyhow!("cannot resolve ~/.pcloud/data.db"))?;
    Ok(Arc::new(Db::open(&db_path)?))
}

/// `pcloudrs sync add <local> [remote] [--type sync|upload|download]`.
pub async fn sync_add(
    cfg: &Config,
    local: &std::path::Path,
    remote: Option<&str>,
    sync_type: Option<SyncType>,
) -> anyhow::Result<()> {
    // JSON spec — safe for commas in paths; carries the per-folder type.
    let spec = serde_json::json!({
        "local": local.display().to_string(),
        "remote": remote,
        "type": sync_type.map(|t| t.as_str()),
    })
    .to_string();
    // If a daemon is running, forward to it.
    if crate::rpc::client::daemon_running() {
        match crate::rpc::client::call("sync_add", Some(&spec)).await {
            Ok(_) => {
                println!("ok");
                return Ok(());
            }
            Err(e) => anyhow::bail!("{}", e),
        }
    }
    let db = open_db()?;
    let flags = Arc::new(Flags::default());
    let engine = Engine::new(cfg.clone(), db, flags);
    engine.add_sync_folder(&spec).await
}

/// `pcloudrs sync remove <target>`.
pub async fn sync_remove(cfg: &Config, target: &str) -> anyhow::Result<()> {
    if crate::rpc::client::daemon_running() {
        match crate::rpc::client::call("sync_remove", Some(target)).await {
            Ok(_) => {
                println!("ok");
                return Ok(());
            }
            Err(e) => anyhow::bail!("{}", e),
        }
    }
    let db = open_db()?;
    let flags = Arc::new(Flags::default());
    let engine = Engine::new(cfg.clone(), db, flags);
    engine.stop_sync_folder(target).await
}

/// `pcloudrs sync list`.
pub async fn sync_list(cfg: &Config) -> anyhow::Result<()> {
    if crate::rpc::client::daemon_running() {
        match crate::rpc::client::call("sync_list", None).await {
            Ok(data) => {
                if let Some(arr) = data.as_array() {
                    for item in arr {
                        println!("{}", item.as_str().unwrap_or(""));
                    }
                }
                return Ok(());
            }
            Err(e) => anyhow::bail!("{}", e),
        }
    }
    let db = open_db()?;
    let flags = Arc::new(Flags::default());
    let engine = Engine::new(cfg.clone(), db, flags);
    for line in engine.list_sync_folders().await {
        println!("{}", line);
    }
    Ok(())
}
