//! RPC server — listens on `~/.pcloud/prpc.sock` and answers JSON-lines
//! requests from `pcloudrs cmd`, `-k` mode, and the GUI.

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

use super::{Reply, Request};
use crate::settings::Flags;
use crate::status::Status;
use crate::sync::engine::Engine;

/// Shared state handed to the RPC server.
pub struct RpcState {
    pub engine: Arc<Engine>,
    pub flags: Arc<Flags>,
    pub status: Arc<tokio::sync::RwLock<Status>>,
}

/// Bind and serve forever. Removes stale socket first.
pub async fn serve(state: Arc<RpcState>) -> anyhow::Result<()> {
    let path = crate::paths::rpc_sock_path()
        .ok_or_else(|| anyhow::anyhow!("cannot resolve ~/.pcloud/prpc.sock"))?;
    if path.exists() {
        let _ = std::fs::remove_file(&path);
    }
    let listener = UnixListener::bind(&path)?;
    // Restrict to owner.
    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));

    loop {
        let (stream, _) = listener.accept().await?;
        let st = state.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_conn(stream, st).await {
                crate::debug!("rpc connection error: {}", e);
            }
        });
    }
}

async fn handle_conn(stream: UnixStream, state: Arc<RpcState>) -> anyhow::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();
    while let Some(line) = lines.next_line().await? {
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Request>(&line) {
            Ok(req) => dispatch(&req, &state).await,
            Err(e) => Reply::err(format!("bad request: {}", e)),
        };
        let mut out = serde_json::to_string(&reply)?;
        out.push('\n');
        writer.write_all(out.as_bytes()).await?;
        writer.flush().await?;
    }
    Ok(())
}

async fn dispatch(req: &Request, state: &RpcState) -> Reply {
    let args = req.args.as_deref().unwrap_or("");
    match req.cmd.as_str() {
        "status" => {
            let st = *state.status.read().await;
            let pending = state.engine.pending_count();
            Reply::ok(serde_json::json!({
                "status": st.as_str(),
                "pending": pending,
            }))
        }
        "pending" => Reply::ok(serde_json::json!(state.engine.pending_count())),
        "sync_list" | "listsync" => {
            let list = state.engine.list_sync_folders().await;
            Reply::ok(serde_json::json!(list))
        }
        "sync_add" | "addsync" => match state.engine.add_sync_folder(args).await {
            Ok(_) => Reply::ok_msg("ok"),
            Err(e) => Reply::err(e.to_string()),
        },
        "sync_remove" | "stopsync" => match state.engine.stop_sync_folder(args).await {
            Ok(_) => Reply::ok_msg("ok"),
            Err(e) => Reply::err(e.to_string()),
        },
        "sync_pause" => {
            state.flags.request_pause();
            state.engine.pause().await;
            Reply::ok_msg("ok")
        }
        "sync_resume" => {
            state.flags.request_resume();
            state.engine.resume().await;
            Reply::ok_msg("ok")
        }
        "tfa" => match state.engine.submit_tfa(args).await {
            Ok(_) => Reply::ok_msg("ok"),
            Err(e) => Reply::err(e.to_string()),
        },
        "auth" => match state.engine.submit_password(args, false).await {
            Ok(_) => Reply::ok_msg("ok"),
            Err(e) => Reply::err(e.to_string()),
        },
        "authsave" => match state.engine.submit_password(args, true).await {
            Ok(_) => Reply::ok_msg("ok"),
            Err(e) => Reply::err(e.to_string()),
        },
        "tfa_sms" => match state.engine.tfa_send_sms().await {
            Ok(_) => Reply::ok_msg("ok"),
            Err(e) => Reply::err(e.to_string()),
        },
        "tfa_notify" => match state.engine.tfa_send_notification().await {
            Ok(_) => Reply::ok_msg("ok"),
            Err(e) => Reply::err(e.to_string()),
        },
        "crypto_start" | "crypto_stop" => {
            Reply::err("crypto folders are not supported in this build")
        }
        "finalize" | "shutdown" => {
            // Reply first, then exit the daemon.
            tokio::spawn(async {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                if let Some(p) = crate::paths::pid_path() {
                    let _ = std::fs::remove_file(p);
                }
                std::process::exit(0);
            });
            Reply::ok_msg("bye")
        }
        other => Reply::err(format!("unknown command: {}", other)),
    }
}
