//! RPC server — listens on `~/.pcloud/prpc.sock` and answers JSON-lines
//! requests from `pcloudrs cmd`, `-k` mode, and the GUI.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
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
    pub mount_point: Option<PathBuf>,
}

/// Bind and serve forever. Removes stale socket first.
pub async fn serve(state: Arc<RpcState>) -> anyhow::Result<()> {
    let path = crate::paths::rpc_sock_path()
        .ok_or_else(|| anyhow::anyhow!("cannot resolve ~/.pcloud/prpc.sock"))?;
    if path.exists() {
        // A live daemon owns the socket — refuse to steal it. A stale file
        // left by a dead daemon is safe to remove.
        if std::os::unix::net::UnixStream::connect(&path).is_ok() {
            anyhow::bail!("pcloudrs is already running");
        }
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
            let pending = state.engine.pending_count().await;
            let mounted = match state.mount_point.as_deref() {
                Some(mount_point) => match is_mounted(mount_point) {
                    Ok(mounted) => mounted,
                    Err(error) => {
                        return Reply::err(format!("cannot determine mount state: {error:#}"))
                    }
                },
                None => false,
            };
            let db = state.engine.db();
            let (used, total, free) = db.quota_info();
            Reply::ok(serde_json::json!({
                "status": st.as_str(),
                "pending": pending,
                "mounted": mounted,
                "version": env!("PCLOUDRS_BUILD"),
                "usedspace": used,
                "totalsize": total,
                "freespace": free,
                "transferbytes": state.engine.transfer_remaining().await,
            }))
        }
        "mount_path" => match state.mount_point.as_deref() {
            Some(path) => match mounted_path(path) {
                Ok(path) => Reply::ok(serde_json::json!(path)),
                Err(error) => Reply::err(format!("cannot open mount: {error:#}")),
            },
            None => Reply::err("no mount point configured"),
        },
        "pending" => Reply::ok(serde_json::json!(state.engine.pending_count().await)),
        "transfers" => {
            let list = state.engine.pending_transfers().await;
            Reply::ok(serde_json::json!(list
                .iter()
                .map(|t| serde_json::json!({
                    "dir": t.direction,
                    "kind": t.kind,
                    "name": t.name,
                    "size": t.size,
                    "done": t.done,
                }))
                .collect::<Vec<_>>()))
        }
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
            let mount_point = state.mount_point.clone();
            // Reply first, then exit the daemon.
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                // process::exit skips destructors, so unmount FUSE explicitly
                // — otherwise the mountpoint is left stale.
                if let Some(mp) = mount_point {
                    unmount_fuse(&mp);
                }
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

/// Ask fusermount to lazily unmount `mp` (best effort — the daemon exits
/// right after; a missed unmount leaves a stale mount entry behind).
fn unmount_fuse(mp: &Path) {
    for prog in ["fusermount3", "fusermount"] {
        let ok = std::process::Command::new(prog)
            .args(["-u", "-z"])
            .arg(mp)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if ok {
            return;
        }
    }
}

fn is_mounted(mount_point: &Path) -> anyhow::Result<bool> {
    use anyhow::Context;

    let mount_point = std::fs::canonicalize(mount_point)
        .with_context(|| format!("cannot resolve mount point {}", mount_point.display()))?;
    let mount_info = std::fs::read_to_string("/proc/self/mountinfo")
        .context("cannot read /proc/self/mountinfo")?;
    Ok(mount_info_has_path(&mount_info, &mount_point))
}

fn mounted_path(mount_point: &Path) -> anyhow::Result<String> {
    use anyhow::Context;

    let path = std::fs::canonicalize(mount_point)
        .with_context(|| format!("cannot resolve mount point {}", mount_point.display()))?;
    if !is_mounted(&path)? {
        anyhow::bail!("{} is not mounted", path.display());
    }
    Ok(path
        .to_str()
        .context("mount path is not valid UTF-8")?
        .to_owned())
}

fn mount_info_has_path(mount_info: &str, mount_point: &Path) -> bool {
    use std::os::unix::ffi::OsStringExt;

    mount_info.lines().any(|line| {
        let Some(encoded_path) = line.split_whitespace().nth(4) else {
            return false;
        };
        let bytes = encoded_path.as_bytes();
        let mut decoded = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'\\'
                && index + 3 < bytes.len()
                && bytes[index + 1..index + 4]
                    .iter()
                    .all(|digit| (b'0'..=b'7').contains(digit))
            {
                decoded.push(
                    (bytes[index + 1] - b'0') * 64
                        + (bytes[index + 2] - b'0') * 8
                        + (bytes[index + 3] - b'0'),
                );
                index += 4;
            } else {
                decoded.push(bytes[index]);
                index += 1;
            }
        }
        Path::new(&std::ffi::OsString::from_vec(decoded)) == mount_point
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mount_info_matches_exact_mountpoint_with_escaped_spaces() {
        let mount_info =
            "36 25 0:32 / /home/user/pcloud\\040drive rw,nosuid - fuse.pcloudrs pcloudrs rw\n";
        assert!(mount_info_has_path(
            mount_info,
            Path::new("/home/user/pcloud drive")
        ));
        assert!(!mount_info_has_path(
            mount_info,
            Path::new("/home/user/pcloud")
        ));
    }

    #[test]
    fn mounted_path_requires_an_existing_mount() {
        assert_eq!(mounted_path(Path::new("/")).unwrap(), "/");
        let dir = std::env::temp_dir().join(format!("pcloudrs-not-mounted-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        assert!(mounted_path(&dir)
            .unwrap_err()
            .to_string()
            .contains("not mounted"));
        std::fs::remove_dir(&dir).unwrap();
        assert!(mounted_path(&dir).is_err());
    }
}
