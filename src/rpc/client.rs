//! RPC client — talks JSON-lines to a running daemon over
//! `~/.pcloud/prpc.sock`. Used by `pcloudrs cmd ...`, `-k` mode, and the GUI.

use std::path::PathBuf;

use super::{Reply, Request};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Socket path for the daemon.
pub fn sock_path() -> Option<PathBuf> {
    crate::paths::rpc_sock_path()
}

/// True if a daemon is answering on the socket (connect succeeds).
/// A stale socket file left by an exited daemon fails the connect.
pub fn daemon_running() -> bool {
    let Some(path) = sock_path() else { return false };
    std::os::unix::net::UnixStream::connect(&path).is_ok()
}

/// Send one request, read one reply. Returns the `data` payload on success.
pub async fn call(cmd: &str, args: Option<&str>) -> anyhow::Result<serde_json::Value> {
    let path = sock_path().ok_or_else(|| anyhow::anyhow!("cannot resolve prpc.sock"))?;
    let stream = tokio::net::UnixStream::connect(&path)
        .await
        .map_err(|e| anyhow::anyhow!("cannot connect to daemon at {}: {}", path.display(), e))?;
    let (reader, mut writer) = stream.into_split();
    let req = Request {
        cmd: cmd.to_string(),
        args: args.map(|s| s.to_string()),
    };
    let mut line = serde_json::to_string(&req)?;
    line.push('\n');
    writer.write_all(line.as_bytes()).await?;
    writer.flush().await?;

    let mut lines = BufReader::new(reader).lines();
    let reply_line = lines
        .next_line()
        .await?
        .ok_or_else(|| anyhow::anyhow!("daemon closed connection"))?;
    let reply: Reply = serde_json::from_str(&reply_line)?;
    if reply.ok {
        Ok(reply.data.unwrap_or(serde_json::Value::Null))
    } else {
        anyhow::bail!("{}", reply.error.unwrap_or_else(|| "unknown error".into()))
    }
}

/// Map a human command line (e.g. `"sync list"`)
/// to (cmd, args) and send it. Prints a human-readable result.
pub async fn send_command_line(line: &str) -> anyhow::Result<()> {
    let (cmd, args) = parse_command(line)?;
    match cmd.as_str() {
        "help" => {
            print_help();
            return Ok(());
        }
        "quit" => return Ok(()),
        _ => {}
    }
    let data = call(&cmd, args.as_deref()).await?;
    print_result(&cmd, &data);
    Ok(())
}

fn print_help() {
    println!("Supported commands:");
    println!("  help(?)              Show this help");
    println!("  status(st)           Show sync state");
    println!("  pending(p)           Show pending transfer count");
    println!("  sync(s) list(ls)     List sync folders");
    println!("  sync(s) add <local> [remote]   Add sync folder");
    println!("  sync(s) remove(rm) <target>    Remove sync folder");
    println!("  sync(s) pause        Pause syncing");
    println!("  sync(s) resume       Resume syncing");
    println!("  tfa <code>           Supply 2FA code");
    println!("  auth <password>      Supply account password");
    println!("  authsave <password>  Supply password and save it");
    println!("  finalize(f)          Stop the daemon");
    println!("  quit(q)              Exit");
}

/// Parse a command phrase into (cmd, args).
pub fn parse_command(line: &str) -> anyhow::Result<(String, Option<String>)> {
    let mut it = line.split_whitespace();
    let first = it.next().unwrap_or("").to_ascii_lowercase();
    let rest: Vec<&str> = it.collect();
    let rest_str = rest.join(" ");

    // Aliases for the top-level word.
    let (group, sub) = match first.as_str() {
        "s" | "sync" => {
            let s = rest.first().map(|s| s.to_ascii_lowercase()).unwrap_or_default();
            ("sync", Some(s))
        }
        "st" | "status" => return Ok(("status".into(), None)),
        "p" | "pending" => return Ok(("pending".into(), None)),
        "tfa" => return Ok(("tfa".into(), nonempty(rest_str))),
        "tfa_sms" | "tfasms" => return Ok(("tfa_sms".into(), None)),
        "tfa_notify" | "tfanotify" | "tfa_push" => return Ok(("tfa_notify".into(), None)),
        "authsave" => return Ok(("authsave".into(), nonempty(rest_str))),
        "auth" => return Ok(("auth".into(), nonempty(rest_str))),
        "f" | "finalize" | "shutdown" | "bye" => {
            return Ok(("finalize".into(), None))
        }
        "help" | "?" => return Ok(("help".into(), None)),
        "quit" | "q" => return Ok(("quit".into(), None)),
        other => anyhow::bail!("unknown command: {}", other),
    };

    match group {
        "sync" => {
            let s = sub.unwrap_or_default();
            match s.as_str() {
                "list" | "ls" | "" => Ok(("sync_list".into(), None)),
                "pause" => Ok(("sync_pause".into(), None)),
                "resume" => Ok(("sync_resume".into(), None)),
                "add" => {
                    // args: <local> [remote]  →  JSON spec (comma-safe)
                    let args: Vec<&str> = rest[1..].to_vec();
                    if args.is_empty() {
                        anyhow::bail!("usage: sync add <local> [remote]");
                    }
                    let remote = if args.len() > 1 {
                        Some(args[1..].join(" "))
                    } else {
                        None
                    };
                    let spec = serde_json::json!({
                        "local": args[0],
                        "remote": remote,
                    })
                    .to_string();
                    Ok(("sync_add".into(), Some(spec)))
                }
                "remove" | "rm" | "stop" => {
                    let target = rest.get(1).copied().unwrap_or("");
                    if target.is_empty() {
                        anyhow::bail!("usage: sync remove <target>");
                    }
                    Ok(("sync_remove".into(), Some(target.to_string())))
                }
                other => anyhow::bail!("unknown sync command: {}", other),
            }
        }
        _ => unreachable!(),
    }
}

fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} {}", n, UNITS[0])
    } else {
        format!("{:.1} {}", v, UNITS[i])
    }
}

fn nonempty(s: String) -> Option<String> {
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}

/// Print a reply payload in human-readable form.
fn print_result(cmd: &str, data: &serde_json::Value) {
    match cmd {
        "status" => {
            let st = data["status"].as_str().unwrap_or("unknown");
            let pending = data["pending"].as_u64().unwrap_or(0);
            let tbytes = data["transferbytes"].as_u64().unwrap_or(0);
            if tbytes > 0 {
                println!(
                    "status: {} ({} pending, {} queued)",
                    st,
                    pending,
                    human_bytes(tbytes)
                );
            } else {
                println!("status: {} ({} pending)", st, pending);
            }
            if let Some(v) = data["version"].as_str() {
                println!("version: {}", v);
            }
            let total = data["totalsize"].as_u64().unwrap_or(0);
            if total > 0 {
                let used = data["usedspace"].as_u64().unwrap_or(0);
                let free = data["freespace"].as_u64().unwrap_or(0);
                println!(
                    "storage: {} / {} used, {} free",
                    human_bytes(used),
                    human_bytes(total),
                    human_bytes(free)
                );
            }
        }
        "pending" => {
            println!("{}", data.as_u64().unwrap_or(0));
        }
        "sync_list" => {
            if let Some(arr) = data.as_array() {
                if arr.is_empty() {
                    println!("(no sync folders)");
                } else {
                    for item in arr {
                        println!("{}", item.as_str().unwrap_or(""));
                    }
                }
            }
        }
        _ => {
            if let Some(s) = data.as_str() {
                println!("{}", s);
            } else {
                println!("{}", data);
            }
        }
    }
}
