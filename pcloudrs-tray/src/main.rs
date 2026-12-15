//! pcloudrs-tray — launcher + system-tray frontend for pcloudrs.
//!
//! On start it makes sure the daemon is running (spawning `pcloudrs -d`
//! if needed), shows live status via the RPC socket, prompts for
//! credentials/2FA through zenity when auth requires it, and restarts
//! the daemon if it dies. "Quit Tray" finalizes the daemon (unmounting
//! the FUSE filesystem) before exiting.
//!
//! No GUI toolkit is linked — the binary is tiny and idles at ~0 CPU.

use ksni::blocking::TrayMethods;
use ksni::menu::*;
use ksni::{Icon, Status, ToolTip, Tray};
use pcloudrs::db::Db;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

static QUITTING: AtomicBool = AtomicBool::new(false);

#[derive(Debug)]
struct TrayState {
    /// e.g. "connected (mounted, 3 pending)" or "daemon not running"
    status_text: String,
    /// raw status word for status()/coloring
    status_word: String,
    mounted: bool,
    /// Account quota in bytes (0 = unknown).
    used: u64,
    total: u64,
    free: u64,
    /// Bytes queued or in flight across all transfers.
    tbytes: u64,
}

impl Default for TrayState {
    fn default() -> Self {
        Self {
            status_text: "starting…".into(),
            status_word: "unknown".into(),
            mounted: false,
            used: 0,
            total: 0,
            free: 0,
            tbytes: 0,
        }
    }
}

impl Tray for TrayState {
    fn id(&self) -> String {
        "pcloudrs".into()
    }

    fn title(&self) -> String {
        "pcloudrs".into()
    }

    fn status(&self) -> Status {
        match self.status_word.as_str() {
            "connected" | "loading" | "syncing" => Status::Active,
            "2fa-required" | "error" | "authenticating" => Status::NeedsAttention,
            _ => Status::Passive,
        }
    }

    fn icon_pixmap(&self) -> Vec<Icon> {
        let connected = matches!(
            self.status_word.as_str(),
            "connected" | "loading" | "syncing" | "paused"
        );
        vec![cloud_icon(connected && self.mounted)]
    }

    fn tool_tip(&self) -> ToolTip {
        ToolTip {
            title: "pcloudrs".into(),
            description: self.status_text.clone(),
            ..Default::default()
        }
    }

    /// Left-click: open the mounted drive in the file manager.
    fn activate(&mut self, _x: i32, _y: i32) {
        if self.mounted {
            open_mount();
        } else {
            show_info("pCloud drive is not mounted.");
        }
    }

    fn menu(&self) -> Vec<ksni::MenuItem<Self>> {
        let mut items: Vec<ksni::MenuItem<Self>> = vec![
            StandardItem {
                label: self.status_text.clone(),
                enabled: false,
                ..Default::default()
            }
            .into(),
        ];
        if self.total > 0 {
            items.push(
                StandardItem {
                    label: format!(
                        "Storage: {} / {} used ({} free)",
                        human_bytes(self.used),
                        human_bytes(self.total),
                        human_bytes(self.free)
                    ),
                    enabled: false,
                    ..Default::default()
                }
                .into(),
            );
        }
        if self.tbytes > 0 {
            items.push(
                StandardItem {
                    label: format!(
                        "Transfers: {} left — click for details",
                        human_bytes(self.tbytes)
                    ),
                    activate: Box::new(|_| show_pending_transfers()),
                    ..Default::default()
                }
                .into(),
            );
        }
        items.extend(vec![
            MenuItem::Separator,
            StandardItem {
                label: "Open Mount".into(),
                enabled: self.mounted,
                activate: Box::new(|_| open_mount()),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: "Pause Sync".into(),
                activate: Box::new(|_| spawn_rpc("sync_pause", None)),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: "Resume Sync".into(),
                activate: Box::new(|_| spawn_rpc("sync_resume", None)),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: "Sign In…".into(),
                activate: Box::new(|_| {
                    std::thread::spawn(|| {
                        // Always collect username+password — covers first
                        // run, expired tokens, and account switching. If
                        // the account has 2FA the daemon flips to
                        // "2fa-required" and the poller prompts for the
                        // code automatically.
                        let Some((user, pass)) = zenity_login() else {
                            return;
                        };
                        store_username(&user);
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        submit_password(&rt, &pass);
                    });
                }),
                ..Default::default()
            }
            .into(),
            MenuItem::Separator,
            StandardItem {
                label: "Settings…".into(),
                activate: Box::new(|_| open_config_gui()),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: "Quit (stops daemon)".into(),
                activate: Box::new(|_| quit()),
                ..Default::default()
            }
            .into(),
            MenuItem::Separator,
            StandardItem {
                label: format!("pcloudrs v{}", env!("CARGO_PKG_VERSION")),
                enabled: false,
                ..Default::default()
            }
            .into(),
        ]);
        items
    }
}

/// Fire an RPC call on a helper thread (menu callbacks are sync).
fn spawn_rpc(cmd: &'static str, args: Option<&'static str>) {
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _ = rt.block_on(pcloudrs::rpc::client::call(cmd, args));
    });
}

/// Graceful shutdown: tell the daemon to finalize (unmount + exit),
/// then leave. The daemon keeps no state we need afterwards.
fn quit() {
    QUITTING.store(true, Ordering::SeqCst);
    std::thread::spawn(|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _ = rt.block_on(pcloudrs::rpc::client::call("finalize", None));
        std::thread::sleep(Duration::from_millis(800));
        std::process::exit(0);
    });
}

/// Show live transfer progress: a zenity --progress bar fed with fresh
/// RPC values every couple of seconds until the queue drains.
fn show_pending_transfers() {
    std::thread::spawn(|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let poll = |rt: &tokio::runtime::Runtime| {
            rt.block_on(pcloudrs::rpc::client::call("transfers", None))
                .ok()
                .and_then(|v| v.as_array().cloned())
                .unwrap_or_default()
        };
        if poll(&rt).is_empty() {
            let _ = zenity(&["--info", "--text=No transfers queued."]);
            return;
        }
        let mut child = match std::process::Command::new("zenity")
            .args([
                "--progress",
                "--auto-close",
                "--title=pcloudrs — transfers",
                "--text=Starting…",
            ])
            .stdin(std::process::Stdio::piped())
            .spawn()
        {
            Ok(c) => c,
            Err(_) => return,
        };
        let Some(mut stdin) = child.stdin.take() else {
            return;
        };
        use std::io::Write;
        // Session accounting: bytes ever queued vs bytes finished, so the
        // bar doesn't jump backwards when a job completes and leaves.
        let mut seen: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();
        let mut completed = 0u64;
        let mut total = 0u64;
        loop {
            let rows = poll(&rt);
            let mut in_flight_done = 0u64;
            let mut left = 0u64;
            let mut present = std::collections::HashSet::new();
            for t in &rows {
                let name = t["name"].as_str().unwrap_or("").to_string();
                let size = t["size"].as_u64().unwrap_or(0);
                let done = t["done"].as_u64().unwrap_or(0);
                present.insert(name.clone());
                // Streaming uploads grow `size` as the file is written —
                // grow `total` with it or the bar pins at 100% early.
                match seen.get_mut(&name) {
                    Some(s) => {
                        if size > *s {
                            total += size - *s;
                            *s = size;
                        }
                    }
                    None => {
                        seen.insert(name, size);
                        total += size;
                    }
                }
                in_flight_done += done.min(size);
                left += size.saturating_sub(done);
            }
            // Jobs that vanished finished (or failed) — count them done.
            let vanished: Vec<String> = seen
                .keys()
                .filter(|n| !present.contains(*n))
                .cloned()
                .collect();
            for n in vanished {
                completed += seen.remove(&n).unwrap_or(0);
            }
            let pct = if total > 0 {
                ((completed + in_flight_done) * 100 / total).min(100)
            } else {
                0
            };
            // Single transfer: show the file's own upload progress —
            // `size` is the staged size so far (final once closed).
            let label = if rows.len() == 1 {
                let t = &rows[0];
                let name = t["name"].as_str().unwrap_or("transfer");
                let size = t["size"].as_u64().unwrap_or(0);
                let done = t["done"].as_u64().unwrap_or(0);
                format!(
                    "{} — {}/{} uploaded",
                    name,
                    human_bytes(done.min(size)),
                    human_bytes(size)
                )
            } else {
                format!(
                    "{} left — {} transfers",
                    human_bytes(left),
                    rows.len()
                )
            };
            // zenity --progress protocol: "PCT" line then "# text" line.
            if writeln!(stdin, "{}\n# {}", pct, label).is_err() {
                break; // user closed the dialog
            }
            if rows.is_empty() {
                let _ = writeln!(stdin, "100\n# Done");
                break; // queue drained — --auto-close finishes at 100%
            }
            std::thread::sleep(std::time::Duration::from_secs(2));
        }
        drop(stdin);
        let _ = child.wait();
    });
}

// ---------------------------------------------------------------------
// zenity prompts
// ---------------------------------------------------------------------

/// Run a zenity command; returns trimmed stdout on success (exit 0).
fn zenity(args: &[&str]) -> Option<String> {
    let out = std::process::Command::new("zenity")
        .args(args)
        .stdin(std::process::Stdio::null())
        .output()
        .ok()?;
    if out.status.success() {
        let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    } else {
        None
    }
}

/// Masked password prompt (`zenity --password`).
fn zenity_password(text: &str) -> Option<String> {
    zenity(&[
        "--password",
        "--title=pcloudrs",
        &format!("--text={}", text),
    ])
}

/// 2FA code entry.
fn zenity_tfa() -> Option<String> {
    zenity(&[
        "--entry",
        "--title=pcloudrs",
        "--text=Enter the 2FA code from your authenticator app:",
    ])
}

/// First-run sign-in: username + password via zenity forms.
/// Returns (username, password).
fn zenity_login() -> Option<(String, String)> {
    let out = std::process::Command::new("zenity")
        .args([
            "--forms",
            "--title=pcloudrs Sign In",
            "--text=Enter your pCloud credentials",
            "--add-entry=Username or email",
            "--add-password=Password",
            "--separator=\n",
        ])
        .stdin(std::process::Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    parse_zenity_login(&String::from_utf8_lossy(&out.stdout))
}

fn parse_zenity_login(text: &str) -> Option<(String, String)> {
    let (user, pass) = text.split_once('\n')?;
    let user = user.trim().to_string();
    let pass = pass.strip_suffix('\n').unwrap_or(pass).to_string();
    if user.is_empty() || pass.is_empty() {
        return None;
    }
    Some((user, pass))
}

// ---------------------------------------------------------------------
// daemon lifecycle
// ---------------------------------------------------------------------

fn open_db() -> Option<Db> {
    let path = pcloudrs::paths::db_path()?;
    Db::open(&path).ok()
}

fn stored_username() -> Option<String> {
    let db = open_db()?;
    db.get_setting("username")
        .ok()
        .flatten()
        .filter(|u| !u.is_empty())
}

fn store_username(user: &str) {
    if let Some(db) = open_db() {
        let _ = db.set_setting("username", user);
    }
}

/// Search ancestor dirs of this executable for `<dir>/target/<profile>/<name>`,
/// covering both the workspace layout (<repo>/target/…) and the old
/// per-crate layout (<repo>/<crate>/target/…).
fn find_in_repo_targets(name: &str) -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    for dir in exe.ancestors().skip(1).take(6) {
        for profile in ["release", "debug"] {
            let p = dir.join("target").join(profile).join(name);
            if p.exists() {
                return Some(p);
            }
        }
    }
    // Per-crate target dirs from before the workspace conversion.
    for dir in exe.ancestors().skip(1).take(6) {
        for sub in ["pcloudrs-gui", "pcloudrs-tray", "."] {
            for profile in ["release", "debug"] {
                let p = dir.join(sub).join("target").join(profile).join(name);
                if p.exists() {
                    return Some(p);
                }
            }
        }
    }
    None
}

fn sibling_program(exe: &std::path::Path, name: &str) -> Option<PathBuf> {
    let path = exe.parent()?.join(name);
    path.is_file().then_some(path)
}

/// Locate the pcloudrs binary: alongside this exe, repo-relative, cwd, then PATH.
fn pcloudrs_path() -> PathBuf {
    if let Some(p) = std::env::current_exe()
        .ok()
        .and_then(|exe| sibling_program(&exe, "pcloudrs"))
    {
        return p;
    }
    if let Some(p) = find_in_repo_targets("pcloudrs") {
        return p;
    }
    for c in ["./target/release/pcloudrs", "./target/debug/pcloudrs"] {
        let p = PathBuf::from(c);
        if p.exists() {
            return p;
        }
    }
    PathBuf::from("pcloudrs") // last resort: hope it's on PATH
}

/// Launch the configuration window without blocking the tray.
fn open_config_gui() {
    std::thread::spawn(|| {
        let sibling = std::env::current_exe()
            .ok()
            .and_then(|exe| sibling_program(&exe, "pcloudrs-gui"));
        let program = sibling
            .or_else(|| find_in_repo_targets("pcloudrs-gui"))
            .unwrap_or_else(|| PathBuf::from("pcloudrs-gui"));
        let result = std::process::Command::new(&program)
            .stdin(std::process::Stdio::null())
            .spawn()
            .and_then(|mut child| child.wait());
        let error = match result {
            Ok(status) if status.success() => return,
            Ok(status) => format!("Settings exited with {status}"),
            Err(error) => format!("Could not open settings: {error}"),
        };
        show_error(&format!("{error} ({})", program.display()));
    });
}

fn show_error(message: &str) {
    eprintln!("{message}");
    if let Err(error) = std::process::Command::new("zenity")
        .args(["--error", "--title=pcloudrs", &format!("--text={message}")])
        .status()
    {
        eprintln!("Could not show error: {error}");
    }
}

fn show_info(message: &str) {
    let _ = std::process::Command::new("zenity")
        .args(["--info", "--title=pcloudrs", &format!("--text={message}")])
        .status();
}

fn open_mount() {
    std::thread::spawn(|| {
        let result = (|| -> Result<(), String> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|error| error.to_string())?;
            let response = rt
                .block_on(pcloudrs::rpc::client::call("mount_path", None))
                .map_err(|error| format!("{error:#}"))?;
            launch_file_manager(&response, std::ffi::OsStr::new("xdg-open"))
        })();
        if let Err(error) = result {
            show_error(&format!("Could not open mount: {error}"));
        }
    });
}

fn launch_file_manager(
    response: &serde_json::Value,
    program: &std::ffi::OsStr,
) -> Result<(), String> {
    let path = response
        .as_str()
        .filter(|path| std::path::Path::new(path).is_absolute())
        .ok_or("daemon returned an invalid mount path")?;
    let status = std::process::Command::new(program)
        .arg(path)
        .stdin(std::process::Stdio::null())
        .status()
        .map_err(|error| format!("could not launch xdg-open: {error}"))?;
    if !status.success() {
        return Err(format!("xdg-open exited with {status}"));
    }
    Ok(())
}

/// Make sure the daemon is running. Prompts for credentials via zenity
/// on first run. Returns true if a spawn was attempted.
fn ensure_daemon(last_spawn: &mut Instant, next_login_prompt: &mut Instant) -> bool {
    if pcloudrs::rpc::client::daemon_running() {
        return false;
    }
    if last_spawn.elapsed() < Duration::from_secs(15) {
        return false; // give a recent spawn time to bind its socket
    }

    // Need a username before the daemon can authenticate. It's persisted
    // in data.db after the first successful login.
    let mut password: Option<String> = None;
    if stored_username().is_none() {
        if Instant::now() < *next_login_prompt {
            return true; // user cancelled recently — back off
        }
        match zenity_login() {
            Some((user, pass)) => {
                store_username(&user);
                password = Some(pass);
            }
            None => {
                // User cancelled — open the config GUI as a fallback and
                // don't re-prompt for a while.
                open_config_gui();
                *last_spawn = Instant::now();
                *next_login_prompt = Instant::now() + Duration::from_secs(120);
                return true;
            }
        }
    }

    let bin = pcloudrs_path();
    let mut cmd = std::process::Command::new(&bin);
    cmd.arg("-d"); // daemonize
                   // Settings saved by the config GUI (~/.config/pcloudrs/config.json).
    let config = pcloudrs::config::PCloudConfig::load();
    config.apply_to_command(&mut cmd);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    if let Some(p) = &password {
        cmd.env("PCLOUD_ACCOUNT_PASSWORD", p);
    }
    match cmd.spawn() {
        Ok(_) => *last_spawn = Instant::now(),
        Err(e) => eprintln!("pcloudrs-tray: failed to spawn {}: {}", bin.display(), e),
    }
    true
}

/// Submit a password collected from zenity to the running daemon.
fn submit_password(rt: &tokio::runtime::Runtime, pass: &str) {
    let config = match pcloudrs::config::PCloudConfig::try_load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("pcloudrs-tray: cannot load settings for sign-in: {error:#}");
            return;
        }
    };
    let command = if config.save_password {
        "authsave"
    } else {
        "auth"
    };
    if let Err(error) = rt.block_on(pcloudrs::rpc::client::call(command, Some(pass))) {
        eprintln!("pcloudrs-tray: sign-in: {error:#}");
    }
}

/// Prompt for a 2FA code and submit it; retries while the daemon is
/// still in 2fa-required (up to `max` attempts).
fn tfa_prompt_loop(rt: &tokio::runtime::Runtime, max: u32) {
    for _ in 0..max {
        let Some(code) = zenity_tfa() else { return }; // cancelled
        let _ = rt.block_on(pcloudrs::rpc::client::call("tfa", Some(&code)));
        std::thread::sleep(Duration::from_secs(2));
        // Did it take?
        if let Ok(v) = rt.block_on(pcloudrs::rpc::client::call("status", None)) {
            if v["status"].as_str() != Some("2fa-required") {
                return;
            }
        } else {
            return;
        }
    }
}

// ---------------------------------------------------------------------
// status poller
// ---------------------------------------------------------------------

fn status_loop(tx: mpsc::Sender<(String, String, bool, u64, u64, u64, u64)>) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut last_spawn = Instant::now() - Duration::from_secs(60);
    let mut next_login_prompt = Instant::now() - Duration::from_secs(60);
    let mut prev_word = String::new();
    let mut auth_prompted = false; // one password prompt per daemon run

    loop {
        if QUITTING.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(200));
            continue;
        }

        if !pcloudrs::rpc::client::daemon_running() {
            ensure_daemon(&mut last_spawn, &mut next_login_prompt);
            let _ = tx.send(("starting".into(), "starting daemon…".into(), false, 0, 0, 0, 0));
            prev_word.clear();
            auth_prompted = false;
            std::thread::sleep(Duration::from_secs(2));
            continue;
        }

        let update = match rt.block_on(pcloudrs::rpc::client::call("status", None)) {
            Ok(v) => {
                let word = v["status"].as_str().unwrap_or("unknown").to_string();
                let pending = v["pending"].as_u64().unwrap_or(0);
                let mounted = v["mounted"].as_bool().unwrap_or(false);
                let used = v["usedspace"].as_u64().unwrap_or(0);
                let total = v["totalsize"].as_u64().unwrap_or(0);
                let free = v["freespace"].as_u64().unwrap_or(0);
                let tbytes = v["transferbytes"].as_u64().unwrap_or(0);
                let text = format_status_text(&word, pending, mounted);
                (word, text, mounted, used, total, free, tbytes)
            }
            Err(error) => (
                "unknown".into(),
                format!("status unavailable: {error:#}"),
                false,
                0,
                0,
                0,
                0,
            ),
        };

        // React to auth-state transitions.
        if update.0 == "2fa-required" && prev_word != "2fa-required" {
            tfa_prompt_loop(&rt, 3);
        } else if update.0 == "error" && prev_word != "error" && !auth_prompted {
            // Likely a rejected stored token/password — offer re-auth once.
            auth_prompted = true;
            if let Some(pass) = zenity_password("pcloudrs — sign in again") {
                submit_password(&rt, &pass);
            }
        }
        prev_word = update.0.clone();

        if tx.send(update).is_err() {
            return;
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

fn format_status_text(word: &str, pending: u64, mounted: bool) -> String {
    let mount_text = if mounted { "mounted" } else { "not mounted" };
    format!("{} ({}, {} pending)", word, mount_text, pending)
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

// ---------------------------------------------------------------------
// tray icon
// ---------------------------------------------------------------------

/// 22x22 ARGB cloud glyph, generated — no icon-theme dependency.
fn cloud_icon(connected_and_mounted: bool) -> Icon {
    const W: usize = 22;
    const H: usize = 22;
    let circles = [
        (7.0f32, 13.0f32, 4.6f32),
        (11.5, 10.5, 5.2),
        (15.5, 13.5, 4.2),
        (11.0, 15.5, 5.4),
    ];
    let mut data = Vec::with_capacity(W * H * 4);
    for y in 0..H {
        for x in 0..W {
            let (fx, fy) = (x as f32 + 0.5, y as f32 + 0.5);
            let inside = circles.iter().any(|(cx, cy, r)| {
                let dx = fx - cx;
                let dy = fy - cy;
                dx * dx + dy * dy <= r * r
            });
            let (a, r, g, b) = if inside {
                if connected_and_mounted {
                    (255, 30, 130, 210)
                } else {
                    (255, 145, 145, 145)
                }
            } else {
                (0, 0, 0, 0)
            };
            data.extend_from_slice(&[a, r, g, b]); // ARGB, network byte order
        }
    }
    Icon {
        width: W as i32,
        height: H as i32,
        data,
    }
}

/// `--daemon`/`-d`: double-fork + setsid so `nix run . -- --daemon` (or an
/// autostart entry) returns immediately while the tray keeps running.
fn maybe_daemonize() {
    let daemon = std::env::args().any(|a| a == "--daemon" || a == "-d");
    if !daemon {
        return;
    }
    unsafe {
        if libc::fork() > 0 {
            std::process::exit(0);
        }
        libc::setsid();
        if libc::fork() > 0 {
            std::process::exit(0);
        }
        let fd = libc::open(c"/dev/null".as_ptr(), libc::O_RDWR);
        if fd >= 0 {
            libc::dup2(fd, 0);
            libc::dup2(fd, 1);
            libc::dup2(fd, 2);
        }
    }
}

fn main() {
    maybe_daemonize();
    let tray = TrayState::default();
    let handle = tray.spawn().expect("failed to register tray icon");

    let (tx, rx) = mpsc::channel::<(String, String, bool, u64, u64, u64, u64)>();
    std::thread::spawn(move || status_loop(tx));

    while let Ok((word, text, mounted, used, total, free, tbytes)) = rx.recv() {
        handle.update(|t: &mut TrayState| {
            t.status_word = word.clone();
            t.status_text = text.clone();
            t.mounted = mounted;
            t.used = used;
            t.total = total;
            t.free = free;
            t.tbytes = tbytes;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;

    #[test]
    fn login_form_parses_credentials_without_trimming_password() {
        assert_eq!(
            parse_zenity_login(" user@example.com \n pass|word \n"),
            Some(("user@example.com".into(), " pass|word ".into()))
        );
        assert!(parse_zenity_login("user\n\n").is_none());
    }

    #[test]
    fn tray_status_reports_mount_state_and_icons_distinguish_unhealthy_state() {
        assert_eq!(
            format_status_text("connected", 3, true),
            "connected (mounted, 3 pending)"
        );
        assert_eq!(
            format_status_text("connected", 0, false),
            "connected (not mounted, 0 pending)"
        );
        assert_eq!(
            format_status_text("syncing", 2, true),
            "syncing (mounted, 2 pending)"
        );

        let icon = |status_word: &str, mounted| {
            TrayState {
                status_word: status_word.into(),
                mounted,
                ..Default::default()
            }
            .icon_pixmap()[0]
                .data
                .clone()
        };
        let connected_and_mounted = icon("connected", true);
        assert_ne!(connected_and_mounted, icon("connected", false));
        assert_ne!(connected_and_mounted, icon("error", true));
    }

    #[test]
    fn open_mount_menu_is_enabled_only_when_mounted() {
        for mounted in [false, true] {
            let tray = TrayState {
                mounted,
                ..Default::default()
            };
            let enabled = tray.menu().into_iter().find_map(|item| match item {
                MenuItem::Standard(item) if item.label == "Open Mount" => Some(item.enabled),
                _ => None,
            });
            assert_eq!(enabled, Some(mounted));
        }
    }

    #[test]
    fn file_manager_receives_mount_path_as_one_argument() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("pcloudrs-open-test-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let program = dir.join("opener");
        std::fs::write(
            &program,
            "#!/bin/sh\n[ \"$#\" -eq 1 ] && [ \"$1\" = '/tmp/drive space;name' ]\n",
        )
        .unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(launch_file_manager(
            &serde_json::json!("/tmp/drive space;name"),
            program.as_os_str()
        )
        .is_ok());
        assert!(
            launch_file_manager(&serde_json::json!("relative/path"), program.as_os_str()).is_err()
        );
        assert!(launch_file_manager(&serde_json::json!("/wrong"), program.as_os_str()).is_err());
        std::fs::remove_file(program).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn sign_in_respects_save_setting_and_finds_sibling() {
        let dir = std::env::temp_dir().join(format!("pcloudrs-tray-test-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        std::env::set_var("HOME", &dir);
        std::env::set_var("XDG_CONFIG_HOME", dir.join("config"));
        let daemon = dir.join("pcloudrs");
        std::fs::write(&daemon, "").unwrap();
        assert_eq!(
            sibling_program(&dir.join("pcloudrs-tray"), "pcloudrs"),
            Some(daemon.clone())
        );
        assert!(sibling_program(&dir.join("pcloudrs-tray"), "missing").is_none());

        let socket = pcloudrs::paths::rpc_sock_path().unwrap();
        let listener = UnixListener::bind(&socket).unwrap();
        let server = std::thread::spawn(move || {
            let mut commands = Vec::new();
            for stream in listener.incoming().take(2) {
                let mut stream = stream.unwrap();
                let mut line = String::new();
                BufReader::new(&stream).read_line(&mut line).unwrap();
                let request: pcloudrs::rpc::Request = serde_json::from_str(&line).unwrap();
                commands.push(request.cmd);
                stream.write_all(b"{\"ok\":true}\n").unwrap();
            }
            commands
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut config = pcloudrs::config::PCloudConfig::default();
        config.save().unwrap();
        submit_password(&rt, "test-password");
        config.save_password = true;
        config.save().unwrap();
        submit_password(&rt, "test-password");
        assert_eq!(server.join().unwrap(), ["auth", "authsave"]);

        std::fs::remove_file(socket).unwrap();
        std::fs::remove_dir(dir.join(".pcloud")).unwrap();
        std::fs::remove_file(dir.join("config/pcloudrs/config.json")).unwrap();
        std::fs::remove_dir(dir.join("config/pcloudrs")).unwrap();
        std::fs::remove_dir(dir.join("config")).unwrap();
        std::fs::remove_file(daemon).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
