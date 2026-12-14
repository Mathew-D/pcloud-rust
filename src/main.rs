//! pcloudrs — pCloud console client (Rust reimplementation).
//!
//! CLI-compatible with the original C `pcloudrs`:
//!   pcloudrs -u user [-p] [-d] [-m mountpoint] [--cache-size GB]
//!   pcloudrs -k            (interactive command prompt over stdin/stdout)
//!   pcloudrs cmd <command> (one-shot command to running daemon)

use std::io::{BufRead, IsTerminal};

use clap::{Parser, Subcommand};
use pcloudrs::settings::{Config, SyncType};
use pcloudrs::{info, log, paths};

#[derive(Parser)]
#[command(name = "pcloudrs", version, about = "pCloud console client")]
struct Cli {
    /// pCloud username/email.
    #[arg(short = 'u', long = "username", env = "PCLOUD_USER")]
    username: Option<String>,

    /// Ask for the pCloud password interactively.
    #[arg(short = 'p', long = "ask-password")]
    ask_password: bool,

    /// pCloud password (prefer env PCLOUD_ACCOUNT_PASSWORD / PCLOUD_PASS).
    #[arg(long = "password", env = "PCLOUD_ACCOUNT_PASSWORD", hide_env_values = true)]
    password: Option<String>,

    /// pCloud 2FA code.
    #[arg(short = 't', long = "tfa-code", env = "PCLOUD_TFA_CODE")]
    tfa_code: Option<String>,

    /// Trust this device (skip 2FA on future logins).
    #[arg(short = 'r', long = "trusted-device")]
    trusted_device: bool,

    /// Ask for crypto password (unsupported — crypto folders not implemented).
    #[arg(short = 'c', long = "crypto")]
    crypto: bool,

    /// Use account password as crypto password.
    #[arg(long = "pass-as-crypto")]
    pass_as_crypto: bool,

    /// Run as a background daemon.
    #[arg(short = 'd', long = "daemonize", env = "PCLOUD_DAEMONIZE")]
    daemonize: bool,

    /// Keep parent process alive and process commands.
    #[arg(short = 'o', long = "commands")]
    commands: bool,

    /// Open command prompt to interact with running daemon.
    #[arg(short = 'k', long = "commands-only")]
    commands_only: bool,

    /// Register a new pCloud account (unsupported).
    #[arg(short = 'n', long = "new-user")]
    new_user: bool,

    /// Save user password in the database.
    #[arg(short = 's', long = "save-password")]
    save_password: bool,

    /// Sync folder type for `sync add`.
    #[arg(long = "sync-type", value_parser = ["sync", "upload", "download"])]
    sync_type: Option<String>,

    /// Run in foreground (don't daemonize).
    #[arg(short = 'f', long = "foreground", env = "PCLOUD_FOREGROUND")]
    foreground: bool,

    /// Cache size in GB (C client semantics; 1-1024).
    #[arg(long = "cache-size", env = "PCLOUD_CACHE_SIZE_GB")]
    cache_size: Option<u64>,

    /// Log file path.
    #[arg(long = "log-path", env = "PCLOUD_LOG_PATH")]
    log_path: Option<std::path::PathBuf>,

    /// Log level: error|warning|info|notice|debug|none.
    #[arg(long = "log-level", env = "PCLOUD_LOG_LEVEL", default_value = "info")]
    log_level: String,

    /// Log filesystem events to this file.
    #[arg(long = "fs-event-log", env = "PCLOUD_FS_EVENT_LOG")]
    fs_event_log: Option<std::path::PathBuf>,

    /// Extra FUSE mount options (comma-separated), e.g. `-O nonempty,allow_other`.
    #[arg(short = 'O', long = "fuse-opts", visible_alias = "fuse-options", env = "PCLOUD_FUSE_OPTS")]
    fuse_opts: Option<String>,

    /// Authentication token (skips password login).
    #[arg(long = "auth-token", env = "PCLOUD_AUTH", hide_env_values = true)]
    auth_token: Option<String>,

    /// Do not mount the FUSE filesystem.
    #[arg(long = "no-mount")]
    no_mount: bool,

    /// Crypto folder password.
    #[arg(long = "crypto-password", env = "PCLOUD_CRYPTO_PASSWORD", hide_env_values = true)]
    crypto_password: Option<String>,

    /// Don't prompt for confirmation.
    #[arg(short = 'y', long = "yes", conflicts_with = "pass_as_crypto")]
    yes: bool,

    /// Mount point for the FUSE filesystem.
    #[arg(short = 'm', long = "mount-point", alias = "mountpoint")]
    mount_point: Option<std::path::PathBuf>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Manage sync folders.
    Sync {
        #[command(subcommand)]
        action: SyncAction,
    },
    /// Send a command to a running pcloudrs instance.
    Cmd {
        /// Command words (e.g. `status`, `sync`, `list`, `crypto start <pw>`).
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        words: Vec<String>,
    },
    /// Show account status.
    Status,
    /// Mount the pCloud filesystem.
    Mount {
        /// Mount point.
        point: Option<std::path::PathBuf>,
    },
}

#[derive(Subcommand)]
enum SyncAction {
    /// Add a sync folder.
    Add {
        /// Local path.
        local: std::path::PathBuf,
        /// Remote path in pCloud (default: folder id 0 / same name).
        remote: Option<String>,
        /// Sync type for this folder: sync|upload|download.
        #[arg(long = "type", value_parser = ["sync", "upload", "download"])]
        sync_type: Option<String>,
    },
    /// Remove a sync folder.
    Remove {
        /// Local path or id.
        target: String,
    },
    /// List configured sync folders.
    List,
}

fn build_config(cli: &Cli) -> Config {
    let mut cfg = Config::default();
    if let Some(u) = &cli.username {
        cfg.username = Some(u.clone());
    }
    // Password: --password value, else PCLOUD_PASS, else prompted via -p.
    if let Some(p) = &cli.password {
        cfg.password = Some(p.clone());
    } else if let Ok(p) = std::env::var("PCLOUD_PASS") {
        if !p.is_empty() {
            cfg.password = Some(p);
        }
    }
    if let Some(t) = &cli.tfa_code {
        cfg.tfa_code = Some(t.clone());
    }
    if let Some(t) = &cli.auth_token {
        cfg.auth_token = Some(t.clone());
    }
    if cli.trusted_device {
        cfg.trusted_device = true;
    }
    if let Some(s) = &cli.sync_type {
        cfg.sync_type = SyncType::parse(s).unwrap_or(SyncType::Sync);
    }
    if let Some(c) = cli.cache_size {
        // C client: --cache-size is in GB, stored as bytes in PCLOUD_CACHE_SIZE.
        cfg.cache_size_mb = c.saturating_mul(1024);
    }
    if let Some(l) = &cli.log_path {
        cfg.log_path = Some(l.clone());
    }
    cfg.log_level = cli.log_level.clone();
    if let Some(f) = &cli.fs_event_log {
        cfg.fs_event_log = Some(f.clone());
    }
    if let Some(o) = &cli.fuse_opts {
        cfg.fuse_opts = o.split(',').map(|s| s.trim().to_string()).collect();
    }
    cfg.mount = !cli.no_mount;
    if let Some(p) = &cli.mount_point {
        cfg.mount_point = Some(p.clone());
    }
    if let Some(cp) = &cli.crypto_password {
        cfg.crypt_password = Some(cp.clone());
    }
    cfg.no_confirm = cli.yes;
    cfg.save_password = cli.save_password;
    cfg.foreground = cli.foreground;
    cfg
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let cfg = build_config(&cli);
    log::init(
        log::Level::parse(&cfg.log_level).unwrap_or(log::Level::Info),
        cfg.log_path.clone(),
    );
    info!("pcloudrs starting (pid {})", std::process::id());

    if let Some(dir) = paths::pcloud_dir() {
        info!("using {}", dir.display());
    }

    // Warn about unsupported flags.
    if cli.crypto || cli.pass_as_crypto {
        eprintln!("warning: crypto folders are not supported in this build");
    }
    if cli.new_user {
        eprintln!("warning: new user registration is not supported");
    }
    if cli.commands {
        eprintln!("warning: -o/--commands is ignored (use -k for command mode)");
    }

    // `-k`: interactive command prompt talking to a running daemon.
    if cli.commands_only {
        return run_command_mode();
    }

    // Piped stdin without a subcommand: treat first line as a command
    // (matches the C client's behavior for `echo "status" | pcloudrs`).
    if cli.command.is_none()
        && !cli.foreground
        && !cli.daemonize
        && !std::io::stdin().is_terminal()
    {
        let stdin = std::io::stdin();
        let mut line = String::new();
        if stdin.lock().read_line(&mut line).is_ok() && !line.trim().is_empty() {
            let rt = tokio::runtime::Runtime::new()?;
            return rt.block_on(pcloudrs::rpc::client::send_command_line(line.trim()));
        }
    }

    // Long-running modes daemonize unless -f/--foreground.
    // (`-d/--daemonize` is accepted for CLI compatibility; daemonizing is
    // already the default for the daemon entry points.)
    let long_running = matches!(cli.command, None | Some(Commands::Mount { .. }));
    if cfg.foreground || !long_running {
        return run_command(cli, cfg);
    }
    // Password prompt happens before daemonizing so it can read the tty.
    let cfg = maybe_prompt_password(cli.ask_password, cfg)?;
    // Singleton: don't start a second daemon.
    if let Some(pid) = read_pidfile() {
        if pid != std::process::id() as i32 && unsafe { libc::kill(pid, 0) } == 0 {
            eprintln!("pcloudrs is already running (pid {})", pid);
            return Ok(());
        }
    }
    daemonize()?;
    info!("daemonized, pid {}", std::process::id());
    run_command(cli, cfg)
}

/// If `-p` was passed without a password, prompt on the tty.
fn maybe_prompt_password(ask: bool, mut cfg: Config) -> anyhow::Result<Config> {
    if ask && cfg.password.is_none() {
        // Read without echo so the password doesn't hit scrollback/logs.
        let line = rpassword::prompt_password("Password: ")
            .map_err(|e| anyhow::anyhow!("password prompt failed: {}", e))?;
        let line = line.trim_end().to_string();
        if line.is_empty() {
            anyhow::bail!("empty password");
        }
        cfg.password = Some(line);
    }
    Ok(cfg)
}

fn read_pidfile() -> Option<i32> {
    let p = paths::pid_path()?;
    std::fs::read_to_string(p).ok()?.trim().parse().ok()
}

/// `-k` mode: read command lines from stdin, forward to the daemon socket.
fn run_command_mode() -> anyhow::Result<()> {
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(async {
        let stdin = std::io::stdin();
        let mut lines = stdin.lock().lines();
        println!("pcloudrs command prompt — type 'help' for commands, 'quit' to exit.");
        while let Some(Ok(line)) = lines.next() {
            let line = line.trim().to_string();
            if line.is_empty() {
                continue;
            }
            let lower = line.to_ascii_lowercase();
            if lower == "quit" || lower == "q" {
                break;
            }
            if lower == "help" || lower == "?" {
                print_command_help();
                continue;
            }
            if let Err(e) = pcloudrs::rpc::client::send_command_line(&line).await {
                eprintln!("error: {}", e);
            }
        }
        Ok(())
    })
}

fn print_command_help() {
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
    println!("  crypto start|stop    (unsupported)");
    println!("  finalize(f)          Stop the daemon");
    println!("  quit(q)              Exit");
}

fn run_command(cli: Cli, cfg: Config) -> anyhow::Result<()> {
    let cfg = maybe_prompt_password(cli.ask_password, cfg)?;
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(async move {
        match cli.command {
            Some(Commands::Status) => pcloudrs::app::status_command(&cfg).await,
            Some(Commands::Cmd { words }) => {
                pcloudrs::rpc::client::send_command_line(&words.join(" ")).await
            }
            Some(Commands::Sync { action }) => match action {
                SyncAction::Add {
                    local,
                    remote,
                    sync_type,
                } => {
                    let st = sync_type.as_deref().and_then(SyncType::parse);
                    pcloudrs::app::sync_add(&cfg, &local, remote.as_deref(), st).await
                }
                SyncAction::Remove { target } => {
                    pcloudrs::app::sync_remove(&cfg, &target).await
                }
                SyncAction::List => pcloudrs::app::sync_list(&cfg).await,
            },
            Some(Commands::Mount { point }) => {
                let mut cfg = cfg;
                if let Some(p) = point {
                    cfg.mount_point = Some(p);
                }
                pcloudrs::app::run(&cfg).await
            }
            None => pcloudrs::app::run(&cfg).await,
        }
    })
}

/// Classic double-fork daemonize: detach from terminal, become session
/// leader, redirect stdio to /dev/null.
fn daemonize() -> anyhow::Result<()> {
    unsafe {
        let pid = libc::fork();
        if pid < 0 {
            anyhow::bail!("fork failed: {}", std::io::Error::last_os_error());
        }
        if pid > 0 {
            std::process::exit(0);
        }
        libc::setsid();
        let pid = libc::fork();
        if pid < 0 {
            anyhow::bail!("fork failed: {}", std::io::Error::last_os_error());
        }
        if pid > 0 {
            std::process::exit(0);
        }
        libc::chdir(c"/".as_ptr());
        // Record our pid so tools/GUI can find the daemon.
        if let Some(p) = paths::pid_path() {
            let _ = std::fs::write(p, std::process::id().to_string());
        }
        let fd = libc::open(c"/dev/null".as_ptr(), libc::O_RDWR);
        if fd >= 0 {
            libc::dup2(fd, 0);
            libc::dup2(fd, 1);
            libc::dup2(fd, 2);
            if fd > 2 {
                libc::close(fd);
            }
        }
    }
    Ok(())
}
