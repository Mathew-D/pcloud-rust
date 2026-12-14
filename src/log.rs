//! Minimal leveled logger writing to `~/.pcloud/debug.log` and mirroring
//! WARNING+ to stderr. Replaces the C `pdbg` facility.
//!
//! SIGUSR2 reopens the log file (used by logrotate's postrotate).

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Level {
    /// Logging fully disabled ("NONE").
    Off,
    Error,
    Warning,
    Info,
    Notice,
    Debug,
}

impl Level {
    pub fn parse(s: &str) -> Option<Level> {
        match s.to_ascii_uppercase().as_str() {
            "NONE" => Some(Level::Off),
            "ERROR" => Some(Level::Error),
            "WARNING" | "WARN" => Some(Level::Warning),
            "INFO" => Some(Level::Info),
            "NOTICE" => Some(Level::Notice),
            "DEBUG" => Some(Level::Debug),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Level::Off => "OFF",
            Level::Error => "ERROR",
            Level::Warning => "WARNING",
            Level::Info => "INFO",
            Level::Notice => "NOTICE",
            Level::Debug => "DEBUG",
        }
    }
}

static LEVEL: AtomicU8 = AtomicU8::new(Level::Info as u8);
static FILE: Mutex<Option<std::fs::File>> = Mutex::new(None);
static LOG_PATH: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);
static FS_FILE: Mutex<Option<std::fs::File>> = Mutex::new(None);
static FS_PATH: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);
static REOPEN: AtomicBool = AtomicBool::new(false);
static WATCHER: AtomicBool = AtomicBool::new(false);

extern "C" fn on_sigusr2(_: libc::c_int) {
    // Async-signal-safe: only sets a flag; the watcher thread does the I/O.
    REOPEN.store(true, Ordering::SeqCst);
}

fn reopen_log() {
    let path = LOG_PATH.lock().unwrap().clone();
    if let Some(p) = path {
        if let Ok(f) = OpenOptions::new().create(true).append(true).open(&p) {
            *FILE.lock().unwrap() = Some(f);
        }
    }
    // The fs-events log needs the same treatment or it keeps writing to the
    // rotated-away inode.
    let fs_path = FS_PATH.lock().unwrap().clone();
    if let Some(p) = fs_path {
        if let Ok(f) = OpenOptions::new().create(true).append(true).open(&p) {
            *FS_FILE.lock().unwrap() = Some(f);
        }
    }
}

pub fn init(level: Level, log_path: Option<std::path::PathBuf>) {
    LEVEL.store(level as u8, Ordering::Relaxed);
    let path = log_path.or_else(crate::paths::log_path);
    *LOG_PATH.lock().unwrap() = path.clone();
    if let Some(p) = path {
        if let Ok(f) = OpenOptions::new().create(true).append(true).open(&p) {
            *FILE.lock().unwrap() = Some(f);
        }
    }

    // SIGUSR2 → reopen the log file (logrotate postrotate).
    unsafe {
        let handler: extern "C" fn(libc::c_int) = on_sigusr2;
        libc::signal(libc::SIGUSR2, handler as usize);
    }
    if !WATCHER.swap(true, Ordering::SeqCst) {
        std::thread::spawn(|| loop {
            std::thread::sleep(Duration::from_millis(500));
            if REOPEN.swap(false, Ordering::SeqCst) {
                reopen_log();
            }
        });
    }
}

/// Enable the filesystem-events log (`--fs-event-log`). Lines look like
/// `<unix_ts> <EVENT> <path>`; disabled when `path` is None.
pub fn init_fs_events(path: Option<std::path::PathBuf>) {
    *FS_PATH.lock().unwrap() = path.clone();
    let mut slot = FS_FILE.lock().unwrap();
    *slot = path.and_then(|p| {
        if let Some(parent) = p.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        OpenOptions::new().create(true).append(true).open(p).ok()
    });
}

/// Record a filesystem event. No-op when the event log isn't enabled.
#[doc(hidden)]
pub fn fs_event(kind: &str, path: &str) {
    let Ok(mut guard) = FS_FILE.lock() else { return };
    let Some(f) = guard.as_mut() else { return };
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let _ = writeln!(f, "{} {} {}", secs, kind, path);
    let _ = f.flush();
}

#[doc(hidden)]
pub fn __log(level: Level, args: std::fmt::Arguments) {
    let max = match LEVEL.load(Ordering::Relaxed) {
        0 => Level::Off,
        1 => Level::Error,
        2 => Level::Warning,
        3 => Level::Info,
        4 => Level::Notice,
        _ => Level::Debug,
    };
    if level > max {
        return;
    }
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let line = format!("[{}] [{}] {}\n", secs, level.name(), args);
    if let Ok(mut f) = FILE.lock() {
        if let Some(f) = f.as_mut() {
            let _ = f.write_all(line.as_bytes());
            let _ = f.flush();
        }
    }
    if level <= Level::Warning {
        let _ = std::io::stderr().write_all(line.as_bytes());
    }
}

#[macro_export]
macro_rules! error {
    ($($arg:tt)*) => { $crate::log::__log($crate::log::Level::Error, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! warn {
    ($($arg:tt)*) => { $crate::log::__log($crate::log::Level::Warning, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! info {
    ($($arg:tt)*) => { $crate::log::__log($crate::log::Level::Info, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! notice {
    ($($arg:tt)*) => { $crate::log::__log($crate::log::Level::Notice, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! debug {
    ($($arg:tt)*) => { $crate::log::__log($crate::log::Level::Debug, format_args!($($arg)*)) };
}
#[macro_export]
macro_rules! fs_event {
    ($kind:expr, $path:expr) => { $crate::log::fs_event($kind, $path) };
}
