//! Minimal leveled logger writing to `~/.pcloud/debug.log` and mirroring
//! WARNING+ to stderr. Replaces the C `pdbg` facility.

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Mutex;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Level {
    Error = 0,
    Warning = 1,
    Info = 2,
    Notice = 3,
    Debug = 4,
}

impl Level {
    pub fn parse(s: &str) -> Option<Level> {
        match s.to_ascii_uppercase().as_str() {
            "NONE" => Some(Level::Error), // caller disables logging entirely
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

pub fn init(level: Level, log_path: Option<std::path::PathBuf>) {
    LEVEL.store(level as u8, Ordering::Relaxed);
    let path = log_path.or_else(crate::paths::log_path);
    if let Some(p) = path {
        if let Ok(f) = OpenOptions::new().create(true).append(true).open(&p) {
            *FILE.lock().unwrap() = Some(f);
        }
    }
}

#[doc(hidden)]
pub fn __log(level: Level, args: std::fmt::Arguments) {
    let max = match LEVEL.load(Ordering::Relaxed) {
        0 => Level::Error,
        1 => Level::Warning,
        2 => Level::Info,
        3 => Level::Notice,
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
