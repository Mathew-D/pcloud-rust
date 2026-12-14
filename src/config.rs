//! Daemon settings shared by the GUI (`pcloudrs-gui`) and the tray
//! (`pcloudrs-tray`), persisted to `~/.config/pcloudrs/config.json`.
//! Everything here maps to a `pcloudrs` CLI flag; sign-in credentials are
//! intentionally absent — the tray handles auth (zenity prompts) and the
//! daemon reads the stored username/password/token from data.db.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PCloudConfig {
    #[serde(default)]
    pub mount_point: String,
    #[serde(default = "default_cache_gb")]
    pub cache_size_gb: u64,
    #[serde(default = "default_max_inflight")]
    pub max_inflight: u64,
    #[serde(default)]
    pub log_path: String,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default)]
    pub save_password: bool,
    #[serde(default)]
    pub trusted_device: bool,
}

fn default_cache_gb() -> u64 {
    5
}
fn default_max_inflight() -> u64 {
    4
}
fn default_log_level() -> String {
    "INFO".to_string()
}

impl Default for PCloudConfig {
    fn default() -> Self {
        Self {
            mount_point: String::new(),
            cache_size_gb: default_cache_gb(),
            max_inflight: default_max_inflight(),
            log_path: String::new(),
            log_level: default_log_level(),
            save_password: false,
            trusted_device: false,
        }
    }
}

impl PCloudConfig {
    /// `$XDG_CONFIG_HOME/pcloudrs/config.json` (default `~/.config/...`)
    pub fn path() -> Option<std::path::PathBuf> {
        let base = std::env::var_os("XDG_CONFIG_HOME")
            .map(std::path::PathBuf::from)
            .or_else(|| crate::paths::home_dir().map(|h| h.join(".config")))?;
        Some(base.join("pcloudrs").join("config.json"))
    }

    pub fn load() -> Self {
        Self::try_load().unwrap_or_default()
    }

    pub fn try_load() -> Result<Self> {
        let path = Self::path().context("Cannot determine the configuration directory")?;
        Self::load_from(&path)
    }

    fn load_from(path: &std::path::Path) -> Result<Self> {
        let contents = match std::fs::read_to_string(&path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default())
            }
            Err(error) => {
                return Err(error).with_context(|| format!("Cannot read {}", path.display()))
            }
        };
        serde_json::from_str(&contents).with_context(|| format!("Cannot parse {}", path.display()))
    }

    pub fn save(&self) -> Result<()> {
        let path = Self::path().context("Cannot determine the configuration directory")?;
        self.save_to(&path)
    }

    fn save_to(&self, path: &std::path::Path) -> Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("Cannot create {}", dir.display()))?;
        }
        let contents = serde_json::to_string_pretty(self).context("Cannot serialize settings")?;
        std::fs::write(&path, contents).with_context(|| format!("Cannot write {}", path.display()))
    }

    /// Append the CLI flags this config implies to a `pcloudrs` command.
    pub fn apply_to_command(&self, cmd: &mut std::process::Command) {
        if !self.mount_point.is_empty() {
            cmd.arg("-m")
                .arg(crate::paths::expand_tilde(&self.mount_point));
        }
        if self.cache_size_gb > 0 {
            cmd.arg("--cache-size").arg(self.cache_size_gb.to_string());
        }
        if self.max_inflight > 0 {
            cmd.arg("--max-inflight").arg(self.max_inflight.to_string());
        }
        if !self.log_path.is_empty() {
            cmd.arg("--log-path")
                .arg(crate::paths::expand_tilde(&self.log_path));
        }
        if !self.log_level.is_empty() {
            cmd.arg("--log-level").arg(&self.log_level);
        }
        if self.save_password {
            cmd.arg("-s");
        }
        if self.trusted_device {
            cmd.arg("-r");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_roundtrip_and_errors() {
        let dir = std::env::temp_dir().join(format!("pcloudrs-config-test-{}", std::process::id()));
        let path = dir.join("config.json");
        assert_eq!(PCloudConfig::load_from(&path).unwrap().cache_size_gb, 5);
        let config = PCloudConfig {
            mount_point: "/tmp/example".into(),
            cache_size_gb: 0,
            max_inflight: 8,
            log_path: "/tmp/example.log".into(),
            log_level: "DEBUG".into(),
            save_password: true,
            trusted_device: true,
        };
        config.save_to(&path).unwrap();
        let loaded = PCloudConfig::load_from(&path).unwrap();
        assert_eq!(loaded.mount_point, config.mount_point);
        assert_eq!(loaded.cache_size_gb, config.cache_size_gb);
        assert_eq!(loaded.log_path, config.log_path);
        assert_eq!(loaded.log_level, config.log_level);
        assert!(loaded.save_password && loaded.trusted_device);
        std::fs::write(&path, "invalid json").unwrap();
        assert!(PCloudConfig::load_from(&path).is_err());
        assert!(config.save_to(&dir).is_err());
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_dir(&dir).unwrap();
    }

    #[test]
    fn command_expands_home_paths_without_changing_other_paths() {
        let home = crate::paths::home_dir().expect("home directory");
        let config = PCloudConfig {
            mount_point: "~/drive".into(),
            log_path: "~/logs/debug.log".into(),
            ..Default::default()
        };
        let mut cmd = std::process::Command::new("pcloudrs");
        config.apply_to_command(&mut cmd);
        let args: Vec<_> = cmd.get_args().collect();
        assert_eq!(args[1], home.join("drive").as_os_str());
        assert_eq!(args[7], home.join("logs/debug.log").as_os_str());
        assert_eq!(crate::paths::expand_tilde("~"), home);
        assert_eq!(
            crate::paths::expand_tilde("~other/path"),
            std::path::PathBuf::from("~other/path")
        );
        assert_eq!(
            crate::paths::expand_tilde("/tmp/path"),
            std::path::PathBuf::from("/tmp/path")
        );
    }
}
