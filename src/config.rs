//! The host list, read from `~/.config/gpuq/hosts.toml`.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// The coordinator's configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Seconds between probes of each host.
    #[serde(default = "default_probe_secs")]
    pub probe_secs: u64,
    /// The command that reaches a host; the host alias and a remote command follow it.
    #[serde(default = "default_ssh")]
    pub ssh: Vec<String>,
    #[serde(rename = "host", default)]
    pub hosts: Vec<HostConfig>,
}

/// One GPU host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    /// The name shown in the UI and used in `--host`.
    pub name: String,
    /// The ssh alias; defaults to `name`.
    #[serde(default)]
    pub alias: Option<String>,
    /// Directory on the host for job files. A leading `~/` means the home directory.
    pub workdir: String,
    #[serde(default)]
    pub tags: Vec<String>,
    pub lock: LockConfig,
    /// GPU processes that don't make the GPU busy, such as a desktop
    /// compositor, by executable name.
    #[serde(default)]
    pub ignore_procs: Vec<String>,
}

/// How work on a host takes the host lock.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LockConfig {
    /// The lock file. The coordinator reads holders from `/proc/locks`.
    pub file: String,
    /// A script that runs its arguments while holding the lock. Without it,
    /// the coordinator runs `flock <file> <command>`.
    #[serde(default)]
    pub wrapper: Option<String>,
}

impl HostConfig {
    /// The ssh alias for this host.
    #[must_use]
    pub fn alias(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.name)
    }

    /// Returns true if a GPU process named `name` (a path, possibly with
    /// arguments) is listed in `ignore_procs`.
    #[must_use]
    pub fn ignores(&self, name: &str) -> bool {
        let exe = name.split_whitespace().next().unwrap_or_default();
        let base = exe.rsplit('/').next().unwrap_or_default();
        self.ignore_procs.iter().any(|p| p == base)
    }

    /// Returns true if `selector` names this host or one of its tags.
    #[must_use]
    pub fn matches(&self, selector: &str) -> bool {
        self.name == selector || self.tags.iter().any(|t| t == selector)
    }
}

/// Why the configuration could not be loaded.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("reading {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("parsing {path}")]
    Parse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("invalid config: {0}")]
    Invalid(String),
}

impl Config {
    /// Reads and validates a config file.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be read or parsed, or fails [`Config::validate`].
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        let config: Self = toml::from_str(&text).map_err(|source| ConfigError::Parse {
            path: path.to_owned(),
            source,
        })?;
        config.validate()?;
        Ok(config)
    }

    /// Checks that host names are unique and fields are not empty.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] naming the first problem.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let invalid = |msg: String| Err(ConfigError::Invalid(msg));
        if self.ssh.is_empty() {
            return invalid("ssh must name a command".into());
        }
        if self.probe_secs == 0 {
            return invalid("probe_secs must be at least 1".into());
        }
        let mut names = HashSet::new();
        for host in &self.hosts {
            if host.name.is_empty() || host.name.contains(char::is_whitespace) {
                return invalid(format!("host name {:?} must be one word", host.name));
            }
            if !names.insert(host.name.as_str()) {
                return invalid(format!("host {:?} appears twice", host.name));
            }
            if host.workdir.is_empty() || host.lock.file.is_empty() {
                return invalid(format!("host {:?} needs workdir and lock.file", host.name));
            }
        }
        Ok(())
    }

    /// Looks up a host by name.
    #[must_use]
    pub fn host(&self, name: &str) -> Option<&HostConfig> {
        self.hosts.iter().find(|h| h.name == name)
    }
}

fn default_probe_secs() -> u64 {
    5
}

fn default_ssh() -> Vec<String> {
    vec![
        "ssh".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "ConnectTimeout=10".into(),
    ]
}

/// Returns `$XDG_CONFIG_HOME/gpuq/hosts.toml`, or `~/.config/gpuq/hosts.toml`.
#[must_use]
pub fn default_path() -> PathBuf {
    xdg_dir("XDG_CONFIG_HOME", ".config").join("gpuq/hosts.toml")
}

/// Returns `$XDG_STATE_HOME/gpuq`, or `~/.local/state/gpuq`.
#[must_use]
pub fn default_state_dir() -> PathBuf {
    xdg_dir("XDG_STATE_HOME", ".local/state").join("gpuq")
}

fn xdg_dir(var: &str, fallback: &str) -> PathBuf {
    match std::env::var_os(var) {
        Some(dir) if !dir.is_empty() => PathBuf::from(dir),
        _ => PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(fallback),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../config.example.toml");

    #[test]
    fn example_config_parses() {
        let config: Config = toml::from_str(EXAMPLE).expect("example parses");
        config.validate().expect("example is valid");
        assert!(config.hosts.len() >= 2);
        let first = &config.hosts[0];
        assert!(first.matches(&first.name));
    }

    #[test]
    fn rejects_duplicate_hosts() {
        let text = r#"
            [[host]]
            name = "a"
            workdir = "~/q"
            lock = { file = "/tmp/l" }
            [[host]]
            name = "a"
            workdir = "~/q"
            lock = { file = "/tmp/l" }
        "#;
        let config: Config = toml::from_str(text).expect("parses");
        assert!(matches!(config.validate(), Err(ConfigError::Invalid(_))));
    }

    #[test]
    fn alias_defaults_to_name() {
        let text = r#"
            [[host]]
            name = "a"
            workdir = "~/q"
            tags = ["fast"]
            lock = { file = "/tmp/l" }
            [[host]]
            name = "b"
            workdir = "~/q"
            lock = { file = "/tmp/l" }
            ignore_procs = ["kwin_wayland"]
        "#;
        let config: Config = toml::from_str(text).expect("parses");
        let host = &config.hosts[0];
        assert_eq!(host.alias(), "a");
        assert!(!host.ignores("/usr/bin/kwin_wayland"));
        assert!(host.matches("fast"));
        assert!(!host.matches("slow"));
        let b = &config.hosts[1];
        assert!(b.ignores("/usr/bin/kwin_wayland"));
        assert!(b.ignores("kwin_wayland --xwayland"));
        assert!(!b.ignores("/usr/bin/python3"));
    }
}
