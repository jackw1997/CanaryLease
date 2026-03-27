use std::path::PathBuf;
use serde::{Deserialize, Serialize};

/// Top-level controller configuration (loaded from TOML).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControllerConfig {
    /// Address to bind the HTTP server.
    #[serde(default = "default_bind")]
    pub bind: String,
    /// Default lease TTL in seconds when not specified per-rollout.
    #[serde(default = "default_lease_ttl")]
    pub default_lease_ttl: u64,
    /// Default soak duration in seconds after smoke passes.
    #[serde(default = "default_soak_duration")]
    pub soak_duration: u64,
    /// Log level (trace, debug, info, warn, error).
    #[serde(default = "default_log_level")]
    pub log_level: String,
    /// Directory containing artifact files to serve to agents.
    pub artifact_dir: Option<PathBuf>,
    /// Path to persist controller state (JSON snapshot).
    pub persist_path: Option<PathBuf>,
}

impl Default for ControllerConfig {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            default_lease_ttl: default_lease_ttl(),
            soak_duration: default_soak_duration(),
            log_level: default_log_level(),
            artifact_dir: None,
            persist_path: None,
        }
    }
}

fn default_bind() -> String { "0.0.0.0:3100".into() }
fn default_lease_ttl() -> u64 { 600 }
fn default_soak_duration() -> u64 { 300 }
fn default_log_level() -> String { "info".into() }

/// Top-level agent configuration (loaded from TOML).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentConfig {
    /// This node's unique identifier.
    pub node_id: String,
    /// Controller base URL (e.g. http://192.168.10.181:3100).
    pub controller_url: String,
    /// Polling interval in seconds.
    #[serde(default = "default_poll_interval")]
    pub poll_interval: u64,
    /// Local state persistence file path.
    #[serde(default = "default_state_file")]
    pub state_file: PathBuf,
    /// Smoke profiles defined for this agent.
    #[serde(default)]
    pub smoke: Vec<SmokeProfile>,
    /// Log level.
    #[serde(default = "default_log_level")]
    pub log_level: String,
    /// Soak duration in seconds (overrides controller default if set).
    pub soak_duration: Option<u64>,
    /// Rollback command to execute when smoke fails or soak anomaly detected.
    pub rollback_command: Option<String>,
    /// Deploy/install command to execute during Switching state.
    /// Env vars: CANARYLEASE_ARTIFACT_PATH, CANARYLEASE_VERSION, CANARYLEASE_ARTIFACT_ID
    pub deploy_command: Option<String>,
    /// Backup command to run BEFORE deploy (saves current stable version).
    /// Env vars: CANARYLEASE_ARTIFACT_ID, CANARYLEASE_VERSION
    pub backup_command: Option<String>,
    /// Local directory to stage downloaded artifacts.
    #[serde(default = "default_staging_dir")]
    pub staging_dir: PathBuf,
    /// Node label for self-registration.
    pub label: Option<String>,
    /// Node tags for self-registration.
    #[serde(default)]
    pub tags: Vec<String>,
}

fn default_poll_interval() -> u64 { 30 }
fn default_state_file() -> PathBuf { PathBuf::from("/var/lib/canarylease/state.json") }
fn default_staging_dir() -> PathBuf { PathBuf::from("/tmp/canarylease-staging") }

/// A smoke test profile containing multiple checks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmokeProfile {
    /// Profile name (referenced by rollout task).
    pub name: String,
    /// Overall timeout for all checks in this profile (seconds).
    #[serde(default = "default_smoke_timeout")]
    pub timeout_seconds: u64,
    /// Individual check definitions.
    pub checks: Vec<SmokeCheck>,
}

fn default_smoke_timeout() -> u64 { 30 }

/// A single smoke test check.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmokeCheck {
    /// Human-readable check name.
    pub name: String,
    /// Shell command to execute.
    pub command: String,
    /// Expected exit code (default 0).
    #[serde(default)]
    pub expect_exit: i32,
    /// If true, failure of this check triggers immediate rollback.
    #[serde(default)]
    pub critical: bool,
    /// Per-check timeout in seconds (defaults to profile timeout).
    pub timeout_seconds: Option<u64>,
}

impl AgentConfig {
    /// Find a smoke profile by name.
    pub fn find_smoke_profile(&self, name: &str) -> Option<&SmokeProfile> {
        self.smoke.iter().find(|p| p.name == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn controller_config_defaults() {
        let cfg = ControllerConfig::default();
        assert_eq!(cfg.bind, "0.0.0.0:3100");
        assert_eq!(cfg.default_lease_ttl, 600);
        assert_eq!(cfg.soak_duration, 300);
        assert_eq!(cfg.log_level, "info");
    }

    #[test]
    fn agent_config_from_toml() {
        let toml_str = r#"
node_id = "nas-moviepilot"
controller_url = "http://192.168.10.181:3100"
poll_interval = 15
log_level = "debug"
soak_duration = 120

[[smoke]]
name = "moviepilot-health"
timeout_seconds = 15

[[smoke.checks]]
name = "http_liveness"
command = "curl -sf http://127.0.0.1:3000/"
expect_exit = 0
critical = true

[[smoke.checks]]
name = "disk_space"
command = "df /data | tail -1 | awk '{if ($5+0 > 95) exit 1}'"
expect_exit = 0
critical = false
"#;
        let cfg: AgentConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.node_id, "nas-moviepilot");
        assert_eq!(cfg.poll_interval, 15);
        assert_eq!(cfg.soak_duration, Some(120));
        assert_eq!(cfg.smoke.len(), 1);
        assert_eq!(cfg.smoke[0].checks.len(), 2);
        assert!(cfg.smoke[0].checks[0].critical);
        assert!(!cfg.smoke[0].checks[1].critical);
    }

    #[test]
    fn find_smoke_profile() {
        let cfg = AgentConfig {
            node_id: "test".into(),
            controller_url: "http://localhost:3100".into(),
            poll_interval: 30,
            state_file: PathBuf::from("/tmp/state.json"),
            smoke: vec![
                SmokeProfile {
                    name: "alpha".into(),
                    timeout_seconds: 10,
                    checks: vec![],
                },
                SmokeProfile {
                    name: "beta".into(),
                    timeout_seconds: 20,
                    checks: vec![],
                },
            ],
            log_level: "info".into(),
            soak_duration: None,
            rollback_command: None,
            deploy_command: None,
            backup_command: None,
            staging_dir: PathBuf::from("/tmp/canarylease-staging"),
            label: None,
            tags: vec![],
        };
        assert!(cfg.find_smoke_profile("alpha").is_some());
        assert!(cfg.find_smoke_profile("beta").is_some());
        assert!(cfg.find_smoke_profile("gamma").is_none());
    }

    #[test]
    fn controller_config_from_toml() {
        let toml_str = r#"
bind = "127.0.0.1:8080"
default_lease_ttl = 900
soak_duration = 600
log_level = "trace"
"#;
        let cfg: ControllerConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.bind, "127.0.0.1:8080");
        assert_eq!(cfg.default_lease_ttl, 900);
        assert_eq!(cfg.soak_duration, 600);
    }
}
