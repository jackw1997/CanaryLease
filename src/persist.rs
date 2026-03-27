use std::path::Path;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::core::state::ExecutionState;

/// Persisted local state for crash recovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedState {
    /// Current execution state.
    pub state: ExecutionState,
    /// Active rollout attempt id, if any.
    pub attempt_id: Option<String>,
    /// Lease id and expiry.
    pub lease_id: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Known-good baseline artifact version.
    pub stable_artifact: Option<String>,
    /// Candidate artifact version being tested.
    pub candidate_artifact: Option<String>,
    /// Whether rollback completed.
    pub rollback_completed: bool,
    /// Timestamp of last state change.
    pub updated_at: DateTime<Utc>,
}

impl Default for PersistedState {
    fn default() -> Self {
        Self {
            state: ExecutionState::Idle,
            attempt_id: None,
            lease_id: None,
            lease_expires_at: None,
            stable_artifact: None,
            candidate_artifact: None,
            rollback_completed: false,
            updated_at: Utc::now(),
        }
    }
}

impl PersistedState {
    /// Load state from disk. Returns default if file doesn't exist.
    pub fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read state file: {}", path.display()))?;
        let state: Self = serde_json::from_str(&contents)
            .with_context(|| format!("failed to parse state file: {}", path.display()))?;
        Ok(state)
    }

    /// Save state to disk atomically (write tmp + rename).
    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create state directory: {}", parent.display()))?;
        }
        let tmp_path = path.with_extension("json.tmp");
        let contents = serde_json::to_string_pretty(self)
            .context("failed to serialize state")?;
        std::fs::write(&tmp_path, &contents)
            .with_context(|| format!("failed to write temp state: {}", tmp_path.display()))?;
        std::fs::rename(&tmp_path, path)
            .with_context(|| format!("failed to rename state file to: {}", path.display()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn default_state_is_idle() {
        let s = PersistedState::default();
        assert_eq!(s.state, ExecutionState::Idle);
        assert!(s.attempt_id.is_none());
        assert!(s.stable_artifact.is_none());
        assert!(!s.rollback_completed);
    }

    #[test]
    fn save_and_load_roundtrip() {
        let dir = std::env::temp_dir().join("canarylease-test-persist");
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("state.json");

        let mut s = PersistedState::default();
        s.state = ExecutionState::SmokeTesting;
        s.attempt_id = Some("attempt-1".into());
        s.stable_artifact = Some("pkg-1.0.0".into());
        s.candidate_artifact = Some("pkg-1.1.0-rc.1".into());
        s.lease_id = Some("lease-5".into());

        s.save(&path).unwrap();
        let loaded = PersistedState::load(&path).unwrap();

        assert_eq!(loaded.state, ExecutionState::SmokeTesting);
        assert_eq!(loaded.attempt_id.as_deref(), Some("attempt-1"));
        assert_eq!(loaded.stable_artifact.as_deref(), Some("pkg-1.0.0"));
        assert_eq!(loaded.candidate_artifact.as_deref(), Some("pkg-1.1.0-rc.1"));
        assert_eq!(loaded.lease_id.as_deref(), Some("lease-5"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_missing_returns_default() {
        let path = PathBuf::from("/tmp/canarylease-nonexistent-12345.json");
        let s = PersistedState::load(&path).unwrap();
        assert_eq!(s.state, ExecutionState::Idle);
    }
}
