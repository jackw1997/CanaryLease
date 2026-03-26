use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::state::ExecutionState;

/// Result of a single rollout attempt, produced by the node agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub attempt_id: String,
    pub node_id: String,
    pub artifact_id: String,
    pub final_state: ExecutionState,
    pub smoke_passed: Option<bool>,
    pub rollback_status: RollbackStatus,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RollbackStatus {
    /// No rollback was needed (smoke passed).
    NotNeeded,
    /// Rollback completed successfully.
    Succeeded,
    /// Rollback was attempted but failed — critical state.
    Failed,
}

impl Report {
    /// Whether this report indicates a critical failure requiring operator attention.
    pub fn is_critical(&self) -> bool {
        self.rollback_status == RollbackStatus::Failed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn make_report(smoke: Option<bool>, rollback: RollbackStatus, state: ExecutionState) -> Report {
        let now = Utc::now();
        Report {
            attempt_id: "attempt-001".into(),
            node_id: "node-a".into(),
            artifact_id: "pkg-alpha".into(),
            final_state: state,
            smoke_passed: smoke,
            rollback_status: rollback,
            started_at: now - Duration::seconds(120),
            finished_at: now,
        }
    }

    #[test]
    fn successful_report_not_critical() {
        let r = make_report(
            Some(true),
            RollbackStatus::NotNeeded,
            ExecutionState::Reported,
        );
        assert!(!r.is_critical());
    }

    #[test]
    fn rollback_success_not_critical() {
        let r = make_report(
            Some(false),
            RollbackStatus::Succeeded,
            ExecutionState::Reported,
        );
        assert!(!r.is_critical());
    }

    #[test]
    fn rollback_failure_is_critical() {
        let r = make_report(
            Some(false),
            RollbackStatus::Failed,
            ExecutionState::Reported,
        );
        assert!(r.is_critical());
    }

    #[test]
    fn serde_roundtrip() {
        let r = make_report(
            Some(true),
            RollbackStatus::NotNeeded,
            ExecutionState::Reported,
        );
        let json = serde_json::to_string(&r).unwrap();
        let back: Report = serde_json::from_str(&json).unwrap();
        assert_eq!(r, back);
    }
}
