use std::fmt;

use chrono::Utc;

use crate::core::lease::Lease;
use crate::core::state::ExecutionState;

/// Errors produced by agent operations.
#[derive(Debug, PartialEq, Eq)]
pub enum AgentError {
    /// The requested state transition is not valid per the state machine.
    InvalidTransition {
        from: ExecutionState,
        to: ExecutionState,
    },
    /// The current lease has expired.
    LeaseExpired,
    /// No active lease is held by this agent.
    NoActiveLease,
    /// The lease is intended for a different node.
    LeaseNodeMismatch {
        expected: String,
        got: String,
    },
}

impl fmt::Display for AgentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTransition { from, to } => {
                write!(f, "invalid transition: {from:?} -> {to:?}")
            }
            Self::LeaseExpired => write!(f, "lease has expired"),
            Self::NoActiveLease => write!(f, "no active lease"),
            Self::LeaseNodeMismatch { expected, got } => {
                write!(f, "lease node mismatch: expected={expected}, got={got}")
            }
        }
    }
}

impl std::error::Error for AgentError {}

/// Node-side agent responsible for executing rollout tasks under lease
/// constraints. Tracks local execution state and protects the node by
/// enforcing the state machine and lease boundaries.
pub struct Agent {
    pub node_id: String,
    current_state: ExecutionState,
    current_lease: Option<Lease>,
    /// Version/id of the known-good baseline artifact on this node.
    stable_artifact: Option<String>,
    /// Version/id of the candidate artifact being tested.
    candidate_artifact: Option<String>,
}

impl Agent {
    pub fn new(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            current_state: ExecutionState::Idle,
            current_lease: None,
            stable_artifact: None,
            candidate_artifact: None,
        }
    }

    /// Current execution state.
    pub fn state(&self) -> ExecutionState {
        self.current_state
    }

    /// Reference to the currently held lease, if any.
    pub fn lease(&self) -> Option<&Lease> {
        self.current_lease.as_ref()
    }

    /// Current stable artifact id, if any.
    pub fn stable_artifact(&self) -> Option<&str> {
        self.stable_artifact.as_deref()
    }

    /// Current candidate artifact id, if any.
    pub fn candidate_artifact(&self) -> Option<&str> {
        self.candidate_artifact.as_deref()
    }

    /// Set the stable artifact id.
    pub fn set_stable_artifact(&mut self, id: impl Into<String>) {
        self.stable_artifact = Some(id.into());
    }

    /// Set the candidate artifact id.
    pub fn set_candidate_artifact(&mut self, id: impl Into<String>) {
        self.candidate_artifact = Some(id.into());
    }

    /// Transition to a new execution state, validating via the state machine.
    pub fn transition_to(&mut self, next: ExecutionState) -> Result<(), AgentError> {
        if !self.current_state.can_transition_to(&next) {
            return Err(AgentError::InvalidTransition {
                from: self.current_state,
                to: next,
            });
        }
        self.current_state = next;
        Ok(())
    }

    /// Accept a lease from the controller. The agent must be Idle; accepting
    /// a lease transitions the agent to LeaseAcquired.
    pub fn accept_lease(&mut self, lease: Lease) -> Result<(), AgentError> {
        if self.current_state != ExecutionState::Idle {
            return Err(AgentError::InvalidTransition {
                from: self.current_state,
                to: ExecutionState::LeaseAcquired,
            });
        }

        if lease.node_id != self.node_id {
            return Err(AgentError::LeaseNodeMismatch {
                expected: self.node_id.clone(),
                got: lease.node_id.clone(),
            });
        }

        let now = Utc::now();
        if lease.is_expired(&now) {
            return Err(AgentError::LeaseExpired);
        }

        self.current_lease = Some(lease);
        self.current_state = ExecutionState::LeaseAcquired;
        self.candidate_artifact = None; // clear stale candidate from previous cycle
        Ok(())
    }

    /// Check whether the currently held lease has expired.
    pub fn check_lease_expired(&self) -> bool {
        match &self.current_lease {
            Some(lease) => {
                let now = Utc::now();
                lease.is_expired(&now)
            }
            None => true,
        }
    }

    /// Perform a local rollback: transitions to RolledBack if the current
    /// state permits it, and clears the candidate artifact.
    pub fn rollback(&mut self) -> Result<(), AgentError> {
        if !self.current_state.can_transition_to(&ExecutionState::RolledBack) {
            return Err(AgentError::InvalidTransition {
                from: self.current_state,
                to: ExecutionState::RolledBack,
            });
        }
        self.current_state = ExecutionState::RolledBack;
        self.candidate_artifact = None;
        Ok(())
    }

    /// Clear the lease and reset back to Idle. Used after reporting or
    /// when a rollout cycle completes.
    pub fn reset(&mut self) -> Result<(), AgentError> {
        if !self.current_state.is_terminal() {
            return Err(AgentError::InvalidTransition {
                from: self.current_state,
                to: ExecutionState::Idle,
            });
        }
        self.current_state = ExecutionState::Idle;
        self.current_lease = None;
        self.candidate_artifact = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::lease::LeaseAction;
    use chrono::Duration;

    // ── helpers ──────────────────────────────────────────────────────

    fn make_lease(ttl_seconds: i64) -> Lease {
        make_lease_for("node-a", ttl_seconds)
    }

    fn make_lease_for(node_id: &str, ttl_seconds: i64) -> Lease {
        let now = Utc::now();
        Lease {
            id: "lease-1".into(),
            node_id: node_id.into(),
            artifact_id: "pkg".into(),
            issued_at: now,
            expires_at: now + Duration::seconds(ttl_seconds),
            allowed_actions: vec![LeaseAction::Switch, LeaseAction::Rollback],
        }
    }

    // ── construction ────────────────────────────────────────────────

    #[test]
    fn new_agent_starts_idle() {
        let agent = Agent::new("node-a");
        assert_eq!(agent.state(), ExecutionState::Idle);
        assert_eq!(agent.node_id, "node-a");
        assert!(agent.lease().is_none());
        assert!(agent.stable_artifact().is_none());
        assert!(agent.candidate_artifact().is_none());
    }

    // ── transition_to ───────────────────────────────────────────────

    #[test]
    fn valid_transition_succeeds() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        assert_eq!(agent.state(), ExecutionState::LeaseAcquired);

        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        assert_eq!(agent.state(), ExecutionState::ArtifactReady);
    }

    #[test]
    fn invalid_transition_errors() {
        let mut agent = Agent::new("node-a");
        let err = agent
            .transition_to(ExecutionState::SmokeTesting)
            .unwrap_err();
        assert_eq!(
            err,
            AgentError::InvalidTransition {
                from: ExecutionState::Idle,
                to: ExecutionState::SmokeTesting,
            }
        );
        // State must not change on error
        assert_eq!(agent.state(), ExecutionState::Idle);
    }

    #[test]
    fn transition_through_happy_path() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        agent.transition_to(ExecutionState::Switching).unwrap();
        agent.transition_to(ExecutionState::SmokeTesting).unwrap();
        agent.transition_to(ExecutionState::AcceptedLocal).unwrap();
        agent.transition_to(ExecutionState::Reported).unwrap();
        assert_eq!(agent.state(), ExecutionState::Reported);
    }

    #[test]
    fn terminal_state_blocks_further_transitions() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        agent.transition_to(ExecutionState::RolledBack).unwrap();
        agent.transition_to(ExecutionState::Reported).unwrap();

        // Reported is terminal — no further transitions
        let err = agent.transition_to(ExecutionState::Idle).unwrap_err();
        assert_eq!(
            err,
            AgentError::InvalidTransition {
                from: ExecutionState::Reported,
                to: ExecutionState::Idle,
            }
        );
    }

    // ── accept_lease ────────────────────────────────────────────────

    #[test]
    fn accept_lease_from_idle() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        assert_eq!(agent.state(), ExecutionState::LeaseAcquired);
        assert!(agent.lease().is_some());
        assert_eq!(agent.lease().unwrap().id, "lease-1");
    }

    #[test]
    fn accept_lease_not_idle_errors() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();

        // Already LeaseAcquired — cannot accept another
        let err = agent.accept_lease(make_lease(600)).unwrap_err();
        assert_eq!(
            err,
            AgentError::InvalidTransition {
                from: ExecutionState::LeaseAcquired,
                to: ExecutionState::LeaseAcquired,
            }
        );
    }

    #[test]
    fn accept_expired_lease_errors() {
        let mut agent = Agent::new("node-a");
        let err = agent.accept_lease(make_lease(-10)).unwrap_err();
        assert_eq!(err, AgentError::LeaseExpired);
        // State must remain Idle
        assert_eq!(agent.state(), ExecutionState::Idle);
        assert!(agent.lease().is_none());
    }

    // ── check_lease_expired ─────────────────────────────────────────

    #[test]
    fn no_lease_counts_as_expired() {
        let agent = Agent::new("node-a");
        assert!(agent.check_lease_expired());
    }

    #[test]
    fn active_lease_not_expired() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        assert!(!agent.check_lease_expired());
    }

    // ── rollback ────────────────────────────────────────────────────

    #[test]
    fn rollback_from_valid_state() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        agent.set_candidate_artifact("pkg-canary");

        agent.rollback().unwrap();
        assert_eq!(agent.state(), ExecutionState::RolledBack);
        assert!(agent.candidate_artifact().is_none());
    }

    #[test]
    fn rollback_from_smoke_testing() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        agent.transition_to(ExecutionState::Switching).unwrap();
        agent.transition_to(ExecutionState::SmokeTesting).unwrap();

        agent.rollback().unwrap();
        assert_eq!(agent.state(), ExecutionState::RolledBack);
    }

    #[test]
    fn rollback_from_idle_errors() {
        let mut agent = Agent::new("node-a");
        let err = agent.rollback().unwrap_err();
        assert_eq!(
            err,
            AgentError::InvalidTransition {
                from: ExecutionState::Idle,
                to: ExecutionState::RolledBack,
            }
        );
    }

    #[test]
    fn rollback_from_terminal_errors() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        agent.transition_to(ExecutionState::RolledBack).unwrap();
        agent.transition_to(ExecutionState::Reported).unwrap();

        let err = agent.rollback().unwrap_err();
        assert_eq!(
            err,
            AgentError::InvalidTransition {
                from: ExecutionState::Reported,
                to: ExecutionState::RolledBack,
            }
        );
    }

    // ── reset ───────────────────────────────────────────────────────

    #[test]
    fn reset_from_reported() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        agent.transition_to(ExecutionState::RolledBack).unwrap();
        agent.transition_to(ExecutionState::Reported).unwrap();

        agent.reset().unwrap();
        assert_eq!(agent.state(), ExecutionState::Idle);
        assert!(agent.lease().is_none());
        assert!(agent.candidate_artifact().is_none());
    }

    #[test]
    fn reset_from_interrupted() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();
        agent.transition_to(ExecutionState::Interrupted).unwrap();

        agent.reset().unwrap();
        assert_eq!(agent.state(), ExecutionState::Idle);
    }

    #[test]
    fn reset_from_non_terminal_errors() {
        let mut agent = Agent::new("node-a");
        agent.accept_lease(make_lease(600)).unwrap();

        let err = agent.reset().unwrap_err();
        assert_eq!(
            err,
            AgentError::InvalidTransition {
                from: ExecutionState::LeaseAcquired,
                to: ExecutionState::Idle,
            }
        );
    }

    // ── interrupt ───────────────────────────────────────────────────

    #[test]
    fn interrupt_from_any_non_terminal() {
        for start_state in [
            ExecutionState::LeaseAcquired,
            ExecutionState::ArtifactReady,
            ExecutionState::Switching,
            ExecutionState::SmokeTesting,
            ExecutionState::AcceptedLocal,
            ExecutionState::RolledBack,
        ] {
            let mut agent = Agent::new("node-a");
            agent.accept_lease(make_lease(600)).unwrap();
            // Drive agent to the desired starting state
            let path_to = path_to_state(start_state);
            for s in &path_to[1..] {
                agent.transition_to(*s).unwrap();
            }
            assert_eq!(agent.state(), start_state);

            agent.transition_to(ExecutionState::Interrupted).unwrap();
            assert_eq!(agent.state(), ExecutionState::Interrupted);
        }
    }

    /// Helper: returns a valid state path from LeaseAcquired to the target.
    fn path_to_state(target: ExecutionState) -> Vec<ExecutionState> {
        use ExecutionState::*;
        match target {
            LeaseAcquired => vec![LeaseAcquired],
            ArtifactReady => vec![LeaseAcquired, ArtifactReady],
            Switching => vec![LeaseAcquired, ArtifactReady, Switching],
            SmokeTesting => vec![LeaseAcquired, ArtifactReady, Switching, SmokeTesting],
            AcceptedLocal => vec![
                LeaseAcquired,
                ArtifactReady,
                Switching,
                SmokeTesting,
                AcceptedLocal,
            ],
            RolledBack => vec![LeaseAcquired, ArtifactReady, RolledBack],
            _ => vec![target],
        }
    }

    // ── error Display ───────────────────────────────────────────────

    #[test]
    fn error_display_messages() {
        let e1 = AgentError::InvalidTransition {
            from: ExecutionState::Idle,
            to: ExecutionState::SmokeTesting,
        };
        assert_eq!(e1.to_string(), "invalid transition: Idle -> SmokeTesting");

        assert_eq!(AgentError::LeaseExpired.to_string(), "lease has expired");
        assert_eq!(AgentError::NoActiveLease.to_string(), "no active lease");
    }

    // ── end-to-end agent lifecycle ──────────────────────────────────

    #[test]
    fn full_success_lifecycle() {
        let mut agent = Agent::new("edge-01");
        agent.set_stable_artifact("pkg-1.0.0");

        // Receive lease and task
        agent.accept_lease(make_lease_for("edge-01", 600)).unwrap();
        agent.set_candidate_artifact("pkg-1.1.0-rc.1");

        // Execute rollout
        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        agent.transition_to(ExecutionState::Switching).unwrap();
        agent.transition_to(ExecutionState::SmokeTesting).unwrap();
        agent.transition_to(ExecutionState::AcceptedLocal).unwrap();
        agent.transition_to(ExecutionState::Reported).unwrap();

        // Promote: update stable, reset
        agent.set_stable_artifact("pkg-1.1.0-rc.1");
        agent.reset().unwrap();
        assert_eq!(agent.state(), ExecutionState::Idle);
        assert_eq!(agent.stable_artifact(), Some("pkg-1.1.0-rc.1"));
    }

    #[test]
    fn full_failure_lifecycle() {
        let mut agent = Agent::new("edge-01");
        agent.set_stable_artifact("pkg-1.0.0");

        agent.accept_lease(make_lease_for("edge-01", 600)).unwrap();
        agent.set_candidate_artifact("pkg-1.1.0-rc.1");

        agent.transition_to(ExecutionState::ArtifactReady).unwrap();
        agent.transition_to(ExecutionState::Switching).unwrap();
        agent.transition_to(ExecutionState::SmokeTesting).unwrap();

        // Smoke test failed — rollback
        agent.rollback().unwrap();
        assert!(agent.candidate_artifact().is_none());

        agent.transition_to(ExecutionState::Reported).unwrap();
        agent.reset().unwrap();
        assert_eq!(agent.state(), ExecutionState::Idle);
        // Stable artifact unchanged
        assert_eq!(agent.stable_artifact(), Some("pkg-1.0.0"));
    }

    // ── lease node mismatch ─────────────────────────────────────────

    #[test]
    fn accept_lease_wrong_node_errors() {
        let mut agent = Agent::new("node-a");
        let lease = make_lease_for("node-b", 600); // lease for different node
        let err = agent.accept_lease(lease).unwrap_err();
        assert_eq!(
            err,
            AgentError::LeaseNodeMismatch {
                expected: "node-a".into(),
                got: "node-b".into(),
            }
        );
        // State must remain Idle
        assert_eq!(agent.state(), ExecutionState::Idle);
        assert!(agent.lease().is_none());
    }
}
