use serde::{Deserialize, Serialize};

/// Execution state of a rollout attempt on a single node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ExecutionState {
    /// No active lease or rollout work.
    Idle,
    /// Node has accepted a bounded rollout attempt.
    LeaseAcquired,
    /// Candidate artifact downloaded and verified.
    ArtifactReady,
    /// Node is applying or activating the candidate.
    Switching,
    /// Node is executing local validation hooks.
    SmokeTesting,
    /// Node completed local checks successfully.
    AcceptedLocal,
    /// Node passed smoke and is under soak observation.
    Soaking,
    /// Node restored stable baseline after failure or expiry.
    RolledBack,
    /// Node submitted final result to controller.
    Reported,
    /// Node restarted or crashed during an incomplete attempt.
    Interrupted,
}

impl ExecutionState {
    /// Whether this state is terminal (no further transitions expected).
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Reported | Self::Interrupted)
    }

    /// Whether a transition from `self` to `next` is valid.
    pub fn can_transition_to(&self, next: &ExecutionState) -> bool {
        // Terminal states have no outgoing transitions.
        if self.is_terminal() {
            return false;
        }
        use ExecutionState::*;
        matches!(
            (self, next),
            (Idle, LeaseAcquired)
                | (LeaseAcquired, ArtifactReady)
                | (LeaseAcquired, RolledBack)      // lease acquired but artifact fetch failed
                | (ArtifactReady, Switching)
                | (ArtifactReady, RolledBack)       // pre-switch abort
                | (Switching, SmokeTesting)
                | (Switching, RolledBack)            // switch failed
                | (SmokeTesting, AcceptedLocal)
                | (SmokeTesting, RolledBack)         // smoke test failed
                | (AcceptedLocal, Soaking)           // enter soak observation
                | (AcceptedLocal, Reported)           // legacy: skip soak
                | (Soaking, Reported)                // soak complete, report
                | (Soaking, RolledBack)              // soak period anomaly
                | (RolledBack, Reported)
                | (_, Interrupted)                   // crash can happen from any non-terminal state
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_states() {
        assert!(ExecutionState::Reported.is_terminal());
        assert!(ExecutionState::Interrupted.is_terminal());
        assert!(!ExecutionState::Idle.is_terminal());
        assert!(!ExecutionState::SmokeTesting.is_terminal());
        assert!(!ExecutionState::RolledBack.is_terminal());
        assert!(!ExecutionState::Soaking.is_terminal());
    }

    #[test]
    fn valid_happy_path_transitions() {
        use ExecutionState::*;
        let happy_path = [
            Idle,
            LeaseAcquired,
            ArtifactReady,
            Switching,
            SmokeTesting,
            AcceptedLocal,
            Soaking,
            Reported,
        ];
        for pair in happy_path.windows(2) {
            assert!(
                pair[0].can_transition_to(&pair[1]),
                "{:?} -> {:?} should be valid",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn valid_legacy_skip_soak() {
        use ExecutionState::*;
        assert!(AcceptedLocal.can_transition_to(&Reported));
    }

    #[test]
    fn valid_failure_path_transitions() {
        use ExecutionState::*;
        assert!(SmokeTesting.can_transition_to(&RolledBack));
        assert!(Soaking.can_transition_to(&RolledBack));
        assert!(RolledBack.can_transition_to(&Reported));
    }

    #[test]
    fn interrupt_from_any_non_terminal() {
        use ExecutionState::*;
        let non_terminal = [
            Idle,
            LeaseAcquired,
            ArtifactReady,
            Switching,
            SmokeTesting,
            AcceptedLocal,
            Soaking,
            RolledBack,
        ];
        for s in &non_terminal {
            assert!(
                s.can_transition_to(&Interrupted),
                "{:?} -> Interrupted should be valid",
                s
            );
        }
    }

    #[test]
    fn invalid_transitions() {
        use ExecutionState::*;
        assert!(!Idle.can_transition_to(&SmokeTesting));
        assert!(!Reported.can_transition_to(&Idle));
        assert!(!SmokeTesting.can_transition_to(&LeaseAcquired));
        assert!(!ArtifactReady.can_transition_to(&AcceptedLocal));
        assert!(!Soaking.can_transition_to(&Switching));
    }

    #[test]
    fn terminal_states_have_no_outgoing_transitions() {
        use ExecutionState::*;
        let all_states = [
            Idle, LeaseAcquired, ArtifactReady, Switching,
            SmokeTesting, AcceptedLocal, Soaking, RolledBack,
            Reported, Interrupted,
        ];
        for target in &all_states {
            assert!(
                !Reported.can_transition_to(target),
                "Reported -> {:?} should be invalid",
                target
            );
            assert!(
                !Interrupted.can_transition_to(target),
                "Interrupted -> {:?} should be invalid",
                target
            );
        }
    }
}
