use serde::{Deserialize, Serialize};

use super::report::{Report, RollbackStatus};

/// Input signals fed into the v0 scoring model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScoreInputs {
    /// Whether the smoke test passed (from node report).
    pub smoke_passed: Option<bool>,
    /// Rollback status (from node report).
    pub rollback_status: RollbackStatus,
    /// Whether CI unit tests passed (from build pipeline metadata).
    pub unit_tests_passed: Option<bool>,
    /// Whether coverage floor was met (from build pipeline metadata).
    pub coverage_met: Option<bool>,
}

/// v0 scoring weights (static, global).
#[derive(Debug, Clone, Copy)]
pub struct ScoringWeights {
    pub smoke: f64,
    pub rollback: f64,
    pub unit_tests: f64,
    pub coverage: f64,
}

impl Default for ScoringWeights {
    fn default() -> Self {
        Self {
            smoke: 0.50,
            rollback: 0.20,
            unit_tests: 0.20,
            coverage: 0.10,
        }
    }
}

/// Decision output from the scoring model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RolloutDecision {
    /// Score >= 80, no rollback failures → eligible for manual promotion.
    PromoteEligible,
    /// Score 60–79 or mixed outcomes → hold for review.
    Hold,
    /// Score < 60 or critical failure → reject candidate.
    Reject,
}

/// Compute v0 rollout score from inputs and weights.
/// Returns a score in 0–100 range.
pub fn compute_score(inputs: &ScoreInputs, weights: &ScoringWeights) -> f64 {
    let smoke_score = match inputs.smoke_passed {
        Some(true) => 100.0,
        Some(false) => 0.0,
        None => 50.0, // no data = neutral
    };

    let rollback_score = match inputs.rollback_status {
        RollbackStatus::NotNeeded => 100.0,
        RollbackStatus::Succeeded => 40.0,  // rollback happened, but succeeded
        RollbackStatus::Failed => 0.0,
    };

    let unit_test_score = match inputs.unit_tests_passed {
        Some(true) => 100.0,
        Some(false) => 0.0,
        None => 50.0,
    };

    let coverage_score = match inputs.coverage_met {
        Some(true) => 100.0,
        Some(false) => 0.0,
        None => 50.0,
    };

    smoke_score * weights.smoke
        + rollback_score * weights.rollback
        + unit_test_score * weights.unit_tests
        + coverage_score * weights.coverage
}

/// Make a v0 rollout decision based on score and report.
pub fn decide(score: f64, report: &Report) -> RolloutDecision {
    // Any rollback failure forces rejection regardless of score.
    if report.is_critical() {
        return RolloutDecision::Reject;
    }

    if score >= 80.0 {
        RolloutDecision::PromoteEligible
    } else if score >= 60.0 {
        RolloutDecision::Hold
    } else {
        RolloutDecision::Reject
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::state::ExecutionState;
    use chrono::{Duration, Utc};

    fn make_report(smoke: Option<bool>, rollback: RollbackStatus) -> Report {
        let now = Utc::now();
        Report {
            attempt_id: "a1".into(),
            node_id: "n1".into(),
            artifact_id: "pkg".into(),
            final_state: ExecutionState::Reported,
            smoke_passed: smoke,
            rollback_status: rollback,
            started_at: now - Duration::seconds(60),
            finished_at: now,
        }
    }

    #[test]
    fn perfect_score() {
        let inputs = ScoreInputs {
            smoke_passed: Some(true),
            rollback_status: RollbackStatus::NotNeeded,
            unit_tests_passed: Some(true),
            coverage_met: Some(true),
        };
        let score = compute_score(&inputs, &ScoringWeights::default());
        assert!((score - 100.0).abs() < f64::EPSILON);
    }

    #[test]
    fn zero_score() {
        let inputs = ScoreInputs {
            smoke_passed: Some(false),
            rollback_status: RollbackStatus::Failed,
            unit_tests_passed: Some(false),
            coverage_met: Some(false),
        };
        let score = compute_score(&inputs, &ScoringWeights::default());
        assert!((score - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn partial_score_smoke_pass_rollback_succeeded() {
        let inputs = ScoreInputs {
            smoke_passed: Some(true),
            rollback_status: RollbackStatus::Succeeded,
            unit_tests_passed: Some(true),
            coverage_met: Some(true),
        };
        let score = compute_score(&inputs, &ScoringWeights::default());
        // 100*0.5 + 40*0.2 + 100*0.2 + 100*0.1 = 50 + 8 + 20 + 10 = 88
        assert!((score - 88.0).abs() < f64::EPSILON);
    }

    #[test]
    fn unknown_inputs_get_neutral_score() {
        let inputs = ScoreInputs {
            smoke_passed: None,
            rollback_status: RollbackStatus::NotNeeded,
            unit_tests_passed: None,
            coverage_met: None,
        };
        let score = compute_score(&inputs, &ScoringWeights::default());
        // 50*0.5 + 100*0.2 + 50*0.2 + 50*0.1 = 25 + 20 + 10 + 5 = 60
        assert!((score - 60.0).abs() < f64::EPSILON);
    }

    #[test]
    fn decision_promote_eligible() {
        let report = make_report(Some(true), RollbackStatus::NotNeeded);
        assert_eq!(decide(85.0, &report), RolloutDecision::PromoteEligible);
    }

    #[test]
    fn decision_hold() {
        let report = make_report(Some(true), RollbackStatus::NotNeeded);
        assert_eq!(decide(70.0, &report), RolloutDecision::Hold);
    }

    #[test]
    fn decision_reject_low_score() {
        let report = make_report(Some(false), RollbackStatus::Succeeded);
        assert_eq!(decide(40.0, &report), RolloutDecision::Reject);
    }

    #[test]
    fn decision_reject_critical_override() {
        // Even with high score, critical rollback failure forces reject.
        let report = make_report(Some(true), RollbackStatus::Failed);
        assert_eq!(decide(95.0, &report), RolloutDecision::Reject);
    }

    #[test]
    fn decision_boundary_80() {
        let report = make_report(Some(true), RollbackStatus::NotNeeded);
        assert_eq!(decide(80.0, &report), RolloutDecision::PromoteEligible);
        assert_eq!(decide(79.99, &report), RolloutDecision::Hold);
    }

    #[test]
    fn decision_boundary_60() {
        let report = make_report(Some(true), RollbackStatus::NotNeeded);
        assert_eq!(decide(60.0, &report), RolloutDecision::Hold);
        assert_eq!(decide(59.99, &report), RolloutDecision::Reject);
    }
}
