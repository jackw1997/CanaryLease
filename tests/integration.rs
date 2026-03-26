//! Integration tests: full controller ↔ agent roundtrips.

use canarylease::agent::{Agent, AgentError};
use canarylease::controller::Controller;
use canarylease::core::artifact::{Artifact, ArtifactChannel};
use canarylease::core::report::{Report, RollbackStatus};
use canarylease::core::score::RolloutDecision;
use canarylease::core::state::ExecutionState;
use chrono::Utc;

// ── helpers ──────────────────────────────────────────────────────────────

fn candidate(id: &str) -> Artifact {
    Artifact::new(
        id,
        "1.1.0-rc.1",
        ArtifactChannel::Candidate,
        "sha256:abc123",
        "/artifacts/candidate",
    )
}

fn build_report(
    agent: &Agent,
    artifact_id: &str,
    smoke: Option<bool>,
    rollback: RollbackStatus,
    started_at: chrono::DateTime<Utc>,
) -> Report {
    Report {
        attempt_id: format!("attempt-{}-{}", agent.node_id, artifact_id),
        node_id: agent.node_id.clone(),
        artifact_id: artifact_id.into(),
        final_state: agent.state(),
        smoke_passed: smoke,
        rollback_status: rollback,
        started_at,
        finished_at: Utc::now(),
    }
}

// ── happy-path roundtrip ─────────────────────────────────────────────────

#[test]
fn happy_path_roundtrip() {
    let mut ctrl = Controller::new();
    let mut agent = Agent::new("edge-01");
    agent.set_stable_artifact("pkg-1.0.0");
    let started_at = Utc::now();

    // 1. Controller registers candidate artifact
    ctrl.register_artifact(candidate("pkg-canary")).unwrap();

    // 2. Controller issues lease to the agent's node
    let lease = ctrl.issue_lease("edge-01", "pkg-canary", 600).unwrap();
    assert_eq!(lease.node_id, "edge-01");
    assert_eq!(lease.artifact_id, "pkg-canary");

    // 3. Controller creates rollout task
    let task = ctrl
        .create_rollout_task("edge-01", "pkg-canary", "smoke-http")
        .unwrap();
    assert_eq!(task.lease_id, lease.id);
    assert_eq!(task.target_node, "edge-01");

    // 4. Agent accepts the lease (transitions Idle → LeaseAcquired)
    agent.accept_lease(lease).unwrap();
    assert_eq!(agent.state(), ExecutionState::LeaseAcquired);
    assert!(!agent.check_lease_expired());

    // 5. Agent executes the rollout
    agent.set_candidate_artifact("pkg-canary");

    agent.transition_to(ExecutionState::ArtifactReady).unwrap();
    agent.transition_to(ExecutionState::Switching).unwrap();
    agent.transition_to(ExecutionState::SmokeTesting).unwrap();
    agent.transition_to(ExecutionState::AcceptedLocal).unwrap();
    agent.transition_to(ExecutionState::Reported).unwrap();

    // 6. Agent builds report and controller accepts it
    let report = build_report(&agent, "pkg-canary", Some(true), RollbackStatus::NotNeeded, started_at);
    let decision = ctrl.accept_report(report).unwrap();

    // smoke=true(100*0.5=50) + rollback=NotNeeded(100*0.2=20) + unit=None(50*0.2=10) + cov=None(50*0.1=5) = 85
    assert_eq!(decision, RolloutDecision::PromoteEligible);

    // 7. Promote: agent updates stable baseline and resets
    agent.set_stable_artifact("pkg-canary");
    agent.reset().unwrap();
    assert_eq!(agent.state(), ExecutionState::Idle);
    assert_eq!(agent.stable_artifact(), Some("pkg-canary"));

    // 8. Controller has the report stored
    let reports = ctrl.list_reports_by_artifact("pkg-canary");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].node_id, "edge-01");
}

// ── failure-path roundtrip ───────────────────────────────────────────────

#[test]
fn failure_path_roundtrip() {
    let mut ctrl = Controller::new();
    let mut agent = Agent::new("edge-02");
    agent.set_stable_artifact("pkg-1.0.0");
    let started_at = Utc::now();

    // Setup: register, lease, task
    ctrl.register_artifact(candidate("pkg-canary")).unwrap();
    let lease = ctrl.issue_lease("edge-02", "pkg-canary", 600).unwrap();
    ctrl.create_rollout_task("edge-02", "pkg-canary", "smoke-http")
        .unwrap();

    // Agent accepts lease and begins rollout
    agent.accept_lease(lease).unwrap();
    agent.set_candidate_artifact("pkg-canary");
    agent.transition_to(ExecutionState::ArtifactReady).unwrap();
    agent.transition_to(ExecutionState::Switching).unwrap();
    agent.transition_to(ExecutionState::SmokeTesting).unwrap();

    // Smoke test fails → agent rolls back
    agent.rollback().unwrap();
    assert_eq!(agent.state(), ExecutionState::RolledBack);
    assert!(agent.candidate_artifact().is_none());

    // Agent transitions to Reported
    agent.transition_to(ExecutionState::Reported).unwrap();

    // Agent builds failure report
    let report = build_report(
        &agent,
        "pkg-canary",
        Some(false),
        RollbackStatus::Succeeded,
        started_at,
    );
    let decision = ctrl.accept_report(report).unwrap();

    // smoke=false(0*0.5=0) + rollback=Succeeded(40*0.2=8) + unit=None(50*0.2=10) + cov=None(50*0.1=5) = 23 → Reject
    assert_eq!(decision, RolloutDecision::Reject);

    // Agent resets, stable artifact unchanged
    agent.reset().unwrap();
    assert_eq!(agent.state(), ExecutionState::Idle);
    assert_eq!(agent.stable_artifact(), Some("pkg-1.0.0"));
}

// ── critical rollback failure path ───────────────────────────────────────

#[test]
fn critical_rollback_failure_roundtrip() {
    let mut ctrl = Controller::new();
    let mut agent = Agent::new("edge-03");
    let started_at = Utc::now();

    ctrl.register_artifact(candidate("pkg-canary")).unwrap();
    let lease = ctrl.issue_lease("edge-03", "pkg-canary", 600).unwrap();
    ctrl.create_rollout_task("edge-03", "pkg-canary", "smoke-http")
        .unwrap();

    agent.accept_lease(lease).unwrap();
    agent.set_candidate_artifact("pkg-canary");
    agent.transition_to(ExecutionState::ArtifactReady).unwrap();
    agent.transition_to(ExecutionState::Switching).unwrap();
    agent.transition_to(ExecutionState::SmokeTesting).unwrap();

    // Smoke passed but rollback failed (critical state)
    agent.transition_to(ExecutionState::AcceptedLocal).unwrap();
    agent.transition_to(ExecutionState::Reported).unwrap();

    let report = build_report(
        &agent,
        "pkg-canary",
        Some(true),
        RollbackStatus::Failed, // critical
        started_at,
    );
    let decision = ctrl.accept_report(report).unwrap();

    // Critical override → always Reject regardless of score
    assert_eq!(decision, RolloutDecision::Reject);
    assert!(ctrl.list_reports_by_artifact("pkg-canary")[0].is_critical());
}

// ── lease expiry protection ──────────────────────────────────────────────

#[test]
fn lease_expiry_detected_by_agent() {
    let mut ctrl = Controller::new();
    ctrl.register_artifact(candidate("pkg-canary")).unwrap();

    // Issue a lease with TTL=1 second
    let lease = ctrl.issue_lease("edge-04", "pkg-canary", 1).unwrap();

    let mut agent = Agent::new("edge-04");
    agent.accept_lease(lease).unwrap();
    assert_eq!(agent.state(), ExecutionState::LeaseAcquired);

    // Simulate passage of time: sleep 1.1 seconds so the lease expires
    std::thread::sleep(std::time::Duration::from_millis(1100));

    // Agent detects expired lease
    assert!(agent.check_lease_expired());
}

#[test]
fn agent_rejects_already_expired_lease() {
    let mut ctrl = Controller::new();
    ctrl.register_artifact(candidate("pkg-canary")).unwrap();

    // Issue a lease with TTL=1, then wait for it to expire
    let lease = ctrl.issue_lease("edge-05", "pkg-canary", 1).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));

    let mut agent = Agent::new("edge-05");
    let err = agent.accept_lease(lease).unwrap_err();
    assert_eq!(err, AgentError::LeaseExpired);
    assert_eq!(agent.state(), ExecutionState::Idle);
}

// ── node_id mismatch protection ──────────────────────────────────────────

#[test]
fn agent_rejects_lease_for_wrong_node() {
    let mut ctrl = Controller::new();
    ctrl.register_artifact(candidate("pkg-canary")).unwrap();

    // Controller issues lease for node-a
    let lease = ctrl.issue_lease("node-a", "pkg-canary", 600).unwrap();
    assert_eq!(lease.node_id, "node-a");

    // Agent on node-b tries to accept it
    let mut agent = Agent::new("node-b");
    let err = agent.accept_lease(lease).unwrap_err();
    assert_eq!(
        err,
        AgentError::LeaseNodeMismatch {
            expected: "node-b".into(),
            got: "node-a".into(),
        }
    );

    // Agent state must remain Idle
    assert_eq!(agent.state(), ExecutionState::Idle);
    assert!(agent.lease().is_none());
}

// ── multi-node rollout ───────────────────────────────────────────────────

#[test]
fn multi_node_rollout() {
    let mut ctrl = Controller::new();
    ctrl.register_artifact(candidate("pkg-v2")).unwrap();
    let started_at = Utc::now();

    // Issue leases and tasks for two nodes
    let lease_a = ctrl.issue_lease("node-a", "pkg-v2", 600).unwrap();
    let lease_b = ctrl.issue_lease("node-b", "pkg-v2", 600).unwrap();
    ctrl.create_rollout_task("node-a", "pkg-v2", "smoke").unwrap();
    ctrl.create_rollout_task("node-b", "pkg-v2", "smoke").unwrap();

    // Node-a: success
    let mut agent_a = Agent::new("node-a");
    agent_a.accept_lease(lease_a).unwrap();
    agent_a.set_candidate_artifact("pkg-v2");
    agent_a.transition_to(ExecutionState::ArtifactReady).unwrap();
    agent_a.transition_to(ExecutionState::Switching).unwrap();
    agent_a.transition_to(ExecutionState::SmokeTesting).unwrap();
    agent_a.transition_to(ExecutionState::AcceptedLocal).unwrap();
    agent_a.transition_to(ExecutionState::Reported).unwrap();

    let report_a = build_report(&agent_a, "pkg-v2", Some(true), RollbackStatus::NotNeeded, started_at);
    let decision_a = ctrl.accept_report(report_a).unwrap();
    assert_eq!(decision_a, RolloutDecision::PromoteEligible);

    // Node-b: smoke fails, rollback succeeds
    let mut agent_b = Agent::new("node-b");
    agent_b.accept_lease(lease_b).unwrap();
    agent_b.set_candidate_artifact("pkg-v2");
    agent_b.transition_to(ExecutionState::ArtifactReady).unwrap();
    agent_b.transition_to(ExecutionState::Switching).unwrap();
    agent_b.transition_to(ExecutionState::SmokeTesting).unwrap();
    agent_b.rollback().unwrap();
    agent_b.transition_to(ExecutionState::Reported).unwrap();

    let report_b = build_report(&agent_b, "pkg-v2", Some(false), RollbackStatus::Succeeded, started_at);
    let decision_b = ctrl.accept_report(report_b).unwrap();
    assert_eq!(decision_b, RolloutDecision::Reject);

    // Both reports stored
    let reports = ctrl.list_reports_by_artifact("pkg-v2");
    assert_eq!(reports.len(), 2);
}

// ── interrupt path ───────────────────────────────────────────────────────

#[test]
fn agent_interrupt_and_reset() {
    let mut ctrl = Controller::new();
    ctrl.register_artifact(candidate("pkg-canary")).unwrap();

    let lease = ctrl.issue_lease("edge-06", "pkg-canary", 600).unwrap();
    ctrl.create_rollout_task("edge-06", "pkg-canary", "smoke")
        .unwrap();

    let mut agent = Agent::new("edge-06");
    agent.accept_lease(lease).unwrap();
    agent.transition_to(ExecutionState::ArtifactReady).unwrap();
    agent.transition_to(ExecutionState::Switching).unwrap();

    // Simulated crash/interrupt
    agent.transition_to(ExecutionState::Interrupted).unwrap();
    assert_eq!(agent.state(), ExecutionState::Interrupted);
    assert!(agent.state().is_terminal());

    // Agent resets after interrupt
    agent.reset().unwrap();
    assert_eq!(agent.state(), ExecutionState::Idle);
    assert!(agent.lease().is_none());
}
