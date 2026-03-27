use std::collections::HashMap;

use chrono::{DateTime, Utc};

use super::artifact::Artifact;
use super::lease::Lease;
use super::node::Node;
use super::report::Report;
use super::rollout::RolloutTask;

/// In-memory store for `Artifact` objects, keyed by artifact id.
#[derive(Debug, Default)]
pub struct ArtifactStore {
    items: HashMap<String, Artifact>,
}

impl ArtifactStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert an artifact, replacing any previous entry with the same id.
    pub fn insert(&mut self, artifact: Artifact) {
        self.items.insert(artifact.id.clone(), artifact);
    }

    /// Get an artifact by id.
    pub fn get(&self, id: &str) -> Option<&Artifact> {
        self.items.get(id)
    }

    /// Get a mutable reference to an artifact by id.
    pub fn get_mut(&mut self, id: &str) -> Option<&mut Artifact> {
        self.items.get_mut(id)
    }

    /// List all stored artifacts.
    pub fn list(&self) -> Vec<&Artifact> {
        self.items.values().collect()
    }

    /// Remove an artifact by id, returning it if it existed.
    pub fn remove(&mut self, id: &str) -> Option<Artifact> {
        self.items.remove(id)
    }
}

/// In-memory store for `Lease` objects with automatic expiry filtering.
#[derive(Debug, Default)]
pub struct LeaseStore {
    items: HashMap<String, Lease>,
}

impl LeaseStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a lease, replacing any previous entry with the same id.
    pub fn insert(&mut self, lease: Lease) {
        self.items.insert(lease.id.clone(), lease);
    }

    /// Get a lease by id, returning `None` if expired at `now`.
    pub fn get(&self, id: &str, now: &DateTime<Utc>) -> Option<&Lease> {
        self.items.get(id).filter(|l| !l.is_expired(now))
    }

    /// Get a lease by id without checking expiry (for inspection/reporting).
    pub fn get_unchecked(&self, id: &str) -> Option<&Lease> {
        self.items.get(id)
    }

    /// List all non-expired leases at `now`.
    pub fn list_active(&self, now: &DateTime<Utc>) -> Vec<&Lease> {
        self.items.values().filter(|l| !l.is_expired(now)).collect()
    }

    /// Remove a lease by id, returning it if it existed.
    pub fn remove(&mut self, id: &str) -> Option<Lease> {
        self.items.remove(id)
    }

    /// List all leases regardless of expiry.
    pub fn list_all(&self) -> Vec<&Lease> {
        self.items.values().collect()
    }
}

/// In-memory store for `RolloutTask` objects, keyed by task id.
#[derive(Debug, Default)]
pub struct RolloutTaskStore {
    items: HashMap<String, RolloutTask>,
}

impl RolloutTaskStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a rollout task, replacing any previous entry with the same id.
    pub fn insert(&mut self, task: RolloutTask) {
        self.items.insert(task.id.clone(), task);
    }

    /// Get a rollout task by id.
    pub fn get(&self, id: &str) -> Option<&RolloutTask> {
        self.items.get(id)
    }

    /// List all stored rollout tasks.
    pub fn list(&self) -> Vec<&RolloutTask> {
        self.items.values().collect()
    }

    /// Remove a rollout task by id, returning it if it existed.
    pub fn remove(&mut self, id: &str) -> Option<RolloutTask> {
        self.items.remove(id)
    }
}

/// Append-only in-memory store for `Report` objects.
#[derive(Debug, Default)]
pub struct ReportStore {
    items: Vec<Report>,
}

impl ReportStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Append a report.
    pub fn append(&mut self, report: Report) {
        self.items.push(report);
    }

    /// List all reports from a specific node.
    pub fn list_by_node(&self, node_id: &str) -> Vec<&Report> {
        self.items.iter().filter(|r| r.node_id == node_id).collect()
    }

    /// List all reports for a specific artifact.
    pub fn list_by_artifact(&self, artifact_id: &str) -> Vec<&Report> {
        self.items
            .iter()
            .filter(|r| r.artifact_id == artifact_id)
            .collect()
    }

    /// List all stored reports.
    pub fn list_all(&self) -> &[Report] {
        &self.items
    }
}

/// In-memory store for `Node` objects, keyed by node id.
#[derive(Debug, Default)]
pub struct NodeStore {
    items: HashMap<String, Node>,
}

impl NodeStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or update a node.
    pub fn upsert(&mut self, node: Node) {
        self.items.insert(node.id.clone(), node);
    }

    /// Get a node by id.
    pub fn get(&self, id: &str) -> Option<&Node> {
        self.items.get(id)
    }

    /// Get a mutable reference to a node by id.
    pub fn get_mut(&mut self, id: &str) -> Option<&mut Node> {
        self.items.get_mut(id)
    }

    /// List all nodes.
    pub fn list(&self) -> Vec<&Node> {
        self.items.values().collect()
    }

    /// List nodes matching all given tags.
    pub fn list_by_tags(&self, tags: &[String]) -> Vec<&Node> {
        self.items
            .values()
            .filter(|n| tags.iter().all(|t| n.tags.contains(t)))
            .collect()
    }

    /// Remove a node by id.
    pub fn remove(&mut self, id: &str) -> Option<Node> {
        self.items.remove(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::artifact::ArtifactChannel;
    use crate::core::lease::LeaseAction;
    use crate::core::report::RollbackStatus;
    use crate::core::state::ExecutionState;
    use chrono::Duration;

    // ── helpers ──────────────────────────────────────────────────────

    fn sample_artifact(id: &str) -> Artifact {
        Artifact::new(id, "1.0.0", ArtifactChannel::Candidate, "abc123", "/tmp/a")
    }

    fn sample_lease(id: &str, ttl_seconds: i64) -> Lease {
        let now = Utc::now();
        Lease {
            id: id.into(),
            node_id: "node-a".into(),
            artifact_id: "pkg".into(),
            issued_at: now,
            expires_at: now + Duration::seconds(ttl_seconds),
            allowed_actions: vec![LeaseAction::Switch],
        }
    }

    fn sample_task(id: &str) -> RolloutTask {
        RolloutTask::new(id, "node-a", "pkg", "smoke", "lease-1")
    }

    fn sample_report(node_id: &str, artifact_id: &str) -> Report {
        let now = Utc::now();
        Report {
            attempt_id: format!("attempt-{node_id}-{artifact_id}"),
            node_id: node_id.into(),
            artifact_id: artifact_id.into(),
            final_state: ExecutionState::Reported,
            smoke_passed: Some(true),
            rollback_status: RollbackStatus::NotNeeded,
            started_at: now - Duration::seconds(30),
            finished_at: now,
        }
    }

    // ── ArtifactStore ───────────────────────────────────────────────

    #[test]
    fn artifact_store_insert_and_get() {
        let mut store = ArtifactStore::new();
        store.insert(sample_artifact("a1"));
        assert_eq!(store.get("a1").unwrap().id, "a1");
    }

    #[test]
    fn artifact_store_get_missing_returns_none() {
        let store = ArtifactStore::new();
        assert!(store.get("nope").is_none());
    }

    #[test]
    fn artifact_store_insert_overwrites() {
        let mut store = ArtifactStore::new();
        let mut a = sample_artifact("a1");
        store.insert(a.clone());
        a.version = "2.0.0".into();
        store.insert(a);
        assert_eq!(store.get("a1").unwrap().version, "2.0.0");
    }

    #[test]
    fn artifact_store_list() {
        let mut store = ArtifactStore::new();
        store.insert(sample_artifact("a1"));
        store.insert(sample_artifact("a2"));
        assert_eq!(store.list().len(), 2);
    }

    #[test]
    fn artifact_store_remove() {
        let mut store = ArtifactStore::new();
        store.insert(sample_artifact("a1"));
        let removed = store.remove("a1");
        assert!(removed.is_some());
        assert!(store.get("a1").is_none());
    }

    #[test]
    fn artifact_store_remove_missing_returns_none() {
        let mut store = ArtifactStore::new();
        assert!(store.remove("nope").is_none());
    }

    // ── LeaseStore ──────────────────────────────────────────────────

    #[test]
    fn lease_store_insert_and_get_active() {
        let mut store = LeaseStore::new();
        store.insert(sample_lease("l1", 600));
        let now = Utc::now();
        assert!(store.get("l1", &now).is_some());
    }

    #[test]
    fn lease_store_get_filters_expired() {
        let mut store = LeaseStore::new();
        store.insert(sample_lease("l1", 0)); // expires immediately
        let future = Utc::now() + Duration::seconds(1);
        assert!(store.get("l1", &future).is_none());
    }

    #[test]
    fn lease_store_get_unchecked_returns_expired() {
        let mut store = LeaseStore::new();
        store.insert(sample_lease("l1", 0));
        assert!(store.get_unchecked("l1").is_some());
    }

    #[test]
    fn lease_store_list_active_filters_expired() {
        let mut store = LeaseStore::new();
        store.insert(sample_lease("l-active", 600));
        store.insert(sample_lease("l-expired", 0));
        let future = Utc::now() + Duration::seconds(1);
        let active = store.list_active(&future);
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, "l-active");
    }

    #[test]
    fn lease_store_remove() {
        let mut store = LeaseStore::new();
        store.insert(sample_lease("l1", 600));
        let removed = store.remove("l1");
        assert!(removed.is_some());
        let now = Utc::now();
        assert!(store.get("l1", &now).is_none());
    }

    #[test]
    fn lease_store_get_missing_returns_none() {
        let store = LeaseStore::new();
        let now = Utc::now();
        assert!(store.get("nope", &now).is_none());
    }

    // ── RolloutTaskStore ────────────────────────────────────────────

    #[test]
    fn task_store_insert_and_get() {
        let mut store = RolloutTaskStore::new();
        store.insert(sample_task("t1"));
        assert_eq!(store.get("t1").unwrap().id, "t1");
    }

    #[test]
    fn task_store_get_missing_returns_none() {
        let store = RolloutTaskStore::new();
        assert!(store.get("nope").is_none());
    }

    #[test]
    fn task_store_insert_overwrites() {
        let mut store = RolloutTaskStore::new();
        store.insert(sample_task("t1"));
        let mut t = sample_task("t1");
        t.target_node = "node-b".into();
        store.insert(t);
        assert_eq!(store.get("t1").unwrap().target_node, "node-b");
    }

    #[test]
    fn task_store_list() {
        let mut store = RolloutTaskStore::new();
        store.insert(sample_task("t1"));
        store.insert(sample_task("t2"));
        assert_eq!(store.list().len(), 2);
    }

    #[test]
    fn task_store_remove() {
        let mut store = RolloutTaskStore::new();
        store.insert(sample_task("t1"));
        let removed = store.remove("t1");
        assert!(removed.is_some());
        assert!(store.get("t1").is_none());
    }

    #[test]
    fn task_store_remove_missing_returns_none() {
        let mut store = RolloutTaskStore::new();
        assert!(store.remove("nope").is_none());
    }

    // ── ReportStore ─────────────────────────────────────────────────

    #[test]
    fn report_store_append_and_list_all() {
        let mut store = ReportStore::new();
        store.append(sample_report("n1", "pkg-a"));
        store.append(sample_report("n2", "pkg-a"));
        assert_eq!(store.list_all().len(), 2);
    }

    #[test]
    fn report_store_list_by_node() {
        let mut store = ReportStore::new();
        store.append(sample_report("n1", "pkg-a"));
        store.append(sample_report("n1", "pkg-b"));
        store.append(sample_report("n2", "pkg-a"));
        let n1_reports = store.list_by_node("n1");
        assert_eq!(n1_reports.len(), 2);
        assert!(n1_reports.iter().all(|r| r.node_id == "n1"));
    }

    #[test]
    fn report_store_list_by_artifact() {
        let mut store = ReportStore::new();
        store.append(sample_report("n1", "pkg-a"));
        store.append(sample_report("n2", "pkg-a"));
        store.append(sample_report("n1", "pkg-b"));
        let a_reports = store.list_by_artifact("pkg-a");
        assert_eq!(a_reports.len(), 2);
        assert!(a_reports.iter().all(|r| r.artifact_id == "pkg-a"));
    }

    #[test]
    fn report_store_list_by_node_empty() {
        let store = ReportStore::new();
        assert!(store.list_by_node("n1").is_empty());
    }

    #[test]
    fn report_store_list_by_artifact_empty() {
        let store = ReportStore::new();
        assert!(store.list_by_artifact("pkg-a").is_empty());
    }

    #[test]
    fn report_store_preserves_insertion_order() {
        let mut store = ReportStore::new();
        store.append(sample_report("n1", "first"));
        store.append(sample_report("n1", "second"));
        store.append(sample_report("n1", "third"));
        let all = store.list_all();
        assert_eq!(all[0].artifact_id, "first");
        assert_eq!(all[1].artifact_id, "second");
        assert_eq!(all[2].artifact_id, "third");
    }
}
