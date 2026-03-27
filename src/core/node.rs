use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A registered node that can receive rollout tasks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub id: String,
    /// Human-friendly label (e.g. "NAS MoviePilot LXC").
    pub label: String,
    /// Tags for targeting (e.g. ["nas", "docker", "media"]).
    pub tags: Vec<String>,
    /// Current stable artifact running on this node (if known).
    pub stable_artifact: Option<String>,
    /// Last time the node polled the controller.
    pub last_seen: Option<DateTime<Utc>>,
    /// Node status derived from last_seen.
    pub status: NodeStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NodeStatus {
    /// Node has never polled.
    Unknown,
    /// Node polled within the healthy threshold.
    Online,
    /// Node hasn't polled within the healthy threshold.
    Stale,
}

impl Node {
    pub fn new(id: impl Into<String>, label: impl Into<String>, tags: Vec<String>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            tags,
            stable_artifact: None,
            last_seen: None,
            status: NodeStatus::Unknown,
        }
    }

    /// Update last_seen and derive status.
    pub fn touch(&mut self, now: DateTime<Utc>, stale_threshold_secs: i64) {
        self.last_seen = Some(now);
        self.status = NodeStatus::Online;
        // Status will be re-evaluated on read via `refresh_status`
        let _ = stale_threshold_secs; // used by refresh_status
    }

    /// Refresh status based on current time.
    pub fn refresh_status(&mut self, now: &DateTime<Utc>, stale_threshold_secs: i64) {
        match self.last_seen {
            None => self.status = NodeStatus::Unknown,
            Some(seen) => {
                let elapsed = (*now - seen).num_seconds();
                if elapsed > stale_threshold_secs {
                    self.status = NodeStatus::Stale;
                } else {
                    self.status = NodeStatus::Online;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    #[test]
    fn new_node_is_unknown() {
        let n = Node::new("n1", "Test Node", vec!["docker".into()]);
        assert_eq!(n.status, NodeStatus::Unknown);
        assert!(n.last_seen.is_none());
    }

    #[test]
    fn touch_sets_online() {
        let mut n = Node::new("n1", "Test", vec![]);
        n.touch(Utc::now(), 120);
        assert_eq!(n.status, NodeStatus::Online);
        assert!(n.last_seen.is_some());
    }

    #[test]
    fn refresh_status_stale() {
        let mut n = Node::new("n1", "Test", vec![]);
        let old = Utc::now() - Duration::seconds(300);
        n.last_seen = Some(old);
        n.refresh_status(&Utc::now(), 120);
        assert_eq!(n.status, NodeStatus::Stale);
    }

    #[test]
    fn refresh_status_online() {
        let mut n = Node::new("n1", "Test", vec![]);
        n.last_seen = Some(Utc::now());
        n.refresh_status(&Utc::now(), 120);
        assert_eq!(n.status, NodeStatus::Online);
    }

    #[test]
    fn refresh_status_unknown_no_last_seen() {
        let mut n = Node::new("n1", "Test", vec![]);
        n.refresh_status(&Utc::now(), 120);
        assert_eq!(n.status, NodeStatus::Unknown);
    }

    #[test]
    fn serde_roundtrip() {
        let mut n = Node::new("n1", "My Node", vec!["tag1".into(), "tag2".into()]);
        n.touch(Utc::now(), 120);
        n.stable_artifact = Some("pkg-1.0".into());
        let json = serde_json::to_string(&n).unwrap();
        let n2: Node = serde_json::from_str(&json).unwrap();
        assert_eq!(n, n2);
    }
}
