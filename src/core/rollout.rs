use serde::{Deserialize, Serialize};

/// A rollout task issued by the controller to a specific node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RolloutTask {
    pub id: String,
    pub target_node: String,
    pub artifact_id: String,
    pub smoke_profile: String,
    pub lease_id: String,
}

impl RolloutTask {
    pub fn new(
        id: impl Into<String>,
        target_node: impl Into<String>,
        artifact_id: impl Into<String>,
        smoke_profile: impl Into<String>,
        lease_id: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            target_node: target_node.into(),
            artifact_id: artifact_id.into(),
            smoke_profile: smoke_profile.into(),
            lease_id: lease_id.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_rollout_task() {
        let t = RolloutTask::new(
            "rollout-001",
            "node-a",
            "pkg-alpha",
            "default-smoke",
            "lease-001",
        );
        assert_eq!(t.target_node, "node-a");
        assert_eq!(t.artifact_id, "pkg-alpha");
        assert_eq!(t.lease_id, "lease-001");
    }

    #[test]
    fn serde_roundtrip() {
        let t = RolloutTask::new("r1", "n1", "a1", "smoke", "l1");
        let json = serde_json::to_string(&t).unwrap();
        let back: RolloutTask = serde_json::from_str(&json).unwrap();
        assert_eq!(t, back);
    }
}
