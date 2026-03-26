use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A short-lived authorization for a node to attempt one rollout action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub id: String,
    pub node_id: String,
    pub artifact_id: String,
    pub issued_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub allowed_actions: Vec<LeaseAction>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LeaseAction {
    Switch,
    Rollback,
}

impl Lease {
    /// Check whether this lease has expired relative to `now`.
    pub fn is_expired(&self, now: &DateTime<Utc>) -> bool {
        now >= &self.expires_at
    }

    /// Check whether a specific action is permitted by this lease.
    pub fn permits(&self, action: LeaseAction) -> bool {
        self.allowed_actions.contains(&action)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn make_lease(ttl_seconds: i64) -> Lease {
        let now = Utc::now();
        Lease {
            id: "lease-001".into(),
            node_id: "node-a".into(),
            artifact_id: "pkg-alpha".into(),
            issued_at: now,
            expires_at: now + Duration::seconds(ttl_seconds),
            allowed_actions: vec![LeaseAction::Switch, LeaseAction::Rollback],
        }
    }

    #[test]
    fn lease_not_expired_within_ttl() {
        let lease = make_lease(600);
        let now = Utc::now();
        assert!(!lease.is_expired(&now));
    }

    #[test]
    fn lease_expired_after_ttl() {
        let lease = make_lease(0); // expires immediately
        let future = Utc::now() + Duration::seconds(1);
        assert!(lease.is_expired(&future));
    }

    #[test]
    fn lease_permits_action() {
        let lease = make_lease(600);
        assert!(lease.permits(LeaseAction::Switch));
        assert!(lease.permits(LeaseAction::Rollback));
    }

    #[test]
    fn lease_denies_unpermitted_action() {
        let now = Utc::now();
        let lease = Lease {
            id: "lease-002".into(),
            node_id: "node-b".into(),
            artifact_id: "pkg-beta".into(),
            issued_at: now,
            expires_at: now + Duration::seconds(300),
            allowed_actions: vec![LeaseAction::Switch], // no Rollback
        };
        assert!(!lease.permits(LeaseAction::Rollback));
    }

    #[test]
    fn serde_roundtrip() {
        let lease = make_lease(300);
        let json = serde_json::to_string(&lease).unwrap();
        let back: Lease = serde_json::from_str(&json).unwrap();
        assert_eq!(lease, back);
    }
}
