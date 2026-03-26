use serde::{Deserialize, Serialize};

/// A versioned deployable unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Artifact {
    pub id: String,
    pub version: String,
    /// "stable" or "candidate"
    pub channel: ArtifactChannel,
    /// Hex-encoded checksum (e.g. SHA-256).
    pub checksum: String,
    /// Location URI (file path, HTTP URL, etc.).
    pub location: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ArtifactChannel {
    Stable,
    Candidate,
}

impl Artifact {
    pub fn new(
        id: impl Into<String>,
        version: impl Into<String>,
        channel: ArtifactChannel,
        checksum: impl Into<String>,
        location: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            version: version.into(),
            channel,
            checksum: checksum.into(),
            location: location.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_artifact() {
        let a = Artifact::new(
            "pkg-alpha",
            "0.4.2-rc.1",
            ArtifactChannel::Candidate,
            "abcdef1234567890",
            "/artifacts/pkg-alpha-0.4.2-rc.1.tar.gz",
        );
        assert_eq!(a.id, "pkg-alpha");
        assert_eq!(a.channel, ArtifactChannel::Candidate);
    }

    #[test]
    fn serde_roundtrip() {
        let a = Artifact::new(
            "svc",
            "1.0.0",
            ArtifactChannel::Stable,
            "deadbeef",
            "https://store.example.com/svc-1.0.0.tar.gz",
        );
        let json = serde_json::to_string(&a).unwrap();
        let b: Artifact = serde_json::from_str(&json).unwrap();
        assert_eq!(a, b);
    }
}
