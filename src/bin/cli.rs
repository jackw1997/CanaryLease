use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use serde_json::Value;

#[derive(Parser)]
#[command(name = "canarylease", about = "CanaryLease CLI — manage rollouts")]
struct Cli {
    /// Controller URL.
    #[arg(short = 'u', long, default_value = "http://localhost:3100", env = "CANARYLEASE_URL")]
    url: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Check controller health.
    Health,

    /// Node management.
    #[command(subcommand)]
    Node(NodeCmd),

    /// Artifact management.
    #[command(subcommand)]
    Artifact(ArtifactCmd),

    /// Start a rollout.
    Rollout {
        /// Artifact ID.
        #[arg(long)]
        artifact_id: String,
        /// Artifact version.
        #[arg(long)]
        version: String,
        /// Artifact location (URL or path).
        #[arg(long)]
        location: String,
        /// Artifact checksum.
        #[arg(long, default_value = "")]
        checksum: String,
        /// Target node IDs (comma-separated).
        #[arg(long, value_delimiter = ',')]
        nodes: Vec<String>,
        /// Smoke profile name.
        #[arg(long)]
        smoke_profile: String,
        /// Lease TTL in seconds.
        #[arg(long, default_value = "900")]
        ttl: i64,
    },

    /// List promotion history.
    Promotions,

    /// List reports for an artifact.
    Reports {
        /// Artifact ID.
        artifact_id: String,
    },

    /// Show system status (nodes + artifacts + active tasks).
    Status,
}

#[derive(Subcommand)]
enum NodeCmd {
    /// List all nodes.
    List,
    /// Register a new node.
    Register {
        /// Node ID.
        #[arg(long)]
        id: String,
        /// Node label.
        #[arg(long)]
        label: String,
        /// Tags (comma-separated).
        #[arg(long, value_delimiter = ',', default_value = "")]
        tags: Vec<String>,
    },
}

#[derive(Subcommand)]
enum ArtifactCmd {
    /// List all artifacts.
    List,
    /// Register a new artifact.
    Register {
        /// Artifact ID.
        #[arg(long)]
        id: String,
        /// Version.
        #[arg(long)]
        version: String,
        /// Channel (candidate or stable).
        #[arg(long, default_value = "candidate")]
        channel: String,
        /// Checksum.
        #[arg(long, default_value = "")]
        checksum: String,
        /// Location.
        #[arg(long)]
        location: String,
    },
}

struct Client {
    base_url: String,
    http: reqwest::Client,
}

impl Client {
    fn new(base_url: &str) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
        }
    }

    async fn get_json(&self, path: &str) -> Result<Value> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            bail!("GET {} → {} — {}", path, status, body);
        }
        Ok(resp.json().await?)
    }

    async fn get_text(&self, path: &str) -> Result<String> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            bail!("GET {} → {} — {}", path, status, body);
        }
        Ok(resp.text().await?)
    }

    async fn post_json(&self, path: &str, body: &Value) -> Result<Value> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self.http.post(&url).json(body).send().await?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if status.is_success() || status == reqwest::StatusCode::CREATED {
            if text.is_empty() {
                Ok(Value::Null)
            } else {
                Ok(serde_json::from_str(&text)?)
            }
        } else {
            bail!("POST {} → {} — {}", path, status, text);
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let client = Client::new(&cli.url);

    match cli.command {
        Commands::Health => {
            let text = client.get_text("/health").await?;
            println!("✅ Controller: {}", text);
        }

        Commands::Node(NodeCmd::List) => {
            let nodes = client.get_json("/admin/nodes").await?;
            if let Some(arr) = nodes.as_array() {
                if arr.is_empty() {
                    println!("No nodes registered.");
                } else {
                    println!("{:<20} {:<30} {:<10} {:<20}", "ID", "LABEL", "STATUS", "STABLE ARTIFACT");
                    println!("{}", "-".repeat(80));
                    for n in arr {
                        println!(
                            "{:<20} {:<30} {:<10} {:<20}",
                            n["id"].as_str().unwrap_or("-"),
                            n["label"].as_str().unwrap_or("-"),
                            n["status"].as_str().unwrap_or("Unknown"),
                            n["stable_artifact"].as_str().unwrap_or("-"),
                        );
                    }
                }
            }
        }

        Commands::Node(NodeCmd::Register { id, label, tags }) => {
            let tags: Vec<String> = tags.into_iter().filter(|t| !t.is_empty()).collect();
            let body = serde_json::json!({
                "id": id,
                "label": label,
                "tags": tags,
                "stable_artifact": null,
                "last_seen": null,
                "status": "Unknown",
            });
            client.post_json("/admin/nodes", &body).await?;
            println!("✅ Node '{}' registered", id);
        }

        Commands::Artifact(ArtifactCmd::List) => {
            let artifacts = client.get_json("/admin/artifacts").await?;
            if let Some(arr) = artifacts.as_array() {
                if arr.is_empty() {
                    println!("No artifacts registered.");
                } else {
                    println!("{:<25} {:<15} {:<12} {:<50}", "ID", "VERSION", "CHANNEL", "LOCATION");
                    println!("{}", "-".repeat(102));
                    for a in arr {
                        println!(
                            "{:<25} {:<15} {:<12} {:<50}",
                            a["id"].as_str().unwrap_or("-"),
                            a["version"].as_str().unwrap_or("-"),
                            a["channel"].as_str().unwrap_or("-"),
                            a["location"].as_str().unwrap_or("-"),
                        );
                    }
                }
            }
        }

        Commands::Artifact(ArtifactCmd::Register { id, version, channel, checksum, location }) => {
            let channel_val = if channel.to_lowercase() == "stable" { "Stable" } else { "Candidate" };
            let body = serde_json::json!({
                "id": id,
                "version": version,
                "channel": channel_val,
                "checksum": checksum,
                "location": location,
            });
            client.post_json("/artifacts", &body).await?;
            println!("✅ Artifact '{}' v{} registered ({})", id, version, channel_val);
        }

        Commands::Rollout { artifact_id, version, location, checksum, nodes, smoke_profile, ttl } => {
            let body = serde_json::json!({
                "artifact": {
                    "id": artifact_id,
                    "version": version,
                    "channel": "Candidate",
                    "checksum": checksum,
                    "location": location,
                },
                "target_nodes": nodes,
                "smoke_profile": smoke_profile,
                "lease_ttl_seconds": ttl,
            });
            let result = client.post_json("/admin/rollout", &body).await?;
            println!("🚀 Rollout started!");
            if let Some(tasks) = result["tasks"].as_array() {
                for t in tasks {
                    println!(
                        "  → Task {} → node={}, lease={}",
                        t["id"].as_str().unwrap_or("-"),
                        t["target_node"].as_str().unwrap_or("-"),
                        t["lease_id"].as_str().unwrap_or("-"),
                    );
                }
            }
        }

        Commands::Promotions => {
            let promos = client.get_json("/admin/promotions").await?;
            if let Some(arr) = promos.as_array() {
                if arr.is_empty() {
                    println!("No promotion records.");
                } else {
                    println!("{:<20} {:<20} {:<18} {:<8} {:<25}", "ARTIFACT", "NODE", "DECISION", "SCORE", "TIMESTAMP");
                    println!("{}", "-".repeat(91));
                    for p in arr {
                        println!(
                            "{:<20} {:<20} {:<18} {:<8.1} {:<25}",
                            p["artifact_id"].as_str().unwrap_or("-"),
                            p["node_id"].as_str().unwrap_or("-"),
                            p["decision"].as_str().unwrap_or("-"),
                            p["score"].as_f64().unwrap_or(0.0),
                            p["timestamp"].as_str().unwrap_or("-"),
                        );
                    }
                }
            }
        }

        Commands::Reports { artifact_id } => {
            let reports = client.get_json(&format!("/admin/reports/{}", artifact_id)).await?;
            if let Some(arr) = reports.as_array() {
                if arr.is_empty() {
                    println!("No reports for artifact '{}'.", artifact_id);
                } else {
                    for r in arr {
                        println!("{}", serde_json::to_string_pretty(r)?);
                    }
                }
            }
        }

        Commands::Status => {
            // Health
            let health = client.get_text("/health").await.unwrap_or_else(|_| "unreachable".into());
            println!("═══ CanaryLease Status ═══");
            println!("Controller: {}", health);
            println!();

            // Nodes
            let nodes = client.get_json("/admin/nodes").await.unwrap_or(Value::Array(vec![]));
            if let Some(arr) = nodes.as_array() {
                println!("Nodes ({}):", arr.len());
                for n in arr {
                    let status_icon = match n["status"].as_str() {
                        Some("Online") => "🟢",
                        Some("Stale") => "🟡",
                        _ => "⚪",
                    };
                    println!(
                        "  {} {} — {} (stable: {})",
                        status_icon,
                        n["id"].as_str().unwrap_or("-"),
                        n["label"].as_str().unwrap_or("-"),
                        n["stable_artifact"].as_str().unwrap_or("none"),
                    );
                }
            }
            println!();

            // Artifacts
            let artifacts = client.get_json("/admin/artifacts").await.unwrap_or(Value::Array(vec![]));
            if let Some(arr) = artifacts.as_array() {
                println!("Artifacts ({}):", arr.len());
                for a in arr {
                    let channel_icon = match a["channel"].as_str() {
                        Some("Stable") => "📦",
                        Some("Candidate") => "🧪",
                        _ => "❓",
                    };
                    println!(
                        "  {} {} v{} ({})",
                        channel_icon,
                        a["id"].as_str().unwrap_or("-"),
                        a["version"].as_str().unwrap_or("-"),
                        a["channel"].as_str().unwrap_or("-"),
                    );
                }
            }
            println!();

            // Promotions
            let promos = client.get_json("/admin/promotions").await.unwrap_or(Value::Array(vec![]));
            if let Some(arr) = promos.as_array() {
                println!("Recent promotions ({}):", arr.len());
                for p in arr.iter().rev().take(5) {
                    let icon = match p["decision"].as_str() {
                        Some("PromoteEligible") => "✅",
                        Some("Hold") => "⏸️",
                        Some("Reject") => "❌",
                        _ => "❓",
                    };
                    println!(
                        "  {} {} on {} (score: {:.1})",
                        icon,
                        p["artifact_id"].as_str().unwrap_or("-"),
                        p["node_id"].as_str().unwrap_or("-"),
                        p["score"].as_f64().unwrap_or(0.0),
                    );
                }
            }
        }
    }

    Ok(())
}
