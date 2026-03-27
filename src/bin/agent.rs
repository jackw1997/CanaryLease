use std::path::PathBuf;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use chrono::Utc;
use clap::Parser;
use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

use canarylease::config::AgentConfig;
use canarylease::core::lease::Lease;
use canarylease::core::report::{Report, RollbackStatus};
use canarylease::core::rollout::RolloutTask;
use canarylease::core::state::ExecutionState;
use canarylease::persist::PersistedState;
use canarylease::smoke::run_smoke_profile;

#[derive(Parser)]
#[command(name = "canarylease-agent", about = "CanaryLease node agent")]
struct Cli {
    /// Path to agent config file (TOML).
    #[arg(short, long, default_value = "/etc/canarylease/agent.toml")]
    config: PathBuf,

    /// Run self-test validation (layers 1-3) and exit.
    #[arg(long)]
    selftest: bool,
}

struct AgentRunner {
    config: AgentConfig,
    state: PersistedState,
    client: reqwest::Client,
}

impl AgentRunner {
    fn new(config: AgentConfig) -> Result<Self> {
        let state = PersistedState::load(&config.state_file)
            .context("loading persisted state")?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self { config, state, client })
    }

    fn save_state(&mut self) -> Result<()> {
        self.state.updated_at = Utc::now();
        self.state.save(&self.config.state_file)
    }

    /// Poll controller for a rollout task for this node.
    async fn poll_task(&self) -> Result<Option<RolloutTask>> {
        let url = format!(
            "{}/nodes/{}/rollout-task",
            self.config.controller_url, self.config.node_id
        );
        let resp = self.client.get(&url).send().await?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            bail!("poll task failed: {} — {}", status, body);
        }
        let task: RolloutTask = resp.json().await?;
        Ok(Some(task))
    }

    /// Acknowledge a lease with the controller.
    async fn ack_lease(&self, lease_id: &str) -> Result<Lease> {
        let url = format!("{}/leases/{}/ack", self.config.controller_url, lease_id);
        let resp = self.client.post(&url).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            bail!("lease ack failed: {} — {}", status, body);
        }
        let lease: Lease = resp.json().await?;
        Ok(lease)
    }

    /// Submit report to controller.
    async fn submit_report(&self, report: &Report) -> Result<serde_json::Value> {
        let url = format!("{}/reports", self.config.controller_url);
        let resp = self.client.post(&url).json(report).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            bail!("report submission failed: {} — {}", status, body);
        }
        let result: serde_json::Value = resp.json().await?;
        Ok(result)
    }

    /// Execute rollback command if configured.
    async fn execute_rollback(&self) -> RollbackStatus {
        let cmd = match &self.config.rollback_command {
            Some(cmd) => cmd,
            None => {
                info!("no rollback command configured, marking as succeeded (noop)");
                return RollbackStatus::Succeeded;
            }
        };

        info!(command = %cmd, "executing rollback");
        match tokio::process::Command::new("sh")
            .arg("-c")
            .arg(cmd)
            .output()
            .await
        {
            Ok(output) if output.status.success() => {
                info!("rollback command succeeded");
                RollbackStatus::Succeeded
            }
            Ok(output) => {
                error!(
                    exit_code = ?output.status.code(),
                    stderr = %String::from_utf8_lossy(&output.stderr),
                    "rollback command FAILED — critical state"
                );
                RollbackStatus::Failed
            }
            Err(e) => {
                error!(error = %e, "failed to execute rollback command");
                RollbackStatus::Failed
            }
        }
    }

    /// Execute one rollout cycle for a task.
    async fn execute_rollout(&mut self, task: RolloutTask) -> Result<()> {
        let started_at = Utc::now();

        info!(task_id = %task.id, artifact = %task.artifact_id, "starting rollout execution");

        // 1. Ack lease
        self.state.state = ExecutionState::LeaseAcquired;
        self.state.attempt_id = Some(task.id.clone());
        self.state.lease_id = Some(task.lease_id.clone());
        self.state.candidate_artifact = Some(task.artifact_id.clone());
        self.save_state()?;

        let lease = match self.ack_lease(&task.lease_id).await {
            Ok(l) => l,
            Err(e) => {
                warn!(error = %e, "failed to ack lease, aborting");
                self.state.state = ExecutionState::Interrupted;
                self.save_state()?;
                self.finalize_idle();
                self.save_state()?;
                return Ok(());
            }
        };

        self.state.lease_expires_at = Some(lease.expires_at);
        self.save_state()?;

        // 2. Download artifact
        self.state.state = ExecutionState::ArtifactReady;
        self.save_state()?;

        let artifact_path = match self.download_artifact(&task.artifact_id).await {
            Ok(path) => {
                info!(path = %path.display(), "artifact downloaded and verified");
                path
            }
            Err(e) => {
                warn!(error = %e, "artifact download failed — aborting");
                self.state.state = ExecutionState::Interrupted;
                self.save_state()?;
                self.finalize_idle();
                self.save_state()?;
                return Ok(());
            }
        };

        // 3. Backup current version + deploy new one
        self.state.state = ExecutionState::Switching;
        self.save_state()?;

        // Run backup command if configured
        if let Some(ref cmd) = self.config.backup_command {
            info!(command = %cmd, "backing up current version");
            let output = tokio::process::Command::new("sh")
                .arg("-c")
                .arg(cmd)
                .env("CANARYLEASE_ARTIFACT_ID", &task.artifact_id)
                .env("CANARYLEASE_ARTIFACT_PATH", artifact_path.to_string_lossy().as_ref())
                .output()
                .await;
            match output {
                Ok(o) if o.status.success() => info!("backup completed"),
                Ok(o) => warn!(
                    exit_code = ?o.status.code(),
                    stderr = %String::from_utf8_lossy(&o.stderr),
                    "backup command failed — proceeding anyway (rollback may use restart)"
                ),
                Err(e) => warn!(error = %e, "failed to run backup command"),
            }
        }

        // Run deploy command if configured
        if let Some(ref cmd) = self.config.deploy_command {
            info!(command = %cmd, "executing deploy");
            let output = tokio::process::Command::new("sh")
                .arg("-c")
                .arg(cmd)
                .env("CANARYLEASE_ARTIFACT_PATH", artifact_path.to_string_lossy().as_ref())
                .env("CANARYLEASE_ARTIFACT_ID", &task.artifact_id)
                .env("CANARYLEASE_VERSION", &task.artifact_id) // best effort version
                .output()
                .await;
            match output {
                Ok(o) if o.status.success() => info!("deploy command succeeded"),
                Ok(o) => {
                    error!(
                        exit_code = ?o.status.code(),
                        stderr = %String::from_utf8_lossy(&o.stderr),
                        "deploy command FAILED — rolling back"
                    );
                    let rollback_status = self.execute_rollback().await;
                    self.state.state = ExecutionState::RolledBack;
                    self.state.rollback_completed = rollback_status != RollbackStatus::Failed;
                    self.save_state()?;
                    self.state.state = ExecutionState::Reported;
                    self.save_state()?;
                    let report = self.build_report(&task.artifact_id, None, rollback_status, started_at);
                    let decision = self.submit_report(&report).await;
                    info!(?decision, "report submitted (deploy failed)");
                    self.finalize_idle();
                    self.save_state()?;
                    return Ok(());
                }
                Err(e) => {
                    error!(error = %e, "failed to execute deploy command — rolling back");
                    let rollback_status = self.execute_rollback().await;
                    self.state.state = ExecutionState::RolledBack;
                    self.state.rollback_completed = rollback_status != RollbackStatus::Failed;
                    self.save_state()?;
                    self.state.state = ExecutionState::Reported;
                    self.save_state()?;
                    let report = self.build_report(&task.artifact_id, None, rollback_status, started_at);
                    let decision = self.submit_report(&report).await;
                    info!(?decision, "report submitted (deploy exec error)");
                    self.finalize_idle();
                    self.save_state()?;
                    return Ok(());
                }
            }
        } else {
            info!("no deploy_command configured, skipping deploy step");
        }

        // 4. Smoke testing
        self.state.state = ExecutionState::SmokeTesting;
        self.save_state()?;

        let smoke_result = if let Some(profile) = self.config.find_smoke_profile(&task.smoke_profile) {
            // Check lease before running smoke
            if self.is_lease_expired() {
                warn!("lease expired before smoke test — rolling back");
                let rollback_status = self.execute_rollback().await;
                self.state.state = ExecutionState::RolledBack;
                self.state.rollback_completed = rollback_status != RollbackStatus::Failed;
                self.save_state()?;
                self.state.state = ExecutionState::Reported;
                self.save_state()?;
                let report = self.build_report(&task.artifact_id, None, rollback_status, started_at);
                let decision = self.submit_report(&report).await;
                info!(?decision, "report submitted (lease expired before smoke)");
                self.finalize_idle();
                self.save_state()?;
                return Ok(());
            }

            run_smoke_profile(profile).await
        } else {
            warn!(profile = %task.smoke_profile, "smoke profile not found, treating as pass");
            canarylease::smoke::SmokeResult {
                profile_name: task.smoke_profile.clone(),
                all_passed: true,
                critical_failed: false,
                checks: vec![],
                total_duration_ms: 0,
            }
        };

        let smoke_passed = smoke_result.smoke_passed();

        if !smoke_passed {
            // Smoke failed → rollback
            warn!("smoke test failed — initiating rollback");
            let rollback_status = self.execute_rollback().await;
            self.state.state = ExecutionState::RolledBack;
            self.state.rollback_completed = rollback_status != RollbackStatus::Failed;
            self.save_state()?;

            self.state.state = ExecutionState::Reported;
            self.save_state()?;
            let report = self.build_report(
                &task.artifact_id,
                Some(false),
                rollback_status,
                started_at,
            );
            let decision = self.submit_report(&report).await;
            info!(?decision, "report submitted (smoke failed)");
            self.finalize_idle();
            self.save_state()?;
            return Ok(());
        }

        // 5. Smoke passed → AcceptedLocal → Soaking
        self.state.state = ExecutionState::AcceptedLocal;
        self.save_state()?;

        self.state.state = ExecutionState::Soaking;
        self.save_state()?;

        // Soak: repeatedly re-run smoke at intervals for soak_duration
        let soak_duration = self
            .config
            .soak_duration
            .unwrap_or(300); // default 5 min soak
        let soak_interval = std::cmp::max(soak_duration / 5, 10); // re-check ~5 times during soak
        let soak_end = Utc::now() + chrono::Duration::seconds(soak_duration as i64);

        info!(soak_seconds = soak_duration, "entering soak observation period");

        loop {
            if Utc::now() >= soak_end {
                info!("soak period complete — no anomalies detected");
                break;
            }

            if self.is_lease_expired() {
                warn!("lease expired during soak — rolling back");
                let rollback_status = self.execute_rollback().await;
                self.state.state = ExecutionState::RolledBack;
                self.state.rollback_completed = rollback_status != RollbackStatus::Failed;
                self.save_state()?;
                self.state.state = ExecutionState::Reported;
                self.save_state()?;
                let report = self.build_report(&task.artifact_id, Some(true), rollback_status, started_at);
                let decision = self.submit_report(&report).await;
                info!(?decision, "report submitted (lease expired during soak)");
                self.finalize_idle();
                self.save_state()?;
                return Ok(());
            }

            tokio::time::sleep(Duration::from_secs(soak_interval)).await;

            // Re-run smoke during soak
            if let Some(profile) = self.config.find_smoke_profile(&task.smoke_profile) {
                let soak_smoke = run_smoke_profile(profile).await;
                if !soak_smoke.smoke_passed() {
                    warn!("smoke check failed during soak — rolling back");
                    let rollback_status = self.execute_rollback().await;
                    self.state.state = ExecutionState::RolledBack;
                    self.state.rollback_completed = rollback_status != RollbackStatus::Failed;
                    self.save_state()?;
                    self.state.state = ExecutionState::Reported;
                    self.save_state()?;
                    let report = self.build_report(
                        &task.artifact_id,
                        Some(false),
                        rollback_status,
                        started_at,
                    );
                    let decision = self.submit_report(&report).await;
                    info!(?decision, "report submitted (soak anomaly)");
                    self.finalize_idle();
                    self.save_state()?;
                    return Ok(());
                }
                debug!("soak re-check passed");
            }
        }

        // 6. Soak complete → Report success
        self.state.state = ExecutionState::Reported;
        self.save_state()?;

        let report = self.build_report(
            &task.artifact_id,
            Some(true),
            RollbackStatus::NotNeeded,
            started_at,
        );
        let decision = self.submit_report(&report).await;
        info!(?decision, "report submitted (success — promoted)");

        // Update stable baseline
        self.state.stable_artifact = Some(task.artifact_id);
        self.finalize_idle();
        self.save_state()?;

        Ok(())
    }

    fn is_lease_expired(&self) -> bool {
        match self.state.lease_expires_at {
            Some(exp) => Utc::now() >= exp,
            None => true,
        }
    }

    /// Download artifact from controller and verify checksum.
    async fn download_artifact(&self, artifact_id: &str) -> Result<std::path::PathBuf> {

        let url = format!(
            "{}/artifacts/{}/download",
            self.config.controller_url, artifact_id
        );

        // Ensure staging directory exists
        std::fs::create_dir_all(&self.config.staging_dir)
            .context("creating staging directory")?;

        let dest = self.config.staging_dir.join(artifact_id);

        info!(url = %url, dest = %dest.display(), "downloading artifact");

        let resp = self.client.get(&url).send().await?;

        if resp.status() == reqwest::StatusCode::TEMPORARY_REDIRECT {
            // Follow redirect for URL-based artifacts
            if let Some(location) = resp.headers().get("location") {
                let redirect_url = location.to_str()?;
                info!(redirect = %redirect_url, "following redirect");
                let resp2 = self.client.get(redirect_url).send().await?;
                if !resp2.status().is_success() {
                    bail!("redirect download failed: {}", resp2.status());
                }
                let expected_checksum = resp2.headers()
                    .get("x-artifact-checksum")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
                let bytes = resp2.bytes().await?;
                self.write_and_verify(&dest, &bytes, expected_checksum.as_deref())?;
                return Ok(dest);
            }
        }

        if !resp.status().is_success() {
            bail!("artifact download failed: {}", resp.status());
        }

        let expected_checksum = resp.headers()
            .get("x-artifact-checksum")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());

        let bytes = resp.bytes().await?;
        self.write_and_verify(&dest, &bytes, expected_checksum.as_deref())?;
        Ok(dest)
    }

    /// Write bytes to file and verify SHA-256 checksum.
    fn write_and_verify(
        &self,
        dest: &std::path::Path,
        data: &[u8],
        expected_checksum: Option<&str>,
    ) -> Result<()> {
        use sha2::{Sha256, Digest};
        use std::io::Write;

        // Write to temp file then rename
        let tmp = dest.with_extension("tmp");
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(data)?;
        file.sync_all()?;
        drop(file);

        // Verify checksum if provided
        if let Some(expected) = expected_checksum {
            if !expected.is_empty() {
                let mut hasher = Sha256::new();
                hasher.update(data);
                let actual = format!("sha256:{:x}", hasher.finalize());
                let expected_normalized = if expected.starts_with("sha256:") {
                    expected.to_string()
                } else {
                    format!("sha256:{}", expected)
                };
                if actual != expected_normalized {
                    let _ = std::fs::remove_file(&tmp);
                    bail!(
                        "checksum mismatch: expected {} got {}",
                        expected_normalized,
                        actual
                    );
                }
                info!("checksum verified: {}", actual);
            }
        }

        std::fs::rename(&tmp, dest)?;
        Ok(())
    }

    fn build_report(
        &self,
        artifact_id: &str,
        smoke_passed: Option<bool>,
        rollback_status: RollbackStatus,
        started_at: chrono::DateTime<Utc>,
    ) -> Report {
        Report {
            attempt_id: self.state.attempt_id.clone().unwrap_or_default(),
            node_id: self.config.node_id.clone(),
            artifact_id: artifact_id.into(),
            final_state: self.state.state,
            smoke_passed,
            rollback_status,
            started_at,
            finished_at: Utc::now(),
        }
    }

    fn finalize_idle(&mut self) {
        self.state.state = ExecutionState::Idle;
        self.state.attempt_id = None;
        self.state.lease_id = None;
        self.state.lease_expires_at = None;
        self.state.candidate_artifact = None;
        self.state.rollback_completed = false;
    }

    /// Recovery on startup: if state is non-idle, handle interrupted attempt.
    async fn recover_on_startup(&mut self) -> Result<()> {
        match self.state.state {
            ExecutionState::Idle => {
                debug!("clean startup — no recovery needed");
            }
            ExecutionState::Reported | ExecutionState::Interrupted => {
                info!(state = ?self.state.state, "found terminal state on startup, resetting to idle");
                self.finalize_idle();
                self.save_state()?;
            }
            other => {
                warn!(state = ?other, "found interrupted attempt on startup");
                // Best-effort rollback
                if !self.state.rollback_completed {
                    info!("attempting rollback for interrupted attempt");
                    let _ = self.execute_rollback().await;
                }
                self.finalize_idle();
                self.save_state()?;
                info!("recovery complete — agent is idle");
            }
        }
        Ok(())
    }

    /// Main polling loop.
    async fn run(&mut self) -> Result<()> {
        self.recover_on_startup().await?;

        info!(
            node_id = %self.config.node_id,
            controller = %self.config.controller_url,
            poll_interval = self.config.poll_interval,
            "agent started — entering poll loop"
        );

        loop {
            match self.poll_task().await {
                Ok(Some(task)) => {
                    info!(task_id = %task.id, "received rollout task");
                    if let Err(e) = self.execute_rollout(task).await {
                        error!(error = %e, "rollout execution error");
                        // Ensure we're back to idle on unhandled errors
                        self.finalize_idle();
                        let _ = self.save_state();
                    }
                }
                Ok(None) => {
                    debug!("no pending task");
                }
                Err(e) => {
                    warn!(error = %e, "poll failed — will retry");
                }
            }

            tokio::time::sleep(Duration::from_secs(self.config.poll_interval)).await;
        }
    }
}

/// Self-test mode: validates layers 1-3 without a real controller.
async fn run_selftest(config: &AgentConfig) -> Result<()> {
    println!("🧪 CanaryLease Agent Self-Test");
    println!("  Node ID: {}", config.node_id);
    println!("  Controller: {}", config.controller_url);
    println!();

    let mut passed = 0;
    let mut failed = 0;

    // Layer 1: State machine validation
    println!("── Layer 1: State Machine ──");
    {
        use canarylease::core::state::ExecutionState::*;
        let happy = [Idle, LeaseAcquired, ArtifactReady, Switching, SmokeTesting, AcceptedLocal, Soaking, Reported];
        let mut ok = true;
        for pair in happy.windows(2) {
            if !pair[0].can_transition_to(&pair[1]) {
                println!("  ❌ {:?} → {:?} should be valid", pair[0], pair[1]);
                ok = false;
            }
        }
        if ok {
            println!("  ✅ Happy path transitions valid");
            passed += 1;
        } else {
            failed += 1;
        }

        // Failure path
        if SmokeTesting.can_transition_to(&RolledBack)
            && Soaking.can_transition_to(&RolledBack)
            && RolledBack.can_transition_to(&Reported) {
            println!("  ✅ Failure path transitions valid");
            passed += 1;
        } else {
            println!("  ❌ Failure path transitions broken");
            failed += 1;
        }
    }

    // Layer 2: Persistence roundtrip
    println!("── Layer 2: State Persistence ──");
    {
        let tmp = std::env::temp_dir().join("canarylease-selftest-state.json");
        let mut s = PersistedState::default();
        s.state = ExecutionState::Soaking;
        s.attempt_id = Some("selftest-001".into());
        s.stable_artifact = Some("pkg-1.0.0".into());

        match s.save(&tmp).and_then(|_| PersistedState::load(&tmp)) {
            Ok(loaded) if loaded.state == ExecutionState::Soaking
                && loaded.attempt_id.as_deref() == Some("selftest-001") =>
            {
                println!("  ✅ State save/load roundtrip OK");
                passed += 1;
            }
            Ok(_) => {
                println!("  ❌ Loaded state doesn't match saved");
                failed += 1;
            }
            Err(e) => {
                println!("  ❌ Persistence error: {e}");
                failed += 1;
            }
        }
        let _ = std::fs::remove_file(&tmp);
    }

    // Layer 3: Smoke profile execution
    println!("── Layer 3: Smoke Execution ──");
    for profile in &config.smoke {
        println!("  Profile: {}", profile.name);
        let result = run_smoke_profile(profile).await;
        for check in &result.checks {
            let icon = if check.passed { "✅" } else { "❌" };
            println!(
                "    {icon} {} (exit={:?}, {}ms){}",
                check.name,
                check.exit_code,
                check.duration_ms,
                if check.critical { " [critical]" } else { "" }
            );
        }
        if result.smoke_passed() {
            println!("  ✅ Profile '{}' passed", profile.name);
            passed += 1;
        } else {
            println!("  ❌ Profile '{}' FAILED", profile.name);
            failed += 1;
        }
    }

    // Layer 4: Controller connectivity
    println!("── Layer 4: Controller Connectivity ──");
    {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;
        let url = format!("{}/nodes/{}/rollout-task", config.controller_url, config.node_id);
        match client.get(&url).send().await {
            Ok(resp) => {
                println!("  ✅ Controller reachable (HTTP {})", resp.status());
                passed += 1;
            }
            Err(e) => {
                println!("  ⚠️  Controller unreachable: {e}");
                println!("     (this is OK if controller isn't running yet)");
                // Don't count as failed — controller may not be deployed yet
            }
        }
    }

    println!();
    println!("═══════════════════════════════");
    println!("  Results: {passed} passed, {failed} failed");
    if failed > 0 {
        println!("  ❌ SELF-TEST FAILED");
        std::process::exit(1);
    } else {
        println!("  ✅ ALL TESTS PASSED");
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let contents = std::fs::read_to_string(&cli.config)
        .with_context(|| format!("reading config: {}", cli.config.display()))?;
    let config: AgentConfig = toml::from_str(&contents)
        .with_context(|| format!("parsing config: {}", cli.config.display()))?;

    if cli.selftest {
        return run_selftest(&config).await;
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new(&config.log_level)),
        )
        .init();

    let mut runner = AgentRunner::new(config)?;
    runner.run().await
}
