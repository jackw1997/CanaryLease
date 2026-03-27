use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tracing::{debug, info, warn};

use crate::config::{SmokeCheck, SmokeProfile};

/// Result of a single smoke check execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckResult {
    pub name: String,
    pub passed: bool,
    pub exit_code: Option<i32>,
    pub stderr: String,
    pub critical: bool,
    pub duration_ms: u64,
}

/// Aggregated result of running all checks in a smoke profile.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SmokeResult {
    pub profile_name: String,
    pub all_passed: bool,
    pub critical_failed: bool,
    pub checks: Vec<CheckResult>,
    pub total_duration_ms: u64,
}

impl SmokeResult {
    /// Whether smoke is considered passed (no critical failures).
    pub fn smoke_passed(&self) -> bool {
        !self.critical_failed
    }
}

/// Execute a single smoke check with timeout.
async fn run_check(check: &SmokeCheck, default_timeout: u64) -> CheckResult {
    let timeout_secs = check.timeout_seconds.unwrap_or(default_timeout);
    let start = std::time::Instant::now();

    debug!(check = %check.name, command = %check.command, "running smoke check");

    let result = tokio::time::timeout(
        Duration::from_secs(timeout_secs),
        Command::new("sh")
            .arg("-c")
            .arg(&check.command)
            .output(),
    )
    .await;

    let duration_ms = start.elapsed().as_millis() as u64;

    match result {
        Ok(Ok(output)) => {
            let exit_code = output.status.code();
            let passed = exit_code == Some(check.expect_exit);
            let stderr = String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(500) // cap stderr capture
                .collect();

            if passed {
                debug!(check = %check.name, exit_code = ?exit_code, "check passed");
            } else {
                warn!(check = %check.name, exit_code = ?exit_code, expected = check.expect_exit, "check failed");
            }

            CheckResult {
                name: check.name.clone(),
                passed,
                exit_code,
                stderr,
                critical: check.critical,
                duration_ms,
            }
        }
        Ok(Err(e)) => {
            warn!(check = %check.name, error = %e, "failed to spawn check command");
            CheckResult {
                name: check.name.clone(),
                passed: false,
                exit_code: None,
                stderr: format!("spawn error: {e}"),
                critical: check.critical,
                duration_ms,
            }
        }
        Err(_) => {
            warn!(check = %check.name, timeout_secs, "check timed out");
            CheckResult {
                name: check.name.clone(),
                passed: false,
                exit_code: None,
                stderr: format!("timed out after {timeout_secs}s"),
                critical: check.critical,
                duration_ms,
            }
        }
    }
}

/// Execute all checks in a smoke profile.
/// Stops early if a critical check fails (to save time before rollback).
pub async fn run_smoke_profile(profile: &SmokeProfile) -> SmokeResult {
    let start = std::time::Instant::now();
    let mut checks = Vec::new();
    let mut critical_failed = false;
    let mut all_passed = true;

    info!(profile = %profile.name, num_checks = profile.checks.len(), "starting smoke profile");

    for check in &profile.checks {
        let result = run_check(check, profile.timeout_seconds).await;

        if !result.passed {
            all_passed = false;
            if result.critical {
                critical_failed = true;
                warn!(
                    check = %result.name,
                    "critical check failed — aborting remaining checks"
                );
                checks.push(result);
                break; // stop early on critical failure
            }
        }

        checks.push(result);
    }

    let total_duration_ms = start.elapsed().as_millis() as u64;

    info!(
        profile = %profile.name,
        all_passed,
        critical_failed,
        total_ms = total_duration_ms,
        "smoke profile complete"
    );

    SmokeResult {
        profile_name: profile.name.clone(),
        all_passed,
        critical_failed,
        checks,
        total_duration_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{SmokeCheck, SmokeProfile};

    fn make_profile(checks: Vec<SmokeCheck>) -> SmokeProfile {
        SmokeProfile {
            name: "test".into(),
            timeout_seconds: 5,
            checks,
        }
    }

    fn pass_check(name: &str, critical: bool) -> SmokeCheck {
        SmokeCheck {
            name: name.into(),
            command: "true".into(),
            expect_exit: 0,
            critical,
            timeout_seconds: None,
        }
    }

    fn fail_check(name: &str, critical: bool) -> SmokeCheck {
        SmokeCheck {
            name: name.into(),
            command: "false".into(),
            expect_exit: 0,
            critical,
            timeout_seconds: None,
        }
    }

    fn slow_check(name: &str, critical: bool) -> SmokeCheck {
        SmokeCheck {
            name: name.into(),
            command: "sleep 10".into(),
            expect_exit: 0,
            critical,
            timeout_seconds: Some(1), // 1s timeout
        }
    }

    #[tokio::test]
    async fn all_pass() {
        let profile = make_profile(vec![
            pass_check("a", true),
            pass_check("b", false),
        ]);
        let result = run_smoke_profile(&profile).await;
        assert!(result.all_passed);
        assert!(!result.critical_failed);
        assert!(result.smoke_passed());
        assert_eq!(result.checks.len(), 2);
    }

    #[tokio::test]
    async fn critical_fail_stops_early() {
        let profile = make_profile(vec![
            pass_check("a", true),
            fail_check("b", true),   // critical fail
            pass_check("c", true),   // should not run
        ]);
        let result = run_smoke_profile(&profile).await;
        assert!(!result.all_passed);
        assert!(result.critical_failed);
        assert!(!result.smoke_passed());
        assert_eq!(result.checks.len(), 2); // c was skipped
    }

    #[tokio::test]
    async fn non_critical_fail_continues() {
        let profile = make_profile(vec![
            pass_check("a", true),
            fail_check("b", false),  // non-critical fail
            pass_check("c", true),   // should still run
        ]);
        let result = run_smoke_profile(&profile).await;
        assert!(!result.all_passed);
        assert!(!result.critical_failed);
        assert!(result.smoke_passed()); // non-critical doesn't block
        assert_eq!(result.checks.len(), 3);
    }

    #[tokio::test]
    async fn timeout_treated_as_failure() {
        let profile = make_profile(vec![
            slow_check("slow", true),
        ]);
        let result = run_smoke_profile(&profile).await;
        assert!(!result.all_passed);
        assert!(result.critical_failed);
        assert!(result.checks[0].stderr.contains("timed out"));
    }

    #[tokio::test]
    async fn empty_profile_passes() {
        let profile = make_profile(vec![]);
        let result = run_smoke_profile(&profile).await;
        assert!(result.all_passed);
        assert!(!result.critical_failed);
        assert!(result.smoke_passed());
    }
}
