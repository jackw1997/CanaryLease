use std::sync::{Arc, Mutex};

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;

use crate::controller::{Controller, ControllerError};
use crate::core::artifact::Artifact;
use crate::core::report::Report;
use crate::core::rollout::RolloutTask;
use crate::core::score::RolloutDecision;
use serde::Deserialize;

/// Thread-safe shared controller state for use across axum handlers.
///
/// # v0 design notes
/// - Lease creation (`issue_lease`) and task creation (`create_rollout_task`)
///   are internal controller operations, not exposed as HTTP endpoints.
///   An external orchestrator or CLI drives setup; agents only poll/ack/report.
/// - `Arc<Mutex<Controller>>` serializes all requests through a single lock.
///   This is acceptable for v0 single-instance use. For scale-out, consider
///   `RwLock` or per-store sharding.
pub type SharedController = Arc<Mutex<Controller>>;

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

#[derive(Serialize)]
struct ReportResult {
    decision: RolloutDecision,
}

fn status_for(err: &ControllerError) -> StatusCode {
    match err {
        ControllerError::ArtifactNotFound(_) => StatusCode::NOT_FOUND,
        ControllerError::DuplicateArtifact(_) => StatusCode::CONFLICT,
        ControllerError::NoActiveLease { .. } => StatusCode::NOT_FOUND,
        ControllerError::InvalidLeaseTtl(_) => StatusCode::BAD_REQUEST,
    }
}

fn error_response(err: ControllerError) -> Response {
    let status = status_for(&err);
    (status, Json(ErrorBody { error: err.to_string() })).into_response()
}

// ── Admin API request types ─────────────────────────────────────

#[derive(Deserialize)]
struct IssueLease {
    node_id: String,
    artifact_id: String,
    ttl_seconds: i64,
}

#[derive(Deserialize)]
struct CreateTask {
    target_node: String,
    artifact_id: String,
    smoke_profile: String,
}

/// Rollout request/response types.
#[derive(Deserialize)]
struct RolloutRequest {
    artifact: Artifact,
    target_nodes: Vec<String>,
    smoke_profile: String,
    lease_ttl_seconds: Option<i64>,
}

#[derive(Serialize)]
struct RolloutResponse {
    artifact_id: String,
    tasks: Vec<RolloutTask>,
}

use crate::config::ControllerConfig;

/// Shared app state including controller and config.
#[derive(Clone)]
pub struct AppState {
    pub ctrl: SharedController,
    pub config: ControllerConfig,
}

/// GET /artifacts/:id/download — serve artifact file to agents.
async fn download_artifact(
    State(state): State<AppState>,
    Path(artifact_id): Path<String>,
) -> Response {
    let ctrl = state.ctrl.lock().expect("controller lock poisoned");
    let artifact = match ctrl.get_artifact(&artifact_id) {
        Some(a) => a.clone(),
        None => {
            return (
                StatusCode::NOT_FOUND,
                Json(ErrorBody { error: format!("artifact not found: {artifact_id}") }),
            ).into_response();
        }
    };
    drop(ctrl);

    // Try to serve from artifact_dir
    if let Some(ref artifact_dir) = state.config.artifact_dir {
        // Try location as relative path within artifact_dir
        let file_path = artifact_dir.join(&artifact.location);
        if file_path.exists() {
            match std::fs::read(&file_path) {
                Ok(data) => {
                    return (
                        StatusCode::OK,
                        [
                            ("content-type", "application/octet-stream"),
                            ("x-artifact-checksum", artifact.checksum.as_str()),
                            ("x-artifact-version", artifact.version.as_str()),
                        ],
                        data,
                    ).into_response();
                }
                Err(e) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ErrorBody { error: format!("failed to read artifact file: {e}") }),
                    ).into_response();
                }
            }
        }
    }

    // If location is a URL, return redirect
    if artifact.location.starts_with("http://") || artifact.location.starts_with("https://") {
        return (
            StatusCode::TEMPORARY_REDIRECT,
            [("location", artifact.location.as_str())],
        ).into_response();
    }

    (
        StatusCode::NOT_FOUND,
        Json(ErrorBody { error: format!("artifact file not found for: {artifact_id}") }),
    ).into_response()
}

/// Helper: persist controller state after mutations.
fn persist_state(ctrl: &Controller, config: &ControllerConfig) {
    if let Some(ref path) = config.persist_path {
        if let Err(e) = ctrl.save_to_file(path) {
            tracing::error!(error = %e, "failed to persist controller state");
        }
    }
}

/// GET /health — simple health check.
async fn health() -> &'static str {
    "ok"
}

/// Build the axum router with all v0 API routes.
pub fn router(state: SharedController, config: ControllerConfig) -> Router {
    let app_state = AppState { ctrl: state, config };
    Router::new()
        .route("/health", get(health))
        .route("/artifacts", post(register_artifact_with_persist))
        .route("/artifacts/:id/download", get(download_artifact))
        .route("/nodes/:id/rollout-task", get(get_rollout_task_app))
        .route("/leases/:id/ack", post(ack_lease_app))
        .route("/reports", post(submit_report_with_persist))
        .route("/admin/leases", post(admin_issue_lease_app))
        .route("/admin/tasks", post(admin_create_task_app))
        .route("/admin/reports/:artifact_id", get(admin_list_reports_app))
        .route("/admin/nodes", post(admin_register_node_app).get(admin_list_nodes_app))
        .route("/admin/artifacts", get(admin_list_artifacts_app))
        .route("/admin/promotions", get(admin_list_promotions_app))
        .route("/admin/rollout", post(admin_start_rollout_with_persist))
        .with_state(app_state)
}

// ── AppState-based handler wrappers (persist after mutations) ──

async fn register_artifact_with_persist(
    State(state): State<AppState>,
    Json(artifact): Json<Artifact>,
) -> Response {
    let mut ctrl = state.ctrl.lock().expect("controller lock poisoned");
    match ctrl.register_artifact(artifact) {
        Ok(()) => {
            persist_state(&ctrl, &state.config);
            StatusCode::CREATED.into_response()
        }
        Err(e) => error_response(e),
    }
}

async fn get_rollout_task_app(
    State(state): State<AppState>,
    Path(node_id): Path<String>,
) -> Response {
    let mut ctrl = state.ctrl.lock().expect("controller lock poisoned");
    ctrl.node_heartbeat(&node_id);
    match ctrl.get_task_for_node(&node_id) {
        Some(task) => Json(task.clone()).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody { error: format!("no rollout task for node: {node_id}") }),
        ).into_response(),
    }
}

async fn ack_lease_app(
    State(state): State<AppState>,
    Path(lease_id): Path<String>,
) -> Response {
    let ctrl = state.ctrl.lock().expect("controller lock poisoned");
    match ctrl.get_lease(&lease_id) {
        Some(lease) => Json(lease.clone()).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody { error: format!("lease not found or expired: {lease_id}") }),
        ).into_response(),
    }
}

async fn submit_report_with_persist(
    State(state): State<AppState>,
    Json(report): Json<Report>,
) -> Response {
    let mut ctrl = state.ctrl.lock().expect("controller lock poisoned");
    match ctrl.accept_report(report) {
        Ok(decision) => {
            persist_state(&ctrl, &state.config);
            Json(ReportResult { decision }).into_response()
        }
        Err(e) => error_response(e),
    }
}

async fn admin_issue_lease_app(
    State(state): State<AppState>,
    Json(req): Json<IssueLease>,
) -> Response {
    let mut ctrl = state.ctrl.lock().expect("controller lock poisoned");
    match ctrl.issue_lease(&req.node_id, &req.artifact_id, req.ttl_seconds) {
        Ok(lease) => {
            persist_state(&ctrl, &state.config);
            (StatusCode::CREATED, Json(lease)).into_response()
        }
        Err(e) => error_response(e),
    }
}

async fn admin_create_task_app(
    State(state): State<AppState>,
    Json(req): Json<CreateTask>,
) -> Response {
    let mut ctrl = state.ctrl.lock().expect("controller lock poisoned");
    match ctrl.create_rollout_task(&req.target_node, &req.artifact_id, &req.smoke_profile) {
        Ok(task) => {
            persist_state(&ctrl, &state.config);
            (StatusCode::CREATED, Json(task)).into_response()
        }
        Err(e) => error_response(e),
    }
}

async fn admin_list_reports_app(
    State(state): State<AppState>,
    Path(artifact_id): Path<String>,
) -> Response {
    let ctrl = state.ctrl.lock().expect("controller lock poisoned");
    let reports: Vec<Report> = ctrl.list_reports_by_artifact(&artifact_id).into_iter().cloned().collect();
    Json(reports).into_response()
}

async fn admin_register_node_app(
    State(state): State<AppState>,
    Json(node): Json<crate::core::node::Node>,
) -> Response {
    let mut ctrl = state.ctrl.lock().expect("controller lock poisoned");
    ctrl.register_node(node);
    persist_state(&ctrl, &state.config);
    StatusCode::CREATED.into_response()
}

async fn admin_list_nodes_app(
    State(state): State<AppState>,
) -> Response {
    let mut ctrl = state.ctrl.lock().expect("controller lock poisoned");
    let nodes = ctrl.list_nodes();
    Json(nodes).into_response()
}

async fn admin_list_artifacts_app(
    State(state): State<AppState>,
) -> Response {
    let ctrl = state.ctrl.lock().expect("controller lock poisoned");
    let artifacts: Vec<Artifact> = ctrl.get_all_artifacts().into_iter().cloned().collect();
    Json(artifacts).into_response()
}

async fn admin_list_promotions_app(
    State(state): State<AppState>,
) -> Response {
    let ctrl = state.ctrl.lock().expect("controller lock poisoned");
    let promos: Vec<crate::controller::PromotionRecord> = ctrl.list_promotions().to_vec();
    Json(promos).into_response()
}

async fn admin_start_rollout_with_persist(
    State(state): State<AppState>,
    Json(req): Json<RolloutRequest>,
) -> Response {
    let mut ctrl = state.ctrl.lock().expect("controller lock poisoned");
    let ttl = req.lease_ttl_seconds.unwrap_or(900);
    let artifact_id = req.artifact.id.clone();
    let _ = ctrl.register_artifact(req.artifact);

    let mut tasks = Vec::new();
    for node_id in &req.target_nodes {
        match ctrl.issue_lease(node_id, &artifact_id, ttl) {
            Ok(_lease) => {
                match ctrl.create_rollout_task(node_id, &artifact_id, &req.smoke_profile) {
                    Ok(task) => tasks.push(task),
                    Err(e) => return error_response(e),
                }
            }
            Err(e) => return error_response(e),
        }
    }

    persist_state(&ctrl, &state.config);
    (StatusCode::CREATED, Json(RolloutResponse { artifact_id, tasks })).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::artifact::ArtifactChannel;
    use crate::core::report::RollbackStatus;
    use crate::core::state::ExecutionState;
    use axum::body::Body;
    use axum::http::Request;
    use chrono::{Duration, Utc};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn shared_ctrl() -> SharedController {
        Arc::new(Mutex::new(Controller::new()))
    }

    fn candidate_json(id: &str) -> String {
        serde_json::to_string(&Artifact::new(
            id,
            "1.0.0-rc.1",
            ArtifactChannel::Candidate,
            "sha256:abc",
            "/tmp/pkg",
        ))
        .unwrap()
    }

    fn report_json(node_id: &str, artifact_id: &str) -> String {
        let now = Utc::now();
        serde_json::to_string(&Report {
            attempt_id: format!("attempt-{node_id}"),
            node_id: node_id.into(),
            artifact_id: artifact_id.into(),
            final_state: ExecutionState::Reported,
            smoke_passed: Some(true),
            rollback_status: RollbackStatus::NotNeeded,
            started_at: now - Duration::seconds(30),
            finished_at: now,
        })
        .unwrap()
    }

    fn json_request(method: &str, uri: &str, body: String) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap()
    }

    fn empty_post(uri: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap()
    }

    async fn body_json(resp: Response) -> serde_json::Value {
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    // ── POST /artifacts ─────────────────────────────────────────────

    #[tokio::test]
    async fn register_artifact_returns_201() {
        let ctrl = shared_ctrl();
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(json_request("POST", "/artifacts", candidate_json("pkg")))
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn register_duplicate_artifact_returns_409() {
        let ctrl = shared_ctrl();
        {
            let mut c = ctrl.lock().expect("controller lock poisoned");
            c.register_artifact(Artifact::new(
                "pkg",
                "1.0.0",
                ArtifactChannel::Candidate,
                "abc",
                "/tmp",
            ))
            .unwrap();
        }
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(json_request("POST", "/artifacts", candidate_json("pkg")))
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let body = body_json(resp).await;
        assert!(body["error"].as_str().unwrap().contains("duplicate"));
    }

    // ── GET /nodes/:id/rollout-task ─────────────────────────────────

    #[tokio::test]
    async fn get_task_returns_200() {
        let ctrl = shared_ctrl();
        {
            let mut c = ctrl.lock().expect("controller lock poisoned");
            c.register_artifact(Artifact::new(
                "pkg",
                "1.0.0",
                ArtifactChannel::Candidate,
                "abc",
                "/tmp",
            ))
            .unwrap();
            c.issue_lease("node-a", "pkg", 600).unwrap();
            c.create_rollout_task("node-a", "pkg", "smoke").unwrap();
        }
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/nodes/node-a/rollout-task")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(body["target_node"], "node-a");
        assert_eq!(body["artifact_id"], "pkg");
    }

    #[tokio::test]
    async fn get_task_unknown_node_returns_404() {
        let ctrl = shared_ctrl();
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/nodes/unknown/rollout-task")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    // ── POST /leases/:id/ack ────────────────────────────────────────

    #[tokio::test]
    async fn ack_lease_returns_200() {
        let ctrl = shared_ctrl();
        {
            let mut c = ctrl.lock().expect("controller lock poisoned");
            c.register_artifact(Artifact::new(
                "pkg",
                "1.0.0",
                ArtifactChannel::Candidate,
                "abc",
                "/tmp",
            ))
            .unwrap();
            c.issue_lease("node-a", "pkg", 600).unwrap();
        }
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(empty_post("/leases/lease-1/ack"))
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(body["id"], "lease-1");
        assert_eq!(body["node_id"], "node-a");
    }

    #[tokio::test]
    async fn ack_lease_unknown_returns_404() {
        let ctrl = shared_ctrl();
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(empty_post("/leases/nope/ack"))
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let body = body_json(resp).await;
        assert!(body["error"].as_str().unwrap().contains("not found"));
    }

    // ── POST /reports ───────────────────────────────────────────────

    #[tokio::test]
    async fn submit_report_returns_decision() {
        let ctrl = shared_ctrl();
        {
            let mut c = ctrl.lock().expect("controller lock poisoned");
            c.register_artifact(Artifact::new(
                "pkg",
                "1.0.0",
                ArtifactChannel::Candidate,
                "abc",
                "/tmp",
            ))
            .unwrap();
        }
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(json_request(
                "POST",
                "/reports",
                report_json("node-a", "pkg"),
            ))
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(body["decision"], "PromoteEligible");
    }

    #[tokio::test]
    async fn submit_report_unknown_artifact_returns_404() {
        let ctrl = shared_ctrl();
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(json_request(
                "POST",
                "/reports",
                report_json("node-a", "nope"),
            ))
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    // ── malformed request ───────────────────────────────────────────

    #[tokio::test]
    async fn malformed_json_returns_400() {
        let ctrl = shared_ctrl();
        let app = router(ctrl, ControllerConfig::default());

        let resp = app
            .oneshot(json_request(
                "POST",
                "/artifacts",
                "{bad json}".into(),
            ))
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }
}
