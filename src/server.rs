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

/// POST /artifacts — register a candidate or stable artifact.
async fn register_artifact(
    State(ctrl): State<SharedController>,
    Json(artifact): Json<Artifact>,
) -> Response {
    let mut ctrl = ctrl.lock().expect("controller lock poisoned");
    match ctrl.register_artifact(artifact) {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(e) => error_response(e),
    }
}

/// GET /nodes/:id/rollout-task — agent polls for its current rollout task.
async fn get_rollout_task(
    State(ctrl): State<SharedController>,
    Path(node_id): Path<String>,
) -> Response {
    let mut ctrl = ctrl.lock().expect("controller lock poisoned");
    // Record heartbeat on every poll
    ctrl.node_heartbeat(&node_id);
    match ctrl.get_task_for_node(&node_id) {
        Some(task) => Json(task.clone()).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("no rollout task for node: {node_id}"),
            }),
        )
            .into_response(),
    }
}

/// POST /leases/:id/ack — agent acknowledges an accepted lease.
async fn ack_lease(
    State(ctrl): State<SharedController>,
    Path(lease_id): Path<String>,
) -> Response {
    let ctrl = ctrl.lock().expect("controller lock poisoned");
    match ctrl.get_lease(&lease_id) {
        Some(lease) => Json(lease.clone()).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: format!("lease not found or expired: {lease_id}"),
            }),
        )
            .into_response(),
    }
}

/// POST /reports — agent submits a rollout result.
async fn submit_report(
    State(ctrl): State<SharedController>,
    Json(report): Json<Report>,
) -> Response {
    let mut ctrl = ctrl.lock().expect("controller lock poisoned");
    match ctrl.accept_report(report) {
        Ok(decision) => Json(ReportResult { decision }).into_response(),
        Err(e) => error_response(e),
    }
}

// ── Admin API ───────────────────────────────────────────────────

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

/// POST /admin/leases — issue a lease for a node.
async fn admin_issue_lease(
    State(ctrl): State<SharedController>,
    Json(req): Json<IssueLease>,
) -> Response {
    let mut ctrl = ctrl.lock().expect("controller lock poisoned");
    match ctrl.issue_lease(&req.node_id, &req.artifact_id, req.ttl_seconds) {
        Ok(lease) => (StatusCode::CREATED, Json(lease)).into_response(),
        Err(e) => error_response(e),
    }
}

/// POST /admin/tasks — create a rollout task.
async fn admin_create_task(
    State(ctrl): State<SharedController>,
    Json(req): Json<CreateTask>,
) -> Response {
    let mut ctrl = ctrl.lock().expect("controller lock poisoned");
    match ctrl.create_rollout_task(&req.target_node, &req.artifact_id, &req.smoke_profile) {
        Ok(task) => (StatusCode::CREATED, Json(task)).into_response(),
        Err(e) => error_response(e),
    }
}

/// GET /admin/reports/:artifact_id — list reports for an artifact.
async fn admin_list_reports(
    State(ctrl): State<SharedController>,
    Path(artifact_id): Path<String>,
) -> Response {
    let ctrl = ctrl.lock().expect("controller lock poisoned");
    let reports: Vec<&Report> = ctrl.list_reports_by_artifact(&artifact_id);
    let owned: Vec<Report> = reports.into_iter().cloned().collect();
    Json(owned).into_response()
}

/// POST /admin/nodes — register a node.
async fn admin_register_node(
    State(ctrl): State<SharedController>,
    Json(node): Json<crate::core::node::Node>,
) -> Response {
    let mut ctrl = ctrl.lock().expect("controller lock poisoned");
    ctrl.register_node(node);
    StatusCode::CREATED.into_response()
}

/// GET /admin/nodes — list all nodes.
async fn admin_list_nodes(
    State(ctrl): State<SharedController>,
) -> Response {
    let mut ctrl = ctrl.lock().expect("controller lock poisoned");
    let nodes = ctrl.list_nodes();
    Json(nodes).into_response()
}

/// GET /admin/promotions — list all promotion records.
async fn admin_list_promotions(
    State(ctrl): State<SharedController>,
) -> Response {
    let ctrl = ctrl.lock().expect("controller lock poisoned");
    let promos: Vec<&crate::controller::PromotionRecord> = ctrl.list_promotions().iter().collect();
    let owned: Vec<crate::controller::PromotionRecord> = promos.into_iter().cloned().collect();
    Json(owned).into_response()
}

/// GET /admin/artifacts — list all registered artifacts.
async fn admin_list_artifacts(
    State(ctrl): State<SharedController>,
) -> Response {
    let ctrl = ctrl.lock().expect("controller lock poisoned");
    let artifacts: Vec<Artifact> = ctrl.get_all_artifacts().into_iter().cloned().collect();
    Json(artifacts).into_response()
}

/// POST /admin/rollout — convenience: register artifact + issue lease + create task in one call.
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

async fn admin_start_rollout(
    State(ctrl): State<SharedController>,
    Json(req): Json<RolloutRequest>,
) -> Response {
    let mut ctrl = ctrl.lock().expect("controller lock poisoned");
    let ttl = req.lease_ttl_seconds.unwrap_or(900);
    let artifact_id = req.artifact.id.clone();

    // Register artifact (ignore duplicate)
    let _ = ctrl.register_artifact(req.artifact);

    let mut tasks = Vec::new();
    for node_id in &req.target_nodes {
        // Issue lease
        match ctrl.issue_lease(node_id, &artifact_id, ttl) {
            Ok(_lease) => {
                // Create task
                match ctrl.create_rollout_task(node_id, &artifact_id, &req.smoke_profile) {
                    Ok(task) => tasks.push(task),
                    Err(e) => {
                        return error_response(e);
                    }
                }
            }
            Err(e) => {
                return error_response(e);
            }
        }
    }

    (StatusCode::CREATED, Json(RolloutResponse { artifact_id, tasks })).into_response()
}

/// GET /health — simple health check.
async fn health() -> &'static str {
    "ok"
}

/// Build the axum router with all v0 API routes.
pub fn router(state: SharedController) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/artifacts", post(register_artifact))
        .route("/nodes/:id/rollout-task", get(get_rollout_task))
        .route("/leases/:id/ack", post(ack_lease))
        .route("/reports", post(submit_report))
        .route("/admin/leases", post(admin_issue_lease))
        .route("/admin/tasks", post(admin_create_task))
        .route("/admin/reports/:artifact_id", get(admin_list_reports))
        .route("/admin/nodes", post(admin_register_node).get(admin_list_nodes))
        .route("/admin/artifacts", get(admin_list_artifacts))
        .route("/admin/promotions", get(admin_list_promotions))
        .route("/admin/rollout", post(admin_start_rollout))
        .with_state(state)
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
        let app = router(ctrl);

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
        let app = router(ctrl);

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
        let app = router(ctrl);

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
        let app = router(ctrl);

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
        let app = router(ctrl);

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
        let app = router(ctrl);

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
        let app = router(ctrl);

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
        let app = router(ctrl);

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
        let app = router(ctrl);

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
