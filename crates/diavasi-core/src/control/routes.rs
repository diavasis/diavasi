use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::middleware;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use tower_http::limit::RequestBodyLimitLayer;

use super::auth::{AuthValidator, require_bearer};
use super::dto::{ConnectionCreateRequest, GroupCreateRequest, ReconcileRequest, RedriveRequest};
use super::error::ControlResult;
use super::service::{ControlService, MAX_CONFIG_JSON_BYTES, MAX_SECRET_BYTES};

const BODY_LIMIT: usize = MAX_CONFIG_JSON_BYTES + MAX_SECRET_BYTES + 8 * 1024;

/// Shared state of the HTTP handlers.
#[derive(Clone)]
pub struct AppState {
    pub service: Arc<ControlService>,
    /// Checks the bearer token on every route except `/health` and `/ready`.
    pub auth: Arc<dyn AuthValidator>,
}

/// The control-plane routes. `docs/api.md` describes each one.
pub fn router(state: AppState) -> Router {
    let authed = Router::new()
        .route("/v1/status", get(status))
        .route("/metrics", get(metrics))
        .route(
            "/v1/connections",
            get(list_connections).post(create_connection),
        )
        .route(
            "/v1/connections/{id}",
            get(get_connection).delete(delete_connection),
        )
        .route("/v1/groups", get(list_groups).post(create_group))
        .route("/v1/groups/{id}", get(get_group).delete(delete_group))
        .route("/v1/groups/{id}/start", post(start_group))
        .route("/v1/groups/{id}/pause", post(pause_group))
        .route("/v1/groups/{id}/resume", post(resume_group))
        .route("/v1/groups/{id}/drain", post(drain_group))
        .route("/v1/groups/{id}/consumers", get(list_consumers))
        .route("/v1/groups/{id}/checkpoint", get(checkpoint))
        .route("/v1/groups/{id}/diagnostics", get(diagnostics))
        .route("/v1/groups/{id}/quarantine", get(list_quarantine))
        .route(
            "/v1/groups/{id}/quarantine/redrive",
            post(redrive_quarantine),
        )
        .route("/v1/groups/{id}/reconcile", post(reconcile_group))
        .route("/v1/store/backup", post(backup))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state.auth),
            require_bearer,
        ));

    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .merge(authed)
        .layer(RequestBodyLimitLayer::new(BODY_LIMIT))
        .with_state(state)
}

async fn health() -> &'static str {
    "ok"
}

async fn ready(State(state): State<AppState>) -> impl IntoResponse {
    match state.service.ready() {
        Ok(()) => (StatusCode::OK, "ok").into_response(),
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "not ready").into_response(),
    }
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    let body = state.service.encode_metrics().await;
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
}

async fn status(State(state): State<AppState>) -> Json<super::dto::StatusView> {
    Json(state.service.status().await)
}

async fn create_connection(
    State(state): State<AppState>,
    Json(req): Json<ConnectionCreateRequest>,
) -> ControlResult<Json<super::dto::ConnectionView>> {
    Ok(Json(state.service.create_connection(req)?))
}

async fn list_connections(
    State(state): State<AppState>,
) -> ControlResult<Json<Vec<super::dto::ConnectionView>>> {
    Ok(Json(state.service.list_connections()?))
}

async fn get_connection(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::ConnectionView>> {
    Ok(Json(state.service.get_connection(&id)?))
}

async fn delete_connection(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<()> {
    state.service.delete_connection(&id)
}

async fn create_group(
    State(state): State<AppState>,
    Json(req): Json<GroupCreateRequest>,
) -> ControlResult<Json<super::dto::GroupView>> {
    Ok(Json(state.service.create_group(req).await?))
}

async fn list_groups(
    State(state): State<AppState>,
) -> ControlResult<Json<Vec<super::dto::GroupView>>> {
    Ok(Json(state.service.list_groups().await?))
}

async fn get_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::GroupView>> {
    Ok(Json(state.service.get_group(&id).await?))
}

async fn delete_group(State(state): State<AppState>, Path(id): Path<String>) -> ControlResult<()> {
    state.service.delete_group(&id).await
}

async fn start_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::GroupView>> {
    Ok(Json(state.service.start_group(&id).await?))
}

async fn pause_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::GroupView>> {
    Ok(Json(state.service.pause_group(&id).await?))
}

async fn resume_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::GroupView>> {
    Ok(Json(state.service.resume_group(&id).await?))
}

async fn drain_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::GroupView>> {
    Ok(Json(state.service.drain_group(&id).await?))
}

async fn list_consumers(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::ConsumersView>> {
    Ok(Json(state.service.list_consumers(&id).await?))
}

async fn checkpoint(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::CheckpointView>> {
    Ok(Json(state.service.checkpoint(&id).await?))
}

async fn backup(
    State(state): State<AppState>,
    Json(req): Json<super::dto::BackupRequest>,
) -> ControlResult<Json<super::dto::BackupView>> {
    Ok(Json(state.service.backup(req)?))
}

async fn diagnostics(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::DiagnosticsView>> {
    Ok(Json(state.service.diagnostics(&id).await?))
}

async fn list_quarantine(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::QuarantineListView>> {
    Ok(Json(state.service.list_quarantine(&id).await?))
}

async fn redrive_quarantine(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<RedriveRequest>,
) -> ControlResult<Json<super::dto::RedriveView>> {
    Ok(Json(state.service.redrive(&id, req).await?))
}

async fn reconcile_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<ReconcileRequest>,
) -> ControlResult<Json<super::dto::ReconcileView>> {
    Ok(Json(state.service.reconcile(&id, req).await?))
}
