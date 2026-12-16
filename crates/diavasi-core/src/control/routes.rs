use std::sync::Arc;

use axum::extract::{Path, Query, State};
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
/// The console is not mounted; [`router_with`] mounts it when the flag is on.
pub fn router(state: AppState) -> Router {
    router_with(state, false)
}

/// The control-plane routes. `console` mounts `/console` when this crate is
/// built with the `console` feature. Without that feature the flag is ignored
/// and `/console` is absent.
pub fn router_with(state: AppState, console: bool) -> Router {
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
        .route("/v1/summary/groups", get(group_summary))
        .route("/v1/groups/{id}", get(get_group).delete(delete_group))
        .route("/v1/groups/{id}/start", post(start_group))
        .route("/v1/groups/{id}/pause", post(pause_group))
        .route("/v1/groups/{id}/resume", post(resume_group))
        .route("/v1/groups/{id}/drain", post(drain_group))
        .route("/v1/groups/{id}/consumers", get(list_consumers))
        .route("/v1/groups/{id}/checkpoint", get(checkpoint))
        .route("/v1/groups/{id}/diagnostics", get(diagnostics))
        .route("/v1/groups/{id}/quarantine", get(list_quarantine))
        .route("/v1/groups/{id}/metrics", get(group_metrics))
        .route("/v1/groups/{id}/reconcile/history", get(reconcile_history))
        .route("/v1/groups/{id}/redrive", get(redrive_audit))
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

    let mut app = Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .merge(authed);
    #[cfg(feature = "console")]
    let mount_console = console;
    #[cfg(not(feature = "console"))]
    let mount_console = false;
    #[cfg(feature = "console")]
    if mount_console {
        app = app.merge(super::console::routes(Arc::clone(&state.auth)));
    }
    if !mount_console {
        app = app
            .route("/console", get(console_absent))
            .route("/console/{*path}", get(console_absent));
    }
    #[cfg(not(feature = "console"))]
    let _ = console;
    app.layer(RequestBodyLimitLayer::new(BODY_LIMIT))
        .with_state(state)
}

async fn console_absent() -> StatusCode {
    StatusCode::NOT_FOUND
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

#[derive(serde::Deserialize)]
struct PageQuery {
    after: Option<String>,
    limit: Option<usize>,
    /// `asc` opts out of newest-first. Anything else, including absent, is newest first.
    order: Option<String>,
}

#[derive(serde::Deserialize)]
struct SummaryQuery {
    after: Option<String>,
    limit: Option<usize>,
    q: Option<String>,
    attention: Option<String>,
}

async fn group_summary(
    State(state): State<AppState>,
    Query(query): Query<SummaryQuery>,
) -> ControlResult<Json<super::dto::GroupSummaryView>> {
    let attention = query
        .attention
        .as_deref()
        .is_some_and(|value| matches!(value, "1" | "true" | "yes"));
    Ok(Json(
        state
            .service
            .group_summary(
                query.after.as_deref(),
                query.limit,
                query.q.as_deref(),
                attention,
            )
            .await?,
    ))
}

async fn list_quarantine(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> ControlResult<Json<super::dto::QuarantineListView>> {
    Ok(Json(
        state
            .service
            .list_quarantine(&id, query.after.as_deref(), query.limit)
            .await?,
    ))
}

async fn group_metrics(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> ControlResult<Json<super::dto::GroupMetricsView>> {
    Ok(Json(state.service.group_metrics(&id).await?))
}

async fn reconcile_history(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> ControlResult<Json<super::dto::ReconcileHistoryView>> {
    Ok(Json(state.service.reconcile_history(
        &id,
        query.after.as_deref(),
        query.limit,
        query.order.as_deref() != Some("asc"),
    )?))
}

async fn redrive_audit(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> ControlResult<Json<super::dto::RedriveAuditView>> {
    Ok(Json(state.service.redrive_audit(
        &id,
        query.after.as_deref(),
        query.limit,
        query.order.as_deref() != Some("asc"),
    )?))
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
