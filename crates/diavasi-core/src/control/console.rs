//! Read-only operator console. HTML is rendered from Askama templates.
//! The browser shell is public. Fragments require the same bearer token as `/v1`.
//!
//! htmx 2.0.4 is vendored at `assets/console/htmx.min.js` (0BSD). Its SHA-256 is
//! [`HTMX_SHA256`].

use std::sync::Arc;

use askama::Template;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use axum::middleware::Next;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::any;
use axum::{Router, middleware};
use serde::Deserialize;
use serde_json::Value;

use super::auth::{AuthValidator, require_bearer};
use super::dto::{DiagnosticsView, GroupSummaryRow, GroupSummaryView, GroupView, cursor_text};
use super::operator_state;
use super::routes::AppState;
use super::service::ControlService;
use crate::core::{OrderingAtom, OrderingValue};

/// SHA-256 of the vendored htmx 2.0.4 `htmx.min.js`.
pub const HTMX_SHA256: &str = "e209dda5c8235479f3166defc7750e1dbcd5a5c1808b7792fc2e6733768fb447";

/// Vendored htmx release.
pub const HTMX_VERSION: &str = "2.0.4";

const HTMX_JS: &[u8] = include_bytes!("../../assets/console/htmx.min.js");
const CONSOLE_JS: &[u8] = include_bytes!("../../assets/console/console.js");
const CONSOLE_CSS: &[u8] = include_bytes!("../../assets/console/console.css");

/// Console routes. Merge onto the control router only when `--console` is set.
pub fn routes(auth: Arc<dyn AuthValidator>) -> Router<AppState> {
    let fragments: Router<AppState> = Router::new()
        .route("/console/fragments/{*path}", any(fragment))
        .layer(middleware::from_fn_with_state(auth, console_bearer));
    Router::new()
        .merge(fragments)
        .route("/console/assets/{*path}", any(asset))
        .route("/console", any(shell_root))
        .route("/console/{*path}", any(shell_path))
        .layer(middleware::from_fn(guard))
}

/// Visible text for a JSON value. Null is a dash. Strings are escaped as text.
pub fn field_text(value: &Value) -> String {
    match value {
        Value::Null => "-".into(),
        Value::String(text) => display_text(text),
        other => display_text(&other.to_string()),
    }
}

/// Control characters become visible escapes. `<` is left for the template engine.
pub fn display_text(input: &str) -> String {
    let mut out = String::new();
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\0' => out.push_str("\\0"),
            c if c.is_control() => out.push_str(&format!("\\u{{{:x}}}", u32::from(c))),
            c => out.push(c),
        }
    }
    out
}

/// Bytes shown as text. Valid UTF-8 uses [`display_text`]. Invalid bytes
/// stay visible as `\0` or `\xNN` between the valid pieces.
pub fn display_bytes(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => display_text(text),
        Err(_) => {
            let mut out = String::new();
            for chunk in bytes.utf8_chunks() {
                out.push_str(&display_text(chunk.valid()));
                for &byte in chunk.invalid() {
                    if byte == 0 {
                        out.push_str("\\0");
                    } else {
                        out.push_str(&format!("\\x{byte:02x}"));
                    }
                }
            }
            out
        }
    }
}

/// Identity text. A single byte key is escaped. Anything else is its JSON.
pub fn display_identity(value: &OrderingValue) -> String {
    match value.atoms() {
        [OrderingAtom::Bytes(bytes)] => display_bytes(bytes),
        _ => shown(value),
    }
}

fn shown<T: serde::Serialize>(value: &T) -> String {
    field_text(&serde_json::to_value(value).unwrap_or(Value::Null))
}

/// A per-second rate. Below 10 it keeps one decimal. Otherwise it is a whole number.
fn shown_rate(value: f64) -> String {
    let value = if value.is_finite() { value } else { 0.0 };
    if value.abs() < 10.0 {
        format!("{value:.1}")
    } else {
        shown(&(value.round() as i64))
    }
}

fn encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn groups_qs(attention: bool, query: &str, after: &str) -> String {
    let mut parts = Vec::new();
    if attention {
        parts.push("attention=1".to_string());
    }
    if !query.is_empty() {
        parts.push(format!("q={}", encode(query)));
    }
    if !after.is_empty() {
        parts.push(format!("after={}", encode(after)));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!("?{}", parts.join("&"))
    }
}

#[derive(Debug, Deserialize, Default)]
struct ConsoleQuery {
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    q: Option<String>,
    #[serde(default)]
    attention: Option<String>,
}

fn attention_on(value: Option<&str>) -> bool {
    value.is_some_and(|value| matches!(value, "1" | "true" | "yes"))
}

async fn guard(req: Request<Body>, next: Next) -> Response {
    if !matches!(*req.method(), Method::GET | Method::HEAD) {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let mut response = next.run(req).await;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self'; style-src 'self'; frame-ancestors 'none'",
        ),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

fn page(body: askama::Result<String>) -> Response {
    match body {
        Ok(body) => Html(body).into_response(),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Html(fixed_message("The page could not be rendered.")),
        )
            .into_response(),
    }
}

fn fixed_message(message: &str) -> String {
    ErrorPage {
        message: message.into(),
    }
    .render()
    .unwrap_or_else(|_| message.to_string())
}

fn console_status(err: &super::error::ControlError) -> (StatusCode, &'static str) {
    match err {
        super::error::ControlError::NotFound(_) => (
            StatusCode::NOT_FOUND,
            "That page is not part of the console.",
        ),
        super::error::ControlError::BadRequest(_) => {
            (StatusCode::BAD_REQUEST, "The request could not be read.")
        }
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "The page could not be rendered.",
        ),
    }
}

fn template_err(err: askama::Error) -> super::error::ControlError {
    super::error::ControlError::Internal(err.to_string())
}

async fn console_bearer(
    auth: axum::extract::State<Arc<dyn AuthValidator>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let response = require_bearer(auth, req, next).await;
    if response.status() == StatusCode::UNAUTHORIZED {
        (StatusCode::UNAUTHORIZED, Html(rejected_page())).into_response()
    } else {
        response
    }
}

fn rejected_page() -> String {
    RejectedPage
        .render()
        .unwrap_or_else(|_| "<p id=\"token-rejected\">The token was rejected.</p>".into())
}

async fn shell_root() -> Response {
    page(
        Shell {
            path: "/console".into(),
        }
        .render(),
    )
}

async fn shell_path(Path(path): Path<String>) -> Response {
    let path = format!("/console/{}", path.trim_start_matches('/'));
    page(Shell { path }.render())
}

async fn asset(Path(path): Path<String>) -> Response {
    let (body, kind): (&[u8], &str) = match path.as_str() {
        "htmx.min.js" => (HTMX_JS, "application/javascript; charset=utf-8"),
        "console.js" => (CONSOLE_JS, "application/javascript; charset=utf-8"),
        "console.css" => (CONSOLE_CSS, "text/css; charset=utf-8"),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    ([(header::CONTENT_TYPE, kind)], body).into_response()
}

async fn fragment(
    State(state): State<AppState>,
    Path(path): Path<String>,
    Query(query): Query<ConsoleQuery>,
) -> Response {
    match render(&state.service, path.trim_matches('/'), &query).await {
        Ok(body) => Html(body).into_response(),
        Err(err) => {
            let (status, message) = console_status(&err);
            (status, Html(fixed_message(message))).into_response()
        }
    }
}

async fn render(
    service: &ControlService,
    path: &str,
    query: &ConsoleQuery,
) -> Result<String, super::error::ControlError> {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    match parts.as_slice() {
        ["overview"] | [] => overview(service, query).await,
        ["groups"] => groups(service, query).await,
        ["connections"] => connections(service).await,
        ["groups", id] => group_page(service, id).await,
        ["groups", id, "consumers"] => consumers_page(service, id).await,
        ["groups", id, "quarantine"] => quarantine_page(service, id, query).await,
        ["groups", id, "reconcile"] => reconcile_page(service, id, query).await,
        ["groups", id, "redrive"] => redrive_page(service, id, query).await,
        _ => Err(super::error::ControlError::NotFound(
            "That page is not part of the console.".into(),
        )),
    }
}

async fn meta(service: &ControlService) -> Meta {
    let status = service.status().await;
    Meta {
        version: shown(&status.version),
        schema: shown(&status.schema_version),
        bind: shown(&status.bind),
        uptime: shown(&status.uptime_secs),
    }
}

async fn face(
    service: &ControlService,
    id: &str,
) -> Result<(String, String, String), super::error::ControlError> {
    let group = service.get_group(id).await?;
    let state = operator_state(
        group.lifecycle,
        group.run_outcome,
        group.waiting_for_consumer,
    );
    Ok((
        state.to_string(),
        format!("/v1/groups/{id}#/state"),
        tone_for(state).to_string(),
    ))
}

fn empty_table(message: &str) -> Table {
    Table {
        has_empty: true,
        empty: message.into(),
        headers: Vec::new(),
        rows: Vec::new(),
        has_next: false,
        next_href: String::new(),
        next_push: String::new(),
    }
}

fn cols(items: &[(&str, bool)]) -> Vec<(String, bool)> {
    items
        .iter()
        .map(|(name, numeric)| ((*name).to_string(), *numeric))
        .collect()
}

fn tone_for(state: &str) -> &'static str {
    match state {
        "Failed" | "Aborted" => "tone-danger",
        "Waiting for consumer" | "Paused" => "tone-warn",
        "Running" => "tone-ok",
        "Draining" => "tone-accent",
        _ => "tone-neutral",
    }
}

fn reason_tone(reason: &crate::core::QuarantineReason) -> &'static str {
    use crate::core::QuarantineReason;
    match reason {
        QuarantineReason::MaxAttempts | QuarantineReason::PoisonNack => "tone-danger",
        QuarantineReason::SourceMissing | QuarantineReason::LeaseExpired => "tone-warn",
    }
}

fn summary_rows(view: &GroupSummaryView, base: &str) -> Table {
    if view.groups.is_empty() {
        return empty_table("No groups yet. Create one with diavasi group create --group-id NAME.");
    }
    let rows = view
        .groups
        .iter()
        .enumerate()
        .map(|(index, row)| summary_row(base, index, row))
        .collect();
    Table {
        has_empty: false,
        empty: String::new(),
        headers: cols(&[
            ("Group", false),
            ("Source", false),
            ("Mode", false),
            ("State", false),
            ("Cons.", true),
            ("Buffered", true),
            ("In flight", true),
            ("Ack/s", true),
            ("Lag", true),
            ("Quar.", true),
        ]),
        rows,
        has_next: view.next.is_some(),
        next_href: String::new(),
        next_push: String::new(),
    }
}

fn summary_row(base: &str, index: usize, row: &GroupSummaryRow) -> Row {
    let pointer = format!("{base}#/groups/{index}");
    let href = format!("/console/fragments/groups/{}", encode(&row.group_id));
    let push = format!("/console/groups/{}", encode(&row.group_id));
    let mode = match &row.mode {
        Some(mode) => cell(&format!("{pointer}/mode"), mode, None),
        None => blank("-"),
    };
    let mut quarantine = num(
        &format!("{pointer}/quarantine_count"),
        &shown(&row.quarantine_count),
    );
    quarantine.danger = row.quarantine_count > 0;
    Row {
        cells: vec![
            cell(
                &format!("{pointer}/group_id"),
                &row.group_id,
                Some((href, push)),
            ),
            source_cell(&pointer, row),
            mode,
            pill(
                &format!("{pointer}/state"),
                &row.state,
                tone_for(&row.state),
            ),
            num(
                &format!("{pointer}/consumer_count"),
                &shown(&row.consumer_count),
            ),
            num(&format!("{pointer}/buffered"), &shown(&row.buffered)),
            num(&format!("{pointer}/inflight"), &shown(&row.inflight)),
            num(
                &format!("{pointer}/ack_per_sec"),
                &shown_rate(row.ack_per_sec),
            ),
            num(
                &format!("{pointer}/checkpoint_lag"),
                &shown(&row.checkpoint_lag),
            ),
            quarantine,
        ],
    }
}

fn cell(field: &str, text: &str, link: Option<(String, String)>) -> Cell {
    let (has_link, href, push) = match link {
        Some((href, push)) => (true, href, push),
        None => (false, String::new(), String::new()),
    };
    Cell {
        field: field.into(),
        text: text.into(),
        has_field: true,
        has_link,
        href,
        push,
        tone: String::new(),
        numeric: false,
        mono: false,
        when: false,
        danger: false,
        stacked: false,
        has_sub: false,
        sub: String::new(),
        sub_field: String::new(),
    }
}

fn source_cell(pointer: &str, row: &GroupSummaryRow) -> Cell {
    match &row.connection_id {
        Some(id) => {
            let mut cell = cell(&format!("{pointer}/connection_id"), id, None);
            cell.stacked = true;
            cell.has_sub = true;
            cell.sub = row.kind.clone();
            cell.sub_field = format!("{pointer}/kind");
            cell
        }
        None => cell(&format!("{pointer}/kind"), &row.kind, None),
    }
}

fn blank(text: &str) -> Cell {
    let mut cell = cell("", text, None);
    cell.has_field = false;
    cell
}

fn num(field: &str, text: &str) -> Cell {
    let mut cell = cell(field, text, None);
    cell.numeric = true;
    cell
}

fn pill(field: &str, text: &str, tone: &str) -> Cell {
    let mut cell = cell(field, text, None);
    cell.tone = tone.into();
    cell
}

fn with_mono(mut cell: Cell) -> Cell {
    cell.mono = true;
    cell
}

fn with_when(mut cell: Cell) -> Cell {
    cell.when = true;
    cell
}

async fn overview(
    service: &ControlService,
    query: &ConsoleQuery,
) -> Result<String, super::error::ControlError> {
    let view = service
        .group_summary(query.after.as_deref(), Some(50), None, false)
        .await?;
    let mut table = summary_rows(&view, "/v1/summary/groups");
    if let Some(after) = &view.next {
        let next = format!("?after={}", encode(after));
        table.next_href = format!("/console/fragments/overview{next}");
        table.next_push = format!("/console/overview{next}");
    }
    let self_href = match &query.after {
        Some(after) => format!("/console/fragments/overview?after={}", encode(after)),
        None => "/console/fragments/overview".into(),
    };
    let page = OverviewPage {
        self_href,
        meta: meta(service).await,
        running: shown(&view.running),
        total: shown(&view.total),
        delivered: shown_rate(view.delivered_per_sec),
        acked: shown_rate(view.acked_per_sec),
        lag: shown(&view.checkpoint_lag),
        quarantined: shown(&view.quarantined),
        danger: view.quarantined > 0,
        table,
    };
    page.render().map_err(template_err)
}

async fn groups(
    service: &ControlService,
    query: &ConsoleQuery,
) -> Result<String, super::error::ControlError> {
    let attention = attention_on(query.attention.as_deref());
    let filter = query.q.clone().unwrap_or_default();
    let view = service
        .group_summary(
            query.after.as_deref(),
            Some(50),
            query.q.as_deref(),
            attention,
        )
        .await?;
    let current = query.after.clone().unwrap_or_default();
    let self_href = format!(
        "/console/fragments/groups{}",
        groups_qs(attention, &filter, &current)
    );
    let mut table = summary_rows(&view, "/v1/summary/groups");
    if let Some(after) = &view.next {
        let next = groups_qs(attention, &filter, after);
        table.next_href = format!("/console/fragments/groups{next}");
        table.next_push = format!("/console/groups{next}");
    }
    let page = GroupsPage {
        self_href,
        meta: meta(service).await,
        attention,
        filter: filter.clone(),
        filter_qs: if filter.is_empty() {
            String::new()
        } else {
            format!("q={}", encode(&filter))
        },
        table,
    };
    page.render().map_err(template_err)
}

async fn connections(service: &ControlService) -> Result<String, super::error::ControlError> {
    let connections = service.list_connections()?;
    let table = if connections.is_empty() {
        empty_table("No connections. A synthetic group does not need one.")
    } else {
        let rows = connections
            .iter()
            .enumerate()
            .map(|(index, connection)| {
                let listed = if connection.groups.is_empty() {
                    "-".into()
                } else {
                    connection.groups.join(", ")
                };
                Row {
                    cells: vec![
                        cell(
                            &format!("/v1/connections#/{index}/id"),
                            &connection.id,
                            None,
                        ),
                        cell(
                            &format!("/v1/connections#/{index}/kind"),
                            &connection.kind,
                            None,
                        ),
                        cell(
                            &format!("/v1/connections#/{index}/secret_sealed"),
                            &shown(&connection.secret_sealed),
                            None,
                        ),
                        cell(&format!("/v1/connections#/{index}/groups"), &listed, None),
                    ],
                }
            })
            .collect();
        Table {
            has_empty: false,
            empty: String::new(),
            headers: cols(&[
                ("Id", false),
                ("Kind", false),
                ("Secret sealed", false),
                ("Groups", false),
            ]),
            rows,
            has_next: false,
            next_href: String::new(),
            next_push: String::new(),
        }
    };
    ConnectionsPage {
        self_href: "/console/fragments/connections".into(),
        meta: meta(service).await,
        table,
    }
    .render()
    .map_err(template_err)
}

fn group_tabs(id: &str, quarantine: u64, current: &str) -> Vec<Tab> {
    let specs = [
        ("", "Summary".to_string()),
        ("consumers", "Consumers".to_string()),
        ("quarantine", format!("Quarantine {quarantine}")),
        ("reconcile", "Reconcile".to_string()),
        ("redrive", "Redrive audit".to_string()),
    ];
    specs
        .into_iter()
        .map(|(suffix, label)| {
            let path = if suffix.is_empty() {
                format!("groups/{}", encode(id))
            } else {
                format!("groups/{}/{suffix}", encode(id))
            };
            Tab {
                href: format!("/console/fragments/{path}"),
                push: format!("/console/{path}"),
                label,
                on: suffix == current,
            }
        })
        .collect()
}

fn bar(parts: &[(u64, &str)]) -> Vec<String> {
    let known: Vec<_> = parts
        .iter()
        .copied()
        .filter(|(_, class)| *class != "waiting")
        .collect();
    let total: u64 = known.iter().map(|(count, _)| *count).sum();
    let mut widths = vec![0u64; known.len()];
    if total > 0 {
        let mut left = 14u64;
        let mut remainders = Vec::new();
        for (index, (count, _)) in known.iter().enumerate() {
            let exact = count.saturating_mul(14);
            widths[index] = exact.checked_div(total).unwrap_or(0);
            left = left.saturating_sub(widths[index]);
            remainders.push((exact % total, index));
        }
        remainders.sort_by_key(|item| std::cmp::Reverse(item.0));
        for slot in remainders.into_iter().take(left as usize) {
            widths[slot.1] += 1;
        }
    }
    let mut cells = Vec::new();
    for (width, (_, class)) in widths.iter().zip(&known) {
        for _ in 0..*width {
            cells.push((*class).to_string());
        }
    }
    while cells.len() < 14 {
        cells.push("empty".into());
    }
    cells.truncate(14);
    for _ in 0..6 {
        cells.push("waiting".into());
    }
    cells
}

struct Fact {
    label: String,
    value: String,
    field: String,
}

fn cursor_label(value: &Option<crate::core::OrderingValue>) -> String {
    match value {
        Some(value) => cursor_text(&serde_json::to_value(value).unwrap_or(Value::Null)),
        None => "-".into(),
    }
}

fn group_facts(id: &str, group: &GroupView, diag: &DiagnosticsView) -> Vec<Fact> {
    let mut facts = vec![
        Fact {
            label: "Committed cursor".into(),
            value: cursor_label(&diag.committed_cursor),
            field: format!("/v1/groups/{id}/diagnostics#/committed_cursor"),
        },
        Fact {
            label: "Fetched cursor".into(),
            value: cursor_label(&diag.fetched_cursor),
            field: format!("/v1/groups/{id}/diagnostics#/fetched_cursor"),
        },
    ];
    let mut push = |label: &str, value: String, field: String| {
        if !value.is_empty() && value != "-" {
            facts.push(Fact {
                label: label.into(),
                value,
                field,
            });
        }
    };
    push(
        "Provenance",
        group
            .guarantee_provenance
            .as_ref()
            .map(shown)
            .unwrap_or_default(),
        format!("/v1/groups/{id}#/guarantee_provenance"),
    );
    push(
        "Outcome",
        group.run_outcome.as_ref().map(shown).unwrap_or_default(),
        format!("/v1/groups/{id}#/run_outcome"),
    );
    push(
        "Fingerprint",
        group
            .run_fingerprint
            .as_deref()
            .map(display_text)
            .unwrap_or_default(),
        format!("/v1/groups/{id}#/run_fingerprint"),
    );
    if let Some(policy) = &group.reconcile {
        push(
            "Lookback keys",
            shown(&policy.lookback_keys),
            format!("/v1/groups/{id}#/reconcile/lookback_keys"),
        );
        if let Some(ms) = policy.lookback_ms {
            push(
                "Lookback",
                shown(&ms),
                format!("/v1/groups/{id}#/reconcile/lookback_ms"),
            );
        }
        push(
            "Ledger quota",
            shown(&policy.ledger_quota),
            format!("/v1/groups/{id}#/reconcile/ledger_quota"),
        );
    }
    if let Some(caps) = &group.capabilities {
        if let Some(mode) = &caps.source_mode {
            push(
                "Source mode",
                display_text(mode),
                format!("/v1/groups/{id}#/capabilities/source_mode"),
            );
        }
    }
    push(
        "Fetched",
        shown(&diag.records_fetched),
        format!("/v1/groups/{id}/diagnostics#/records_fetched"),
    );
    push(
        "Delivered",
        shown(&diag.records_delivered),
        format!("/v1/groups/{id}/diagnostics#/records_delivered"),
    );
    push(
        "Replayed",
        shown(&diag.records_replayed),
        format!("/v1/groups/{id}/diagnostics#/records_replayed"),
    );
    push(
        "Lag",
        shown(&diag.checkpoint_lag),
        format!("/v1/groups/{id}/diagnostics#/checkpoint_lag"),
    );
    push(
        "Buffer cap",
        shown(&group.max_buffer_records),
        format!("/v1/groups/{id}#/max_buffer_records"),
    );
    push(
        "Restarts",
        shown(&diag.restarts),
        format!("/v1/groups/{id}/diagnostics#/restarts"),
    );
    push(
        "Adapter errors",
        shown(&diag.adapter_errors),
        format!("/v1/groups/{id}/diagnostics#/adapter_errors"),
    );
    if let Some(at) = diag.last_error_at_ms {
        push(
            "Error age",
            shown(&at),
            format!("/v1/groups/{id}/diagnostics#/last_error_at_ms"),
        );
    }
    if let Some(entries) = diag.ledger_entries {
        push(
            "Ledger",
            shown(&entries),
            format!("/v1/groups/{id}/diagnostics#/ledger_entries"),
        );
    }
    facts
}

async fn group_page(
    service: &ControlService,
    id: &str,
) -> Result<String, super::error::ControlError> {
    let group = service.get_group(id).await?;
    let diag = service.diagnostics(id).await?;
    let metrics = service.group_metrics(id).await?;
    let base = format!("/v1/groups/{id}/diagnostics");
    let state = operator_state(
        group.lifecycle,
        group.run_outcome,
        group.waiting_for_consumer,
    );
    let not_fetched = diag.rows_left.map(|left| {
        left.saturating_sub(diag.inflight_records)
            .saturating_sub(diag.buffer_records)
    });
    let parts = [
        (diag.records_acked, "committed"),
        (diag.inflight_records, "inflight"),
        (diag.buffer_records, "buffered"),
    ];
    let table = if metrics.samples.is_empty() {
        empty_table("No samples for this group yet.")
    } else {
        let rows = metrics
            .samples
            .iter()
            .enumerate()
            .map(|(index, sample)| Row {
                cells: vec![
                    cell(
                        &format!("/v1/groups/{id}/metrics#/samples/{index}/name"),
                        &sample.name,
                        None,
                    ),
                    num(
                        &format!("/v1/groups/{id}/metrics#/samples/{index}/value"),
                        &shown(&sample.value),
                    ),
                ],
            })
            .collect();
        Table {
            has_empty: false,
            empty: String::new(),
            headers: cols(&[("Name", false), ("Value", true)]),
            rows,
            has_next: false,
            next_href: String::new(),
            next_push: String::new(),
        }
    };
    let caps = group.capabilities.as_ref();
    let page = GroupPage {
        self_href: format!("/console/fragments/groups/{}", encode(id)),
        meta: meta(service).await,
        group_id: shown(&group.group_id),
        id_field: format!("/v1/groups/{id}#/group_id"),
        tabs: group_tabs(id, diag.quarantine_count.unwrap_or(0), ""),
        has_tabs: true,
        state: state.into(),
        state_tone: tone_for(state).into(),
        state_field: format!("/v1/groups/{id}#/state"),
        has_mode: group.consumption_mode.is_some(),
        mode: group
            .consumption_mode
            .as_ref()
            .map(shown)
            .unwrap_or_default(),
        mode_field: format!("/v1/groups/{id}#/consumption_mode"),
        has_connection: group.connection_id.is_some(),
        connection: group
            .connection_id
            .as_deref()
            .map(display_text)
            .unwrap_or_default(),
        connection_field: format!("/v1/groups/{id}#/connection_id"),
        contract: shown(&group.ordering_contract),
        contract_field: format!("/v1/groups/{id}#/ordering_contract"),
        has_run: group.run_id.is_some(),
        run_id: group
            .run_id
            .as_deref()
            .map(display_text)
            .unwrap_or_default(),
        run_field: format!("/v1/groups/{id}#/run_id"),
        bar: bar(&parts),
        bar_label: if diag.rows_left.is_some() {
            format!(
                "Progress: {} committed, {} in flight, {} buffered, {} not fetched",
                shown(&diag.records_acked),
                shown(&diag.inflight_records),
                shown(&diag.buffer_records),
                shown(&not_fetched.unwrap_or(0))
            )
        } else {
            format!(
                "Progress: {} committed, {} in flight, {} buffered, not fetched unknown",
                shown(&diag.records_acked),
                shown(&diag.inflight_records),
                shown(&diag.buffer_records)
            )
        },
        facts: group_facts(id, &group, &diag),
        acked: shown(&diag.records_acked),
        acked_field: format!("{base}#/records_acked"),
        inflight: shown(&diag.inflight_records),
        inflight_field: format!("{base}#/inflight_records"),
        buffered: shown(&diag.buffer_records),
        buffered_field: format!("{base}#/buffer_records"),
        has_rows_left: diag.rows_left.is_some(),
        rows_left: diag.rows_left.map(|n| shown(&n)).unwrap_or_default(),
        rows_left_field: format!("{base}#/rows_left"),
        rows_left_at: diag.rows_left_at_ms.map(|n| shown(&n)).unwrap_or_default(),
        rows_left_at_field: format!("{base}#/rows_left_at_ms"),
        fetch5: shown_rate(diag.fetched_per_sec_5),
        fetch5_field: format!("{base}#/fetched_per_sec_5"),
        fetch60: shown_rate(diag.fetched_per_sec_60),
        fetch60_field: format!("{base}#/fetched_per_sec_60"),
        del5: shown_rate(diag.delivered_per_sec_5),
        del5_field: format!("{base}#/delivered_per_sec_5"),
        del60: shown_rate(diag.delivered_per_sec_60),
        del60_field: format!("{base}#/delivered_per_sec_60"),
        ack5: shown_rate(diag.acked_per_sec_5),
        ack5_field: format!("{base}#/acked_per_sec_5"),
        ack60: shown_rate(diag.acked_per_sec_60),
        ack60_field: format!("{base}#/acked_per_sec_60"),
        has_error: diag.last_error_class.is_some(),
        error_class: diag.last_error_class.clone().unwrap_or_default(),
        error_class_field: format!("{base}#/last_error_class"),
        error_message: diag
            .last_error_message
            .as_deref()
            .map(display_text)
            .unwrap_or_default(),
        error_message_field: format!("{base}#/last_error_message"),
        has_reconcile: diag.reconcile_epoch_id.is_some(),
        epoch: diag
            .reconcile_epoch_id
            .map(|n| shown(&n))
            .unwrap_or_default(),
        epoch_field: format!("{base}#/reconcile_epoch_id"),
        reconcile_state: diag.reconcile_state.clone().unwrap_or_default(),
        reconcile_state_field: format!("{base}#/reconcile_state"),
        rediscovered: diag
            .reconcile_rediscovered
            .map(|n| shown(&n))
            .unwrap_or_default(),
        rediscovered_field: format!("{base}#/reconcile_rediscovered"),
        late: diag
            .late_beyond_window
            .map(|n| shown(&n))
            .unwrap_or_default(),
        late_field: format!("{base}#/late_beyond_window"),
        has_capabilities: caps.is_some(),
        cap_best: caps.map(|c| shown(&c.best_effort)).unwrap_or_default(),
        cap_best_field: format!("/v1/groups/{id}#/capabilities/best_effort"),
        cap_mono: caps.map(|c| shown(&c.monotonic)).unwrap_or_default(),
        cap_mono_field: format!("/v1/groups/{id}#/capabilities/monotonic"),
        cap_sealed: caps.map(|c| shown(&c.sealed)).unwrap_or_default(),
        cap_sealed_field: format!("/v1/groups/{id}#/capabilities/sealed"),
        cap_rec: caps.map(|c| shown(&c.reconciled)).unwrap_or_default(),
        cap_rec_field: format!("/v1/groups/{id}#/capabilities/reconciled"),
        pause_cmd: format!("diavasi group pause {id}"),
        resume_cmd: format!("diavasi group resume {id}"),
        drain_cmd: format!("diavasi group drain {id}"),
        table,
    };
    page.render().map_err(template_err)
}

async fn consumers_page(
    service: &ControlService,
    id: &str,
) -> Result<String, super::error::ControlError> {
    let view = service.list_consumers(id).await?;
    let group = service.get_group(id).await?;
    let diag = service.diagnostics(id).await?;
    let table = if view.details.is_empty() && view.consumers.is_empty() {
        empty_table(if group.waiting_for_consumer {
            "Waiting for a consumer. The source is not read until one joins."
        } else {
            "No consumers have joined."
        })
    } else if view.details.is_empty() {
        let rows = view
            .consumers
            .iter()
            .enumerate()
            .map(|(index, consumer)| Row {
                cells: vec![cell(
                    &format!("/v1/groups/{id}/consumers#/consumers/{index}"),
                    consumer,
                    None,
                )],
            })
            .collect();
        Table {
            has_empty: false,
            empty: String::new(),
            headers: cols(&[("Consumer", false)]),
            rows,
            has_next: false,
            next_href: String::new(),
            next_push: String::new(),
        }
    } else {
        let rows = view
            .details
            .iter()
            .enumerate()
            .map(|(index, detail)| {
                let base = format!("/v1/groups/{id}/consumers#/details/{index}");
                Row {
                    cells: vec![
                        with_mono(cell(&format!("{base}/id"), &detail.id, None)),
                        with_when(cell(
                            &format!("{base}/connected_since_ms"),
                            &shown(&detail.connected_since_ms),
                            None,
                        )),
                        num(
                            &format!("{base}/inflight_records"),
                            &shown(&detail.inflight_records),
                        ),
                        num(&format!("{base}/acked_total"), &shown(&detail.acked_total)),
                        num(
                            &format!("{base}/ack_per_sec"),
                            &shown_rate(detail.ack_per_sec),
                        ),
                        {
                            let text = detail
                                .last_ack_ms
                                .map(|n| shown(&n))
                                .unwrap_or_else(|| "-".into());
                            let stamped = detail.last_ack_ms.is_some();
                            let cell = cell(&format!("{base}/last_ack_ms"), &text, None);
                            if stamped { with_when(cell) } else { cell }
                        },
                    ],
                }
            })
            .collect();
        Table {
            has_empty: false,
            empty: String::new(),
            headers: cols(&[
                ("Consumer", false),
                ("Connected", false),
                ("In flight", true),
                ("Acked", true),
                ("Ack/s", true),
                ("Last ack", false),
            ]),
            rows,
            has_next: false,
            next_href: String::new(),
            next_push: String::new(),
        }
    };
    let (state, state_field, state_tone) = face(service, id).await?;
    ListPage {
        self_href: format!("/console/fragments/groups/{}/consumers", encode(id)),
        meta: meta(service).await,
        group_id: shown(&id),
        id_field: format!("/v1/groups/{id}/consumers#/group_id"),
        state,
        state_field,
        state_tone,
        tabs: group_tabs(id, diag.quarantine_count.unwrap_or(0), "consumers"),
        has_tabs: true,
        heading: "Consumers".into(),
        has_note: false,
        note_label: String::new(),
        note_field: String::new(),
        note: String::new(),
        table,
    }
    .render()
    .map_err(template_err)
}

async fn quarantine_page(
    service: &ControlService,
    id: &str,
    query: &ConsoleQuery,
) -> Result<String, super::error::ControlError> {
    let view = service
        .list_quarantine(id, query.after.as_deref(), Some(50))
        .await?;
    let diag = service.diagnostics(id).await?;
    let entries = view
        .entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            let base = format!("/v1/groups/{id}/quarantine#/entries/{index}");
            let identity_json = serde_json::to_string(&entry.identity).unwrap_or_default();
            QRow {
                identity: display_identity(&entry.identity),
                identity_field: format!("{base}/identity"),
                reason: shown(&entry.reason),
                reason_field: format!("{base}/reason"),
                attempts: shown(&entry.attempts),
                attempts_field: format!("{base}/attempts"),
                quarantined_at: shown(&entry.quarantined_at_ms),
                quarantined_field: format!("{base}/quarantined_at_ms"),
                note: entry
                    .note
                    .as_deref()
                    .map(display_text)
                    .unwrap_or_else(|| "-".into()),
                note_field: format!("{base}/note"),
                command: format!("diavasi group redrive {id} --identity '{identity_json}'"),
                reason_tone: reason_tone(&entry.reason).into(),
                has_history: !entry.history.is_empty(),
                history: entry
                    .history
                    .iter()
                    .enumerate()
                    .map(|(note, item)| Row {
                        cells: vec![
                            num(
                                &format!("{base}/history/{note}/attempt_id"),
                                &shown(&item.attempt_id),
                            ),
                            cell(
                                &format!("{base}/history/{note}/outcome"),
                                &shown(&item.outcome),
                                None,
                            ),
                            cell(
                                &format!("{base}/history/{note}/reason"),
                                item.reason.as_deref().unwrap_or("-"),
                                None,
                            ),
                            with_when(cell(
                                &format!("{base}/history/{note}/at_ms"),
                                &shown(&item.at_ms),
                                None,
                            )),
                        ],
                    })
                    .collect(),
            }
        })
        .collect();
    let (has_next, next_href, next_push) = match &view.next {
        Some(after) => {
            let href = format!(
                "/console/fragments/groups/{}/quarantine?after={}",
                encode(id),
                encode(after)
            );
            (
                true,
                href.clone(),
                href.replacen("/console/fragments", "/console", 1),
            )
        }
        None => (false, String::new(), String::new()),
    };
    let (state, state_field, state_tone) = face(service, id).await?;
    QuarantinePage {
        self_href: format!("/console/fragments/groups/{}/quarantine", encode(id)),
        meta: meta(service).await,
        group_id: shown(&id),
        id_field: format!("/v1/groups/{id}/quarantine#/group_id"),
        state,
        state_field,
        state_tone,
        tabs: group_tabs(id, diag.quarantine_count.unwrap_or(0), "quarantine"),
        has_tabs: true,
        has_empty: view.entries.is_empty(),
        empty: "Nothing is quarantined.".into(),
        entries,
        has_next,
        next_href,
        next_push,
    }
    .render()
    .map_err(template_err)
}

async fn reconcile_page(
    service: &ControlService,
    id: &str,
    query: &ConsoleQuery,
) -> Result<String, super::error::ControlError> {
    let view = service.reconcile_history(id, query.after.as_deref(), Some(50), true)?;
    let diag = service.diagnostics(id).await?;
    let table = if view.epochs.is_empty() {
        empty_table("This group has no reconcile history.")
    } else {
        let rows = view
            .epochs
            .iter()
            .enumerate()
            .map(|(index, epoch)| {
                let base = format!("/v1/groups/{id}/reconcile/history#/epochs/{index}");
                Row {
                    cells: vec![
                        num(&format!("{base}/epoch_id"), &shown(&epoch.epoch_id)),
                        pill(
                            &format!("{base}/state"),
                            &epoch.state,
                            match epoch.state.as_str() {
                                "completed" => "tone-ok",
                                "active" => "tone-accent",
                                "quota_exhausted" => "tone-warn",
                                _ => "tone-neutral",
                            },
                        ),
                        num(&format!("{base}/scanned"), &shown(&epoch.scanned)),
                        num(&format!("{base}/rediscovered"), &shown(&epoch.rediscovered)),
                        num(
                            &format!("{base}/late_beyond_window"),
                            &shown(&epoch.late_beyond_window),
                        ),
                    ],
                }
            })
            .collect();
        Table {
            has_empty: false,
            empty: String::new(),
            headers: cols(&[
                ("Epoch", true),
                ("State", false),
                ("Scanned", true),
                ("Rediscovered", true),
                ("Late", true),
            ]),
            rows,
            has_next: view.next.is_some(),
            next_href: view
                .next
                .as_ref()
                .map(|after| {
                    format!(
                        "/console/fragments/groups/{}/reconcile?after={}",
                        encode(id),
                        encode(after)
                    )
                })
                .unwrap_or_default(),
            next_push: view
                .next
                .as_ref()
                .map(|after| {
                    format!(
                        "/console/groups/{}/reconcile?after={}",
                        encode(id),
                        encode(after)
                    )
                })
                .unwrap_or_default(),
        }
    };
    let (state, state_field, state_tone) = face(service, id).await?;
    let self_href = match &query.after {
        Some(after) => format!(
            "/console/fragments/groups/{}/reconcile?after={}",
            encode(id),
            encode(after)
        ),
        None => format!("/console/fragments/groups/{}/reconcile", encode(id)),
    };
    ListPage {
        self_href,
        meta: meta(service).await,
        group_id: shown(&id),
        id_field: format!("/v1/groups/{id}/reconcile/history#/group_id"),
        state,
        state_field,
        state_tone,
        tabs: group_tabs(id, diag.quarantine_count.unwrap_or(0), "reconcile"),
        has_tabs: true,
        heading: "Reconcile".into(),
        has_note: diag.late_beyond_window.is_some(),
        note_label: "Late rows in the current epoch".into(),
        note_field: format!("/v1/groups/{id}/diagnostics#/late_beyond_window"),
        note: diag
            .late_beyond_window
            .map(|n| shown(&n))
            .unwrap_or_default(),
        table,
    }
    .render()
    .map_err(template_err)
}

async fn redrive_page(
    service: &ControlService,
    id: &str,
    query: &ConsoleQuery,
) -> Result<String, super::error::ControlError> {
    let view = service.redrive_audit(id, query.after.as_deref(), Some(50), true)?;
    let diag = service.diagnostics(id).await?;
    let table = if view.entries.is_empty() {
        empty_table("No redrive has been recorded.")
    } else {
        let rows = view
            .entries
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                let base = format!("/v1/groups/{id}/redrive#/entries/{index}");
                Row {
                    cells: vec![
                        with_when(cell(&format!("{base}/at_ms"), &shown(&entry.at_ms), None)),
                        with_mono(cell(
                            &format!("{base}/identity"),
                            &display_identity(&entry.identity),
                            None,
                        )),
                        cell(
                            &format!("{base}/previous_reason"),
                            &entry.previous_reason,
                            None,
                        ),
                        cell(&format!("{base}/actor"), &entry.actor, None),
                        cell(&format!("{base}/result"), &entry.result, None),
                    ],
                }
            })
            .collect();
        Table {
            has_empty: false,
            empty: String::new(),
            headers: cols(&[
                ("When", false),
                ("Identity", false),
                ("Reason", false),
                ("Actor", false),
                ("Result", false),
            ]),
            rows,
            has_next: view.next.is_some(),
            next_href: view
                .next
                .as_ref()
                .map(|after| {
                    format!(
                        "/console/fragments/groups/{}/redrive?after={}",
                        encode(id),
                        encode(after)
                    )
                })
                .unwrap_or_default(),
            next_push: view
                .next
                .as_ref()
                .map(|after| {
                    format!(
                        "/console/groups/{}/redrive?after={}",
                        encode(id),
                        encode(after)
                    )
                })
                .unwrap_or_default(),
        }
    };
    let (state, state_field, state_tone) = face(service, id).await?;
    let self_href = match &query.after {
        Some(after) => format!(
            "/console/fragments/groups/{}/redrive?after={}",
            encode(id),
            encode(after)
        ),
        None => format!("/console/fragments/groups/{}/redrive", encode(id)),
    };
    ListPage {
        self_href,
        meta: meta(service).await,
        group_id: shown(&id),
        id_field: format!("/v1/groups/{id}/redrive#/group_id"),
        state,
        state_field,
        state_tone,
        tabs: group_tabs(id, diag.quarantine_count.unwrap_or(0), "redrive"),
        has_tabs: true,
        heading: "Redrive audit".into(),
        has_note: false,
        note_label: String::new(),
        note_field: String::new(),
        note: String::new(),
        table,
    }
    .render()
    .map_err(template_err)
}

struct Cell {
    field: String,
    text: String,
    has_field: bool,
    has_link: bool,
    href: String,
    push: String,
    tone: String,
    numeric: bool,
    mono: bool,
    when: bool,
    danger: bool,
    stacked: bool,
    has_sub: bool,
    sub: String,
    sub_field: String,
}

struct Row {
    cells: Vec<Cell>,
}

struct Table {
    has_empty: bool,
    empty: String,
    headers: Vec<(String, bool)>,
    rows: Vec<Row>,
    has_next: bool,
    next_href: String,
    next_push: String,
}

struct Meta {
    version: String,
    schema: String,
    bind: String,
    uptime: String,
}

struct Tab {
    href: String,
    push: String,
    label: String,
    on: bool,
}

struct QRow {
    identity: String,
    identity_field: String,
    reason: String,
    reason_field: String,
    attempts: String,
    attempts_field: String,
    quarantined_at: String,
    quarantined_field: String,
    note: String,
    note_field: String,
    command: String,
    reason_tone: String,
    has_history: bool,
    history: Vec<Row>,
}

#[derive(Template)]
#[template(path = "console/shell.html")]
struct Shell {
    path: String,
}

#[derive(Template)]
#[template(path = "console/error.html")]
struct ErrorPage {
    message: String,
}

#[derive(Template)]
#[template(path = "console/rejected.html")]
struct RejectedPage;

#[derive(Template)]
#[template(path = "console/overview.html")]
struct OverviewPage {
    self_href: String,
    meta: Meta,
    running: String,
    total: String,
    delivered: String,
    acked: String,
    lag: String,
    quarantined: String,
    danger: bool,
    table: Table,
}

#[derive(Template)]
#[template(path = "console/groups.html")]
struct GroupsPage {
    self_href: String,
    meta: Meta,
    attention: bool,
    filter: String,
    filter_qs: String,
    table: Table,
}

#[derive(Template)]
#[template(path = "console/connections.html")]
struct ConnectionsPage {
    self_href: String,
    meta: Meta,
    table: Table,
}

#[derive(Template)]
#[template(path = "console/group.html")]
struct GroupPage {
    self_href: String,
    meta: Meta,
    group_id: String,
    id_field: String,
    tabs: Vec<Tab>,
    has_tabs: bool,
    state: String,
    state_tone: String,
    state_field: String,
    has_mode: bool,
    mode: String,
    mode_field: String,
    has_connection: bool,
    connection: String,
    connection_field: String,
    contract: String,
    contract_field: String,
    has_run: bool,
    run_id: String,
    run_field: String,
    bar: Vec<String>,
    bar_label: String,
    facts: Vec<Fact>,
    acked: String,
    acked_field: String,
    inflight: String,
    inflight_field: String,
    buffered: String,
    buffered_field: String,
    has_rows_left: bool,
    rows_left: String,
    rows_left_field: String,
    rows_left_at: String,
    rows_left_at_field: String,
    fetch5: String,
    fetch5_field: String,
    fetch60: String,
    fetch60_field: String,
    del5: String,
    del5_field: String,
    del60: String,
    del60_field: String,
    ack5: String,
    ack5_field: String,
    ack60: String,
    ack60_field: String,
    has_error: bool,
    error_class: String,
    error_class_field: String,
    error_message: String,
    error_message_field: String,
    has_reconcile: bool,
    epoch: String,
    epoch_field: String,
    reconcile_state: String,
    reconcile_state_field: String,
    rediscovered: String,
    rediscovered_field: String,
    late: String,
    late_field: String,
    has_capabilities: bool,
    cap_best: String,
    cap_best_field: String,
    cap_mono: String,
    cap_mono_field: String,
    cap_sealed: String,
    cap_sealed_field: String,
    cap_rec: String,
    cap_rec_field: String,
    pause_cmd: String,
    resume_cmd: String,
    drain_cmd: String,
    table: Table,
}

#[derive(Template)]
#[template(path = "console/list.html")]
struct ListPage {
    self_href: String,
    meta: Meta,
    group_id: String,
    id_field: String,
    state: String,
    state_field: String,
    state_tone: String,
    tabs: Vec<Tab>,
    has_tabs: bool,
    heading: String,
    has_note: bool,
    note_label: String,
    note_field: String,
    note: String,
    table: Table,
}

#[derive(Template)]
#[template(path = "console/quarantine.html")]
struct QuarantinePage {
    self_href: String,
    meta: Meta,
    group_id: String,
    id_field: String,
    state: String,
    state_field: String,
    state_tone: String,
    tabs: Vec<Tab>,
    has_tabs: bool,
    has_empty: bool,
    empty: String,
    entries: Vec<QRow>,
    has_next: bool,
    next_href: String,
    next_push: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_rate_pointer(pointer: &str) -> bool {
        pointer.ends_with("_per_sec")
            || pointer.ends_with("_per_sec_5")
            || pointer.ends_with("_per_sec_60")
    }

    use axum::body::Body;
    use axum::http::HeaderMap;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    use std::sync::Arc;

    use super::super::auth::BearerTokenAuth;
    use super::super::dto::GroupCreateRequest;
    use super::super::router_with;
    use crate::core::SourceError;
    use crate::store::{RedbStore, StateStore, StoreKey};

    fn state(token: &str) -> (tempfile::TempDir, AppState) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::create(dir.path().join("meta.redb")).unwrap());
        let service = Arc::new(ControlService::new(
            store,
            StoreKey::generate(),
            "127.0.0.1:7700".to_string(),
        ));
        let state = AppState {
            service,
            auth: Arc::new(BearerTokenAuth::new(token)),
        };
        (dir, state)
    }

    async fn call(
        state: AppState,
        method: &str,
        uri: &str,
        token: Option<&str>,
    ) -> (StatusCode, HeaderMap, String) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let app = router_with(state, true);
        let response = app
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, headers, String::from_utf8_lossy(&body).into_owned())
    }

    #[test]
    fn htmx_bytes_match_the_pinned_hash() {
        let digest = Sha256::digest(HTMX_JS);
        assert_eq!(hex::encode(digest), HTMX_SHA256);
        assert_eq!(HTMX_VERSION, "2.0.4");
    }

    #[test]
    fn embedded_assets_do_not_ask_for_mutations() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = Vec::new();
        for dir in ["templates/console", "assets/console"] {
            for entry in std::fs::read_dir(root.join(dir)).unwrap() {
                let path = entry.unwrap().path();
                let name = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("");
                if path.is_file() && !name.starts_with("htmx.") {
                    files.push(std::fs::read_to_string(&path).unwrap_or_default());
                }
            }
        }
        let joined = files.join("\n");
        for needle in [
            "hx-on",
            "hx-vars",
            "hx-post",
            "hx-put",
            "hx-patch",
            "hx-delete",
            "|safe",
            "innerHTML",
            "localStorage",
            "document.cookie",
            "every 5s [",
        ] {
            assert!(!joined.contains(needle), "{needle}");
        }
        assert!(joined.contains("allowEval"));
        assert!(joined.contains("selfRequestsOnly"));
        assert!(joined.contains("refreshOnHistoryMiss"));
        assert!(joined.contains("[23].."));
    }

    #[test]
    fn display_bytes_shows_nul_and_keeps_markup_for_the_template() {
        let text = display_bytes(b"<\0script>");
        assert!(text.contains("\\0"), "{text}");
        assert!(text.contains('<'));
        assert!(!text.contains('\0'));
        assert_eq!(display_bytes("café".as_bytes()), "café");
        assert_eq!(display_bytes(&[0xff]), "\\xff");
        let mixed = display_bytes(b"caf\xffe");
        assert!(mixed.contains("caf"), "{mixed}");
        assert!(mixed.contains("\\xff"), "{mixed}");
    }

    #[test]
    fn the_bar_keeps_a_not_fetched_tail_without_an_estimate() {
        let cells = bar(&[(1000, "committed")]);
        assert_eq!(cells.len(), 20);
        assert_eq!(
            cells
                .iter()
                .filter(|cell| cell.as_str() == "committed")
                .count(),
            14
        );
        assert_eq!(
            cells
                .iter()
                .filter(|cell| cell.as_str() == "waiting")
                .count(),
            6
        );
    }

    #[tokio::test]
    async fn shell_is_public_and_fragments_require_a_token() {
        let (_dir, state) = state("tok");
        state
            .service
            .create_group(GroupCreateRequest {
                group_id: "secret-group-name".into(),
                total_records: 1,
                payload_size: 4,
                max_buffer_records: 8,
                max_buffer_bytes: 1024,
                batch_max_records: 1,
                batch_timeout_ms: 1000,
                ordering_contract: "synthetic-u64".into(),
                connection_id: None,
                source_spec: None,
                consumption_mode: None,
                source_boundary: None,
                reconcile: None,
            })
            .await
            .unwrap();
        let (status, headers, body) = call(state.clone(), "GET", "/console", None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(!body.contains("secret-group-name"));
        assert!(body.contains("allowEval\":false") || body.contains("\"allowEval\":false"));
        assert_eq!(
            headers.get(header::CONTENT_SECURITY_POLICY).unwrap(),
            "default-src 'self'; script-src 'self'; style-src 'self'; frame-ancestors 'none'"
        );
        assert!(headers.get("access-control-allow-origin").is_none());
        let (status, _, body) =
            call(state.clone(), "GET", "/console/fragments/overview", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(body.contains("token was rejected"));
        let (status, _, _) = call(state.clone(), "POST", "/console", Some("tok")).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
        let (status, _, body) =
            call(state.clone(), "GET", "/console/assets/htmx.min.js", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(hex::encode(Sha256::digest(body.as_bytes())), HTMX_SHA256);
        let off = router_with(state, false);
        let response = off
            .oneshot(
                Request::builder()
                    .uri("/console")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn hostile_identity_is_text() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::create(dir.path().join("meta.redb")).unwrap());
        let service = Arc::new(ControlService::new(
            Arc::clone(&store),
            StoreKey::generate(),
            "127.0.0.1:7700",
        ));
        service
            .create_group(GroupCreateRequest {
                group_id: "g".into(),
                total_records: 1,
                payload_size: 4,
                max_buffer_records: 8,
                max_buffer_bytes: 1024,
                batch_max_records: 1,
                batch_timeout_ms: 1000,
                ordering_contract: "synthetic-u64".into(),
                connection_id: None,
                source_spec: None,
                consumption_mode: None,
                source_boundary: None,
                reconcile: None,
            })
            .await
            .unwrap();
        let identity =
            OrderingValue::new(vec![OrderingAtom::Bytes(b"<\0script>".to_vec())]).unwrap();
        store
            .put_quarantine(
                &crate::core::GroupId::new("g").unwrap(),
                &crate::core::QuarantineEntry {
                    identity,
                    reason: crate::core::QuarantineReason::PoisonNack,
                    attempts: 1,
                    quarantined_at_ms: 5,
                    note: None,
                    history: Vec::new(),
                },
            )
            .unwrap();
        let state = AppState {
            service,
            auth: Arc::new(BearerTokenAuth::new("tok")),
        };
        let (status, _, body) = call(
            state,
            "GET",
            "/console/fragments/groups/g/quarantine",
            Some("tok"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains("\\0"), "{body}");
        assert!(body.contains("&#60;") || body.contains("&lt;"), "{body}");
        assert!(!body.contains("<script"), "{body}");
    }

    #[tokio::test]
    async fn rendered_values_match_the_api() {
        let (_dir, state) = state("tok");
        state
            .service
            .create_group(GroupCreateRequest {
                group_id: "orders".into(),
                total_records: 3,
                payload_size: 4,
                max_buffer_records: 8,
                max_buffer_bytes: 1024,
                batch_max_records: 1,
                batch_timeout_ms: 1000,
                ordering_contract: "synthetic-u64".into(),
                connection_id: None,
                source_spec: None,
                consumption_mode: None,
                source_boundary: None,
                reconcile: None,
            })
            .await
            .unwrap();
        state.service.set_now_ms(5_000);
        let pages = [
            "/console/fragments/overview",
            "/console/fragments/groups",
            "/console/fragments/groups/orders",
            "/console/fragments/groups/orders/consumers",
            "/console/fragments/groups/orders/quarantine",
            "/console/fragments/groups/orders/reconcile",
            "/console/fragments/groups/orders/redrive",
            "/console/fragments/connections",
        ];
        for path in pages {
            let (status, _, body) = call(state.clone(), "GET", path, Some("tok")).await;
            assert_eq!(status, StatusCode::OK, "{path} {body}");
            assert_named(&body);
            check_fields(&state, &body).await;
        }
    }

    fn assert_named(html: &str) {
        let mut rest = html;
        while let Some(index) = rest.find("class=\"value") {
            let start = rest[..index].rfind('<').unwrap_or(0);
            let end = rest[index..]
                .find('>')
                .map(|at| index + at)
                .unwrap_or(rest.len());
            let tag = &rest[start..end];
            assert!(tag.contains("data-field="), "{tag}");
            rest = &rest[end..];
        }
    }

    async fn check_fields(state: &AppState, html: &str) {
        let mut cache: std::collections::HashMap<String, Value> = std::collections::HashMap::new();
        let mut rest = html;
        while let Some(index) = rest.find("data-field=\"") {
            let after = &rest[index + "data-field=\"".len()..];
            let end = after.find('"').unwrap();
            let field = &after[..end];
            let tail = &after[end + 1..];
            let gt = tail.find('>').unwrap();
            let text_end = tail[gt + 1..].find('<').unwrap();
            let text = decode(&tail[gt + 1..gt + 1 + text_end]);
            let (route, pointer) = field.split_once('#').unwrap();
            if !cache.contains_key(route) {
                let app = router_with(state.clone(), true);
                let response = app
                    .oneshot(
                        Request::builder()
                            .uri(route)
                            .header("authorization", "Bearer tok")
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                cache.insert(route.to_string(), serde_json::from_slice(&bytes).unwrap());
            }
            let value = pointer_of(&cache[route], pointer);
            let expected = if pointer.ends_with("/identity") {
                display_identity(&serde_json::from_value(value).unwrap())
            } else if pointer.ends_with("/groups") {
                match value.as_array() {
                    Some(items) if !items.is_empty() => items
                        .iter()
                        .filter_map(|item| item.as_str())
                        .collect::<Vec<_>>()
                        .join(", "),
                    _ => "-".into(),
                }
            } else if is_rate_pointer(pointer) {
                shown_rate(value.as_f64().unwrap_or(0.0))
            } else {
                field_text(&value)
            };
            assert_eq!(text, expected, "{field}");
            rest = &tail[gt + 1 + text_end..];
        }
    }

    fn pointer_of(value: &Value, pointer: &str) -> Value {
        let mut current = value;
        for part in pointer.split('/').filter(|part| !part.is_empty()) {
            current = match current {
                Value::Object(map) => &map[part],
                Value::Array(items) => &items[part.parse::<usize>().unwrap()],
                other => panic!("{part} in {other}"),
            };
        }
        current.clone()
    }

    fn decode(text: &str) -> String {
        text.replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&#39;", "'")
            .replace("&amp;", "&")
    }

    #[tokio::test]
    async fn last_error_on_diagnostics_is_redacted() {
        let (_dir, state) = state("tok");
        state
            .service
            .create_group(GroupCreateRequest {
                group_id: "orders".into(),
                total_records: 1,
                payload_size: 4,
                max_buffer_records: 8,
                max_buffer_bytes: 1024,
                batch_max_records: 1,
                batch_timeout_ms: 1000,
                ordering_contract: "synthetic-u64".into(),
                connection_id: None,
                source_spec: None,
                consumption_mode: None,
                source_boundary: None,
                reconcile: None,
            })
            .await
            .unwrap();
        state.service.observe().await.note_source_error(
            "orders",
            "postgres",
            &SourceError::Transient(
                "postgres://user:pass@db.internal/app password=s3cret secret=nope".into(),
            ),
            9,
        );
        let view = state.service.diagnostics("orders").await.unwrap();
        let message = view.last_error_message.unwrap();
        assert_eq!(view.last_error_class.as_deref(), Some("transient"));
        assert!(!message.contains("pass@"));
        assert!(!message.contains("s3cret"));
        assert!(message.contains("***"));
    }

    fn synthetic(id: &str) -> GroupCreateRequest {
        GroupCreateRequest {
            group_id: id.into(),
            total_records: 4,
            payload_size: 4,
            max_buffer_records: 8,
            max_buffer_bytes: 1024,
            batch_max_records: 1,
            batch_timeout_ms: 1000,
            ordering_contract: "synthetic-u64".into(),
            connection_id: None,
            source_spec: None,
            consumption_mode: None,
            source_boundary: None,
            reconcile: None,
        }
    }

    #[tokio::test]
    async fn populated_pages_filters_and_edges() {
        use crate::core::{
            AttemptNote, AttemptOutcome, ConsumptionMode, GroupId, QuarantineEntry,
            QuarantineReason, ReconcileEpoch, RedriveAuditEntry, SourceBoundary,
        };

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(RedbStore::create(dir.path().join("meta.redb")).unwrap());
        let service = Arc::new(ControlService::new(
            Arc::clone(&store),
            StoreKey::generate(),
            "127.0.0.1:7700".to_string(),
        ));
        service
            .create_connection(super::super::dto::ConnectionCreateRequest {
                id: "pg-main".into(),
                kind: "postgres".into(),
                config_json: serde_json::json!({}),
                secret: "s3cret".into(),
            })
            .unwrap();
        service
            .create_connection(super::super::dto::ConnectionCreateRequest {
                id: "spare".into(),
                kind: "redis".into(),
                config_json: serde_json::json!({}),
                secret: "s3cret".into(),
            })
            .unwrap();
        let duplicate = service.create_connection(super::super::dto::ConnectionCreateRequest {
            id: "spare".into(),
            kind: "redis".into(),
            config_json: serde_json::json!({}),
            secret: "s3cret".into(),
        });
        assert!(duplicate.is_err(), "{duplicate:?}");
        let missing_spec = synthetic("needs-spec");
        let mut missing_spec = missing_spec;
        missing_spec.total_records = 0;
        missing_spec.payload_size = 0;
        missing_spec.connection_id = Some("spare".into());
        assert!(service.create_group(missing_spec).await.is_err());

        service.create_group(synthetic("orders")).await.unwrap();
        for id in ["finite", "wide", "keyed", "keyed-empty", "live"] {
            let mut req = synthetic(id);
            req.total_records = 10;
            req.consumption_mode = Some(ConsumptionMode::Sealed);
            service.create_group(req).await.unwrap();
        }
        for n in 0..52 {
            service
                .create_group(synthetic(&format!("n{n:02}")))
                .await
                .unwrap();
        }

        let gid = GroupId::new("orders").unwrap();
        let reasons = [
            QuarantineReason::MaxAttempts,
            QuarantineReason::PoisonNack,
            QuarantineReason::SourceMissing,
            QuarantineReason::LeaseExpired,
        ];
        for n in 1..=51 {
            store
                .put_quarantine(
                    &gid,
                    &QuarantineEntry {
                        identity: OrderingValue::single_u64(n),
                        reason: reasons[(n as usize - 1) % reasons.len()].clone(),
                        attempts: 1,
                        quarantined_at_ms: n,
                        note: None,
                        history: if n == 1 {
                            vec![AttemptNote {
                                attempt_id: 7,
                                outcome: AttemptOutcome::Poison,
                                at_ms: 9,
                                reason: Some("poison".into()),
                            }]
                        } else {
                            Vec::new()
                        },
                    },
                )
                .unwrap();
        }
        for (epoch_id, completed, quota) in [(1, true, false), (2, false, false), (3, false, true)]
        {
            store
                .put_reconcile_epoch(
                    &gid,
                    &ReconcileEpoch {
                        epoch_id,
                        completed,
                        quota_exhausted: quota,
                        scanned: epoch_id,
                        late_beyond_window: u64::from(quota),
                        ..ReconcileEpoch::default()
                    },
                )
                .unwrap();
        }
        store
            .put_redrive_audit(
                &gid,
                &RedriveAuditEntry {
                    identity: OrderingValue::single_u64(1),
                    at_ms: 9,
                    previous_reason: "poison_nack".into(),
                    actor: "api".into(),
                    result: "scheduled".into(),
                },
            )
            .unwrap();
        let mut orders = store.get_group(&gid).unwrap().unwrap();
        orders.connection_id = Some("pg-main".into());
        store.put_group(&orders).unwrap();
        store
            .commit_checkpoint(
                &GroupId::new("finite").unwrap(),
                &Some(OrderingValue::single_u64(2)),
            )
            .unwrap();
        store
            .commit_checkpoint(
                &GroupId::new("wide").unwrap(),
                &Some(OrderingValue::new(vec![OrderingAtom::I64(2)]).unwrap()),
            )
            .unwrap();
        for id in ["keyed", "keyed-empty"] {
            let mut rec = store
                .get_group(&GroupId::new(id).unwrap())
                .unwrap()
                .unwrap();
            rec.run.as_mut().unwrap().boundary = SourceBoundary::SealedMaxKey {
                max_key_json: "1".into(),
            };
            store.put_group(&rec).unwrap();
        }
        service.set_now_ms(5_000);
        service
            .observe()
            .await
            .set_rows_left("keyed", 5_000, Some(3));
        service.observe().await.note_source_error(
            "orders",
            "postgres",
            &SourceError::Transient("down".into()),
            5_000,
        );
        service.sample_rates().await;
        service.start_group("live").await.unwrap();

        let state = AppState {
            service: Arc::clone(&service),
            auth: Arc::new(BearerTokenAuth::new("tok")),
        };
        let pages = [
            "/console/fragments/overview",
            "/console/fragments/overview?after=orders",
            "/console/fragments/groups?attention=yes&q=a%20b&after=orders",
            "/console/fragments/groups?q=n0",
            "/console/fragments/connections",
            "/console/fragments/groups/orders",
            "/console/fragments/groups/orders/consumers",
            "/console/fragments/groups/orders/quarantine",
            "/console/fragments/groups/orders/reconcile",
            "/console/fragments/groups/orders/redrive",
            "/console/fragments/groups/finite",
            "/console/fragments/groups/wide",
            "/console/fragments/groups/keyed",
            "/console/fragments/groups/keyed-empty",
            "/console/fragments/groups/live",
            "/console/assets/console.js",
            "/console/assets/console.css",
        ];
        for path in pages {
            let (status, _, body) = call(state.clone(), "GET", path, Some("tok")).await;
            assert_eq!(status, StatusCode::OK, "{path} {body}");
        }
        let (_, _, overview) = call(
            state.clone(),
            "GET",
            "/console/fragments/overview",
            Some("tok"),
        )
        .await;
        assert!(overview.contains("fragments/overview?after="), "{overview}");
        let (_, _, quarantine) = call(
            state.clone(),
            "GET",
            "/console/fragments/groups/orders/quarantine",
            Some("tok"),
        )
        .await;
        assert!(quarantine.contains("after="), "{quarantine}");
        let (_, _, connections) = call(
            state.clone(),
            "GET",
            "/console/fragments/connections",
            Some("tok"),
        )
        .await;
        assert!(connections.contains("pg-main"), "{connections}");
        assert!(connections.contains("orders"), "{connections}");
        let (status, _, body) = call(
            state.clone(),
            "GET",
            "/console/fragments/groups/missing",
            Some("tok"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(body.contains("not part of the console"), "{body}");
        let (status, _, body) = call(
            state.clone(),
            "GET",
            "/console/fragments/no-such",
            Some("tok"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(body.contains("not part of the console"), "{body}");
        let (status, _, _) = call(state.clone(), "GET", "/console/groups/orders", None).await;
        assert_eq!(status, StatusCode::OK);
        let (status, _, _) = call(state.clone(), "GET", "/console/assets/missing.js", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _, body) = call(
            state.clone(),
            "GET",
            "/console/fragments/overview",
            Some("nope"),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

        assert_eq!(shown_rate(1.5), "1.5");
        assert_eq!(shown_rate(1.4), "1.4");
        assert_eq!(shown_rate(12.4), "12");
        assert_eq!(shown_rate(f64::NAN), "0.0");
        assert_eq!(shown_rate(f64::INFINITY), "0.0");
        assert_eq!(encode("a b"), "a%20b");
        assert!(groups_qs(true, "a b", "x/y").contains("attention=1"));
        assert!(attention_on(Some("yes")));
        assert!(!attention_on(Some("no")));
        let cells = bar(&[(3, "committed"), (1, "inflight"), (0, "buffered")]);
        assert_eq!(cells.len(), 20);
        assert!(cells.contains(&"committed".to_string()));
        assert_eq!(bar(&[(0, "committed")]).len(), 20);
        let broken = page(Err(askama::Error::custom(std::io::Error::other("broken"))));
        assert_eq!(broken.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let ephemeral = ControlService::new(
            Arc::new(RedbStore::create(dir.path().join("other.redb")).unwrap()),
            StoreKey::generate(),
            "127.0.0.1:1",
        )
        .with_ephemeral_key();
        assert!(
            ephemeral
                .create_connection(super::super::dto::ConnectionCreateRequest {
                    id: "pg-main".into(),
                    kind: "postgres".into(),
                    config_json: serde_json::json!({}),
                    secret: "s3cret".into(),
                })
                .is_err()
        );
        service.shutdown_groups().await;
    }
}
