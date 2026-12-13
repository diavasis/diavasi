//! Ratatui dashboard. It is an HTTP client of the control plane.

use std::io;
use std::process::ExitCode;
use std::time::Duration;

use ratatui::Frame;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Cell, Paragraph, Row, Table, Wrap};
use serde::Deserialize;
use tokio::sync::mpsc;

const REFRESH: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Probe {
    Unknown,
    Ok,
    Down,
}

struct GroupLine {
    id: String,
    running: bool,
    state: String,
}

struct Detail {
    /// The group these diagnostics belong to.
    group_id: String,
    running: bool,
    lifecycle: String,
    committed: String,
    fetched: String,
    buffer_records: u64,
    buffer_bytes: u64,
    inflight_records: u64,
    consumers: String,
    records_fetched: u64,
    records_delivered: u64,
    records_acked: u64,
    records_replayed: u64,
    bytes: u64,
    checkpoint_lag: u64,
    restarts: u64,
    consumer_disconnects: u64,
    adapter_errors: u64,
    last_stop_reason: String,
    recovered: bool,
}

struct Dashboard {
    url: String,
    health: Probe,
    ready: Probe,
    version: String,
    running_groups: usize,
    groups: Vec<GroupLine>,
    selected: usize,
    detail: Option<Detail>,
    /// The last refresh's error. Replaced by every refresh.
    error: Option<String>,
    /// The last start, pause, or drain that failed. Kept until the next key.
    action_error: Option<String>,
}

enum Effect {
    None,
    Quit,
    /// Reload everything now.
    Refresh,
    /// The selection moved: redraw now and reload only its diagnostics.
    Select,
    Post(String),
}

/// What the event loop wakes up for. Terminal input arrives from a reader
/// thread; loads and posts run as tasks and report back here, so a slow
/// server never delays a key press.
enum Msg {
    Input(io::Result<Event>),
    Refreshed(Refresh),
    Detail(String, Result<Detail, String>),
    Posted(Result<(), String>),
}

pub async fn run(base: &str, token: &str) -> Result<(), ExitCode> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .map_err(|err| {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        })?;
    let mut dash = Dashboard::new(base);
    let mut terminal = ratatui::try_init().map_err(|err| {
        eprintln!("error: {err}");
        ExitCode::FAILURE
    })?;
    let result = drive(&mut terminal, &http, base, token, &mut dash).await;
    ratatui::restore();
    result
}

async fn drive(
    terminal: &mut ratatui::DefaultTerminal,
    http: &reqwest::Client,
    base: &str,
    token: &str,
    dash: &mut Dashboard,
) -> Result<(), ExitCode> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let input = tx.clone();
    // `event::read` blocks, so it gets its own thread. The thread ends when
    // the loop below is gone and a send fails.
    std::thread::spawn(move || {
        loop {
            let event = event::read();
            let failed = event.is_err();
            if input.send(Msg::Input(event)).is_err() || failed {
                return;
            }
        }
    });
    let mut refreshing = false;
    let mut refresh_again = false;
    let mut ticker = tokio::time::interval(REFRESH);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let spawn_refresh = |selected: Option<String>| {
        let (tx, http, base, token) = (
            tx.clone(),
            http.clone(),
            base.to_string(),
            token.to_string(),
        );
        tokio::spawn(async move {
            let refresh = load(&http, &base, &token, selected.as_deref()).await;
            let _ = tx.send(Msg::Refreshed(refresh));
        });
    };
    loop {
        terminal.draw(|frame| render(frame, dash)).map_err(|err| {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        })?;
        let msg = tokio::select! {
            _ = ticker.tick() => None,
            msg = rx.recv() => msg,
        };
        let mut want_refresh = false;
        match msg {
            None => want_refresh = true,
            Some(Msg::Refreshed(refresh)) => {
                dash.apply(refresh);
                refreshing = false;
                want_refresh = std::mem::take(&mut refresh_again);
            }
            Some(Msg::Detail(id, detail)) => dash.apply_detail(&id, detail),
            Some(Msg::Posted(result)) => {
                if let Err(err) = result {
                    dash.action_error = Some(err);
                }
                want_refresh = true;
            }
            Some(Msg::Input(event)) => {
                let Event::Key(key) = event.map_err(io_exit)? else {
                    continue;
                };
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
                    return Ok(());
                }
                dash.action_error = None;
                match on_key(dash, key.code) {
                    Effect::Quit => return Ok(()),
                    Effect::None => {}
                    Effect::Refresh => want_refresh = true,
                    Effect::Select => {
                        if let Some(id) = dash.selected_id().map(str::to_string) {
                            let (tx, http, base, token) = (
                                tx.clone(),
                                http.clone(),
                                base.to_string(),
                                token.to_string(),
                            );
                            tokio::spawn(async move {
                                let detail = load_detail(&http, &base, &token, &id).await;
                                let _ = tx.send(Msg::Detail(id, detail));
                            });
                        }
                    }
                    Effect::Post(path) => {
                        let (tx, http, base, token) = (
                            tx.clone(),
                            http.clone(),
                            base.to_string(),
                            token.to_string(),
                        );
                        tokio::spawn(async move {
                            let _ = tx.send(Msg::Posted(post(&http, &base, &token, &path).await));
                        });
                    }
                }
            }
        }
        if want_refresh {
            // One refresh at a time; a request made meanwhile runs after it.
            if refreshing {
                refresh_again = true;
            } else {
                refreshing = true;
                spawn_refresh(dash.selected_id().map(str::to_string));
            }
        }
    }
}

fn io_exit(err: io::Error) -> ExitCode {
    eprintln!("error: {err}");
    ExitCode::FAILURE
}

fn on_key(dash: &mut Dashboard, code: KeyCode) -> Effect {
    match code {
        KeyCode::Char('q') | KeyCode::Esc => Effect::Quit,
        KeyCode::Char('r') => Effect::Refresh,
        KeyCode::Char('j') | KeyCode::Down => {
            let last = dash.groups.len().saturating_sub(1);
            dash.select((dash.selected + 1).min(last))
        }
        KeyCode::Char('k') | KeyCode::Up => dash.select(dash.selected.saturating_sub(1)),
        KeyCode::Char('s') => dash
            .selected_id()
            .map(|id| Effect::Post(format!("/v1/groups/{id}/start")))
            .unwrap_or(Effect::None),
        KeyCode::Char('p') => dash
            .selected_id()
            .map(|id| Effect::Post(format!("/v1/groups/{id}/pause")))
            .unwrap_or(Effect::None),
        KeyCode::Char('d') => dash
            .selected_id()
            .map(|id| Effect::Post(format!("/v1/groups/{id}/drain")))
            .unwrap_or(Effect::None),
        _ => Effect::None,
    }
}

fn render(frame: &mut Frame, dash: &Dashboard) {
    let [header_area, body_area, footer_area] = Layout::vertical([
        Constraint::Length(4),
        Constraint::Fill(1),
        Constraint::Length(3),
    ])
    .areas(frame.area());

    let header = Paragraph::new(vec![
        Line::from(vec![
            Span::styled("diavasi", Style::new().add_modifier(Modifier::BOLD)),
            Span::raw(format!("  {}", dash.url)),
        ]),
        Line::from(vec![
            Span::raw("health "),
            probe_span(dash.health),
            Span::raw("  ready "),
            probe_span(dash.ready),
            Span::raw(format!(
                "  version {}  running {}",
                dash.version, dash.running_groups
            )),
        ]),
    ])
    .block(Block::bordered().title("server"));
    frame.render_widget(header, header_area);

    let (list_area, detail_area) = if body_area.width < 80 {
        let [top, bottom] =
            Layout::vertical([Constraint::Percentage(50), Constraint::Percentage(50)])
                .areas(body_area);
        (top, bottom)
    } else {
        let [left, right] =
            Layout::horizontal([Constraint::Percentage(42), Constraint::Percentage(58)])
                .areas(body_area);
        (left, right)
    };

    let rows: Vec<Row> = dash
        .groups
        .iter()
        .enumerate()
        .map(|(index, group)| {
            let style = if index == dash.selected {
                Style::new().add_modifier(Modifier::REVERSED)
            } else {
                Style::new()
            };
            Row::new([
                Cell::from(group.id.as_str()),
                Cell::from(if group.running { "yes" } else { "no" }),
                Cell::from(group.state.as_str()),
            ])
            .style(style)
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Fill(1),
            Constraint::Length(8),
            Constraint::Length(28),
        ],
    )
    .header(
        Row::new(["group", "running", "state"]).style(Style::new().add_modifier(Modifier::BOLD)),
    )
    .block(Block::bordered().title("groups"));
    frame.render_widget(table, list_area);

    let detail_text = match (&dash.detail, dash.selected_id()) {
        (_, None) => "No group selected.".to_string(),
        (None, Some(_)) => "Loading...".to_string(),
        (Some(detail), Some(_)) => format!(
            "running: {}    lifecycle: {}    recovered: {}\n\
             committed: {}\n\
             fetched: {}\n\
             buffer: {} records, {} bytes    inflight: {}    lag: {}\n\
             fetched/delivered/acked/replayed: {}/{}/{}/{}\n\
             bytes: {}    restarts: {}    disconnects: {}    adapter errors: {}\n\
             consumers: {}\n\
             last stop: {}",
            detail.running,
            detail.lifecycle,
            detail.recovered,
            detail.committed,
            detail.fetched,
            detail.buffer_records,
            detail.buffer_bytes,
            detail.inflight_records,
            detail.checkpoint_lag,
            detail.records_fetched,
            detail.records_delivered,
            detail.records_acked,
            detail.records_replayed,
            detail.bytes,
            detail.restarts,
            detail.consumer_disconnects,
            detail.adapter_errors,
            if detail.consumers.is_empty() {
                "-"
            } else {
                detail.consumers.as_str()
            },
            detail.last_stop_reason,
        ),
    };
    let mut body = ratatui::text::Text::default();
    for line in detail_text.lines() {
        body.push_line(Line::from(line.to_string()));
    }
    for err in [&dash.action_error, &dash.error].into_iter().flatten() {
        body.push_line(Line::styled(err.clone(), Style::new().fg(Color::Red)));
    }
    let detail = Paragraph::new(body)
        .wrap(Wrap { trim: false })
        .block(Block::bordered().title(match dash.selected_id() {
            Some(id) => format!("diagnostics: {id}"),
            None => "diagnostics".into(),
        }));
    frame.render_widget(detail, detail_area);

    let footer = Paragraph::new("j/k move    s start    p pause    d drain    r refresh    q quit")
        .block(Block::bordered().title("keys"));
    frame.render_widget(footer, footer_area);
}

fn probe_span(probe: Probe) -> Span<'static> {
    match probe {
        Probe::Ok => Span::styled("ok", Style::new().fg(Color::Green)),
        Probe::Down => Span::styled("down", Style::new().fg(Color::Red)),
        Probe::Unknown => Span::styled("...", Style::new().fg(Color::Yellow)),
    }
}

impl Dashboard {
    fn new(url: &str) -> Self {
        Self {
            url: url.to_string(),
            health: Probe::Unknown,
            ready: Probe::Unknown,
            version: "-".into(),
            running_groups: 0,
            groups: Vec::new(),
            selected: 0,
            detail: None,
            error: None,
            action_error: None,
        }
    }

    fn selected_id(&self) -> Option<&str> {
        self.groups
            .get(self.selected)
            .map(|group| group.id.as_str())
    }

    /// Move the selection to `index`. The old group's diagnostics are
    /// dropped at once, so they are never shown under the new name.
    fn select(&mut self, index: usize) -> Effect {
        if self.groups.is_empty() || index == self.selected {
            return Effect::None;
        }
        self.selected = index;
        self.detail = None;
        Effect::Select
    }

    /// Diagnostics for `id`, kept only if `id` is still selected.
    fn apply_detail(&mut self, id: &str, detail: Result<Detail, String>) {
        if self.selected_id() != Some(id) {
            return;
        }
        match detail {
            Ok(detail) => self.detail = Some(detail),
            Err(err) => self.error = Some(err),
        }
    }

    fn apply(&mut self, refresh: Refresh) {
        let keep = self.selected_id().map(str::to_string);
        self.health = refresh.health;
        self.ready = refresh.ready;
        self.version = refresh.version;
        self.running_groups = refresh.running_groups;
        // A failed group list keeps the last good one on screen.
        if let Some(groups) = refresh.groups {
            self.groups = groups;
        }
        self.error = refresh.error;
        if self.groups.is_empty() {
            self.selected = 0;
        } else if let Some(index) = keep
            .as_deref()
            .and_then(|id| self.groups.iter().position(|group| group.id == id))
        {
            self.selected = index;
        } else {
            self.selected = self.selected.min(self.groups.len() - 1);
        }
        // The refresh may have started before the selection moved; its
        // diagnostics count only if they are for the group now selected.
        let fresh = refresh
            .detail
            .filter(|detail| Some(detail.group_id.as_str()) == self.selected_id());
        if fresh.is_some() || self.selected_id().is_none() {
            self.detail = fresh;
        } else if self
            .detail
            .as_ref()
            .is_some_and(|detail| Some(detail.group_id.as_str()) != self.selected_id())
        {
            self.detail = None;
        }
    }
}

struct Refresh {
    health: Probe,
    ready: Probe,
    version: String,
    running_groups: usize,
    /// `None` when the list could not be read.
    groups: Option<Vec<GroupLine>>,
    detail: Option<Detail>,
    error: Option<String>,
}

async fn load(http: &reqwest::Client, base: &str, token: &str, selected: Option<&str>) -> Refresh {
    let health_url = format!("{base}/health");
    let ready_url = format!("{base}/ready");
    let (health, ready, status, groups) = tokio::join!(
        probe(http, &health_url),
        probe(http, &ready_url),
        get_json(http, base, token, "/v1/status"),
        get_json(http, base, token, "/v1/summary/groups"),
    );
    let mut error = None;
    let (version, running_groups) = match status {
        Ok(value) => (
            value["version"].as_str().unwrap_or("-").to_string(),
            value["running_groups"]
                .as_array()
                .map(|groups| groups.len())
                .unwrap_or(0),
        ),
        Err(err) => {
            error = Some(err);
            ("-".into(), 0)
        }
    };
    let groups = match groups {
        Ok(value) => match serde_json::from_value::<Vec<GroupBody>>(
            value
                .get("groups")
                .cloned()
                .unwrap_or(serde_json::Value::Null),
        ) {
            Ok(groups) => Some(
                groups
                    .into_iter()
                    .map(|group| GroupLine {
                        id: group.group_id,
                        running: group.running,
                        state: group.state,
                    })
                    .collect::<Vec<_>>(),
            ),
            Err(err) => {
                error = Some(format!("groups: {err}"));
                None
            }
        },
        Err(err) => {
            error = Some(err);
            None
        }
    };
    let selected = selected.map(str::to_string).or_else(|| {
        groups
            .as_ref()
            .and_then(|groups| groups.first())
            .map(|group| group.id.clone())
    });
    let detail = match selected {
        Some(id) => match load_detail(http, base, token, &id).await {
            Ok(detail) => Some(detail),
            Err(err) => {
                error = Some(err);
                None
            }
        },
        None => None,
    };
    Refresh {
        health,
        ready,
        version,
        running_groups,
        groups,
        detail,
        error,
    }
}

/// One group's diagnostics.
async fn load_detail(
    http: &reqwest::Client,
    base: &str,
    token: &str,
    id: &str,
) -> Result<Detail, String> {
    let value = get_json(http, base, token, &format!("/v1/groups/{id}/diagnostics")).await?;
    serde_json::from_value::<DiagnosticsBody>(value)
        .map(|body| body.into_detail(id))
        .map_err(|err| format!("diagnostics: {err}"))
}

async fn post(http: &reqwest::Client, base: &str, token: &str, path: &str) -> Result<(), String> {
    let response = http
        .post(format!("{base}{path}"))
        .bearer_auth(token)
        .json(&serde_json::json!({}))
        .send()
        .await
        .map_err(|err| err.to_string())?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        let body = response.text().await.unwrap_or_default();
        Err(format!("HTTP {status}: {body}"))
    }
}

async fn probe(http: &reqwest::Client, url: &str) -> Probe {
    match http.get(url).send().await {
        Ok(response) if response.status().is_success() => Probe::Ok,
        _ => Probe::Down,
    }
}

async fn get_json(
    http: &reqwest::Client,
    base: &str,
    token: &str,
    path: &str,
) -> Result<serde_json::Value, String> {
    let response = http
        .get(format!("{base}{path}"))
        .bearer_auth(token)
        .send()
        .await
        .map_err(|err| err.to_string())?;
    let status = response.status();
    let text = response.text().await.map_err(|err| err.to_string())?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {text}"));
    }
    serde_json::from_str(&text).map_err(|err| err.to_string())
}

#[derive(Deserialize)]
struct GroupBody {
    group_id: String,
    running: bool,
    state: String,
}

#[derive(Deserialize)]
struct DiagnosticsBody {
    running: bool,
    lifecycle: String,
    committed_cursor: serde_json::Value,
    fetched_cursor: serde_json::Value,
    buffer_records: u64,
    buffer_bytes: u64,
    inflight_records: u64,
    consumers: Vec<String>,
    records_fetched: u64,
    records_delivered: u64,
    records_acked: u64,
    records_replayed: u64,
    bytes: u64,
    checkpoint_lag: u64,
    restarts: u64,
    consumer_disconnects: u64,
    adapter_errors: u64,
    last_stop_reason: Option<String>,
    recovered: bool,
}

impl DiagnosticsBody {
    fn into_detail(self, group_id: &str) -> Detail {
        Detail {
            group_id: group_id.to_string(),
            running: self.running,
            lifecycle: self.lifecycle,
            committed: diavasi::control::cursor_text(&self.committed_cursor),
            fetched: diavasi::control::cursor_text(&self.fetched_cursor),
            buffer_records: self.buffer_records,
            buffer_bytes: self.buffer_bytes,
            inflight_records: self.inflight_records,
            consumers: self.consumers.join(", "),
            records_fetched: self.records_fetched,
            records_delivered: self.records_delivered,
            records_acked: self.records_acked,
            records_replayed: self.records_replayed,
            bytes: self.bytes,
            checkpoint_lag: self.checkpoint_lag,
            restarts: self.restarts,
            consumer_disconnects: self.consumer_disconnects,
            adapter_errors: self.adapter_errors,
            last_stop_reason: self.last_stop_reason.unwrap_or_else(|| "-".into()),
            recovered: self.recovered,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    fn sample() -> Dashboard {
        let mut dash = Dashboard::new("http://127.0.0.1:7700");
        dash.health = Probe::Ok;
        dash.ready = Probe::Ok;
        dash.version = "0.1.0".into();
        dash.running_groups = 1;
        dash.groups = vec![
            GroupLine {
                id: "alpha".into(),
                running: true,
                state: "Running".into(),
            },
            GroupLine {
                id: "beta".into(),
                running: false,
                state: "Stopped".into(),
            },
        ];
        dash.detail = Some(Detail {
            group_id: "alpha".into(),
            running: true,
            lifecycle: "Running".into(),
            committed: "[{\"U64\":4}]".into(),
            fetched: "[{\"U64\":8}]".into(),
            buffer_records: 4,
            buffer_bytes: 32,
            inflight_records: 2,
            consumers: "c1".into(),
            records_fetched: 8,
            records_delivered: 6,
            records_acked: 4,
            records_replayed: 2,
            bytes: 64,
            checkpoint_lag: 6,
            restarts: 1,
            consumer_disconnects: 0,
            adapter_errors: 0,
            last_stop_reason: "-".into(),
            recovered: false,
        });
        dash
    }

    fn view(dash: &Dashboard) -> String {
        let backend = TestBackend::new(100, 30);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|frame| render(frame, dash)).unwrap();
        let buffer = terminal.backend().buffer().clone();
        let mut text = String::new();
        for y in 0..buffer.area.height {
            for x in 0..buffer.area.width {
                text.push_str(buffer[(x, y)].symbol());
            }
            text.push('\n');
        }
        text
    }

    #[test]
    fn dashboard_shows_health_group_and_lag() {
        let text = view(&sample());
        assert!(text.contains("health"), "{text}");
        assert!(text.contains("alpha"), "{text}");
        assert!(text.contains("lag: 6"), "{text}");
        assert!(text.contains("8/6/4/2"), "{text}");
    }

    #[test]
    fn keys_move_selection_and_build_lifecycle_posts() {
        let mut dash = sample();
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('j')),
            Effect::Select
        ));
        assert_eq!(dash.selected_id(), Some("beta"));
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('p')),
            Effect::Post(path) if path == "/v1/groups/beta/pause"
        ));
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('k')),
            Effect::Select
        ));
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('k')),
            Effect::None
        ));
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('r')),
            Effect::Refresh
        ));
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('s')),
            Effect::Post(path) if path == "/v1/groups/alpha/start"
        ));
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('d')),
            Effect::Post(path) if path == "/v1/groups/alpha/drain"
        ));
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('q')),
            Effect::Quit
        ));
    }

    #[test]
    fn refresh_keeps_the_selected_group() {
        let mut dash = sample();
        dash.selected = 1;
        dash.apply(Refresh {
            health: Probe::Ok,
            ready: Probe::Down,
            version: "0.1.0".into(),
            running_groups: 1,
            groups: Some(vec![
                GroupLine {
                    id: "beta".into(),
                    running: false,
                    state: "Stopped".into(),
                },
                GroupLine {
                    id: "alpha".into(),
                    running: true,
                    state: "Running".into(),
                },
            ]),
            detail: None,
            error: None,
        });
        assert_eq!(dash.selected_id(), Some("beta"));
        assert_eq!(dash.ready, Probe::Down);
    }

    /// B25: a failed refresh keeps the last good group list, and a failed
    /// action stays on screen across refreshes.
    #[test]
    fn failed_refresh_keeps_groups_and_action_errors_persist() {
        let mut dash = sample();
        let before: Vec<String> = dash.groups.iter().map(|g| g.id.clone()).collect();
        dash.action_error = Some("HTTP 409 Conflict: group is not running".into());
        dash.apply(Refresh {
            health: Probe::Down,
            ready: Probe::Down,
            version: "-".into(),
            running_groups: 0,
            groups: None,
            detail: None,
            error: Some("connection refused".into()),
        });
        let after: Vec<String> = dash.groups.iter().map(|g| g.id.clone()).collect();
        assert_eq!(after, before);
        let screen = view(&dash);
        assert!(screen.contains("connection refused"), "{screen}");
        assert!(screen.contains("group is not running"), "{screen}");
    }

    /// S8: moving the selection drops the old diagnostics at once, and
    /// diagnostics that arrive for a group no longer selected are ignored.
    #[test]
    fn selection_never_shows_another_groups_diagnostics() {
        let mut dash = sample();
        let alpha = dash.detail.take().unwrap();
        dash.detail = Some(Detail {
            group_id: "alpha".into(),
            ..alpha
        });
        assert!(matches!(
            on_key(&mut dash, KeyCode::Char('j')),
            Effect::Select
        ));
        assert!(dash.detail.is_none());
        assert!(view(&dash).contains("Loading"), "{}", view(&dash));
        assert!(view(&dash).contains("diagnostics: beta"));

        // A load for alpha that was already in flight lands late.
        let late = |id: &str| {
            let mut detail = sample().detail.unwrap();
            detail.group_id = id.into();
            detail
        };
        dash.apply_detail("alpha", Ok(late("alpha")));
        assert!(dash.detail.is_none());
        dash.apply(Refresh {
            health: Probe::Ok,
            ready: Probe::Ok,
            version: "0.1.0".into(),
            running_groups: 1,
            groups: None,
            detail: Some(late("alpha")),
            error: None,
        });
        assert!(dash.detail.is_none(), "a refresh started before the move");

        dash.apply_detail("beta", Ok(late("beta")));
        assert_eq!(dash.detail.as_ref().unwrap().group_id, "beta");
        // A refresh without diagnostics keeps what is on screen.
        dash.apply(Refresh {
            health: Probe::Ok,
            ready: Probe::Ok,
            version: "0.1.0".into(),
            running_groups: 1,
            groups: None,
            detail: None,
            error: Some("diagnostics: timeout".into()),
        });
        assert_eq!(dash.detail.as_ref().unwrap().group_id, "beta");
    }

    fn http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(Duration::from_millis(200))
            .build()
            .unwrap()
    }

    async fn serve(respond: fn(&str, &str) -> (u16, String)) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 1024];
                    loop {
                        let n = sock.read(&mut chunk).await.unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 8192 {
                            break;
                        }
                    }
                    let text = String::from_utf8_lossy(&buf);
                    let line = text.lines().next().unwrap_or("");
                    let mut parts = line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("/");
                    let (status, body) = respond(method, path);
                    let bytes = format!(
                        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(bytes.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    fn ok_api(method: &str, path: &str) -> (u16, String) {
        let path = path.split('?').next().unwrap_or(path);
        let body = match (method, path) {
            ("GET", "/health") => "ok".into(),
            ("GET", "/ready") => "ok".into(),
            ("GET", "/v1/status") => r#"{"version":"9.9.9","running_groups":["a"]}"#.into(),
            ("GET", "/v1/summary/groups") => {
                r#"{"groups":[{"group_id":"alpha","running":true,"state":"Running"}],"running":1}"#
                    .into()
            }
            ("GET", "/v1/groups/alpha/diagnostics") => diagnostics_json(None),
            ("POST", _) => String::new(),
            _ => "nope".into(),
        };
        let status = if method == "POST" { 204 } else { 200 };
        if path == "/missing" {
            return (404, "missing".into());
        }
        (status, body)
    }

    fn diagnostics_json(reason: Option<&str>) -> String {
        let reason = match reason {
            Some(reason) => format!("\"{reason}\""),
            None => "null".into(),
        };
        format!(
            r#"{{"running":true,"lifecycle":"Running","committed_cursor":null,"fetched_cursor":null,
            "buffer_records":1,"buffer_bytes":2,"inflight_records":0,"consumers":[],
            "records_fetched":3,"records_delivered":2,"records_acked":1,"records_replayed":0,
            "bytes":4,"checkpoint_lag":1,"restarts":0,"consumer_disconnects":0,"adapter_errors":0,
            "last_stop_reason":{reason},"recovered":false}}"#
        )
    }

    #[tokio::test]
    async fn load_reads_the_control_plane_and_keeps_errors() {
        let http = http_client();
        let base = serve(ok_api).await;
        let refresh = load(&http, &base, "tok", Some("alpha")).await;
        assert_eq!(refresh.version, "9.9.9");
        assert_eq!(refresh.running_groups, 1);
        assert_eq!(refresh.health, Probe::Ok);
        assert_eq!(refresh.ready, Probe::Ok);
        let detail = refresh.detail.unwrap();
        assert_eq!(detail.group_id, "alpha");
        assert_eq!(detail.committed, "-");
        assert_eq!(detail.last_stop_reason, "-");
        assert!(detail.consumers.is_empty());
        assert!(refresh.error.is_none(), "{:?}", refresh.error);
        assert!(
            post(&http, &base, "tok", "/v1/groups/alpha/start")
                .await
                .is_ok()
        );

        let down = serve(|method, path| {
            let path = path.split('?').next().unwrap_or(path);
            match (method, path) {
                ("GET", "/health") => (200, "ok".into()),
                ("GET", "/ready") => (500, "down".into()),
                ("GET", "/v1/status") => (500, "down".into()),
                ("GET", "/v1/summary/groups") => (200, "not-json".into()),
                ("POST", _) => (500, "no".into()),
                _ => (500, "no".into()),
            }
        })
        .await;
        let refresh = load(&http, &down, "tok", None).await;
        assert_eq!(refresh.health, Probe::Ok);
        assert_eq!(refresh.ready, Probe::Down);
        assert_eq!(refresh.version, "-");
        assert!(refresh.groups.is_none());
        assert!(refresh.detail.is_none());
        assert!(refresh.error.is_some());
        let err = post(&http, &down, "tok", "/v1/groups/alpha/start")
            .await
            .unwrap_err();
        assert!(err.contains("HTTP 500"), "{err}");

        let partial = serve(|_, path| {
            let path = path.split('?').next().unwrap_or(path);
            match path {
                "/health" | "/ready" => (200, "ok".into()),
                "/v1/status" => (200, r#"{"version":"1"}"#.into()),
                "/v1/summary/groups" => (
                    200,
                    r#"{"groups":[{"group_id":"alpha","running":false,"state":"Stopped"}],"running":0}"#.into(),
                ),
                _ => (500, "diag".into()),
            }
        })
        .await;
        let refresh = load(&http, &partial, "tok", None).await;
        assert_eq!(refresh.running_groups, 0);
        assert_eq!(refresh.groups.unwrap()[0].id, "alpha");
        assert!(refresh.detail.is_none());
        assert!(refresh.error.unwrap().contains("HTTP 500"));

        let bad_diag = serve(|_, path| {
            if path.contains("/diagnostics") {
                (200, "{}".into())
            } else {
                ok_api("GET", path)
            }
        })
        .await;
        let err = match load_detail(&http, &bad_diag, "tok", "alpha").await {
            Err(err) => err,
            Ok(_) => panic!("incomplete diagnostics were accepted"),
        };
        assert!(err.contains("diagnostics:"), "{err}");
        let err = get_json(&http, "http://127.0.0.1:1", "tok", "/v1/status")
            .await
            .unwrap_err();
        assert!(!err.is_empty());
        assert_eq!(probe(&http, "http://127.0.0.1:1/health").await, Probe::Down);
        let junk = serve(|_, _| (200, "not-json".into())).await;
        assert!(get_json(&http, &junk, "tok", "/v1/status").await.is_err());
    }

    #[test]
    fn narrow_layout_and_empty_selection() {
        let mut dash = Dashboard::new("http://127.0.0.1:1");
        dash.health = Probe::Down;
        dash.ready = Probe::Unknown;
        dash.error = Some("refresh failed".into());
        dash.action_error = Some("start failed".into());
        let backend = TestBackend::new(40, 24);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|frame| render(frame, &dash)).unwrap();
        let text = {
            let buffer = terminal.backend().buffer().clone();
            let mut text = String::new();
            for y in 0..buffer.area.height {
                for x in 0..buffer.area.width {
                    text.push_str(buffer[(x, y)].symbol());
                }
                text.push('\n');
            }
            text
        };
        assert!(text.contains("No group selected."), "{text}");
        assert!(text.contains("refresh failed"), "{text}");
        let mut dash = sample();
        dash.detail.as_mut().unwrap().consumers.clear();
        assert!(view(&dash).contains("consumers: -"));
        let code = io_exit(std::io::Error::other("closed"));
        assert_eq!(code, ExitCode::FAILURE);
    }
}
