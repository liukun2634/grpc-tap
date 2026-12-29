use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use grpc_analytics::{AnalyticsEngine, AnalyticsSnapshot, RpcEvent, format_bytes, format_us};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Cell, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap,
};
use ratatui::{Frame, Terminal};

use crate::proxy::now_epoch_us;

const TAB_TITLES: [&str; 5] = [
    "1 Overview",
    "2 Methods & Status",
    "3 Live RPC Stream",
    "4 Slow & Errors",
    "5 Large Payloads",
];

struct TuiApp {
    tab: usize,
    paused: bool,
    filter_mode: bool,
    filter_text: String,
    inspect_open: bool,
    selected_row: usize,
    slow_subtab_errors: bool,
    listen_label: String,
    upstream_label: String,
    frozen_snapshot: Option<AnalyticsSnapshot>,
}

impl TuiApp {
    fn new(listen_label: String, upstream_label: String) -> Self {
        Self {
            tab: 0,
            paused: false,
            filter_mode: false,
            filter_text: String::new(),
            inspect_open: false,
            selected_row: 0,
            slow_subtab_errors: false,
            listen_label,
            upstream_label,
            frozen_snapshot: None,
        }
    }
}

struct TerminalGuard;

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let mut stdout = io::stdout();
        let _ = execute!(stdout, LeaveAlternateScreen);
    }
}

/// Runs the interactive Ratatui dashboard until the user presses `q` or `Ctrl-C`.
pub fn run_tui(
    engine: Arc<Mutex<AnalyticsEngine>>,
    listen_label: String,
    upstream_label: String,
) -> Result<(), String> {
    enable_raw_mode().map_err(|e| format!("failed to enable raw terminal mode: {e}"))?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)
        .map_err(|e| format!("failed to enter alternate screen: {e}"))?;
    let _guard = TerminalGuard;

    let backend = CrosstermBackend::new(stdout);
    let mut terminal =
        Terminal::new(backend).map_err(|e| format!("failed to initialize terminal: {e}"))?;
    let mut app = TuiApp::new(listen_label, upstream_label);

    loop {
        let snapshot = if app.paused {
            if app.frozen_snapshot.is_none() {
                app.frozen_snapshot = engine.lock().ok().map(|e| e.snapshot(now_epoch_us()));
            }
            app.frozen_snapshot.clone().unwrap_or_else(|| {
                AnalyticsEngine::new(Default::default()).snapshot(now_epoch_us())
            })
        } else {
            app.frozen_snapshot = None;
            engine
                .lock()
                .map(|e| e.snapshot(now_epoch_us()))
                .unwrap_or_else(|_| {
                    AnalyticsEngine::new(Default::default()).snapshot(now_epoch_us())
                })
        };

        terminal
            .draw(|f| draw_ui(f, &app, &snapshot))
            .map_err(|e| format!("TUI render error: {e}"))?;

        if event::poll(Duration::from_millis(120))
            .map_err(|e| format!("TUI event poll error: {e}"))?
        {
            if let Event::Key(key) =
                event::read().map_err(|e| format!("TUI event read error: {e}"))?
            {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
                    break;
                }

                if app.filter_mode {
                    match key.code {
                        KeyCode::Esc | KeyCode::Enter => {
                            app.filter_mode = false;
                            app.selected_row = 0;
                        }
                        KeyCode::Backspace => {
                            app.filter_text.pop();
                            app.selected_row = 0;
                        }
                        KeyCode::Char(c) => {
                            app.filter_text.push(c);
                            app.selected_row = 0;
                        }
                        _ => {}
                    }
                    continue;
                }

                match key.code {
                    KeyCode::Char('q') => break,
                    KeyCode::Tab => {
                        app.tab = (app.tab + 1) % TAB_TITLES.len();
                        app.selected_row = 0;
                    }
                    KeyCode::BackTab => {
                        app.tab = (app.tab + TAB_TITLES.len() - 1) % TAB_TITLES.len();
                        app.selected_row = 0;
                    }
                    KeyCode::Char('1') => {
                        app.tab = 0;
                        app.selected_row = 0;
                    }
                    KeyCode::Char('2') => {
                        app.tab = 1;
                        app.selected_row = 0;
                    }
                    KeyCode::Char('3') => {
                        app.tab = 2;
                        app.selected_row = 0;
                    }
                    KeyCode::Char('4') => {
                        app.tab = 3;
                        app.selected_row = 0;
                    }
                    KeyCode::Char('5') => {
                        app.tab = 4;
                        app.selected_row = 0;
                    }
                    KeyCode::Char(' ') => {
                        app.paused = !app.paused;
                    }
                    KeyCode::Char('/') => {
                        app.filter_mode = true;
                    }
                    KeyCode::Char('e') if app.tab == 3 => {
                        app.slow_subtab_errors = !app.slow_subtab_errors;
                        app.selected_row = 0;
                    }
                    KeyCode::Enter => {
                        if matches!(app.tab, 2..=4) {
                            app.inspect_open = !app.inspect_open;
                        }
                    }
                    KeyCode::Esc => {
                        if app.inspect_open {
                            app.inspect_open = false;
                        } else if !app.filter_text.is_empty() {
                            app.filter_text.clear();
                            app.selected_row = 0;
                        }
                    }
                    KeyCode::Down | KeyCode::Char('j') => {
                        app.selected_row = app.selected_row.saturating_add(1);
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        app.selected_row = app.selected_row.saturating_sub(1);
                    }
                    KeyCode::Char('r') => {
                        if let Ok(mut guard) = engine.lock() {
                            guard.reset();
                        }
                        app.frozen_snapshot = None;
                        app.selected_row = 0;
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

fn draw_ui(f: &mut Frame, app: &TuiApp, snap: &AnalyticsSnapshot) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(10),
            Constraint::Length(2),
        ])
        .split(f.area());

    // Header + tabs
    let status_badge = if app.paused { " [PAUSED]" } else { " [LIVE]" };
    let title = format!(
        " grpc-tap | {} -> {}{} ",
        app.listen_label, app.upstream_label, status_badge
    );
    let titles: Vec<Line> = TAB_TITLES.iter().map(|t| Line::from(*t)).collect();
    let tabs = Tabs::new(titles)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(title)
                .border_style(Style::default().fg(Color::Cyan)),
        )
        .select(app.tab)
        .highlight_style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        );
    f.render_widget(tabs, chunks[0]);

    match app.tab {
        0 => draw_overview(f, chunks[1], snap),
        1 => draw_methods(f, chunks[1], app, snap),
        2 => draw_event_stream(f, chunks[1], app, &snap.live_events, "Live RPC Stream"),
        3 => {
            let (events, label) = if app.slow_subtab_errors {
                (
                    &snap.error_events,
                    "Error RPCs (press 'e' to switch to Slow RPCs)",
                )
            } else {
                (
                    &snap.slow_events,
                    "Slow RPCs (press 'e' to switch to Error RPCs)",
                )
            };
            draw_event_stream(f, chunks[1], app, events, label);
        }
        _ => draw_event_stream(f, chunks[1], app, &snap.large_events, "Large Payload RPCs"),
    }

    // Footer keybindings + filter bar
    let footer_text = if app.filter_mode {
        format!("Filter: {}_  (Enter/Esc to apply)", app.filter_text)
    } else {
        let filter_info = if app.filter_text.is_empty() {
            String::new()
        } else {
            format!(" | filter='{}' (Esc clear)", app.filter_text)
        };
        format!(
            "Tab/1-5: views | ↑↓/jk: select | Enter: JSON inspector | Space: pause | /: filter | r: reset | q: quit{filter_info}"
        )
    };
    let footer = Paragraph::new(footer_text).style(Style::default().fg(Color::Gray));
    f.render_widget(footer, chunks[2]);
}

fn draw_overview(f: &mut Frame, area: Rect, snap: &AnalyticsSnapshot) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(5),
            Constraint::Length(7),
            Constraint::Min(8),
        ])
        .split(area);

    // KPI summary bar
    let kpis = Paragraph::new(vec![
        Line::from(vec![
            Span::styled(" Total RPCs: ", Style::default().fg(Color::Cyan)),
            Span::styled(
                format!("{}  ", snap.total_calls),
                Style::default().add_modifier(Modifier::BOLD),
            ),
            Span::styled("QPS (5s / avg): ", Style::default().fg(Color::Cyan)),
            Span::styled(
                format!("{:.1} / {:.1}  ", snap.recent_qps, snap.overall_qps),
                Style::default().fg(Color::Green),
            ),
            Span::styled("Errors: ", Style::default().fg(Color::Cyan)),
            Span::styled(
                format!("{} ({:.2}%)  ", snap.error_calls, snap.error_rate_pct),
                Style::default().fg(if snap.error_calls > 0 {
                    Color::Red
                } else {
                    Color::Green
                }),
            ),
            Span::styled("Dropped: ", Style::default().fg(Color::Cyan)),
            Span::raw(format!("{}", snap.dropped_events)),
        ]),
        Line::from(vec![
            Span::styled(" Latency: ", Style::default().fg(Color::Cyan)),
            Span::raw(format!(
                "P50 {} | P95 {} | P99 {} | Max {}   ",
                format_us(snap.latency.p50_us),
                format_us(snap.latency.p95_us),
                format_us(snap.latency.p99_us),
                format_us(snap.latency.max_us),
            )),
            Span::styled("Bytes (Req/Resp): ", Style::default().fg(Color::Cyan)),
            Span::raw(format!(
                "{} / {}",
                format_bytes(snap.total_req_bytes),
                format_bytes(snap.total_resp_bytes)
            )),
        ]),
    ])
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Overview KPIs "),
    );
    f.render_widget(kpis, rows[0]);

    // QPS + P99 sparklines side by side
    let sparks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(rows[1]);

    let qps_spark = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" QPS (60s rolling) "),
        )
        .data(&snap.qps_sparkline)
        .style(Style::default().fg(Color::Green));
    f.render_widget(qps_spark, sparks[0]);

    let p99_spark = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" P99 Latency µs (60s rolling) "),
        )
        .data(&snap.p99_sparkline_us)
        .style(Style::default().fg(Color::Magenta));
    f.render_widget(p99_spark, sparks[1]);

    // Bottom split: Status distribution + Top methods
    let bottom = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(35), Constraint::Percentage(65)])
        .split(rows[2]);

    let status_rows: Vec<Row> = snap
        .status_counts
        .iter()
        .map(|(name, count)| {
            let color = if name.starts_with("OK") {
                Color::Green
            } else {
                Color::Red
            };
            Row::new(vec![
                Cell::from(name.clone()).style(Style::default().fg(color)),
                Cell::from(count.to_string()),
            ])
        })
        .collect();
    let status_table = Table::new(
        status_rows,
        [Constraint::Percentage(75), Constraint::Percentage(25)],
    )
    .header(
        Row::new(vec!["gRPC Status", "Count"]).style(Style::default().add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Status Codes "),
    );
    f.render_widget(status_table, bottom[0]);

    let top_rows: Vec<Row> = snap
        .methods
        .iter()
        .take(12)
        .map(|m| {
            Row::new(vec![
                Cell::from(m.full_method.clone()),
                Cell::from(m.rpc_type.short_label()),
                Cell::from(m.total_calls.to_string()),
                Cell::from(format_us(m.latency.p50_us)),
                Cell::from(format_us(m.latency.p99_us)),
            ])
        })
        .collect();
    let top_table = Table::new(
        top_rows,
        [
            Constraint::Percentage(46),
            Constraint::Percentage(18),
            Constraint::Percentage(12),
            Constraint::Percentage(12),
            Constraint::Percentage(12),
        ],
    )
    .header(
        Row::new(vec!["Method", "Type", "Calls", "P50", "P99"])
            .style(Style::default().add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Top Methods "),
    );
    f.render_widget(top_table, bottom[1]);
}

fn draw_methods(f: &mut Frame, area: Rect, app: &TuiApp, snap: &AnalyticsSnapshot) {
    let filter = app.filter_text.to_ascii_lowercase();
    let filtered: Vec<_> = snap
        .methods
        .iter()
        .filter(|m| filter.is_empty() || m.full_method.to_ascii_lowercase().contains(&filter))
        .collect();

    let rows: Vec<Row> = filtered
        .iter()
        .map(|m| {
            Row::new(vec![
                Cell::from(m.full_method.clone()),
                Cell::from(m.rpc_type.short_label()),
                Cell::from(m.total_calls.to_string()),
                Cell::from(format!("{} ({:.1}%)", m.error_calls, m.error_rate_pct)).style(
                    Style::default().fg(if m.error_calls > 0 {
                        Color::Red
                    } else {
                        Color::Green
                    }),
                ),
                Cell::from(format!("{:.1}", m.qps)),
                Cell::from(format_us(m.latency.p50_us)),
                Cell::from(format_us(m.latency.p95_us)),
                Cell::from(format_us(m.latency.p99_us)),
                Cell::from(format!(
                    "{}/{}",
                    format_bytes(m.req_bytes),
                    format_bytes(m.resp_bytes)
                )),
            ])
        })
        .collect();

    let mut state = TableState::default();
    if !filtered.is_empty() {
        state.select(Some(app.selected_row.min(filtered.len() - 1)));
    }

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(30),
            Constraint::Percentage(11),
            Constraint::Percentage(8),
            Constraint::Percentage(11),
            Constraint::Percentage(7),
            Constraint::Percentage(8),
            Constraint::Percentage(8),
            Constraint::Percentage(8),
            Constraint::Percentage(9),
        ],
    )
    .header(
        Row::new(vec![
            "Service/Method",
            "Type",
            "Calls",
            "Errors",
            "QPS",
            "P50",
            "P95",
            "P99",
            "Req/Resp",
        ])
        .style(Style::default().add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!(" Methods ({}) ", filtered.len())),
    )
    .row_highlight_style(Style::default().bg(Color::DarkGray));

    f.render_stateful_widget(table, area, &mut state);
}

fn draw_event_stream(f: &mut Frame, area: Rect, app: &TuiApp, events: &[RpcEvent], title: &str) {
    let filter = app.filter_text.to_ascii_lowercase();
    // Show newest events at the top for live debugging ergonomics.
    let filtered: Vec<&RpcEvent> = events
        .iter()
        .rev()
        .filter(|e| {
            filter.is_empty()
                || e.full_method().to_ascii_lowercase().contains(&filter)
                || e.status().as_str().to_ascii_lowercase().contains(&filter)
                || e.status_message.to_ascii_lowercase().contains(&filter)
        })
        .collect();

    let selected_idx = if filtered.is_empty() {
        None
    } else {
        Some(app.selected_row.min(filtered.len() - 1))
    };

    let (table_area, detail_area) = if app.inspect_open {
        let split = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(52), Constraint::Percentage(48)])
            .split(area);
        (split[0], Some(split[1]))
    } else {
        (area, None)
    };

    let rows: Vec<Row> = filtered
        .iter()
        .map(|ev| {
            let st_color = if ev.is_error() {
                Color::Red
            } else {
                Color::Green
            };
            let fault_tag = ev
                .injected_fault
                .as_deref()
                .map(|f| format!(" [FAULT:{f}]"))
                .unwrap_or_default();
            Row::new(vec![
                Cell::from(format!("#{}", ev.rpc_id)),
                Cell::from(format!("{}{}", ev.full_method(), fault_tag)),
                Cell::from(ev.rpc_type.short_label()),
                Cell::from(ev.status().as_str()).style(Style::default().fg(st_color)),
                Cell::from(format_us(ev.latency_us)),
                Cell::from(format!(
                    "{}/{}",
                    format_bytes(ev.req_bytes),
                    format_bytes(ev.resp_bytes)
                )),
                Cell::from(ev.decode_mode.clone()),
            ])
        })
        .collect();

    let mut state = TableState::default();
    state.select(selected_idx);

    let table = Table::new(
        rows,
        [
            Constraint::Length(7),
            Constraint::Percentage(37),
            Constraint::Length(13),
            Constraint::Length(16),
            Constraint::Length(10),
            Constraint::Length(14),
            Constraint::Length(10),
        ],
    )
    .header(
        Row::new(vec![
            "ID", "Method", "Type", "Status", "Latency", "Req/Resp", "Decode",
        ])
        .style(Style::default().add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!(" {title} ({}) ", filtered.len())),
    )
    .row_highlight_style(Style::default().bg(Color::DarkGray));

    f.render_stateful_widget(table, table_area, &mut state);

    if let Some(d_area) = detail_area {
        let detail_text = match selected_idx.and_then(|i| filtered.get(i)) {
            Some(ev) => format_event_inspector(ev),
            None => "No RPC selected.".to_owned(),
        };
        let inspector = Paragraph::new(detail_text)
            .wrap(Wrap { trim: false })
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(" Decoded RPC Inspector (Enter/Esc to close) ")
                    .border_style(Style::default().fg(Color::Yellow)),
            );
        f.render_widget(inspector, d_area);
    }
}

fn format_event_inspector(ev: &RpcEvent) -> String {
    use std::fmt::Write;
    let mut s = String::new();
    let _ = writeln!(
        s,
        "RPC #{} | /{} ({})",
        ev.rpc_id,
        ev.full_method(),
        ev.rpc_type
    );
    let _ = writeln!(
        s,
        "Status: {} ({})  Latency: {}  Decode: {}",
        ev.status(),
        ev.status_code,
        format_us(ev.latency_us),
        ev.decode_mode
    );
    if !ev.status_message.is_empty() {
        let _ = writeln!(s, "Message: {}", ev.status_message);
    }
    if let Some(ref f) = ev.injected_fault {
        let _ = writeln!(s, "Injected Fault: {f}");
    }
    let _ = writeln!(
        s,
        "Frames: req={} ({}, {}) | resp={} ({}, {})",
        ev.req_messages,
        format_bytes(ev.req_bytes),
        ev.req_encoding,
        ev.resp_messages,
        format_bytes(ev.resp_bytes),
        ev.resp_encoding
    );

    let _ = writeln!(s, "\n--- Request Payload (JSON) ---");
    match &ev.req_json {
        Some(v) => {
            let pretty = serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string());
            let _ = writeln!(s, "{pretty}");
        }
        None => {
            let _ = writeln!(s, "<empty>");
        }
    }

    let _ = writeln!(s, "\n--- Response Payload (JSON) ---");
    match &ev.resp_json {
        Some(v) => {
            let pretty = serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string());
            let _ = writeln!(s, "{pretty}");
        }
        None => {
            let _ = writeln!(s, "<empty>");
        }
    }

    if !ev.resp_trailers.is_empty() {
        let _ = writeln!(s, "\n--- HTTP/2 Trailers ---");
        for (k, v) in &ev.resp_trailers {
            let _ = writeln!(s, "{k}: {v}");
        }
    }

    if !ev.req_headers.is_empty() {
        let _ = writeln!(s, "\n--- Request Headers ---");
        for (k, v) in ev.req_headers.iter().take(10) {
            let _ = writeln!(s, "{k}: {v}");
        }
    }

    s
}
