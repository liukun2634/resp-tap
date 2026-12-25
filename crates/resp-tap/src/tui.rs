use std::io;
use std::time::Duration;

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Sparkline, Table, Tabs};
use resp_analytics::AnalyticsSnapshot;

use crate::report::{format_bytes, format_us};

const TAB_TITLES: [&str; 7] = [
    "1:Overview",
    "2:Hot Keys",
    "3:Patterns",
    "4:Big Values",
    "5:Slow",
    "6:Live",
    "7:Clients",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortMode {
    Count,
    Latency,
    Bytes,
    Errors,
}

impl SortMode {
    fn next(self) -> Self {
        match self {
            SortMode::Count => SortMode::Latency,
            SortMode::Latency => SortMode::Bytes,
            SortMode::Bytes => SortMode::Errors,
            SortMode::Errors => SortMode::Count,
        }
    }

    fn label(self) -> &'static str {
        match self {
            SortMode::Count => "count",
            SortMode::Latency => "latency",
            SortMode::Bytes => "bytes",
            SortMode::Errors => "errors",
        }
    }
}

struct TuiState {
    tab: usize,
    paused: bool,
    filtering: bool,
    filter: String,
    sort: SortMode,
    frozen_snapshot: Option<AnalyticsSnapshot>,
}

/// Run the interactive Ratatui 6-tab diagnostic dashboard.
///
/// Shortcuts: `Tab` / `1-6` switch tabs, `Space` pause/resume, `/` filter, `r` reset, `q` quit.
pub fn run_tui<F, R>(title: String, mut fetch_snapshot: F, mut on_reset: R) -> Result<()>
where
    F: FnMut() -> AnalyticsSnapshot,
    R: FnMut(),
{
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let res = tui_loop(&mut terminal, &title, &mut fetch_snapshot, &mut on_reset);

    let _ = disable_raw_mode();
    let _ = execute!(terminal.backend_mut(), LeaveAlternateScreen);
    let _ = terminal.show_cursor();

    res
}

fn tui_loop<B, F, R>(
    terminal: &mut Terminal<B>,
    title: &str,
    fetch_snapshot: &mut F,
    on_reset: &mut R,
) -> Result<()>
where
    B: ratatui::backend::Backend,
    F: FnMut() -> AnalyticsSnapshot,
    R: FnMut(),
{
    let mut state = TuiState {
        tab: 0,
        paused: false,
        filtering: false,
        filter: String::new(),
        sort: SortMode::Count,
        frozen_snapshot: None,
    };

    loop {
        let snap = if state.paused {
            state
                .frozen_snapshot
                .get_or_insert_with(&mut *fetch_snapshot)
                .clone()
        } else {
            let s = fetch_snapshot();
            state.frozen_snapshot = Some(s.clone());
            s
        };

        terminal.draw(|f| draw_ui(f, title, &snap, &state))?;

        if event::poll(Duration::from_millis(200))?
            && let Event::Key(key) = event::read()?
        {
            if key.kind != KeyEventKind::Press {
                continue;
            }
            if state.filtering {
                match key.code {
                    KeyCode::Enter | KeyCode::Esc => state.filtering = false,
                    KeyCode::Backspace => {
                        state.filter.pop();
                    }
                    KeyCode::Char(c) => state.filter.push(c),
                    _ => {}
                }
                continue;
            }

            match key.code {
                KeyCode::Char('q') | KeyCode::Esc => break,
                KeyCode::Tab => state.tab = (state.tab + 1) % TAB_TITLES.len(),
                KeyCode::BackTab => {
                    state.tab = (state.tab + TAB_TITLES.len() - 1) % TAB_TITLES.len();
                }
                KeyCode::Char('1') => state.tab = 0,
                KeyCode::Char('2') => state.tab = 1,
                KeyCode::Char('3') => state.tab = 2,
                KeyCode::Char('4') => state.tab = 3,
                KeyCode::Char('5') => state.tab = 4,
                KeyCode::Char('6') => state.tab = 5,
                KeyCode::Char('7') => state.tab = 6,
                KeyCode::Char('s') => state.sort = state.sort.next(),
                KeyCode::Char(' ') => state.paused = !state.paused,
                KeyCode::Char('/') => state.filtering = true,
                KeyCode::Char('r') => {
                    on_reset();
                    state.frozen_snapshot = None;
                }
                _ => {}
            }
        }
    }

    Ok(())
}

fn draw_ui(f: &mut ratatui::Frame<'_>, title: &str, snap: &AnalyticsSnapshot, state: &TuiState) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(10),
            Constraint::Length(3),
        ])
        .split(f.area());

    // Top tabs bar
    let tab_titles: Vec<Line<'_>> = TAB_TITLES
        .iter()
        .map(|t| Line::from(Span::styled(*t, Style::default().fg(Color::Gray))))
        .collect();
    let status_badge = if state.paused { " [PAUSED]" } else { " [LIVE]" };
    let header_title = format!(" resp-tap | {title}{status_badge} ");
    let tabs = Tabs::new(tab_titles)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(header_title)
                .border_style(Style::default().fg(Color::Cyan)),
        )
        .select(state.tab)
        .highlight_style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        );
    f.render_widget(tabs, chunks[0]);

    let needle = state.filter.to_ascii_lowercase();
    match state.tab {
        0 => draw_overview(f, chunks[1], snap, &needle, state.sort),
        1 => draw_hot_keys(f, chunks[1], snap, &needle, state.sort),
        2 => draw_key_patterns(f, chunks[1], snap, &needle, state.sort),
        3 => draw_big_values(f, chunks[1], snap, &needle),
        4 => draw_slow_commands(f, chunks[1], snap, &needle),
        5 => draw_live_stream(f, chunks[1], snap, &needle),
        _ => draw_clients(f, chunks[1], snap, state.sort),
    }

    // Footer with filter + shortcuts
    let filter_display = if state.filtering {
        format!("Filter: {}_ (Enter/Esc to apply)", state.filter)
    } else if !state.filter.is_empty() {
        format!(
            "Filter: '{}' (/ to edit) | Sort: {} [s]",
            state.filter,
            state.sort.label()
        )
    } else {
        format!(
            "Shortcuts: [Tab/1-7] Switch  [s] Sort({})  [Space] Pause  [/] Filter  [r] Reset  [q] Quit",
            state.sort.label()
        )
    };
    let footer = Paragraph::new(filter_display)
        .block(Block::default().borders(Borders::ALL))
        .style(Style::default().fg(if state.filtering {
            Color::Yellow
        } else {
            Color::DarkGray
        }));
    f.render_widget(footer, chunks[2]);
}

fn draw_overview(
    f: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &AnalyticsSnapshot,
    needle: &str,
    sort: SortMode,
) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(6),
            Constraint::Length(6),
            Constraint::Min(6),
        ])
        .split(area);

    let hit_str = snap
        .cache_hit_rate_pct
        .map_or_else(|| "N/A".to_owned(), |r| format!("{r:.1}%"));
    let err_kinds_str = if snap.error_kinds.is_empty() {
        "none".to_owned()
    } else {
        snap.error_kinds
            .iter()
            .take(4)
            .map(|e| format!("{}:{}", e.kind, e.count))
            .collect::<Vec<_>>()
            .join(" ")
    };

    let kpi_text = vec![
        Line::from(vec![
            Span::styled("QPS: ", Style::default().fg(Color::Gray)),
            Span::styled(
                format!("{} (avg {:.1})", snap.current_qps, snap.avg_qps),
                Style::default()
                    .fg(Color::Green)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::raw("   "),
            Span::styled("Total: ", Style::default().fg(Color::Gray)),
            Span::raw(format!("{}", snap.total_commands)),
            Span::raw("   "),
            Span::styled("Errors: ", Style::default().fg(Color::Gray)),
            Span::styled(
                format!("{}", snap.total_errors),
                Style::default().fg(if snap.total_errors > 0 {
                    Color::Red
                } else {
                    Color::Green
                }),
            ),
            Span::raw("   "),
            Span::styled("Hit Rate: ", Style::default().fg(Color::Gray)),
            Span::styled(hit_str, Style::default().fg(Color::Cyan)),
            Span::raw("   "),
            Span::styled("Clients: ", Style::default().fg(Color::Gray)),
            Span::raw(format!("{}", snap.active_clients)),
            Span::raw("   "),
            Span::styled("Dropped: ", Style::default().fg(Color::Gray)),
            Span::raw(format!("{}", snap.dropped_events)),
        ]),
        Line::from(vec![
            Span::styled("Latency: ", Style::default().fg(Color::Gray)),
            Span::styled(
                format!(
                    "P50={}  P95={}  P99={}  Max={}",
                    format_us(snap.p50_us),
                    format_us(snap.p95_us),
                    format_us(snap.p99_us),
                    format_us(snap.max_us)
                ),
                Style::default().fg(Color::Cyan),
            ),
            Span::raw("   "),
            Span::styled("Bandwidth: ", Style::default().fg(Color::Gray)),
            Span::raw(format!(
                "RX {} / TX {}",
                format_bytes(snap.total_req_bytes),
                format_bytes(snap.total_resp_bytes)
            )),
        ]),
        Line::from(vec![
            Span::styled("Error Kinds: ", Style::default().fg(Color::Gray)),
            Span::styled(
                err_kinds_str,
                Style::default().fg(if snap.error_kinds.is_empty() {
                    Color::DarkGray
                } else {
                    Color::Red
                }),
            ),
        ]),
    ];
    let kpis =
        Paragraph::new(kpi_text).block(Block::default().borders(Borders::ALL).title(" Summary "));
    f.render_widget(kpis, rows[0]);

    let spark_cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(rows[1]);

    let qps_spark = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(format!(" QPS (60s rolling, now={}) ", snap.current_qps)),
        )
        .data(&snap.qps_history)
        .style(Style::default().fg(Color::Green));
    f.render_widget(qps_spark, spark_cols[0]);

    let p99_spark = Sparkline::default()
        .block(Block::default().borders(Borders::ALL).title(format!(
            " P99 Latency us (60s, now={}) ",
            format_us(snap.p99_us)
        )))
        .data(&snap.p99_history_us)
        .style(Style::default().fg(Color::Magenta));
    f.render_widget(p99_spark, spark_cols[1]);

    let header = Row::new([
        "Command",
        "Count",
        "Share",
        "Errors",
        "P50",
        "P95",
        "P99",
        "Resp Bytes",
    ])
    .style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    let mut cmds: Vec<_> = snap
        .commands
        .iter()
        .filter(|c| needle.is_empty() || c.cmd.to_ascii_lowercase().contains(needle))
        .collect();
    match sort {
        SortMode::Count => cmds.sort_by_key(|c| std::cmp::Reverse(c.count)),
        SortMode::Latency => cmds.sort_by_key(|c| std::cmp::Reverse(c.p99_us)),
        SortMode::Bytes => cmds.sort_by_key(|c| std::cmp::Reverse(c.resp_bytes)),
        SortMode::Errors => cmds.sort_by_key(|c| std::cmp::Reverse(c.errors)),
    }
    let cmd_rows: Vec<Row<'_>> = cmds
        .into_iter()
        .map(|c| {
            Row::new([
                Cell::from(c.cmd.clone()),
                Cell::from(c.count.to_string()),
                Cell::from(format!("{:.1}%", c.share_pct)),
                Cell::from(c.errors.to_string()),
                Cell::from(format_us(c.p50_us)),
                Cell::from(format_us(c.p95_us)),
                Cell::from(format_us(c.p99_us)),
                Cell::from(format_bytes(c.resp_bytes)),
            ])
        })
        .collect();

    let table = Table::new(
        cmd_rows,
        [
            Constraint::Length(14),
            Constraint::Length(10),
            Constraint::Length(8),
            Constraint::Length(8),
            Constraint::Length(11),
            Constraint::Length(11),
            Constraint::Length(11),
            Constraint::Min(12),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Command Breakdown "),
    );
    f.render_widget(table, rows[2]);
}

fn draw_hot_keys(
    f: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &AnalyticsSnapshot,
    needle: &str,
    sort: SortMode,
) {
    let header = Row::new([
        "Key",
        "Est Count",
        "Share",
        "Avg Latency",
        "Total Bytes",
        "Errors",
    ])
    .style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    let mut keys: Vec<_> = snap
        .hot_keys
        .iter()
        .filter(|k| needle.is_empty() || k.key.to_ascii_lowercase().contains(needle))
        .collect();
    match sort {
        SortMode::Count => keys.sort_by_key(|k| std::cmp::Reverse(k.count)),
        SortMode::Latency => keys.sort_by_key(|k| std::cmp::Reverse(k.avg_latency_us)),
        SortMode::Bytes => keys.sort_by_key(|k| std::cmp::Reverse(k.total_bytes)),
        SortMode::Errors => keys.sort_by_key(|k| std::cmp::Reverse(k.errors)),
    }
    let rows: Vec<Row<'_>> = keys
        .into_iter()
        .map(|k| {
            Row::new([
                Cell::from(k.key.clone()),
                Cell::from(k.count.to_string()),
                Cell::from(format!("{:.1}%", k.share_pct)),
                Cell::from(format_us(k.avg_latency_us)),
                Cell::from(format_bytes(k.total_bytes)),
                Cell::from(k.errors.to_string()),
            ])
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Min(30),
            Constraint::Length(12),
            Constraint::Length(9),
            Constraint::Length(13),
            Constraint::Length(13),
            Constraint::Length(8),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Top-K Hot Keys (Bounded Space-Saving) "),
    );
    f.render_widget(table, area);
}

fn draw_key_patterns(
    f: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &AnalyticsSnapshot,
    needle: &str,
    sort: SortMode,
) {
    let header = Row::new([
        "Key Pattern",
        "Count",
        "Share",
        "QPS",
        "Hit Rate",
        "Avg Latency",
        "Bytes",
        "Errors",
    ])
    .style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    let mut pats: Vec<_> = snap
        .key_patterns
        .iter()
        .filter(|p| needle.is_empty() || p.pattern.to_ascii_lowercase().contains(needle))
        .collect();
    match sort {
        SortMode::Count => pats.sort_by_key(|p| std::cmp::Reverse(p.count)),
        SortMode::Latency => pats.sort_by_key(|p| std::cmp::Reverse(p.avg_latency_us)),
        SortMode::Bytes => pats.sort_by_key(|p| std::cmp::Reverse(p.total_bytes)),
        SortMode::Errors => pats.sort_by_key(|p| std::cmp::Reverse(p.errors)),
    }
    let rows: Vec<Row<'_>> = pats
        .into_iter()
        .map(|p| {
            let hit = p
                .cache_hit_rate_pct
                .map_or_else(|| "-".to_owned(), |r| format!("{r:.1}%"));
            Row::new([
                Cell::from(p.pattern.clone()),
                Cell::from(p.count.to_string()),
                Cell::from(format!("{:.1}%", p.share_pct)),
                Cell::from(format!("{:.1}", p.qps)),
                Cell::from(hit),
                Cell::from(format_us(p.avg_latency_us)),
                Cell::from(format_bytes(p.total_bytes)),
                Cell::from(p.errors.to_string()),
            ])
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Min(24),
            Constraint::Length(10),
            Constraint::Length(8),
            Constraint::Length(8),
            Constraint::Length(9),
            Constraint::Length(12),
            Constraint::Length(11),
            Constraint::Length(7),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Key Pattern Aggregator "),
    );
    f.render_widget(table, area);
}

fn draw_clients(f: &mut ratatui::Frame<'_>, area: Rect, snap: &AnalyticsSnapshot, sort: SortMode) {
    let header = Row::new([
        "Client ID",
        "Commands",
        "Errors",
        "Avg Latency",
        "Total Bytes",
        "Last DB",
        "Last Cmd",
    ])
    .style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    let mut clients: Vec<_> = snap.clients.iter().collect();
    match sort {
        SortMode::Count => clients.sort_by_key(|c| std::cmp::Reverse(c.count)),
        SortMode::Latency => clients.sort_by_key(|c| std::cmp::Reverse(c.avg_latency_us)),
        SortMode::Bytes => clients.sort_by_key(|c| std::cmp::Reverse(c.total_bytes)),
        SortMode::Errors => clients.sort_by_key(|c| std::cmp::Reverse(c.errors)),
    }
    let rows: Vec<Row<'_>> = clients
        .into_iter()
        .map(|c| {
            Row::new([
                Cell::from(format!("#{}", c.client_id)),
                Cell::from(c.count.to_string()),
                Cell::from(c.errors.to_string()),
                Cell::from(format_us(c.avg_latency_us)),
                Cell::from(format_bytes(c.total_bytes)),
                Cell::from(c.last_db.to_string()),
                Cell::from(c.last_cmd.clone()),
            ])
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(10),
            Constraint::Length(14),
            Constraint::Length(14),
            Constraint::Length(9),
            Constraint::Min(14),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Per-Client Breakdown "),
    );
    f.render_widget(table, area);
}

fn draw_big_values(f: &mut ratatui::Frame<'_>, area: Rect, snap: &AnalyticsSnapshot, needle: &str) {
    let header = Row::new([
        "Command",
        "Key",
        "Req Bytes",
        "Resp Bytes",
        "Total",
        "Latency",
    ])
    .style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    let rows: Vec<Row<'_>> = snap
        .big_values
        .iter()
        .filter(|b| {
            needle.is_empty()
                || b.key.to_ascii_lowercase().contains(needle)
                || b.cmd.to_ascii_lowercase().contains(needle)
        })
        .map(|b| {
            Row::new([
                Cell::from(b.cmd.clone()),
                Cell::from(b.key.clone()),
                Cell::from(format_bytes(b.req_bytes as u64)),
                Cell::from(format_bytes(b.resp_bytes as u64)),
                Cell::from(format_bytes(b.total_bytes as u64)),
                Cell::from(format_us(b.latency_us)),
            ])
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(12),
            Constraint::Min(28),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Big Values / Payloads "),
    );
    f.render_widget(table, area);
}

fn draw_slow_commands(
    f: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &AnalyticsSnapshot,
    needle: &str,
) {
    let header = Row::new([
        "Client", "DB", "Command", "Key", "Latency", "Req/Resp", "Status",
    ])
    .style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    let rows: Vec<Row<'_>> = snap
        .slow_commands
        .iter()
        .filter(|s| {
            needle.is_empty()
                || s.cmd.to_ascii_lowercase().contains(needle)
                || s.key
                    .as_deref()
                    .is_some_and(|k| k.to_ascii_lowercase().contains(needle))
        })
        .map(|s| {
            Row::new([
                Cell::from(format!("#{}", s.client_id)),
                Cell::from(s.db.to_string()),
                Cell::from(s.cmd.clone()),
                Cell::from(s.key.clone().unwrap_or_else(|| "-".into())),
                Cell::from(format_us(s.latency_us)).style(Style::default().fg(Color::Red)),
                Cell::from(format!(
                    "{}/{}",
                    format_bytes(s.req_bytes as u64),
                    format_bytes(s.resp_bytes as u64)
                )),
                Cell::from(if s.is_error { "ERR" } else { "OK" }),
            ])
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(8),
            Constraint::Length(4),
            Constraint::Length(12),
            Constraint::Min(24),
            Constraint::Length(12),
            Constraint::Length(18),
            Constraint::Length(6),
        ],
    )
    .header(header)
    .block(Block::default().borders(Borders::ALL).title(format!(
        " Slow Commands (>= {}) ",
        format_us(snap.slow_threshold_us)
    )));
    f.render_widget(table, area);
}

fn draw_live_stream(
    f: &mut ratatui::Frame<'_>,
    area: Rect,
    snap: &AnalyticsSnapshot,
    needle: &str,
) {
    let header = Row::new([
        "Client", "DB", "Command", "Key", "Latency", "Bytes", "Status",
    ])
    .style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    let rows: Vec<Row<'_>> = snap
        .live_stream
        .iter()
        .filter(|s| {
            needle.is_empty()
                || s.cmd.to_ascii_lowercase().contains(needle)
                || s.key
                    .as_deref()
                    .is_some_and(|k| k.to_ascii_lowercase().contains(needle))
        })
        .map(|s| {
            Row::new([
                Cell::from(format!("#{}", s.client_id)),
                Cell::from(s.db.to_string()),
                Cell::from(s.cmd.clone()),
                Cell::from(s.key.clone().unwrap_or_else(|| "-".into())),
                Cell::from(format_us(s.latency_us)),
                Cell::from(format_bytes((s.req_bytes + s.resp_bytes) as u64)),
                Cell::from(if s.is_error { "ERR" } else { "OK" })
                    .style(Style::default().fg(if s.is_error { Color::Red } else { Color::Green })),
            ])
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(8),
            Constraint::Length(4),
            Constraint::Length(12),
            Constraint::Min(24),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(6),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Live Command Stream (Most Recent First) "),
    );
    f.render_widget(table, area);
}
