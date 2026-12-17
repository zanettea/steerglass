use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Cell, Clear, List, ListItem, ListState, Paragraph, Row as TuiRow, Table,
    TableState, Wrap,
};

use crate::app::{
    App, ConfirmKind, ContainerPurpose, DiffLine, EventsTarget, Focus, Modal, OverviewPane,
    PodPurpose, Screen, UtilizationPane, UtilizationSort, YamlViewMode, compute_line_diff,
};
use crate::core::health::Severity;
use crate::core::rows::{self, Health};
use crate::env::{EnvChoice, detect_env};

const ACCENT: Color = Color::Cyan;
const DIM: Color = Color::DarkGray;

pub fn render(f: &mut Frame, app: &App) {
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(5),
            Constraint::Length(2),
        ])
        .split(f.area());

    render_header(f, app, root[0]);

    if app.show_sidebar {
        let max_w = f.area().width.saturating_sub(20).max(16);
        let sidebar_w = app.sidebar_width.clamp(16, max_w);
        let body = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Length(sidebar_w), Constraint::Min(20)])
            .split(root[1]);
        render_sidebar(f, app, body[0]);
        render_main(f, app, body[1]);
    } else {
        render_main(f, app, root[1]);
    }

    render_footer(f, app, root[2]);
    render_modal(f, app);
}

fn render_header(f: &mut Frame, app: &App, area: Rect) {
    let mut spans = vec![
        Span::styled(
            " STEERGLASS ",
            Style::default()
                .fg(Color::Black)
                .bg(ACCENT)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" "),
    ];

    match app.screen {
        Screen::Overview => {
            spans.push(Span::styled(
                "Overview",
                Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
            ));
            spans.push(Span::styled(
                format!(" ({} clusters)", app.contexts.len()),
                Style::default().fg(DIM),
            ));
            if app.filter_active || !app.filter_text.is_empty() {
                spans.push(Span::styled("  │  /", Style::default().fg(DIM)));
                spans.push(Span::styled(
                    &app.filter_text,
                    Style::default().fg(Color::Green),
                ));
                if app.filter_active {
                    spans.push(Span::styled("▌", Style::default().fg(Color::Green)));
                }
            }
        }
        Screen::Resources => {
            if app.selected_contexts.is_empty() {
                spans.push(Span::styled("No cluster selected", Style::default().fg(DIM)));
            } else {
                for (i, ctx) in app.selected_contexts.iter().enumerate() {
                    if i > 0 {
                        spans.push(Span::styled(" + ", Style::default().fg(DIM)));
                    }
                    if let Some(env) = app.context_env(ctx) {
                        spans.push(Span::styled(
                            format!("[{}] ", env.tag()),
                            Style::default().fg(env.color()).add_modifier(Modifier::BOLD),
                        ));
                    }
                    spans.push(Span::styled(
                        ctx.as_str(),
                        Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
                    ));
                }
            }

            spans.push(Span::styled("  │  ", Style::default().fg(DIM)));
            spans.push(Span::styled(
                &app.active_kind.kind,
                Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
            ));

            if app.active_kind.namespaced {
                let ns_label = app
                    .active_namespace
                    .as_deref()
                    .unwrap_or("All Namespaces");
                spans.push(Span::styled("  ns:", Style::default().fg(DIM)));
                spans.push(Span::styled(ns_label, Style::default().fg(Color::Yellow)));
            }

            if app.active_kind.kind == "Pod" {
                if let Some((owner, _)) = &app.active_label_selector {
                    let hint = if app.nav_back.is_some() { " (Esc back)" } else { " (Esc clear)" };
                    spans.push(Span::styled("  │  of ", Style::default().fg(DIM)));
                    spans.push(Span::styled(owner.as_str(), Style::default().fg(Color::Magenta)));
                    spans.push(Span::styled(hint, Style::default().fg(DIM)));
                }
            }

            if app.filter_active || !app.filter_text.is_empty() {
                spans.push(Span::styled("  │  /", Style::default().fg(DIM)));
                spans.push(Span::styled(
                    &app.filter_text,
                    Style::default().fg(Color::Green),
                ));
                if app.filter_active {
                    spans.push(Span::styled("▌", Style::default().fg(Color::Green)));
                }
            }
        }
        Screen::Utilization => {
            spans.push(Span::styled(
                "Utilization",
                Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
            ));
            let sort_lbl = match app.utilization_sort {
                UtilizationSort::CpuDesc => "sort: CPU",
                UtilizationSort::MemDesc => "sort: Memory",
            };
            spans.push(Span::styled(format!("  ({sort_lbl})"), Style::default().fg(ACCENT)));
            if app.filter_active || !app.filter_text.is_empty() {
                spans.push(Span::styled("  │  /", Style::default().fg(DIM)));
                spans.push(Span::styled(
                    &app.filter_text,
                    Style::default().fg(Color::Green),
                ));
                if app.filter_active {
                    spans.push(Span::styled("▌", Style::default().fg(Color::Green)));
                }
            }
        }
        Screen::Containers => {
            spans.push(Span::styled(
                "Containers",
                Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
            ));
            if let Some(cv) = &app.containers_view {
                spans.push(Span::styled("  │  ", Style::default().fg(DIM)));
                spans.push(Span::styled(cv.context.as_str(), Style::default().fg(ACCENT)));
                spans.push(Span::styled("  ns:", Style::default().fg(DIM)));
                spans.push(Span::styled(cv.namespace.as_str(), Style::default().fg(Color::Yellow)));
                spans.push(Span::styled("  pod:", Style::default().fg(DIM)));
                spans.push(Span::styled(
                    cv.pod.as_str(),
                    Style::default().fg(Color::Magenta).add_modifier(Modifier::BOLD),
                ));
                spans.push(Span::styled(" (Esc back)", Style::default().fg(DIM)));
            }
        }
    }

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(DIM));
    let p = Paragraph::new(Line::from(spans)).block(block);
    f.render_widget(p, area);
}

fn render_sidebar(f: &mut Frame, app: &App, area: Rect) {
    let focused = app.focus == Focus::Sidebar;
    let border_color = if focused { ACCENT } else { DIM };
    let block = Block::default()
        .title(" Contexts ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(border_color));

    let mut items = Vec::with_capacity(1 + app.contexts.len());
    let ov_active = app.screen == Screen::Overview;
    items.push(ListItem::new(Line::from(vec![
        Span::styled(
            if ov_active { "▸ " } else { "  " },
            Style::default().fg(ACCENT),
        ),
        Span::styled("0 ", Style::default().fg(DIM)),
        Span::styled(
            "Overview",
            Style::default()
                .fg(if ov_active { Color::White } else { Color::Gray })
                .add_modifier(if ov_active { Modifier::BOLD } else { Modifier::empty() }),
        ),
    ])));

    for (idx, ctx) in app.contexts.iter().enumerate() {
        let selected = app.screen == Screen::Resources
            && app.selected_contexts.contains(&ctx.name);
        let mark = if selected { "✓ " } else { "  " };
        let num = if idx < 9 {
            format!("{} ", idx + 1)
        } else {
            "  ".to_string()
        };

        let mut spans = vec![
            Span::styled(mark, Style::default().fg(ACCENT)),
            Span::styled(num, Style::default().fg(DIM)),
        ];
        if let Some(env) = app.context_env(&ctx.name) {
            spans.push(Span::styled(
                format!("{} ", env.tag()),
                Style::default().fg(env.color()).add_modifier(Modifier::BOLD),
            ));
        }
        spans.push(Span::styled(
            ctx.name.as_str(),
            Style::default()
                .fg(if selected { Color::White } else { Color::Gray })
                .add_modifier(if selected { Modifier::BOLD } else { Modifier::empty() }),
        ));
        items.push(ListItem::new(Line::from(spans)));
    }

    let mut state = ListState::default();
    state.select(Some(app.sidebar_cursor));

    let list = List::new(items)
        .block(block)
        .highlight_style(
            Style::default()
                .bg(Color::Rgb(30, 41, 59))
                .add_modifier(Modifier::BOLD),
        );
    f.render_stateful_widget(list, area, &mut state);
}

fn render_main(f: &mut Frame, app: &App, area: Rect) {
    match app.screen {
        Screen::Overview => render_overview(f, app, area),
        Screen::Resources => render_resources(f, app, area),
        Screen::Utilization => render_utilization(f, app, area),
        Screen::Containers => render_containers(f, app, area),
    }
}

fn render_containers(f: &mut Frame, app: &App, area: Rect) {
    let Some(cv) = &app.containers_view else {
        return;
    };
    let block = Block::default()
        .title(format!(
            " Containers: {} / {} (wrap:{} | ↑/↓ select, l/Enter logs, s shell, d/X debug, F forward, w wrap, r refresh, Esc back) ",
            cv.context,
            cv.pod,
            if app.table_wrap { "on" } else { "off" }
        ))
        .borders(Borders::ALL)
        .border_style(Style::default().fg(if app.focus == Focus::Main { ACCENT } else { DIM }));
    if cv.loading {
        f.render_widget(Paragraph::new(" Loading containers...").block(block), area);
    } else if let Some(err) = &cv.error {
        f.render_widget(
            Paragraph::new(err.as_str())
                .style(Style::default().fg(Color::Red))
                .block(block)
                .wrap(Wrap { trim: false }),
            area,
        );
    } else {
        let header = TuiRow::new(vec![
            Cell::from("NAME"),
            Cell::from("TYPE"),
            Cell::from("STATE"),
            Cell::from("READY"),
            Cell::from("RESTARTS"),
            Cell::from("PORTS"),
            Cell::from("IMAGE"),
        ])
        .style(Style::default().fg(DIM).add_modifier(Modifier::BOLD));
        let widths = [
            Constraint::Percentage(15),
            Constraint::Length(9),
            Constraint::Percentage(16),
            Constraint::Length(5),
            Constraint::Length(8),
            Constraint::Percentage(12),
            Constraint::Min(28),
        ];
        let col_widths = resolved_col_widths(&widths, area.width.saturating_sub(2));
        let image_col_w = col_widths.last().copied().unwrap_or(28);
        let rows: Vec<TuiRow> = cv
            .containers
            .iter()
            .map(|c| {
                let st_color = if c.state == "Running" {
                    Color::Green
                } else if c.state.contains("CrashLoop")
                    || c.state.contains("Error")
                    || c.state.contains("Err")
                    || c.state.contains("Failed")
                {
                    Color::Red
                } else if c.state.starts_with("Waiting") {
                    Color::Yellow
                } else {
                    DIM
                };
                let image_text = if app.table_wrap {
                    c.image.clone()
                } else {
                    truncate_left(&c.image, image_col_w)
                };
                build_table_row(
                    vec![
                        (c.name.clone(), Style::default()),
                        (c.kind.clone(), Style::default().fg(DIM)),
                        (c.state.clone(), Style::default().fg(st_color)),
                        ((if c.ready { "true" } else { "false" }).into(), Style::default()),
                        (c.restarts.to_string(), Style::default()),
                        (c.ports.clone(), Style::default()),
                        (image_text, Style::default()),
                    ],
                    &col_widths,
                    app.table_wrap,
                )
            })
            .collect();
        let table = Table::new(rows, widths)
            .header(header)
            .block(block)
            .row_highlight_style(
                Style::default()
                    .bg(Color::DarkGray)
                    .add_modifier(Modifier::BOLD),
            );
        let mut state = TableState::default();
        if !cv.containers.is_empty() {
            state.select(Some(cv.selected.min(cv.containers.len() - 1)));
        }
        f.render_stateful_widget(table, area, &mut state);
    }
}

fn render_overview(f: &mut Frame, app: &App, area: Rect) {
    let (clusters_area, issues_area) = if app.overview_fullscreen {
        match app.overview_pane {
            OverviewPane::Clusters => (Some(area), None),
            OverviewPane::Issues => (None, Some(area)),
        }
    } else {
        let top_pct = app.overview_split_pct.clamp(20, 80);
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Percentage(top_pct),
                Constraint::Percentage(100 - top_pct),
            ])
            .split(area);
        (Some(chunks[0]), Some(chunks[1]))
    };

    // Top: Clusters summary table
    if let Some(c_area) = clusters_area {
        let clusters_focused = app.focus == Focus::Main && app.overview_pane == OverviewPane::Clusters;
        let block = Block::default()
            .title(format!(
                " Clusters (wrap:{} | Enter: open, Space: multi-select, e: env, s: scan, o: pane, w: wrap, z: full) ",
                if app.overview_wrap { "on" } else { "off" }
            ))
            .borders(Borders::ALL)
            .border_style(Style::default().fg(if clusters_focused { ACCENT } else { DIM }));

        if app.contexts.is_empty() {
            let msg = if app.kube_errors.is_empty() {
                "No Kubernetes contexts found in ~/.kube/config or $KUBECONFIG.".to_string()
            } else {
                format!("Kubeconfig errors:\n{}", app.kube_errors.join("\n"))
            };
            f.render_widget(Paragraph::new(msg).block(block).wrap(Wrap { trim: true }), c_area);
        } else {
            let header = TuiRow::new(vec![
                Cell::from("Context"),
                Cell::from("Env"),
                Cell::from("Status"),
                Cell::from("Version"),
                Cell::from("Nodes"),
                Cell::from("Pods"),
                Cell::from("Latency"),
                Cell::from("Issues"),
            ])
            .style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD));

            let widths = [
                Constraint::Percentage(24),
                Constraint::Length(7),
                Constraint::Length(13),
                Constraint::Length(12),
                Constraint::Length(8),
                Constraint::Length(7),
                Constraint::Min(10),
                Constraint::Length(8),
            ];
            let col_widths = resolved_col_widths(&widths, c_area.width.saturating_sub(2));
            let contexts = app.overview_contexts();
            let rows: Vec<TuiRow> = contexts
                .iter()
                .map(|c| {
                    let selected = app.selected_contexts.contains(&c.name);
                    let mark = if selected { "[✓] " } else { "[ ] " };
                    let ctx_label = format!("{mark}{}", c.name);
                    let (env_text, env_style) = match app.context_env(&c.name) {
                        Some(e) => (e.tag().to_string(), Style::default().fg(e.color()).add_modifier(Modifier::BOLD)),
                        None => ("-".to_string(), Style::default().fg(DIM)),
                    };
                    let issue_count = app.issues_by_ctx.get(&c.name).map(|v| v.len()).unwrap_or(0);
                    let (issue_text, issue_style) = if issue_count > 0 {
                        (issue_count.to_string(), Style::default().fg(Color::Yellow))
                    } else {
                        ("0".to_string(), Style::default().fg(Color::Green))
                    };

                    let cells = match app.summaries.get(&c.name) {
                        Some(Ok(s)) => vec![
                            (ctx_label, Style::default()),
                            (env_text, env_style),
                            ("Connected".into(), Style::default().fg(Color::Green)),
                            (s.version.clone(), Style::default()),
                            (format!("{}/{}", s.nodes_ready, s.nodes), Style::default()),
                            (s.pods.map(|p| p.to_string()).unwrap_or_else(|| "-".into()), Style::default()),
                            (format!("{} ms", s.latency_ms), Style::default()),
                            (issue_text, issue_style),
                        ],
                        Some(Err(e)) => vec![
                            (ctx_label, Style::default()),
                            (env_text, env_style),
                            ("Error".into(), Style::default().fg(Color::Red)),
                            ("-".into(), Style::default()),
                            ("-".into(), Style::default()),
                            ("-".into(), Style::default()),
                            (if app.overview_wrap { e.clone() } else { truncate(e, 24) }, Style::default().fg(Color::Red)),
                            (issue_text, issue_style),
                        ],
                        None => vec![
                            (ctx_label, Style::default()),
                            (env_text, env_style),
                            ("Connecting...".into(), Style::default().fg(DIM)),
                            ("-".into(), Style::default()),
                            ("-".into(), Style::default()),
                            ("-".into(), Style::default()),
                            ("-".into(), Style::default()),
                            (issue_text, issue_style),
                        ],
                    };
                    build_table_row(cells, &col_widths, app.overview_wrap)
                })
                .collect();

            let mut table_state = TableState::default();
            if !contexts.is_empty() {
                table_state.select(Some(app.overview_cluster_cursor.min(contexts.len() - 1)));
            }
            let table = Table::new(rows, widths)
                .header(header)
                .block(block)
                .row_highlight_style(Style::default().bg(Color::Rgb(30, 41, 59)).add_modifier(Modifier::BOLD));
            f.render_stateful_widget(table, c_area, &mut table_state);
        }
    }

    // Bottom: Needs attention issues
    if let Some(i_area) = issues_area {
        let issues_focused = app.focus == Focus::Main && app.overview_pane == OverviewPane::Issues;
        let issues = app.filtered_issues();
        let issues_block = Block::default()
            .title(format!(
                " Needs Attention ({}) (wrap:{} | o:pane w:wrap z:full Enter:open) ",
                issues.len(),
                if app.overview_wrap { "on" } else { "off" }
            ))
            .borders(Borders::ALL)
            .border_style(Style::default().fg(if issues_focused { ACCENT } else { DIM }));

        if issues.is_empty() {
            let msg = if app.filter_text.trim().is_empty() {
                "No active cluster issues detected."
            } else {
                "No matching cluster issues."
            };
            let p = Paragraph::new(msg)
                .style(Style::default().fg(if app.filter_text.trim().is_empty() { Color::Green } else { DIM }))
                .block(issues_block);
            f.render_widget(p, i_area);
        } else {
            let header = TuiRow::new(vec![
                Cell::from("Sev"),
                Cell::from("Cluster"),
                Cell::from("Kind"),
                Cell::from("Namespace"),
                Cell::from("Name"),
                Cell::from("Since"),
                Cell::from("Reason"),
            ])
            .style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD));

            let inner_w = i_area.width.saturating_sub(2) as usize;
            let fixed_cols = 5 + 13 + 15 + 9 + (inner_w * 36 / 100) + 6;
            let reason_w = inner_w.saturating_sub(fixed_cols).max(18);

            let rows: Vec<TuiRow> = issues
                .iter()
                .map(|ci| {
                    let (sev_str, sev_col) = match ci.issue.severity {
                        Severity::Error => ("ERR", Color::Red),
                        Severity::Warn => ("WARN", Color::Yellow),
                    };
                    let since = ci
                        .issue
                        .since
                        .as_deref()
                        .map(|s| {
                            let age = format_age(s);
                            if age == "-" { age } else { format!("{age} ago") }
                        })
                        .unwrap_or_else(|| "-".into());
                    let (reason_cell, row_h) = if app.overview_wrap {
                        let wrapped = wrap_text_lines(&ci.issue.reason, reason_w);
                        let h = wrapped.len().max(1) as u16;
                        (Cell::from(wrapped.join("\n")), h)
                    } else {
                        (Cell::from(ci.issue.reason.as_str()), 1)
                    };
                    TuiRow::new(vec![
                        Cell::from(sev_str).style(Style::default().fg(sev_col).add_modifier(Modifier::BOLD)),
                        Cell::from(ci.context.as_str()),
                        Cell::from(ci.issue.kind.as_str()),
                        Cell::from(ci.issue.namespace.as_deref().unwrap_or("-")),
                        Cell::from(ci.issue.name.as_str()),
                        Cell::from(since).style(Style::default().fg(DIM)),
                        reason_cell,
                    ])
                    .height(row_h)
                })
                .collect();

            let widths = [
                Constraint::Length(5),
                Constraint::Percentage(16),
                Constraint::Length(13),
                Constraint::Length(15),
                Constraint::Percentage(20),
                Constraint::Length(9),
                Constraint::Min(18),
            ];

            let mut table_state = TableState::default();
            table_state.select(Some(app.overview_issue_cursor.min(issues.len().saturating_sub(1))));
            let table = Table::new(rows, widths)
                .header(header)
                .block(issues_block)
                .row_highlight_style(Style::default().bg(Color::Rgb(30, 41, 59)).add_modifier(Modifier::BOLD));
            f.render_stateful_widget(table, i_area, &mut table_state);
        }
    }
}

fn render_resources(f: &mut Frame, app: &App, area: Rect) {
    let focused = app.focus == Focus::Main;
    let multi = app.selected_contexts.len() > 1;
    let filtered = app.filtered_rows();

    let syncing = app
        .selected_contexts
        .iter()
        .any(|c| !app.synced_ctxs.get(c).copied().unwrap_or(false));
    let sync_tag = if syncing { " [syncing...]" } else { "" };

    let sel_tag = if app.selected_rows.is_empty() {
        String::new()
    } else {
        format!(" [{} selected]", app.selected_rows.len())
    };
    let title = format!(
        " {} ({}){sel_tag} (wrap:{}){} ",
        app.active_kind.plural,
        filtered.len(),
        if app.table_wrap { "on" } else { "off" },
        sync_tag
    );

    let block = Block::default()
        .title(title)
        .borders(Borders::ALL)
        .border_style(Style::default().fg(if focused { ACCENT } else { DIM }));

    if !app.watch_errors.is_empty() && filtered.is_empty() {
        let errs: Vec<String> = app
            .watch_errors
            .iter()
            .map(|(c, e)| format!("{c}: {e}"))
            .collect();
        let p = Paragraph::new(errs.join("\n"))
            .style(Style::default().fg(Color::Red))
            .block(block)
            .wrap(Wrap { trim: true });
        f.render_widget(p, area);
        return;
    }

    let extra_cols = rows::columns(&app.active_kind.group, &app.active_kind.kind);
    let mut headers = Vec::new();
    let mut widths = Vec::new();

    if multi {
        headers.push(Cell::from("Cluster"));
        widths.push(Constraint::Length(18));
    }
    headers.push(Cell::from("Name"));
    widths.push(Constraint::Percentage(26));

    if app.active_kind.namespaced {
        headers.push(Cell::from("Namespace"));
        widths.push(Constraint::Length(16));
    }
    for col in &extra_cols {
        headers.push(Cell::from(*col));
        widths.push(resource_col_width(col));
    }
    let age_header = match app.resource_sort {
        crate::app::ResourceSort::NameAsc => "Age",
        crate::app::ResourceSort::AgeNewestFirst => "Age ↓",
        crate::app::ResourceSort::AgeOldestFirst => "Age ↑",
    };
    headers.push(Cell::from(age_header));
    widths.push(Constraint::Length(7));

    let header_row = TuiRow::new(headers)
        .style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD));

    let col_widths = resolved_col_widths(&widths, area.width.saturating_sub(2));
    let rows: Vec<TuiRow> = filtered
        .iter()
        .map(|tr| {
            let health_color = match tr.row.health {
                Health::Ok => Color::Green,
                Health::Warn => Color::Yellow,
                Health::Error => Color::Red,
                Health::Neutral => Color::Gray,
            };
            let mut cells = Vec::new();
            if multi {
                let env_col = app.context_env(&tr.context)
                    .map(|e| e.color())
                    .unwrap_or(Color::White);
                cells.push((tr.context.clone(), Style::default().fg(env_col)));
            }
            cells.push((tr.row.name.clone(), Style::default().fg(health_color)));
            if app.active_kind.namespaced {
                cells.push((tr.row.namespace.clone().unwrap_or_default(), Style::default()));
            }
            for (idx, val) in tr.row.cells.iter().enumerate() {
                let mut text = val.clone();
                if idx == 2 && app.active_kind.kind == "Pod" {
                    if let Some(lr) = &tr.row.last_restart {
                        text = format!("{val} ({lr})");
                    }
                }
                let style = if idx == 1 && app.active_kind.kind == "Pod" {
                    Style::default().fg(health_color)
                } else {
                    Style::default()
                };
                cells.push((text, style));
            }
            let age = tr
                .row
                .created
                .as_deref()
                .map(format_age)
                .unwrap_or_else(|| "-".into());
            cells.push((age, Style::default().fg(DIM)));
            let row = build_table_row(cells, &col_widths, app.table_wrap);
            if app.selected_rows.contains(&(tr.context.clone(), tr.row.uid.clone())) {
                row.style(Style::default().bg(Color::Rgb(49, 46, 129)))
            } else {
                row
            }
        })
        .collect();

    let mut table_state = TableState::default();
    if !filtered.is_empty() {
        table_state.select(Some(app.table_cursor.min(filtered.len() - 1)));
    }

    let table = Table::new(rows, widths)
        .header(header_row)
        .block(block)
        .row_highlight_style(
            Style::default()
                .bg(Color::Rgb(30, 41, 59))
                .add_modifier(Modifier::BOLD),
        );
    f.render_stateful_widget(table, area, &mut table_state);
}

fn render_footer(f: &mut Frame, app: &App, area: Rect) {
    if let Some((msg, is_err, at)) = &app.toast {
        if at.elapsed().as_secs() < 5 {
            let color = if *is_err { Color::Red } else { Color::Green };
            let p = Paragraph::new(Line::from(vec![
                Span::styled(
                    if *is_err { " ERROR: " } else { " OK: " },
                    Style::default().fg(color).add_modifier(Modifier::BOLD),
                ),
                Span::styled(msg.as_str(), Style::default().fg(Color::White)),
            ]))
            .block(Block::default().borders(Borders::TOP).border_style(Style::default().fg(DIM)));
            f.render_widget(p, area);
            return;
        }
    }

    let keys = match app.screen {
        Screen::Overview => "0 Overview  1-9 Cluster  / Filter  w Wrap  z Full  J/K Move  e Env  u Usage  Tab Sidebar  o Pane  Enter Open  Space Multi  s Scan  : Palette  ? Help  q Quit",
        Screen::Resources => {
            if matches!(
                app.active_kind.kind.as_str(),
                "Deployment" | "StatefulSet" | "DaemonSet" | "Job" | "CronJob"
            ) {
                ":/Ctrl+K Palette  / Filter  n Namespace  [/] Kind  Enter/→ Pods  y YAML  c Containers  l Logs  s Shell  X Debug  F Forward  ? Help  q Quit"
            } else if app.active_kind.kind == "Pod" {
                ":/Ctrl+K Palette  / Filter  n Namespace  [/] Kind  Enter/c Containers  y YAML  d Describe  l Logs  s Shell  X Debug  F Forward  D/Del Delete  ? Help  q Quit"
            } else if app.active_kind.kind == "Node" {
                ":/Ctrl+K Palette  / Filter  u Usage  [/] Kind  Enter/y YAML  d Describe  c Cordon  s SSH  X Debug  D/Del Delete  ? Help  q Quit"
            } else {
                ":/Ctrl+K Palette  / Filter  u Usage  A Age-sort  n Namespace  [/] Kind  Enter/y YAML  d Describe  D/Del Delete  ? Help  q Quit"
            }
        }
        Screen::Utilization => "/ Filter  o Switch Pane  c Sort CPU  m Sort Memory  s SSH (Node)  w Wrap  r Refresh  j/k Scroll  Enter Open Pod  0/Esc Overview  ? Help  q Quit",
        Screen::Containers => "j/k Select  l/Enter Logs  s Shell  d/X Debug  F Forward  w Wrap  r Refresh  Esc Back  ? Help  q Quit",
    };

    let p = Paragraph::new(Line::from(Span::styled(keys, Style::default().fg(DIM))))
        .block(Block::default().borders(Borders::TOP).border_style(Style::default().fg(DIM)));
    f.render_widget(p, area);
}

fn render_modal(f: &mut Frame, app: &App) {
    match &app.modal {
        Modal::None => {}
        Modal::Help {
            scroll,
            filter_active,
            filter_text,
        } => {
            let area = centered_rect(76, 85, f.area());
            f.render_widget(Clear, area);
            let entries = [
                "  0            Go to Multi-Cluster Overview",
                "  1..9         Jump to Cluster N",
                "  J / K / S-↑↓ Move cluster down / up (Sidebar or Overview, saved)",
                "  e (Overview) Change cluster environment classification",
                "  Tab / h / l  Switch focus between Sidebar and Main",
                "  b            Toggle Sidebar",
                "  u            Resource utilization view (Node & Pod CPU/Memory, 10s auto-refresh)",
                "  Space / m    Toggle cluster in Multi-Cluster view",
                "  : / Ctrl+K   Command Palette (kinds, clusters, :events, :resize, :trigger, actions)",
                "  [ / ]        Previous / Next built-in resource kind",
                "  n            Pick Namespace",
                "  /            Filter table (supports status:bad, status:error, status:warn)",
                "  w            Toggle word wrap in tables (Overview, Resources, Containers, Utilization)",
                "  A (Shift+A)  Sort by Age (newest first / oldest first / name)",
                "  j / k / ↑ /↓ Navigate rows (g/G top/bottom, PgUp/PgDn)",
                "  Shift+↑ / ↓  Select multiple rows in table (for bulk delete / restart)",
                "  Enter        Containers (Pod) / Controlled Pods (Deploy, Sts, Ds, Job, CronJob) / YAML (others)",
                "  y            View YAML (/ or Ctrl+F: search, n/N: next/prev, m: managedFields, x/i: decode/interpret, c: copy, z: full)",
                "  H (Shift+H)  Revision history & diff (Deployment, StatefulSet, DaemonSet)",
                "  d            Describe selected resource (/ or Ctrl+F: search, n/N: next/prev, c: copy, z: full)",
                "  e            Resource Events (/: filter, s/Ctrl+F: search, w: wrap, c: copy, z: full; :events for Cluster Events)",
                "  x / i        Decode Secret data / Interpret certs, JSON, JWT",
                "  c (in YAML)  Copy displayed YAML/decoded/interpreted content",
                "  z (in YAML/Logs/Describe/Events) Toggle borderless fullscreen view for clean selection",
                "  E            Edit YAML in $EDITOR (diff-patched on save; Pod resources use /resize)",
                "  l            Pod/Workload Logs (/: filter, s/Ctrl+F: search, n/N: next/prev, f: follow, t: ts, w: wrap, c: container)",
                "  c / C        Containers view (Pod, Deployment, StatefulSet -> l: logs, s: shell, e: resize, d/X: debug)",
                "  s            Shell (kubectl exec -it on Pod/Workload; SSH on Node) / Overview: full scan",
                "  X (Shift+X)  Debug container (kubectl debug on Pod, Node, Deployment, StatefulSet)",
                "  F (Shift+F)  Port-forward (Pod, Service, Deployment, StatefulSet)",
                "  p / →        Navigate to controlled Pods (Deploy, Sts, Ds, Job; → for CronJob)",
                "  r            Rollout Restart (Deploy/Sts/Ds/Rollout/…)  |  Resize Pod resources (Pod)",
                "  t            Trigger CronJob manually (create Job from jobTemplate)",
                "  S            Scale replicas (Deployment/StatefulSet/ReplicaSet)",
                "  c / p        Node Cordon/Uncordon  |  CronJob Suspend/Resume",
                "  D / Del      Delete resource (PROD requires typing name)",
                "  R / F5       Reload kubeconfig & refresh credentials",
                "  Ctrl+Z       Suspend TUI (fg to resume)",
                "  q / Ctrl+C   Quit",
            ];
            let fq = filter_text.trim().to_lowercase();
            let lines: Vec<Line> = if fq.is_empty() {
                let mut out = vec![
                    Line::from(Span::styled("Steerglass TUI Shortcuts", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD))),
                    Line::from(""),
                ];
                out.extend(entries.iter().map(|s| Line::from(*s)));
                out
            } else {
                entries
                    .iter()
                    .filter(|s| s.to_lowercase().contains(&fq))
                    .map(|s| highlight_log_match(s, &fq, Color::Cyan))
                    .collect()
            };
            let block = Block::default()
                .title(" Help (/ search, ↑/↓/j/k scroll, Esc to close) ")
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            let show_filter = *filter_active || !filter_text.is_empty();
            if show_filter {
                let inner = block.inner(area);
                f.render_widget(block, area);
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([Constraint::Length(1), Constraint::Min(1)])
                    .split(inner);
                let mut spans = vec![
                    Span::styled(" Search: ", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
                    Span::styled(filter_text.clone(), Style::default().fg(Color::Yellow)),
                ];
                if *filter_active {
                    spans.push(Span::styled("▌", Style::default().fg(Color::Yellow)));
                }
                spans.push(Span::styled(
                    format!("  ({} matches)", lines.len()),
                    Style::default().fg(DIM),
                ));
                f.render_widget(Paragraph::new(Line::from(spans)), chunks[0]);
                let inner_h = chunks[1].height as usize;
                let max_scroll = lines.len().saturating_sub(inner_h);
                let offset = (*scroll).min(max_scroll);
                f.render_widget(Paragraph::new(lines).scroll((offset as u16, 0)), chunks[1]);
            } else {
                let inner_h = area.height.saturating_sub(2) as usize;
                let max_scroll = lines.len().saturating_sub(inner_h);
                let offset = (*scroll).min(max_scroll);
                let p = Paragraph::new(lines).scroll((offset as u16, 0)).block(block);
                f.render_widget(p, area);
            }
        }
        Modal::CommandPalette { query, selected } => {
            let area = centered_rect(60, 60, f.area());
            f.render_widget(Clear, area);
            let block = Block::default()
                .title(" Command Palette (Enter to select, Esc to close) ")
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            let inner = block.inner(area);
            f.render_widget(block, area);

            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(2), Constraint::Min(1)])
                .split(inner);

            f.render_widget(
                Paragraph::new(Line::from(vec![
                    Span::styled("> ", Style::default().fg(ACCENT)),
                    Span::raw(query.as_str()),
                    Span::styled("▌", Style::default().fg(ACCENT)),
                ])),
                chunks[0],
            );

            let items: Vec<ListItem> = app
                .palette_items(query)
                .into_iter()
                .map(|i| ListItem::new(i.label()))
                .collect();
            let mut state = ListState::default();
            if !items.is_empty() {
                state.select(Some((*selected).min(items.len() - 1)));
            }
            let list = List::new(items)
                .highlight_style(Style::default().bg(Color::Rgb(30, 41, 59)).fg(ACCENT).add_modifier(Modifier::BOLD));
            f.render_stateful_widget(list, chunks[1], &mut state);
        }
        Modal::NamespacePicker { query, selected } => {
            let area = centered_rect(50, 55, f.area());
            f.render_widget(Clear, area);
            let block = Block::default()
                .title(" Namespace (Enter to select, Esc to close) ")
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            let inner = block.inner(area);
            f.render_widget(block, area);

            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(2), Constraint::Min(1)])
                .split(inner);

            f.render_widget(
                Paragraph::new(Line::from(vec![
                    Span::styled("ns> ", Style::default().fg(ACCENT)),
                    Span::raw(query.as_str()),
                    Span::styled("▌", Style::default().fg(ACCENT)),
                ])),
                chunks[0],
            );

            let items: Vec<ListItem> = app
                .filtered_namespaces(query)
                .into_iter()
                .map(|ns| ListItem::new(ns.unwrap_or_else(|| "All Namespaces".into())))
                .collect();
            let mut state = ListState::default();
            if !items.is_empty() {
                state.select(Some((*selected).min(items.len() - 1)));
            }
            let list = List::new(items)
                .highlight_style(Style::default().bg(Color::Rgb(30, 41, 59)).fg(ACCENT).add_modifier(Modifier::BOLD));
            f.render_stateful_widget(list, chunks[1], &mut state);
        }
        Modal::DescribeViewer {
            context,
            kind,
            name,
            lines,
            fullscreen,
            wrap,
            scroll,
            search_active,
            search_text,
            search_match,
            loading,
            error,
            ..
        } => {
            let title = format!(
                " Describe: {context} / {} / {name} (wrap:{} | / search, n/N, j/k scroll, w wrap, c copy, z full, Esc close) ",
                kind.kind,
                if *wrap { "on" } else { "off" },
            );
            let sq = search_text.trim().to_lowercase();
            let render_describe_lines = |height: usize| -> Vec<Line<'_>> {
                lines
                    .iter()
                    .enumerate()
                    .skip(*scroll)
                    .take(height)
                    .map(|(idx, l)| {
                        if !sq.is_empty() {
                            let bg = if *search_match == Some(idx) {
                                Color::LightCyan
                            } else {
                                Color::Cyan
                            };
                            highlight_log_match(l, &sq, bg)
                        } else {
                            color_describe_line(l)
                        }
                    })
                    .collect()
            };
            let show_search = *search_active || !search_text.is_empty();
            if *fullscreen {
                let area = f.area();
                f.render_widget(Clear, area);
                let constraints = if show_search {
                    vec![Constraint::Length(1), Constraint::Length(1), Constraint::Min(1)]
                } else {
                    vec![Constraint::Length(1), Constraint::Min(1)]
                };
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints(constraints)
                    .split(area);
                f.render_widget(
                    Paragraph::new(Line::from(Span::styled(
                        title,
                        Style::default().fg(Color::Black).bg(ACCENT).add_modifier(Modifier::BOLD),
                    ))),
                    chunks[0],
                );
                let body_area = if show_search {
                    f.render_widget(
                        Paragraph::new(build_viewer_search_line(search_text, *search_active, *search_match)),
                        chunks[1],
                    );
                    chunks[2]
                } else {
                    chunks[1]
                };
                if *loading {
                    f.render_widget(Paragraph::new("Running kubectl describe..."), body_area);
                } else if let Some(err) = error {
                    f.render_widget(
                        Paragraph::new(err.as_str())
                            .style(Style::default().fg(Color::Red))
                            .wrap(Wrap { trim: false }),
                        body_area,
                    );
                } else {
                    let inner_h = body_area.height as usize;
                    let mut p = Paragraph::new(render_describe_lines(inner_h));
                    if *wrap {
                        p = p.wrap(Wrap { trim: false });
                    }
                    f.render_widget(p, body_area);
                }
            } else {
                let area = centered_rect(88, 86, f.area());
                f.render_widget(Clear, area);
                let block = Block::default()
                    .title(title)
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(ACCENT));

                if *loading {
                    f.render_widget(Paragraph::new("Running kubectl describe...").block(block), area);
                } else if let Some(err) = error {
                    f.render_widget(
                        Paragraph::new(err.as_str())
                            .style(Style::default().fg(Color::Red))
                            .block(block)
                            .wrap(Wrap { trim: false }),
                        area,
                    );
                } else if show_search {
                    let inner = block.inner(area);
                    f.render_widget(block, area);
                    let chunks = Layout::default()
                        .direction(Direction::Vertical)
                        .constraints([Constraint::Length(1), Constraint::Min(1)])
                        .split(inner);
                    f.render_widget(
                        Paragraph::new(build_viewer_search_line(search_text, *search_active, *search_match)),
                        chunks[0],
                    );
                    let inner_h = chunks[1].height as usize;
                    let mut p = Paragraph::new(render_describe_lines(inner_h));
                    if *wrap {
                        p = p.wrap(Wrap { trim: false });
                    }
                    f.render_widget(p, chunks[1]);
                } else {
                    let inner_h = area.height.saturating_sub(2) as usize;
                    let mut p = Paragraph::new(render_describe_lines(inner_h)).block(block);
                    if *wrap {
                        p = p.wrap(Wrap { trim: false });
                    }
                    f.render_widget(p, area);
                }
            }
        }
        Modal::EventsViewer {
            target,
            lines,
            fullscreen,
            wrap,
            scroll,
            filter_active,
            filter_text,
            search_active,
            search_text,
            search_match,
            loading,
            error,
            ..
        } => {
            let scope = match target {
                EventsTarget::Resource { context, kind, name, .. } => {
                    format!("Events: {context} / {} / {name}", kind.kind)
                }
                EventsTarget::Cluster { contexts, namespace } => {
                    let ctx_label = if contexts.len() == 1 {
                        contexts[0].clone()
                    } else {
                        format!("{} clusters", contexts.len())
                    };
                    let ns_label = namespace.as_deref().unwrap_or("All Namespaces");
                    format!("Cluster Events: {ctx_label} / {ns_label}")
                }
            };
            let title = format!(
                " {scope} (wrap:{} | /:filter s:search n/N r:refresh w:wrap c:copy z:full Esc:close) ",
                if *wrap { "on" } else { "off" },
            );
            let fq = filter_text.trim().to_lowercase();
            let sq = search_text.trim().to_lowercase();
            let filtered: Vec<(usize, &String)> = lines
                .iter()
                .filter(|l| fq.is_empty() || l.to_lowercase().contains(&fq))
                .enumerate()
                .collect();
            let render_event_lines = |height: usize| -> Vec<Line<'_>> {
                filtered
                    .iter()
                    .skip(*scroll)
                    .take(height)
                    .map(|(idx, l)| {
                        if !sq.is_empty() {
                            let bg = if *search_match == Some(*idx) {
                                Color::LightCyan
                            } else {
                                Color::Cyan
                            };
                            highlight_log_match(l, &sq, bg)
                        } else if l.contains("  Warning  ") {
                            Line::from(Span::styled(l.as_str(), Style::default().fg(Color::Yellow)))
                        } else {
                            Line::from(l.as_str())
                        }
                    })
                    .collect()
            };
            let show_bar = *filter_active || !filter_text.is_empty() || *search_active || !search_text.is_empty();
            let build_bar = || -> Line<'static> {
                let mut spans = Vec::new();
                if *filter_active || !filter_text.is_empty() {
                    spans.push(Span::styled(" Filter: ", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)));
                    spans.push(Span::styled(filter_text.clone(), Style::default().fg(Color::Yellow)));
                    if *filter_active {
                        spans.push(Span::styled("▌", Style::default().fg(Color::Yellow)));
                    }
                    spans.push(Span::styled(
                        format!("  ({}/{})", filtered.len(), lines.len()),
                        Style::default().fg(DIM),
                    ));
                }
                if *search_active || !search_text.is_empty() {
                    if !spans.is_empty() {
                        spans.push(Span::raw("   "));
                    }
                    spans.extend(build_viewer_search_line(search_text, *search_active, *search_match).spans);
                }
                Line::from(spans)
            };
            if *fullscreen {
                let area = f.area();
                f.render_widget(Clear, area);
                let constraints = if show_bar {
                    vec![Constraint::Length(1), Constraint::Length(1), Constraint::Min(1)]
                } else {
                    vec![Constraint::Length(1), Constraint::Min(1)]
                };
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints(constraints)
                    .split(area);
                f.render_widget(
                    Paragraph::new(Line::from(Span::styled(
                        title,
                        Style::default().fg(Color::Black).bg(ACCENT).add_modifier(Modifier::BOLD),
                    ))),
                    chunks[0],
                );
                let body_area = if show_bar {
                    f.render_widget(Paragraph::new(build_bar()), chunks[1]);
                    chunks[2]
                } else {
                    chunks[1]
                };
                if *loading {
                    f.render_widget(Paragraph::new("Loading events..."), body_area);
                } else if let Some(err) = error {
                    f.render_widget(
                        Paragraph::new(err.as_str())
                            .style(Style::default().fg(Color::Red))
                            .wrap(Wrap { trim: false }),
                        body_area,
                    );
                } else {
                    let inner_h = body_area.height as usize;
                    let mut p = Paragraph::new(render_event_lines(inner_h));
                    if *wrap {
                        p = p.wrap(Wrap { trim: false });
                    }
                    f.render_widget(p, body_area);
                }
            } else {
                let area = centered_rect(88, 86, f.area());
                f.render_widget(Clear, area);
                let block = Block::default()
                    .title(title)
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(ACCENT));

                if *loading {
                    f.render_widget(Paragraph::new("Loading events...").block(block), area);
                } else if let Some(err) = error {
                    f.render_widget(
                        Paragraph::new(err.as_str())
                            .style(Style::default().fg(Color::Red))
                            .block(block)
                            .wrap(Wrap { trim: false }),
                        area,
                    );
                } else if show_bar {
                    let inner = block.inner(area);
                    f.render_widget(block, area);
                    let chunks = Layout::default()
                        .direction(Direction::Vertical)
                        .constraints([Constraint::Length(1), Constraint::Min(1)])
                        .split(inner);
                    f.render_widget(Paragraph::new(build_bar()), chunks[0]);
                    let inner_h = chunks[1].height as usize;
                    let mut p = Paragraph::new(render_event_lines(inner_h));
                    if *wrap {
                        p = p.wrap(Wrap { trim: false });
                    }
                    f.render_widget(p, chunks[1]);
                } else {
                    let inner_h = area.height.saturating_sub(2) as usize;
                    let mut p = Paragraph::new(render_event_lines(inner_h)).block(block);
                    if *wrap {
                        p = p.wrap(Wrap { trim: false });
                    }
                    f.render_widget(p, area);
                }
            }
        }
        Modal::YamlViewer {
            context,
            kind,
            name,
            lines,
            mode,
            fullscreen,
            scroll,
            search_active,
            search_text,
            search_match,
            loading,
            error,
            ..
        } => {
            let mode_tag = match mode {
                YamlViewMode::Raw => "",
                YamlViewMode::Decoded => " [DECODED]",
                YamlViewMode::Interpreted => " [INTERPRETED]",
                YamlViewMode::ManagedFields => " [MANAGED FIELDS]",
            };
            let title = format!(
                " YAML: {context} / {} / {name}{mode_tag} (/ search, n/N, m history, j/k scroll, x decode, i interpret, c copy, z full, E $EDITOR, Esc close) ",
                kind.kind
            );

            let sq = search_text.trim().to_lowercase();
            let render_yaml_lines = |height: usize| -> Vec<Line<'_>> {
                lines
                    .iter()
                    .enumerate()
                    .skip(*scroll)
                    .take(height)
                    .map(|(idx, l)| {
                        if !sq.is_empty() {
                            let bg = if *search_match == Some(idx) {
                                Color::LightCyan
                            } else {
                                Color::Cyan
                            };
                            highlight_log_match(l, &sq, bg)
                        } else {
                            color_yaml_line(l)
                        }
                    })
                    .collect()
            };
            let show_search = *search_active || !search_text.is_empty();

            if *fullscreen {
                let area = f.area();
                f.render_widget(Clear, area);
                let constraints = if show_search {
                    vec![Constraint::Length(1), Constraint::Length(1), Constraint::Min(1)]
                } else {
                    vec![Constraint::Length(1), Constraint::Min(1)]
                };
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints(constraints)
                    .split(area);
                f.render_widget(
                    Paragraph::new(Line::from(Span::styled(
                        title,
                        Style::default().fg(Color::Black).bg(ACCENT).add_modifier(Modifier::BOLD),
                    ))),
                    chunks[0],
                );
                let body_area = if show_search {
                    f.render_widget(
                        Paragraph::new(build_viewer_search_line(search_text, *search_active, *search_match)),
                        chunks[1],
                    );
                    chunks[2]
                } else {
                    chunks[1]
                };
                if *loading {
                    f.render_widget(Paragraph::new("Loading YAML..."), body_area);
                } else if let Some(err) = error {
                    f.render_widget(
                        Paragraph::new(err.as_str())
                            .style(Style::default().fg(Color::Red))
                            .wrap(Wrap { trim: false }),
                        body_area,
                    );
                } else {
                    let inner_h = body_area.height as usize;
                    f.render_widget(Paragraph::new(render_yaml_lines(inner_h)), body_area);
                }
            } else {
                let area = centered_rect(88, 86, f.area());
                f.render_widget(Clear, area);
                let block = Block::default()
                    .title(title)
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(ACCENT));

                if *loading {
                    f.render_widget(Paragraph::new("Loading YAML...").block(block), area);
                } else if let Some(err) = error {
                    f.render_widget(
                        Paragraph::new(err.as_str())
                            .style(Style::default().fg(Color::Red))
                            .block(block)
                            .wrap(Wrap { trim: false }),
                        area,
                    );
                } else if show_search {
                    let inner = block.inner(area);
                    f.render_widget(block, area);
                    let chunks = Layout::default()
                        .direction(Direction::Vertical)
                        .constraints([Constraint::Length(1), Constraint::Min(1)])
                        .split(inner);
                    f.render_widget(
                        Paragraph::new(build_viewer_search_line(search_text, *search_active, *search_match)),
                        chunks[0],
                    );
                    let inner_h = chunks[1].height as usize;
                    f.render_widget(Paragraph::new(render_yaml_lines(inner_h)), chunks[1]);
                } else {
                    let inner_h = area.height.saturating_sub(2) as usize;
                    f.render_widget(Paragraph::new(render_yaml_lines(inner_h)).block(block), area);
                }
            }
        }
        Modal::LogsViewer {
            context,
            pod,
            container,
            containers,
            lines,
            fullscreen,
            scroll,
            follow,
            timestamps,
            wrap,
            filter_active,
            filter_text,
            search_active,
            search_text,
            search_match,
            container_picker,
            error,
            ..
        } => {
            let c_name = container.as_deref().unwrap_or("default");
            let c_label = if containers.len() > 1 {
                let idx = container
                    .as_ref()
                    .and_then(|c| containers.iter().position(|x| x == c))
                    .map(|i| i + 1)
                    .unwrap_or(1);
                format!("{c_name} {idx}/{}", containers.len())
            } else {
                c_name.to_string()
            };
            let title = format!(
                " Logs: {context} / {pod} [{c_label}] (follow:{} ts:{} wrap:{} | /:filter s:search f:follow t:ts w:wrap c:container z:full Esc:close) ",
                if *follow { "ON" } else { "OFF" },
                if *timestamps { "ON" } else { "OFF" },
                if *wrap { "ON" } else { "OFF" }
            );
            let show_filter = *filter_active || !filter_text.is_empty();
            let show_search = *search_active || !search_text.is_empty();
            let show_bar = show_filter || show_search;
            let bar_spans = || -> Vec<Span<'_>> {
                let mut spans = Vec::new();
                if show_filter {
                    spans.push(Span::styled(" /", Style::default().fg(DIM)));
                    spans.push(Span::styled(filter_text.as_str(), Style::default().fg(Color::Green)));
                    if *filter_active {
                        spans.push(Span::styled("▌", Style::default().fg(Color::Green)));
                    }
                }
                if show_filter && show_search {
                    spans.push(Span::styled("  │ ", Style::default().fg(DIM)));
                }
                if show_search {
                    spans.push(Span::styled(" Search: ", Style::default().fg(DIM)));
                    spans.push(Span::styled(search_text.as_str(), Style::default().fg(Color::Cyan)));
                    if *search_active {
                        spans.push(Span::styled("▌", Style::default().fg(Color::Cyan)));
                    } else {
                        spans.push(Span::styled(" (n/N)", Style::default().fg(DIM)));
                    }
                }
                spans.push(Span::raw(" "));
                spans
            };
            if *fullscreen {
                let area = f.area();
                f.render_widget(Clear, area);
                let chunks = if show_bar {
                    Layout::default()
                        .direction(Direction::Vertical)
                        .constraints([Constraint::Length(1), Constraint::Length(1), Constraint::Min(1)])
                        .split(area)
                } else {
                    Layout::default()
                        .direction(Direction::Vertical)
                        .constraints([Constraint::Length(1), Constraint::Min(1)])
                        .split(area)
                };
                f.render_widget(
                    Paragraph::new(Line::from(Span::styled(
                        title,
                        Style::default().fg(Color::Black).bg(ACCENT).add_modifier(Modifier::BOLD),
                    ))),
                    chunks[0],
                );
                let body_area = if show_bar {
                    f.render_widget(Paragraph::new(Line::from(bar_spans())), chunks[1]);
                    chunks[2]
                } else {
                    chunks[1]
                };
                if let Some(err) = error {
                    f.render_widget(
                        Paragraph::new(err.as_str())
                            .style(Style::default().fg(Color::Red))
                            .wrap(Wrap { trim: false }),
                        body_area,
                    );
                } else {
                    render_logs_body(f, body_area, None, lines, *scroll, *follow, *wrap, filter_text, search_text, *search_match);
                }
            } else {
                let area = centered_rect(90, 86, f.area());
                f.render_widget(Clear, area);
                let mut block = Block::default()
                    .title(title)
                    .borders(Borders::ALL)
                    .border_style(Style::default().fg(ACCENT));
                if show_bar {
                    block = block.title_bottom(Line::from(bar_spans()));
                }

                if let Some(err) = error {
                    f.render_widget(
                        Paragraph::new(err.as_str())
                            .style(Style::default().fg(Color::Red))
                            .block(block)
                            .wrap(Wrap { trim: false }),
                        area,
                    );
                } else {
                    render_logs_body(f, area, Some(block), lines, *scroll, *follow, *wrap, filter_text, search_text, *search_match);
                }
            }
            if let Some(sel) = container_picker {
                let height = (containers.len() as u16 + 2).min(f.area().height.saturating_sub(4)).max(4);
                let width = 48u16.min(f.area().width.saturating_sub(4)).max(20);
                let popup = Rect {
                    x: f.area().x + f.area().width.saturating_sub(width) / 2,
                    y: f.area().y + f.area().height.saturating_sub(height) / 2,
                    width,
                    height,
                };
                f.render_widget(Clear, popup);
                let items: Vec<ListItem> = containers
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        let active = container.as_deref() == Some(c.as_str());
                        let num = if i < 9 { format!("{} ", i + 1) } else { "  ".into() };
                        let suffix = if active { " (active)" } else { "" };
                        let style = if i == *sel {
                            Style::default().fg(Color::Black).bg(ACCENT).add_modifier(Modifier::BOLD)
                        } else if active {
                            Style::default().fg(ACCENT)
                        } else {
                            Style::default()
                        };
                        ListItem::new(Line::from(Span::styled(format!(" {num}{c}{suffix}"), style)))
                    })
                    .collect();
                let list = List::new(items).block(
                    Block::default()
                        .title(" Select Container (↑/↓, 1-9, Enter, Esc) ")
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(ACCENT)),
                );
                f.render_widget(list, popup);
            }
        }
        Modal::Confirm { kind, typed } => {
            let area = centered_rect(56, 30, f.area());
            f.render_widget(Clear, area);
            let (title, body, border) = match kind {
                ConfirmKind::Delete {
                    context,
                    kind,
                    name,
                    is_prod: true,
                    ..
                } => (
                    " PRODUCTION DELETE ",
                    vec![
                        Line::from(Span::styled(
                            format!("Cluster '{context}' is PRODUCTION!"),
                            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                        )),
                        Line::from(format!("Delete {} '{name}'?", kind.kind)),
                        Line::from(""),
                        Line::from(format!("Type '{name}' and press Enter to confirm:")),
                        Line::from(Span::styled(
                            format!("> {typed}▌"),
                            Style::default().fg(Color::Yellow),
                        )),
                    ],
                    Color::Red,
                ),
                ConfirmKind::Delete {
                    context,
                    kind,
                    name,
                    is_prod: false,
                    ..
                } => (
                    " Confirm Delete ",
                    vec![
                        Line::from(format!("Delete {} '{name}' in '{context}'?", kind.kind)),
                        Line::from(""),
                        Line::from("Press 'y' or Enter to confirm, Esc to cancel."),
                    ],
                    Color::Yellow,
                ),
                ConfirmKind::DeleteMany { items, is_prod: true } => {
                    let plural = items.first().map(|i| i.kind.plural.as_str()).unwrap_or("resources");
                    (
                        " PRODUCTION DELETE ",
                        vec![
                            Line::from(Span::styled(
                                "Selection includes PRODUCTION resources!",
                                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                            )),
                            Line::from(format!("Delete {} {plural}?", items.len())),
                            Line::from(""),
                            Line::from("Type 'DELETE' and press Enter to confirm:"),
                            Line::from(Span::styled(
                                format!("> {typed}▌"),
                                Style::default().fg(Color::Yellow),
                            )),
                        ],
                        Color::Red,
                    )
                }
                ConfirmKind::DeleteMany { items, is_prod: false } => {
                    let plural = items.first().map(|i| i.kind.plural.as_str()).unwrap_or("resources");
                    (
                        " Confirm Bulk Delete ",
                        vec![
                            Line::from(format!("Delete {} {plural}?", items.len())),
                            Line::from(""),
                            Line::from("Press 'y' or Enter to confirm, Esc to cancel."),
                        ],
                        Color::Yellow,
                    )
                }
                ConfirmKind::Restart {
                    context,
                    kind,
                    name,
                    ..
                } => (
                    " Confirm Rollout Restart ",
                    vec![
                        Line::from(format!("Restart {} '{name}' in '{context}'?", kind.kind)),
                        Line::from(""),
                        Line::from("Press 'y' or Enter to confirm, Esc to cancel."),
                    ],
                    ACCENT,
                ),
                ConfirmKind::RestartMany { items } => {
                    let plural = items.first().map(|i| i.kind.plural.as_str()).unwrap_or("resources");
                    (
                        " Confirm Bulk Rollout Restart ",
                        vec![
                            Line::from(format!("Restart {} {plural}?", items.len())),
                            Line::from(""),
                            Line::from("Press 'y' or Enter to confirm, Esc to cancel."),
                        ],
                        ACCENT,
                    )
                }
                ConfirmKind::Cordon {
                    context,
                    name,
                    cordon,
                } => {
                    let verb = if *cordon { "Cordon" } else { "Uncordon" };
                    (
                        " Confirm Node Action ",
                        vec![
                            Line::from(format!("{verb} node '{name}' in '{context}'?")),
                            Line::from(""),
                            Line::from("Press 'y' or Enter to confirm, Esc to cancel."),
                        ],
                        ACCENT,
                    )
                }
                ConfirmKind::SuspendCronJob {
                    context,
                    name,
                    suspend,
                    ..
                } => {
                    let verb = if *suspend { "Suspend" } else { "Resume" };
                    (
                        " Confirm CronJob Action ",
                        vec![
                            Line::from(format!("{verb} CronJob '{name}' in '{context}'?")),
                            Line::from(""),
                            Line::from("Press 'y' or Enter to confirm, Esc to cancel."),
                        ],
                        ACCENT,
                    )
                }
                ConfirmKind::TriggerCronJob {
                    context,
                    namespace,
                    name,
                } => (
                    " Confirm Trigger CronJob ",
                    vec![
                        Line::from(format!("Trigger CronJob '{namespace}/{name}' in '{context}'?")),
                        Line::from(Span::styled("Creates a manual Job from its jobTemplate.", Style::default().fg(DIM))),
                        Line::from(""),
                        Line::from("Press 'y' or Enter to confirm, Esc to cancel."),
                    ],
                    ACCENT,
                ),
            };
            let p = Paragraph::new(body)
                .block(Block::default().title(title).borders(Borders::ALL).border_style(Style::default().fg(border)))
                .wrap(Wrap { trim: true });
            f.render_widget(p, area);
        }
        Modal::ScalePrompt {
            context,
            kind,
            name,
            input,
            ..
        } => {
            let area = centered_rect(48, 25, f.area());
            f.render_widget(Clear, area);
            let lines = vec![
                Line::from(format!("Scale {} '{name}' in '{context}'", kind.kind)),
                Line::from(""),
                Line::from(vec![
                    Span::raw("Replicas: "),
                    Span::styled(format!("{input}▌"), Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
                ]),
                Line::from(""),
                Line::from(Span::styled("Enter to apply, Esc to cancel", Style::default().fg(DIM))),
            ];
            let p = Paragraph::new(lines)
                .block(Block::default().title(" Scale ").borders(Borders::ALL).border_style(Style::default().fg(ACCENT)));
            f.render_widget(p, area);
        }
        Modal::ResizePrompt {
            context,
            namespace,
            pod,
            containers,
            selected_container,
            active_field,
            loading,
            ..
        } => {
            let area = centered_rect(58, 36, f.area());
            f.render_widget(Clear, area);
            let block = Block::default()
                .title(format!(" Resize Pod Resources: {context} / {namespace} / {pod} "))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            if *loading {
                f.render_widget(Paragraph::new(" Loading container resources...").block(block), area);
            } else if let Some(c) = containers.get(*selected_container) {
                let container_hint = if containers.len() > 1 {
                    format!(" ({}/{}, ←/→ switch)", *selected_container + 1, containers.len())
                } else {
                    String::new()
                };
                let field_line = |idx: usize, label: &str, val: &str| {
                    let active = *active_field == idx;
                    let prefix = if active { "> " } else { "  " };
                    let text = if active { format!("{val}▌") } else { val.to_string() };
                    let style = if active {
                        Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)
                    } else {
                        Style::default()
                    };
                    Line::from(vec![
                        Span::styled(format!("{prefix}{label:<16}"), style),
                        Span::styled(text, style),
                    ])
                };
                let lines = vec![
                    Line::from(vec![
                        Span::raw(" Container: "),
                        Span::styled(c.name.clone(), Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
                        Span::styled(container_hint, Style::default().fg(DIM)),
                    ]),
                    Line::from(""),
                    field_line(0, "CPU Request:", &c.cpu_req),
                    field_line(1, "Memory Request:", &c.mem_req),
                    field_line(2, "CPU Limit:", &c.cpu_lim),
                    field_line(3, "Memory Limit:", &c.mem_lim),
                    Line::from(""),
                    Line::from(Span::styled(
                        " ↑/↓/Tab Field  Enter Apply (/resize)  Esc Cancel",
                        Style::default().fg(DIM),
                    )),
                ];
                f.render_widget(Paragraph::new(lines).block(block), area);
            }
        }
        Modal::ContainerPicker {
            pod,
            purpose,
            containers,
            selected,
            loading,
            ..
        } => {
            let what = match purpose {
                ContainerPurpose::Logs => "Logs",
                ContainerPurpose::Shell => "Shell",
            };
            let height = if *loading {
                5
            } else {
                (containers.len() as u16 + 2).min(f.area().height.saturating_sub(4)).max(5)
            };
            let width = 56u16.min(f.area().width.saturating_sub(4)).max(24);
            let area = Rect {
                x: f.area().x + f.area().width.saturating_sub(width) / 2,
                y: f.area().y + f.area().height.saturating_sub(height) / 2,
                width,
                height,
            };
            f.render_widget(Clear, area);
            let block = Block::default()
                .title(format!(" Select Container for {what}: {pod} (↑/↓, 1-9, Enter, Esc) "))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            if *loading {
                f.render_widget(Paragraph::new(" Loading containers...").block(block), area);
            } else {
                let items: Vec<ListItem> = containers
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        let num = if i < 9 { format!("{} ", i + 1) } else { "  ".into() };
                        let style = if i == *selected {
                            Style::default().fg(Color::Black).bg(ACCENT).add_modifier(Modifier::BOLD)
                        } else {
                            Style::default()
                        };
                        ListItem::new(Line::from(Span::styled(format!(" {num}{c}"), style)))
                    })
                    .collect();
                f.render_widget(List::new(items).block(block), area);
            }
        }
        Modal::PodPicker {
            workload_kind,
            workload_name,
            purpose,
            pods,
            selected,
            loading,
            error,
            ..
        } => {
            let what = match purpose {
                PodPurpose::Logs => "Logs",
                PodPurpose::Shell => "Shell",
                PodPurpose::Containers => "Containers",
                PodPurpose::Debug => "Debug",
                PodPurpose::PortForward => "Port-Forward",
            };
            let height = if *loading || error.is_some() {
                6
            } else {
                (pods.len() as u16 + 2).min(f.area().height.saturating_sub(4)).max(6)
            };
            let width = 84u16.min(f.area().width.saturating_sub(4)).max(36);
            let area = Rect {
                x: f.area().x + f.area().width.saturating_sub(width) / 2,
                y: f.area().y + f.area().height.saturating_sub(height) / 2,
                width,
                height,
            };
            f.render_widget(Clear, area);
            let block = Block::default()
                .title(format!(
                    " Select Pod for {what}: {workload_kind}/{workload_name} (↑/↓, 1-9, Enter, Esc) "
                ))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            if *loading {
                f.render_widget(Paragraph::new(" Loading controlled pods...").block(block), area);
            } else if let Some(err) = error {
                f.render_widget(
                    Paragraph::new(format!(" {err}"))
                        .style(Style::default().fg(Color::Red))
                        .block(block)
                        .wrap(Wrap { trim: false }),
                    area,
                );
            } else {
                let items: Vec<ListItem> = pods
                    .iter()
                    .map(|p| {
                        let node_str = if p.node.is_empty() { "" } else { p.node.as_str() };
                        ListItem::new(Line::from(format!(
                            " {}  {}  {}  rst:{}  {}",
                            p.name, p.ready, p.phase, p.restarts, node_str
                        )))
                    })
                    .collect();
                let mut state = ListState::default();
                if !items.is_empty() {
                    state.select(Some((*selected).min(items.len() - 1)));
                }
                let list = List::new(items)
                    .block(block)
                    .highlight_style(
                        Style::default()
                            .fg(Color::Black)
                            .bg(ACCENT)
                            .add_modifier(Modifier::BOLD),
                    )
                    .highlight_symbol("▶ ");
                f.render_stateful_widget(list, area, &mut state);
            }
        }
        Modal::RevisionHistory {
            context,
            namespace,
            kind,
            name,
            revisions,
            selected,
            diff_scroll,
            focus_diff,
            show_full,
            loading,
            error,
        } => {
            let area = centered_rect(92, 86, f.area());
            f.render_widget(Clear, area);
            let mode_label = if *show_full { "Full YAML" } else { "Diff vs prev" };
            let block = Block::default()
                .title(format!(
                    " History ({mode_label}): {context} / {namespace} / {kind}/{name} (Tab pane, ↑/↓/PgUp/PgDn scroll, f/Enter toggle full, c copy, Esc close) "
                ))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            if *loading {
                f.render_widget(Paragraph::new(" Loading revision history...").block(block), area);
            } else if let Some(err) = error {
                f.render_widget(
                    Paragraph::new(err.as_str())
                        .style(Style::default().fg(Color::Red))
                        .block(block)
                        .wrap(Wrap { trim: false }),
                    area,
                );
            } else if revisions.is_empty() {
                f.render_widget(
                    Paragraph::new(" No revisions found for this workload.").block(block),
                    area,
                );
            } else {
                let inner = block.inner(area);
                f.render_widget(block, area);
                let rev_h = (revisions.len() as u16 + 2).min(inner.height / 3).max(4);
                let chunks = Layout::default()
                    .direction(Direction::Vertical)
                    .constraints([Constraint::Length(rev_h), Constraint::Min(1)])
                    .split(inner);

                let rev_items: Vec<ListItem> = revisions
                    .iter()
                    .enumerate()
                    .map(|(i, r)| {
                        let cause = r
                            .change_cause
                            .as_deref()
                            .map(|c| format!("  \"{c}\""))
                            .unwrap_or_default();
                        let age = if r.created.is_empty() {
                            "-".into()
                        } else {
                            crate::k8s::format_time_ago(&r.created).unwrap_or_else(|| format_age(&r.created))
                        };
                        let delta = revisions
                            .get(i + 1)
                            .and_then(|prev| crate::k8s::format_time_delta(&r.created, &prev.created))
                            .map(|d| format!(" ({d})"))
                            .unwrap_or_default();
                        ListItem::new(Line::from(format!(
                            " rev #{:<3}  {:>9}{:<9}  {}{}",
                            r.revision, age, delta, r.images, cause
                        )))
                    })
                    .collect();
                let mut list_state = ListState::default();
                list_state.select(Some((*selected).min(revisions.len() - 1)));
                let rev_list = List::new(rev_items)
                    .block(
                        Block::default()
                            .title(if *focus_diff { " Revisions " } else { " Revisions (active) " })
                            .borders(Borders::BOTTOM)
                            .border_style(Style::default().fg(if *focus_diff { DIM } else { ACCENT })),
                    )
                    .highlight_style(
                        Style::default()
                            .fg(Color::Black)
                            .bg(ACCENT)
                            .add_modifier(Modifier::BOLD),
                    )
                    .highlight_symbol("▶ ");
                f.render_stateful_widget(rev_list, chunks[0], &mut list_state);

                let cur = &revisions[*selected.min(&revisions.len().saturating_sub(1))];
                let diff_block = Block::default()
                    .title(if *focus_diff {
                        format!(" {mode_label} (active — ↑/↓/PgUp/PgDn/g/G scroll) ")
                    } else {
                        format!(" {mode_label} (Tab to focus, PgUp/PgDn/J/K scroll) ")
                    })
                    .borders(Borders::TOP)
                    .border_style(Style::default().fg(if *focus_diff { ACCENT } else { DIM }));
                let diff_inner_h = diff_block.inner(chunks[1]).height as usize;
                let all_diff_lines: Vec<Line> = if *show_full {
                    cur.yaml
                        .lines()
                        .map(|l| color_yaml_line(l))
                        .collect()
                } else {
                    let new_lines: Vec<String> = cur.yaml.lines().map(ToString::to_string).collect();
                    let old_lines: Vec<String> = revisions
                        .get(*selected + 1)
                        .map(|p| p.yaml.lines().map(ToString::to_string).collect())
                        .unwrap_or_default();
                    compute_line_diff(&old_lines, &new_lines)
                        .into_iter()
                        .map(|d| match d {
                            DiffLine::Context(s) => Line::from(Span::styled(format!("  {s}"), Style::default().fg(DIM))),
                            DiffLine::Added(s) => Line::from(Span::styled(format!("+ {s}"), Style::default().fg(Color::Green))),
                            DiffLine::Removed(s) => Line::from(Span::styled(format!("- {s}"), Style::default().fg(Color::Red))),
                        })
                        .collect()
                };
                let max_scroll = all_diff_lines.len().saturating_sub(diff_inner_h);
                let offset = (*diff_scroll).min(max_scroll);
                let visible_diff: Vec<Line> = all_diff_lines
                    .into_iter()
                    .skip(offset)
                    .take(diff_inner_h)
                    .collect();
                f.render_widget(Paragraph::new(visible_diff).block(diff_block), chunks[1]);
            }
        }
        Modal::EnvPicker { context, selected } => {
            let area = centered_rect(54, 38, f.area());
            f.render_widget(Clear, area);
            let block = Block::default()
                .title(format!(" Environment: {} (Enter to save, Esc to cancel) ", truncate(context, 32)))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            let inner = block.inner(area);
            f.render_widget(block, area);

            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(2), Constraint::Min(1)])
                .split(inner);

            let auto_str = match detect_env(context) {
                Some(e) => e.tag(),
                None => "None",
            };
            f.render_widget(
                Paragraph::new(Line::from(vec![
                    Span::styled("Auto-detected: ", Style::default().fg(DIM)),
                    Span::styled(auto_str, Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
                ])),
                chunks[0],
            );

            let items: Vec<ListItem> = EnvChoice::ALL
                .iter()
                .map(|&choice| {
                    let style = match choice.env().or_else(|| {
                        if choice == EnvChoice::Auto {
                            detect_env(context)
                        } else {
                            None
                        }
                    }) {
                        Some(env) => Style::default().fg(env.color()),
                        None => Style::default().fg(Color::Gray),
                    };
                    let label = if choice == EnvChoice::Auto {
                        format!("Auto ({auto_str})")
                    } else {
                        choice.label().to_string()
                    };
                    ListItem::new(Span::styled(label, style))
                })
                .collect();
            let mut state = ListState::default();
            state.select(Some((*selected).min(EnvChoice::ALL.len().saturating_sub(1))));
            let list = List::new(items).highlight_style(
                Style::default()
                    .bg(Color::Rgb(30, 41, 59))
                    .add_modifier(Modifier::BOLD),
            );
            f.render_stateful_widget(list, chunks[1], &mut state);
        }
        Modal::DebugPrompt {
            name,
            is_node,
            selected_preset,
            custom_image,
            containers,
            selected_target,
            focus_target,
            ..
        } => {
            let area = centered_rect(58, if *is_node { 36 } else { 50 }, f.area());
            f.render_widget(Clear, area);
            let kind_label = if *is_node { "Node" } else { "Pod" };
            let block = Block::default()
                .title(format!(" Debug {kind_label}: {} ", truncate(name, 32)))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            let inner = block.inner(area);
            f.render_widget(block, area);

            let mut constraints = vec![Constraint::Min(1)];
            if !*is_node {
                constraints.push(Constraint::Length(5));
            }
            constraints.push(Constraint::Length(2));
            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints(constraints)
                .split(inner);

            let mut items: Vec<ListItem> = crate::app::DEBUG_IMAGES
                .iter()
                .map(|img| ListItem::new(*img))
                .collect();
            let custom_label = if *selected_preset == crate::app::DEBUG_IMAGES.len() && !*focus_target {
                format!("Custom: {custom_image}▌")
            } else if custom_image.is_empty() {
                "Custom image…".to_string()
            } else {
                format!("Custom: {custom_image}")
            };
            items.push(ListItem::new(custom_label));

            let mut state = ListState::default();
            state.select(Some((*selected_preset).min(items.len().saturating_sub(1))));
            let list = List::new(items).highlight_style(
                Style::default()
                    .bg(Color::Rgb(30, 41, 59))
                    .fg(if *focus_target { Color::Gray } else { ACCENT })
                    .add_modifier(Modifier::BOLD),
            );
            f.render_stateful_widget(list, chunks[0], &mut state);

            let hint_idx = if !*is_node {
                let mut tgt_items = vec![ListItem::new("(none — no --target)")];
                for c in containers {
                    tgt_items.push(ListItem::new(c.as_str()));
                }
                let mut tgt_state = ListState::default();
                tgt_state.select(Some((*selected_target).min(tgt_items.len().saturating_sub(1))));
                let tgt_block = Block::default()
                    .title(" Target container ")
                    .borders(Borders::TOP)
                    .border_style(Style::default().fg(if *focus_target { ACCENT } else { DIM }));
                let tgt_list = List::new(tgt_items).block(tgt_block).highlight_style(
                    Style::default()
                        .bg(Color::Rgb(30, 41, 59))
                        .fg(if *focus_target { ACCENT } else { Color::Gray })
                        .add_modifier(Modifier::BOLD),
                );
                f.render_stateful_widget(tgt_list, chunks[1], &mut tgt_state);
                2
            } else {
                1
            };

            let hint = if *is_node {
                "↑/↓ Image  Enter Start kubectl debug  Esc Cancel"
            } else {
                "↑/↓ Image  Tab Target container  Enter Start kubectl debug  Esc Cancel"
            };
            f.render_widget(
                Paragraph::new(Line::from(Span::styled(hint, Style::default().fg(DIM)))),
                chunks[hint_idx],
            );
        }
        Modal::SshPrompt {
            node,
            addresses,
            selected,
            custom_target,
            user,
            extra_args,
            focus_field,
            loading,
            ..
        } => {
            let area = centered_rect(62, 46, f.area());
            f.render_widget(Clear, area);
            let title = if *loading {
                format!(" SSH Node: {} (loading addresses…) ", truncate(node, 28))
            } else {
                format!(" SSH Node: {} ", truncate(node, 32))
            };
            let block = Block::default()
                .title(title)
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            let inner = block.inner(area);
            f.render_widget(block, area);

            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Min(4),
                    Constraint::Length(3),
                    Constraint::Length(3),
                    Constraint::Length(1),
                ])
                .split(inner);

            let mut items: Vec<ListItem> = addresses
                .iter()
                .map(|a| ListItem::new(format!("{}: {}", a.kind, a.address)))
                .collect();
            let custom_label = if *focus_field == 0 && *selected == addresses.len() {
                format!("Custom: {custom_target}▌")
            } else if custom_target.is_empty() {
                "Custom target…".to_string()
            } else {
                format!("Custom: {custom_target}")
            };
            items.push(ListItem::new(custom_label));

            let mut state = ListState::default();
            state.select(Some((*selected).min(items.len().saturating_sub(1))));
            let list_block = Block::default()
                .title(" Target ")
                .borders(Borders::BOTTOM)
                .border_style(Style::default().fg(if *focus_field == 0 { ACCENT } else { DIM }));
            let list = List::new(items).block(list_block).highlight_style(
                Style::default()
                    .bg(Color::Rgb(30, 41, 59))
                    .fg(if *focus_field == 0 { ACCENT } else { Color::Gray })
                    .add_modifier(Modifier::BOLD),
            );
            f.render_stateful_widget(list, chunks[0], &mut state);

            let user_display = if *focus_field == 1 {
                format!("{user}▌")
            } else if user.is_empty() {
                "(default)".to_string()
            } else {
                user.clone()
            };
            let user_style = if *focus_field == 1 {
                Style::default().fg(Color::White)
            } else if user.is_empty() {
                Style::default().fg(DIM)
            } else {
                Style::default()
            };
            f.render_widget(
                Paragraph::new(Line::from(Span::styled(user_display, user_style))).block(
                    Block::default()
                        .title(" User (optional) ")
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(if *focus_field == 1 { ACCENT } else { DIM })),
                ),
                chunks[1],
            );

            let args_display = if *focus_field == 2 {
                format!("{extra_args}▌")
            } else if extra_args.is_empty() {
                "(none, e.g. -p 2222)".to_string()
            } else {
                extra_args.clone()
            };
            let args_style = if *focus_field == 2 {
                Style::default().fg(Color::White)
            } else if extra_args.is_empty() {
                Style::default().fg(DIM)
            } else {
                Style::default()
            };
            f.render_widget(
                Paragraph::new(Line::from(Span::styled(args_display, args_style))).block(
                    Block::default()
                        .title(" Extra SSH args (optional) ")
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(if *focus_field == 2 { ACCENT } else { DIM })),
                ),
                chunks[2],
            );

            f.render_widget(
                Paragraph::new(Line::from(Span::styled(
                    "↑/↓ Target  Tab Field  Enter Connect  Esc Cancel",
                    Style::default().fg(DIM),
                ))),
                chunks[3],
            );
        }
        Modal::PortForwardPrompt {
            kind,
            namespace,
            name,
            input,
            ports,
            ports_loading,
            selected_port,
            active,
            selected_active,
            focus_active,
            ..
        } => {
            let area = centered_rect(64, 54, f.area());
            f.render_widget(Clear, area);
            let block = Block::default()
                .title(format!(" Port-Forward {kind}: {namespace}/{} ", truncate(name, 28)))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(ACCENT));
            let inner = block.inner(area);
            f.render_widget(block, area);

            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Length(2),
                    Constraint::Percentage(50),
                    Constraint::Min(3),
                    Constraint::Length(1),
                ])
                .split(inner);

            f.render_widget(
                Paragraph::new(Line::from(vec![
                    Span::styled(
                        "Port (port | local:remote | addr:local:remote): ",
                        Style::default().fg(DIM),
                    ),
                    Span::styled(
                        format!("{input}▌"),
                        Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
                    ),
                ])),
                chunks[0],
            );

            let ports_block = Block::default()
                .title(" Available Ports ")
                .borders(Borders::TOP)
                .border_style(Style::default().fg(if !*focus_active { ACCENT } else { DIM }));
            if *ports_loading {
                f.render_widget(
                    Paragraph::new("Loading ports...")
                        .style(Style::default().fg(DIM))
                        .block(ports_block),
                    chunks[1],
                );
            } else if ports.is_empty() {
                f.render_widget(
                    Paragraph::new("No declared ports (type a port number above).")
                        .style(Style::default().fg(DIM))
                        .block(ports_block),
                    chunks[1],
                );
            } else {
                let items: Vec<ListItem> = ports
                    .iter()
                    .map(|p| {
                        let name_part = p.name.as_deref().unwrap_or("-");
                        let detail_part = p.detail.as_deref().unwrap_or("");
                        let suffix = if detail_part.is_empty() {
                            String::new()
                        } else {
                            format!("  ({detail_part})")
                        };
                        ListItem::new(format!(
                            "{}/{}  {}{suffix}",
                            p.port, p.protocol, name_part
                        ))
                    })
                    .collect();
                let mut state = ListState::default();
                state.select(Some((*selected_port).min(items.len().saturating_sub(1))));
                let list = List::new(items)
                    .block(ports_block)
                    .highlight_style(
                        Style::default()
                            .bg(Color::Rgb(30, 41, 59))
                            .fg(if !*focus_active { ACCENT } else { Color::Gray })
                            .add_modifier(Modifier::BOLD),
                    );
                f.render_stateful_widget(list, chunks[1], &mut state);
            }

            let active_block = Block::default()
                .title(" Active Forwards ")
                .borders(Borders::TOP)
                .border_style(Style::default().fg(if *focus_active { ACCENT } else { DIM }));
            if active.is_empty() {
                f.render_widget(
                    Paragraph::new("No active port-forwards.")
                        .style(Style::default().fg(DIM))
                        .block(active_block),
                    chunks[2],
                );
            } else {
                let items: Vec<ListItem> = active
                    .iter()
                    .map(|fw| {
                        ListItem::new(format!(
                            "localhost:{} -> {}/{}:{} ({})",
                            fw.local_port, fw.namespace, fw.target, fw.remote_port, fw.context
                        ))
                    })
                    .collect();
                let mut state = ListState::default();
                state.select(Some((*selected_active).min(items.len().saturating_sub(1))));
                let list = List::new(items)
                    .block(active_block)
                    .highlight_style(
                        Style::default()
                            .bg(Color::Rgb(30, 41, 59))
                            .fg(if *focus_active { ACCENT } else { Color::Gray })
                            .add_modifier(Modifier::BOLD),
                    );
                f.render_stateful_widget(list, chunks[2], &mut state);
            }

            f.render_widget(
                Paragraph::new(Line::from(Span::styled(
                    "↑/↓ Select  Enter Start  Tab Switch list  Del Stop active  Esc Cancel",
                    Style::default().fg(DIM),
                ))),
                chunks[3],
            );
        }
    }
}

fn color_yaml_line(line: &str) -> Line<'_> {
    let trimmed = line.trim_start();
    if trimmed.starts_with('#') {
        return Line::from(Span::styled(line, Style::default().fg(DIM)));
    }
    if let Some((k, v)) = line.split_once(':') {
        return Line::from(vec![
            Span::styled(k, Style::default().fg(ACCENT)),
            Span::styled(":", Style::default().fg(DIM)),
            Span::styled(v, Style::default().fg(Color::White)),
        ]);
    }
    Line::from(line)
}

fn render_utilization(f: &mut Frame, app: &App, area: Rect) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(40), Constraint::Percentage(60)])
        .split(area);

    let multi = app.selected_contexts.len() > 1;
    let loading = app
        .selected_contexts
        .iter()
        .any(|c| app.utilization_loading.get(c).copied().unwrap_or(false));
    let no_metrics = !loading
        && app
            .selected_contexts
            .iter()
            .any(|c| matches!(app.utilization_by_ctx.get(c), Some(Ok(u)) if !u.metrics_available));
    let status_note = if loading {
        " [loading...]"
    } else if no_metrics {
        " [metrics-server unavailable: showing requests/allocatable]"
    } else {
        ""
    };

    // Top pane: Nodes utilization
    let nodes_focused = app.focus == Focus::Main && app.utilization_pane == UtilizationPane::Nodes;
    let nodes = app.utilization_nodes();
    let nodes_block = Block::default()
        .title(format!(
            " Nodes Utilization ({}) (wrap:{}){status_note} ",
            nodes.len(),
            if app.table_wrap { "on" } else { "off" }
        ))
        .borders(Borders::ALL)
        .border_style(Style::default().fg(if nodes_focused { ACCENT } else { DIM }));

    if nodes.is_empty() {
        let msg = if loading {
            "Fetching node utilization..."
        } else {
            "No node utilization data. Press 'r' to refresh."
        };
        f.render_widget(
            Paragraph::new(msg).style(Style::default().fg(DIM)).block(nodes_block),
            chunks[0],
        );
    } else {
        let mut hdr = Vec::new();
        if multi {
            hdr.push(Cell::from("Context"));
        }
        hdr.extend([
            Cell::from("Node"),
            Cell::from("CPU"),
            Cell::from("CPU Req"),
            Cell::from("Memory"),
            Cell::from("Mem Req"),
            Cell::from("Pods"),
        ]);
        let header = TuiRow::new(hdr).style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD));

        let mut widths = Vec::new();
        if multi {
            widths.push(Constraint::Length(18));
        }
        widths.extend([
            Constraint::Min(18),
            Constraint::Length(24),
            Constraint::Length(9),
            Constraint::Length(26),
            Constraint::Length(10),
            Constraint::Length(5),
        ]);
        let col_widths = resolved_col_widths(&widths, chunks[0].width.saturating_sub(2));

        let rows: Vec<TuiRow> = nodes
            .iter()
            .map(|(ctx, n)| {
                let (cpu_text, cpu_style) = match n.cpu_used {
                    Some(u) => {
                        let (bar, col) = usage_bar(u, n.cpu_alloc, 8);
                        (format!("{bar} {}/{}", format_cpu(u), format_cpu(n.cpu_alloc)), Style::default().fg(col))
                    }
                    None => (format!("- / {}", format_cpu(n.cpu_alloc)), Style::default().fg(DIM)),
                };
                let (mem_text, mem_style) = match n.mem_used {
                    Some(u) => {
                        let (bar, col) = usage_bar(u, n.mem_alloc, 8);
                        (format!("{bar} {}/{}", format_bytes(u), format_bytes(n.mem_alloc)), Style::default().fg(col))
                    }
                    None => (format!("- / {}", format_bytes(n.mem_alloc)), Style::default().fg(DIM)),
                };
                let mut cells = Vec::new();
                if multi {
                    cells.push((ctx.clone(), Style::default()));
                }
                cells.extend([
                    (n.name.clone(), Style::default()),
                    (cpu_text, cpu_style),
                    (format_cpu(n.cpu_req), Style::default()),
                    (mem_text, mem_style),
                    (format_bytes(n.mem_req), Style::default()),
                    (n.pods.to_string(), Style::default()),
                ]);
                build_table_row(cells, &col_widths, app.table_wrap)
            })
            .collect();

        let mut state = TableState::default();
        state.select(Some(app.utilization_node_cursor.min(nodes.len().saturating_sub(1))));
        let table = Table::new(rows, widths)
            .header(header)
            .block(nodes_block)
            .row_highlight_style(
                Style::default()
                    .bg(Color::Rgb(30, 41, 59))
                    .add_modifier(Modifier::BOLD),
            );
        f.render_stateful_widget(table, chunks[0], &mut state);
    }

    // Bottom pane: Pods utilization
    let pods_focused = app.focus == Focus::Main && app.utilization_pane == UtilizationPane::Pods;
    let pods = app.utilization_pods();
    let pods_block = Block::default()
        .title(format!(
            " Pods Utilization ({}) (wrap:{}) ",
            pods.len(),
            if app.table_wrap { "on" } else { "off" }
        ))
        .borders(Borders::ALL)
        .border_style(Style::default().fg(if pods_focused { ACCENT } else { DIM }));

    if pods.is_empty() {
        let msg = if loading {
            "Fetching pod utilization..."
        } else {
            "No pod utilization data. Press 'r' to refresh."
        };
        f.render_widget(
            Paragraph::new(msg).style(Style::default().fg(DIM)).block(pods_block),
            chunks[1],
        );
    } else {
        let mut hdr = Vec::new();
        if multi {
            hdr.push(Cell::from("Context"));
        }
        hdr.extend([
            Cell::from("Namespace"),
            Cell::from("Pod"),
            Cell::from("CPU Used"),
            Cell::from("CPU Req/Lim"),
            Cell::from("Mem Used"),
            Cell::from("Mem Req/Lim"),
        ]);
        let header = TuiRow::new(hdr).style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD));

        let mut widths = Vec::new();
        if multi {
            widths.push(Constraint::Length(18));
        }
        widths.extend([
            Constraint::Length(16),
            Constraint::Min(22),
            Constraint::Length(10),
            Constraint::Length(14),
            Constraint::Length(10),
            Constraint::Length(16),
        ]);
        let col_widths = resolved_col_widths(&widths, chunks[1].width.saturating_sub(2));

        let rows: Vec<TuiRow> = pods
            .iter()
            .map(|(ctx, p)| {
                let (cpu_used_text, cpu_used_style) = match p.cpu_used {
                    Some(u) => {
                        let ref_cap = p.cpu_lim.unwrap_or(p.cpu_req);
                        let col = if ref_cap > 0.0 && u / ref_cap >= 0.9 {
                            Color::Red
                        } else if ref_cap > 0.0 && u / ref_cap >= 0.7 {
                            Color::Yellow
                        } else {
                            Color::Green
                        };
                        (format_cpu(u), Style::default().fg(col))
                    }
                    None => ("-".into(), Style::default().fg(DIM)),
                };
                let (mem_used_text, mem_used_style) = match p.mem_used {
                    Some(u) => {
                        let ref_cap = p.mem_lim.unwrap_or(p.mem_req);
                        let col = if ref_cap > 0.0 && u / ref_cap >= 0.9 {
                            Color::Red
                        } else if ref_cap > 0.0 && u / ref_cap >= 0.7 {
                            Color::Yellow
                        } else {
                            Color::Green
                        };
                        (format_bytes(u), Style::default().fg(col))
                    }
                    None => ("-".into(), Style::default().fg(DIM)),
                };
                let cpu_rl = format!(
                    "{}/{}",
                    format_cpu(p.cpu_req),
                    p.cpu_lim.map(format_cpu).unwrap_or_else(|| "-".into())
                );
                let mem_rl = format!(
                    "{}/{}",
                    format_bytes(p.mem_req),
                    p.mem_lim.map(format_bytes).unwrap_or_else(|| "-".into())
                );
                let mut cells = Vec::new();
                if multi {
                    cells.push((ctx.clone(), Style::default()));
                }
                cells.extend([
                    (p.namespace.clone(), Style::default()),
                    (p.name.clone(), Style::default()),
                    (cpu_used_text, cpu_used_style),
                    (cpu_rl, Style::default()),
                    (mem_used_text, mem_used_style),
                    (mem_rl, Style::default()),
                ]);
                build_table_row(cells, &col_widths, app.table_wrap)
            })
            .collect();

        let mut state = TableState::default();
        state.select(Some(app.utilization_pod_cursor.min(pods.len().saturating_sub(1))));
        let table = Table::new(rows, widths)
            .header(header)
            .block(pods_block)
            .row_highlight_style(
                Style::default()
                    .bg(Color::Rgb(30, 41, 59))
                    .add_modifier(Modifier::BOLD),
            );
        f.render_stateful_widget(table, chunks[1], &mut state);
    }
}

fn format_cpu(cores: f64) -> String {
    if cores <= 0.0 {
        "0m".into()
    } else if cores < 1.0 {
        format!("{}m", (cores * 1000.0).round() as u64)
    } else {
        format!("{cores:.2}")
    }
}

fn format_bytes(bytes: f64) -> String {
    const GI: f64 = 1024.0 * 1024.0 * 1024.0;
    const MI: f64 = 1024.0 * 1024.0;
    const KI: f64 = 1024.0;
    if bytes <= 0.0 {
        "0".into()
    } else if bytes >= GI {
        format!("{:.1}Gi", bytes / GI)
    } else if bytes >= MI {
        format!("{:.0}Mi", bytes / MI)
    } else if bytes >= KI {
        format!("{:.0}Ki", bytes / KI)
    } else {
        format!("{:.0}B", bytes)
    }
}

fn usage_bar(used: f64, total: f64, width: usize) -> (String, Color) {
    if total <= 0.0 {
        return (format!("[{}]", "░".repeat(width)), DIM);
    }
    let ratio = (used / total).clamp(0.0, 1.0);
    let pct = ((used / total) * 100.0).round() as u64;
    let filled = ((ratio * width as f64).round() as usize).min(width);
    let bar = format!("[{}{}] {:>2}%", "█".repeat(filled), "░".repeat(width - filled), pct);
    let color = if ratio >= 0.9 {
        Color::Red
    } else if ratio >= 0.7 {
        Color::Yellow
    } else {
        Color::Green
    };
    (bar, color)
}

fn format_age(iso: &str) -> String {
    let Ok(dt) = chrono::DateTime::parse_from_rfc3339(iso) else {
        return "-".into();
    };
    let secs = (chrono::Utc::now() - dt.with_timezone(&chrono::Utc))
        .num_seconds()
        .max(0);
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m", secs / 60)
    } else if secs < 86400 {
        format!("{}h", secs / 3600)
    } else {
        format!("{}d", secs / 86400)
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}

#[allow(clippy::too_many_arguments)]
fn render_logs_body(
    f: &mut Frame,
    area: Rect,
    block: Option<Block>,
    lines: &[String],
    scroll: usize,
    follow: bool,
    wrap: bool,
    filter_text: &str,
    search_text: &str,
    search_match: Option<usize>,
) {
    let inner_h = if block.is_some() { area.height.saturating_sub(2) } else { area.height } as usize;
    let inner_w = if block.is_some() { area.width.saturating_sub(2) } else { area.width };
    if inner_h == 0 || inner_w == 0 {
        if let Some(b) = block {
            f.render_widget(b, area);
        }
        return;
    }

    let fq = filter_text.trim().to_lowercase();
    let sq = search_text.trim().to_lowercase();
    let matched: Vec<&str> = if fq.is_empty() {
        lines.iter().map(|s| s.as_str()).collect()
    } else {
        lines
            .iter()
            .filter(|l| l.to_lowercase().contains(&fq))
            .map(|s| s.as_str())
            .collect()
    };

    let render_line = |idx: usize, l: &str| -> Line<'static> {
        let is_current = search_match == Some(idx);
        if !sq.is_empty() {
            let bg = if is_current { Color::LightCyan } else { Color::Cyan };
            highlight_log_match(l, &sq, bg)
        } else if !fq.is_empty() {
            highlight_log_match(l, &fq, Color::Yellow)
        } else {
            Line::from(l.to_string())
        }
    };

    let mut p = if wrap {
        if follow {
            let mut total_rows = 0usize;
            let mut start = matched.len();
            for (idx, l) in matched.iter().enumerate().rev() {
                let rows = wrapped_line_rows(l, inner_w as usize);
                total_rows += rows;
                start = idx;
                if total_rows >= inner_h {
                    break;
                }
            }
            let skip_rows = total_rows.saturating_sub(inner_h) as u16;
            let visible: Vec<Line> = matched[start..]
                .iter()
                .enumerate()
                .map(|(offset, l)| render_line(start + offset, l))
                .collect();
            Paragraph::new(visible).wrap(Wrap { trim: false }).scroll((skip_rows, 0))
        } else {
            let start = scroll.min(matched.len().saturating_sub(1));
            let visible: Vec<Line> = matched
                .iter()
                .enumerate()
                .skip(start)
                .take(inner_h)
                .map(|(idx, l)| render_line(idx, l))
                .collect();
            Paragraph::new(visible).wrap(Wrap { trim: false })
        }
    } else {
        let start = if follow {
            matched.len().saturating_sub(inner_h)
        } else {
            scroll.min(matched.len().saturating_sub(1))
        };
        let visible: Vec<Line> = matched
            .iter()
            .enumerate()
            .skip(start)
            .take(inner_h)
            .map(|(idx, l)| render_line(idx, l))
            .collect();
        Paragraph::new(visible)
    };

    if let Some(b) = block {
        p = p.block(b);
    }
    f.render_widget(p, area);
}

fn build_viewer_search_line(search_text: &str, search_active: bool, search_match: Option<usize>) -> Line<'static> {
    let sq = search_text.trim();
    let mut spans = vec![
        Span::styled(" Search: ", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled(search_text.to_string(), Style::default().fg(Color::Cyan)),
    ];
    if search_active {
        spans.push(Span::styled("▌", Style::default().fg(Color::Cyan)));
    } else if !sq.is_empty() && search_match.is_none() {
        spans.push(Span::styled("  (no match)", Style::default().fg(Color::Red)));
    } else if let Some(idx) = search_match {
        spans.push(Span::styled(
            format!("  (line {}, n/N next/prev, Esc clear)", idx + 1),
            Style::default().fg(DIM),
        ));
    }
    Line::from(spans)
}

fn highlight_log_match(line: &str, query_lower: &str, bg: Color) -> Line<'static> {
    let lower = line.to_lowercase();
    if lower.len() != line.len() {
        return Line::from(line.to_string());
    }
    let mut spans = Vec::new();
    let mut pos = 0;
    while let Some(rel) = lower[pos..].find(query_lower) {
        let start = pos + rel;
        let end = start + query_lower.len();
        if start > pos {
            spans.push(Span::raw(line[pos..start].to_string()));
        }
        spans.push(Span::styled(
            line[start..end].to_string(),
            Style::default().fg(Color::Black).bg(bg),
        ));
        pos = end;
    }
    if pos < line.len() {
        spans.push(Span::raw(line[pos..].to_string()));
    }
    Line::from(spans)
}

fn resource_col_width(col: &str) -> Constraint {
    match col {
        "Data" | "Min" | "Max" => Constraint::Length(5),
        "Active" | "Count" => Constraint::Length(6),
        "Ready" | "Desired" | "Current" | "Secrets" | "Suspend" => Constraint::Length(7),
        "Replicas" | "Access" => Constraint::Length(8),
        "Available" | "Capacity" => Constraint::Length(9),
        "Up-to-date" => Constraint::Length(10),
        "Completions" => Constraint::Length(11),
        "Type" => Constraint::Length(12),
        "Restarts" => Constraint::Length(15),
        _ => Constraint::Min(12),
    }
}

fn resolved_col_widths(widths: &[Constraint], inner_width: u16) -> Vec<usize> {
    let rect = Rect::new(0, 0, inner_width, 1);
    Layout::default()
        .direction(Direction::Horizontal)
        .constraints(widths)
        .spacing(1)
        .split(rect)
        .iter()
        .map(|r| r.width as usize)
        .collect()
}

fn build_table_row<'a>(cells: Vec<(String, Style)>, col_widths: &[usize], wrap: bool) -> TuiRow<'a> {
    if !wrap {
        return TuiRow::new(
            cells
                .into_iter()
                .map(|(text, style)| Cell::from(text).style(style)),
        );
    }
    let mut max_h = 1u16;
    let rendered_cells: Vec<Cell<'a>> = cells
        .into_iter()
        .enumerate()
        .map(|(i, (text, style))| {
            let w = col_widths.get(i).copied().unwrap_or(0);
            let lines = wrap_text_lines(&text, w);
            max_h = max_h.max(lines.len().max(1) as u16);
            Cell::from(lines.join("\n")).style(style)
        })
        .collect();
    TuiRow::new(rendered_cells).height(max_h)
}

fn truncate_left(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    if max_chars == 0 {
        return String::new();
    }
    if max_chars == 1 {
        return "…".to_string();
    }
    let skip = count - (max_chars - 1);
    let tail: String = s.chars().skip(skip).collect();
    format!("…{tail}")
}

fn wrap_text_lines(text: &str, width: usize) -> Vec<String> {
    if width == 0 || text.is_empty() {
        return vec![text.to_string()];
    }
    let mut out = Vec::new();
    for raw in text.lines() {
        if raw.chars().count() <= width {
            out.push(raw.to_string());
            continue;
        }
        let mut line = String::new();
        for word in raw.split_whitespace() {
            let wlen = word.chars().count();
            if !line.is_empty() && line.chars().count() + 1 + wlen <= width {
                line.push(' ');
                line.push_str(word);
                continue;
            }
            if !line.is_empty() {
                out.push(std::mem::take(&mut line));
            }
            if wlen <= width {
                line = word.to_string();
            } else {
                let mut chars = word.chars().peekable();
                while chars.peek().is_some() {
                    let chunk: String = chars.by_ref().take(width).collect();
                    if chars.peek().is_some() {
                        out.push(chunk);
                    } else {
                        line = chunk;
                    }
                }
            }
        }
        if !line.is_empty() {
            out.push(line);
        }
    }
    if out.is_empty() {
        out.push(String::new());
    }
    out
}

fn wrapped_line_rows(s: &str, width: usize) -> usize {
    if width == 0 || s.is_empty() {
        return 1;
    }
    let mut rows = 1usize;
    let mut col = 0usize;
    for word in s.split_inclusive(' ') {
        let w = Line::from(word).width();
        if col + w <= width {
            col += w;
        } else if w <= width {
            rows += 1;
            col = w;
        } else {
            let mut buf = [0u8; 4];
            for ch in word.chars() {
                let cw = Line::from(ch.encode_utf8(&mut buf) as &str).width();
                if col + cw > width && col > 0 {
                    rows += 1;
                    col = 0;
                }
                col += cw;
            }
        }
    }
    rows
}

fn color_describe_line(line: &str) -> Line<'static> {
    if line.contains("Warning") {
        return Line::from(Span::styled(line.to_string(), Style::default().fg(Color::Yellow)));
    }
    if line.contains("Failed") || line.contains("Error") || line.contains("BackOff") {
        return Line::from(Span::styled(line.to_string(), Style::default().fg(Color::Red)));
    }
    if let Some((key, rest)) = line.split_once(':') {
        if !key.trim().is_empty() && !key.starts_with(' ') {
            return Line::from(vec![
                Span::styled(format!("{key}:"), Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
                Span::raw(rest.to_string()),
            ]);
        }
    }
    Line::from(line.to_string())
}

fn centered_rect(percent_x: u16, percent_y: u16, r: Rect) -> Rect {
    let popup_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - percent_y) / 2),
            Constraint::Percentage(percent_y),
            Constraint::Percentage((100 - percent_y) / 2),
        ])
        .split(r);

    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - percent_x) / 2),
            Constraint::Percentage(percent_x),
            Constraint::Percentage((100 - percent_x) / 2),
        ])
        .split(popup_layout[1])[1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_left_preserves_image_tag() {
        assert_eq!(truncate_left("nginx:1.25", 20), "nginx:1.25");
        assert_eq!(
            truncate_left("ghcr.io/company/platform/my-service:v1.2.3", 20),
            "…m/my-service:v1.2.3"
        );
        assert_eq!(truncate_left("abcdef", 1), "…");
        assert_eq!(truncate_left("abcdef", 0), "");
    }

    #[test]
    fn wrap_text_lines_breaks_long_unbroken_tokens() {
        let wrapped = wrap_text_lines("ghcr.io/org/service:v1.2.3", 10);
        assert_eq!(wrapped, vec!["ghcr.io/or", "g/service:", "v1.2.3"]);
    }

    #[test]
    fn resource_col_width_shrinks_numeric_columns_and_expands_text_columns() {
        assert_eq!(resource_col_width("Ready"), Constraint::Length(7));
        assert_eq!(resource_col_width("Up-to-date"), Constraint::Length(10));
        assert_eq!(resource_col_width("Available"), Constraint::Length(9));
        assert_eq!(resource_col_width("Desired"), Constraint::Length(7));
        assert_eq!(resource_col_width("Current"), Constraint::Length(7));
        assert_eq!(resource_col_width("Data"), Constraint::Length(5));
        assert_eq!(resource_col_width("Count"), Constraint::Length(6));
        assert_eq!(resource_col_width("Images"), Constraint::Min(12));
        assert_eq!(resource_col_width("Message"), Constraint::Min(12));
    }
}
