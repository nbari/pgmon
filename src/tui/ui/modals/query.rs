//! Query detail and estimated plan overlays.

use super::centered_rect;
use crate::{
    pg::client::ExplainMode,
    tui::app::{App, QueryDetailSource},
};
use ratatui::{
    Frame,
    layout::{Alignment, Constraint},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Clear, Paragraph, Row, Table, Wrap},
};

/// Show selected SQL and its available session or statement statistics.
#[allow(clippy::too_many_lines)]
pub fn draw_query_detail_modal(f: &mut Frame, app: &App) {
    let Some(detail) = app.query_detail.as_ref() else {
        return;
    };

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let modal_height = (f64::from(f.area().height) * 0.9) as u16;
    let area = centered_rect(f.area(), 95, modal_height);
    f.render_widget(Clear, area);

    let title = if detail.database.is_empty() {
        " Query Detail ".to_string()
    } else {
        format!(" Query Detail ({}) ", detail.database)
    };

    let block = Block::default()
        .borders(Borders::ALL)
        .title(Line::styled(
            title,
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ))
        .border_style(Style::default().fg(Color::Cyan))
        .style(Style::default().bg(Color::Black));
    let inner_area = block.inner(area);
    f.render_widget(block, area);

    let mut constraints = vec![ratatui::layout::Constraint::Length(5)];

    if let Some(act) = &detail.activity_detail {
        constraints.push(ratatui::layout::Constraint::Length(4)); // Basic Activity Info
        if !act.blockers.is_empty() {
            #[allow(clippy::cast_possible_truncation)]
            constraints.push(ratatui::layout::Constraint::Length(
                (act.blockers.len() as u16 + 2).min(8),
            ));
        }
        if !act.locks.is_empty() {
            #[allow(clippy::cast_possible_truncation)]
            constraints.push(ratatui::layout::Constraint::Length(
                (act.locks.len() as u16 + 2).min(8),
            ));
        }
    }

    if detail.stats.is_some() {
        constraints.push(ratatui::layout::Constraint::Length(3)); // Stats
    }

    constraints.push(ratatui::layout::Constraint::Min(0)); // Query (Wraps)
    constraints.push(ratatui::layout::Constraint::Length(1)); // Footer

    let chunks = ratatui::layout::Layout::default()
        .direction(ratatui::layout::Direction::Vertical)
        .constraints(constraints)
        .split(inner_area);

    let mut current_chunk = 0;

    // 1. Render Title/Header
    if let Some(area) = chunks.get(current_chunk) {
        let mut lines = vec![Line::styled(
            "Query Information",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        )];

        let detail_notice = detail
            .explain_unavailable_reason
            .as_deref()
            .unwrap_or_else(|| detail_mode_notice(detail.explain_mode));
        let detail_notice_style = if detail.explain_unavailable_reason.is_some() {
            Style::default().fg(Color::Red)
        } else {
            Style::default().fg(Color::Magenta)
        };
        lines.push(Line::styled(detail_notice, detail_notice_style));
        lines.push(Line::styled(
            "Plans are generated in a fresh session and can differ from the original backend.",
            Style::default().fg(Color::DarkGray),
        ));

        if detail.source == QueryDetailSource::Activity {
            lines.push(Line::styled(
                detail.auto_explain_summary.as_str(),
                auto_explain_style(&detail.auto_explain_summary),
            ));
            lines.push(Line::styled(
                detail.auto_explain_hint.as_deref().unwrap_or(""),
                Style::default().fg(Color::DarkGray),
            ));
        } else {
            lines.push(Line::raw(""));
            lines.push(Line::raw(""));
        }

        f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }), *area);
    }
    current_chunk += 1;

    // 2. Render Activity Detail if available
    if let Some(act) = &detail.activity_detail {
        if let Some(area) = chunks.get(current_chunk) {
            let mut lines = vec![
                Line::from(vec![
                    Span::styled("PID: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(&act.pid, Style::default().fg(Color::White)),
                    Span::raw(" | "),
                    Span::styled("User: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(&act.usename, Style::default().fg(Color::White)),
                    Span::raw(" | "),
                    Span::styled("App: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(&act.application_name, Style::default().fg(Color::White)),
                    Span::raw(" | "),
                    Span::styled("Client: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        format!("{}:{}", act.client_addr, act.client_port),
                        Style::default().fg(Color::White),
                    ),
                ]),
                Line::from(vec![
                    Span::styled("State: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        &act.state,
                        if act.state == "active" {
                            Style::default().fg(Color::Green)
                        } else if act.state.contains("idle in transaction") {
                            Style::default().fg(Color::Red)
                        } else {
                            Style::default().fg(Color::White)
                        },
                    ),
                    Span::raw(" | "),
                    Span::styled("Wait: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(
                        format!("{} / {}", act.wait_event_type, act.wait_event),
                        if act.wait_event_type == "Lock" {
                            Style::default().fg(Color::Red)
                        } else {
                            Style::default().fg(Color::White)
                        },
                    ),
                ]),
                Line::from(vec![
                    Span::styled("Backend Start: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(&act.backend_start, Style::default().fg(Color::White)),
                    Span::raw(" | "),
                    Span::styled("Xact Start: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(&act.xact_start, Style::default().fg(Color::White)),
                    Span::raw(" | "),
                    Span::styled("State Change: ", Style::default().fg(Color::DarkGray)),
                    Span::styled(&act.state_change, Style::default().fg(Color::White)),
                ]),
                if act.blocking_pids == "{}" {
                    Line::raw("")
                } else {
                    Line::from(vec![
                        Span::styled("Waiting on PIDs: ", Style::default().fg(Color::Red)),
                        Span::styled(&act.blocking_pids, Style::default().fg(Color::White)),
                    ])
                },
            ];
            if act.state.is_empty() {
                lines = vec![Line::styled(
                    "Loading extended activity details...",
                    Style::default().fg(Color::DarkGray),
                )];
            }
            f.render_widget(Paragraph::new(lines), *area);
        }
        current_chunk += 1;

        // 3. Render Blockers
        if !act.blockers.is_empty() {
            if let Some(area) = chunks.get(current_chunk) {
                let header = Row::new(vec![
                    Cell::from("Blocked PID"),
                    Cell::from("User"),
                    Cell::from("State"),
                    Cell::from("Duration"),
                    Cell::from("Query"),
                ])
                .style(Style::default().fg(Color::Red).add_modifier(Modifier::BOLD));
                let rows: Vec<Row> = act
                    .blockers
                    .iter()
                    .map(|b| {
                        Row::new(vec![
                            Cell::from(b.first().cloned().unwrap_or_default()),
                            Cell::from(b.get(1).cloned().unwrap_or_default()),
                            Cell::from(b.get(2).cloned().unwrap_or_default()),
                            Cell::from(format!("{}s", b.get(3).cloned().unwrap_or_default())),
                            Cell::from(b.get(4).cloned().unwrap_or_default()),
                        ])
                    })
                    .collect();

                let table = Table::new(
                    rows,
                    [
                        Constraint::Length(10),
                        Constraint::Length(15),
                        Constraint::Length(10),
                        Constraint::Length(10),
                        Constraint::Min(0),
                    ],
                )
                .header(header)
                .block(
                    Block::default()
                        .borders(Borders::TOP)
                        .title(" Blocking Sessions "),
                );
                f.render_widget(table, *area);
            }
            current_chunk += 1;
        }

        // 4. Render Locks
        if !act.locks.is_empty() {
            if let Some(area) = chunks.get(current_chunk) {
                let header = Row::new(vec![
                    Cell::from("Lock Type"),
                    Cell::from("Mode"),
                    Cell::from("Granted"),
                    Cell::from("Relation"),
                ])
                .style(
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD),
                );
                let rows: Vec<Row> = act
                    .locks
                    .iter()
                    .map(|l| {
                        Row::new(vec![
                            Cell::from(l.first().cloned().unwrap_or_default()),
                            Cell::from(l.get(1).cloned().unwrap_or_default()),
                            Cell::from(l.get(2).cloned().unwrap_or_default()),
                            Cell::from(l.get(3).cloned().unwrap_or_default()),
                        ])
                    })
                    .collect();

                let table = Table::new(
                    rows,
                    [
                        Constraint::Length(15),
                        Constraint::Length(25),
                        Constraint::Length(10),
                        Constraint::Min(0),
                    ],
                )
                .header(header)
                .block(Block::default().borders(Borders::TOP).title(" Locks Held "));
                f.render_widget(table, *area);
            }
            current_chunk += 1;
        }
    }

    // 5. Render Stats if available
    if let (Some(stats), Some(area)) = (detail.stats.as_ref(), chunks.get(current_chunk)) {
        let stats_lines = vec![
            Line::from(vec![
                Span::styled("total: ", Style::default().fg(Color::DarkGray)),
                Span::raw(&stats.total_time),
                Span::raw(" ms | "),
                Span::styled("mean: ", Style::default().fg(Color::DarkGray)),
                Span::raw(&stats.mean_time),
                Span::raw(" ms | "),
                Span::styled("calls: ", Style::default().fg(Color::DarkGray)),
                Span::raw(&stats.calls),
            ]),
            Line::from(vec![
                Span::styled("read: ", Style::default().fg(Color::DarkGray)),
                Span::raw(&stats.read_time),
                Span::raw(" ms | "),
                Span::styled("write: ", Style::default().fg(Color::DarkGray)),
                Span::raw(&stats.write_time),
                Span::raw(" ms"),
            ]),
        ];
        f.render_widget(Paragraph::new(stats_lines), *area);
        current_chunk += 1;
    }

    // 6. Render Query
    if let Some(area) = chunks.get(current_chunk) {
        let query_text = if let Some(act) = &detail.activity_detail {
            if act.query.is_empty() {
                detail.query.as_str()
            } else {
                act.query.as_str()
            }
        } else {
            detail.query.as_str()
        };
        f.render_widget(
            Paragraph::new(query_text)
                .wrap(Wrap { trim: true })
                .block(Block::default().borders(Borders::TOP).title(" Query ")),
            *area,
        );
    }

    // 7. Render Footer
    if let Some(area) = chunks.last() {
        let explain_label = if detail.explain_unavailable_reason.is_some() {
            ":Explain unavailable | "
        } else {
            ":Explain | "
        };
        let mut footer_spans = vec![
            Span::styled(
                "x",
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(explain_label, Style::default().fg(Color::Cyan)),
        ];
        if detail.source == QueryDetailSource::Activity {
            footer_spans.extend([
                Span::styled(
                    "K",
                    Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                ),
                Span::styled(":Terminate Session | ", Style::default().fg(Color::Cyan)),
            ]);
        }
        footer_spans.extend([
            Span::styled(
                "Enter",
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(":Save Query | ", Style::default().fg(Color::Cyan)),
            Span::styled(
                "Esc",
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(":Close", Style::default().fg(Color::Cyan)),
        ]);
        let footer = Line::from(footer_spans);
        f.render_widget(Paragraph::new(footer).alignment(Alignment::Right), *area);
    }
}

/// Show the estimated plan and planner diagnostics.
pub fn draw_explain_modal(f: &mut Frame, app: &App) {
    let Some(explain) = app.explain_plan.as_ref() else {
        return;
    };

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let modal_height = (f64::from(f.area().height) * 0.9) as u16;
    let area = centered_rect(f.area(), 95, modal_height);
    f.render_widget(Clear, area);

    let block = Block::default()
        .borders(Borders::ALL)
        .title(Line::styled(
            format!(" {} ", explain.explain_mode.title()),
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        ))
        .border_style(Style::default().fg(Color::Green))
        .style(Style::default().bg(Color::Black));
    let inner_area = block.inner(area);
    f.render_widget(block, area);

    let plan_text: Vec<Line> = explain
        .plan
        .iter()
        .map(|line| Line::from(Span::styled(line, Style::default().fg(Color::White))))
        .collect();

    let chunks = ratatui::layout::Layout::default()
        .direction(ratatui::layout::Direction::Vertical)
        .constraints([
            ratatui::layout::Constraint::Length(5), // Guidance
            ratatui::layout::Constraint::Min(0),    // Plan
            ratatui::layout::Constraint::Length(1), // Footer
        ])
        .split(inner_area);

    if let (Some(guidance_area), Some(plan_area), Some(footer_area)) =
        (chunks.first(), chunks.get(1), chunks.get(2))
    {
        let guidance = vec![
            Line::styled(
                explain_mode_notice(explain.explain_mode),
                Style::default().fg(Color::Yellow),
            ),
            Line::styled(
                "The query was not executed; local settings or temp objects can still change the real plan.",
                Style::default().fg(Color::DarkGray),
            ),
            Line::styled(
                explain.auto_explain_summary.as_str(),
                auto_explain_style(&explain.auto_explain_summary),
            ),
            Line::styled(
                explain.auto_explain_hint.as_deref().unwrap_or(""),
                Style::default().fg(Color::DarkGray),
            ),
        ];
        f.render_widget(
            Paragraph::new(guidance).wrap(Wrap { trim: true }),
            *guidance_area,
        );

        f.render_widget(
            Paragraph::new(plan_text).wrap(Wrap { trim: false }),
            *plan_area,
        );

        let footer = Line::from(vec![
            Span::styled(
                "Esc",
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(":Close Plan", Style::default().fg(Color::Cyan)),
        ]);
        f.render_widget(
            Paragraph::new(footer).alignment(Alignment::Right),
            *footer_area,
        );
    }
}

fn detail_mode_notice(mode: ExplainMode) -> &'static str {
    match mode {
        ExplainMode::Estimated => {
            "NOTE: Explain uses an estimated plan only; the query is not executed."
        }
        ExplainMode::GenericEstimated => {
            "NOTE: Explain uses GENERIC_PLAN because this SQL contains placeholders."
        }
    }
}

fn explain_mode_notice(mode: ExplainMode) -> &'static str {
    match mode {
        ExplainMode::Estimated => "Estimated plan only; the query was not executed.",
        ExplainMode::GenericEstimated => {
            "Generic estimated plan only; actual bind values can change estimates and node choice."
        }
    }
}

fn auto_explain_style(summary: &str) -> Style {
    if summary.contains("enabled") {
        Style::default().fg(Color::Green)
    } else if summary.contains("loading") {
        Style::default().fg(Color::DarkGray)
    } else {
        Style::default().fg(Color::Yellow)
    }
}
