//! Activity session table, row styling, and subview indicators.

use crate::tui::app::{
    ActivitySubview, App,
    format::{activity_state_cell, activity_wait_cell, format_activity_query},
};
use crate::tui::ui::common::query_preview;
use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Row, Table},
};

/// Accent color used to highlight the active session subview in the sessions panel
/// title. Mirrors the per-state row colors so the selected filter reads the same as
/// the rows it shows (Active=Green, Waiting=Yellow, Blocking=Magenta,
/// Idle in transaction=Cyan).
fn subview_indicator_color(subview: ActivitySubview) -> Color {
    match subview {
        ActivitySubview::All => Color::White,
        ActivitySubview::Active => Color::Green,
        ActivitySubview::Waiting => Color::Yellow,
        ActivitySubview::Blocking => Color::Magenta,
        ActivitySubview::IdleInTransaction => Color::Cyan,
    }
}

/// Build the sessions panel title, highlighting the currently active subview filter
/// (bold, in its accent color) so it stands out from the dimmed inactive ones.
fn activity_sessions_title(count: usize, active: ActivitySubview) -> Line<'static> {
    let mut spans = vec![Span::raw(format!(" Sessions ({count}) | "))];
    for (index, subview) in ActivitySubview::ALL.into_iter().enumerate() {
        if index > 0 {
            spans.push(Span::raw(" "));
        }
        let text = format!("{}:{}", subview.label(), subview.name());
        let style = if subview == active {
            Style::default()
                .fg(subview_indicator_color(subview))
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::DarkGray)
        };
        spans.push(Span::styled(text, style));
    }
    spans.push(Span::raw(" "));
    Line::from(spans)
}

pub(super) fn draw_activity_sessions_panel(f: &mut Frame, app: &mut App, area: Rect) {
    let header_cells = [
        "PID", "XMIN", "Database", "App", "User", "Client", "Time+", "Waiting", "State", "Query",
    ];
    let widths = [
        Constraint::Length(8),
        Constraint::Length(8),
        Constraint::Length(14),
        Constraint::Length(14),
        Constraint::Length(16),
        Constraint::Length(16),
        Constraint::Length(10),
        Constraint::Length(12),
        Constraint::Length(14),
        Constraint::Min(20),
    ];

    let rows = app
        .dashboard
        .sessions
        .iter()
        .enumerate()
        .map(|(i, session)| {
            let is_selected = app.selected_row == Some(i);
            session_to_row(session, is_selected)
        });

    let count = app.dashboard.sessions.len();
    let title = activity_sessions_title(count, app.activity_subview);
    let table = Table::new(rows, widths)
        .header(
            Row::new(header_cells.iter().map(|h| Cell::from(*h)))
                .style(
                    Style::default()
                        .fg(app
                            .config
                            .get_view_color("table", "header_fg")
                            .unwrap_or(Color::Yellow))
                        .add_modifier(Modifier::BOLD),
                )
                .bottom_margin(1),
        )
        .block(Block::default().borders(Borders::ALL).title(title))
        .row_highlight_style(
            Style::default()
                .fg(app
                    .config
                    .get_view_color("table", "highlight_fg")
                    .unwrap_or(Color::Black))
                .bg(app
                    .config
                    .get_view_color("table", "highlight_bg")
                    .unwrap_or(Color::White)),
        );

    f.render_stateful_widget(table, area, &mut app.table_state);
}

/// Color used for an Activity session row, by severity. Mirrors how `pg_activity`
/// distinguishes states: a transaction left `idle in transaction (aborted)` is the
/// most dangerous idle state (it still holds locks/snapshot but will only roll
/// back), so it gets a distinct, more alarming color than a plain
/// `idle in transaction`.
fn session_state_color(session: &crate::pg::client::ActivitySession) -> Color {
    if session.blocked_by_count > 0 {
        Color::Red // Blocked sessions are Red (CRITICAL)
    } else if session.blocked_count > 0 {
        Color::Magenta // Blocking sessions are Magenta (ACTION REQUIRED)
    } else if session.state.contains("idle in transaction (aborted)") {
        Color::LightRed // Aborted idle-in-transaction is the riskiest idle state
    } else if session.state.contains("idle in transaction") {
        Color::Cyan // Idle in transaction is Cyan (WARNING)
    } else if session.state == "active" {
        Color::Green // Active is Green (OK)
    } else {
        Color::DarkGray // Idle/Other is Dim
    }
}

fn session_to_row(session: &crate::pg::client::ActivitySession, is_selected: bool) -> Row<'_> {
    // 1. Determine Row Style (Warnings)
    let base_style = if is_selected {
        Style::default().fg(Color::Black).bg(Color::White)
    } else {
        Style::default().fg(session_state_color(session))
    };

    let white_style = if is_selected {
        base_style
    } else {
        Style::default().fg(Color::White)
    };
    let dim_style = if is_selected {
        base_style
    } else {
        Style::default().fg(Color::DarkGray)
    };

    Row::new(vec![
        Cell::from(session.pid.as_str()).style(white_style),
        Cell::from(session.xmin.as_str()).style(white_style),
        Cell::from(session.database.as_str()).style(dim_style),
        Cell::from(session.application.as_str()).style(dim_style),
        Cell::from(session.user.as_str()).style(dim_style),
        Cell::from(session.client.as_str()).style(white_style),
        Cell::from(crate::tui::app::format::format_duration_hms(
            session.duration_seconds,
        ))
        .style(activity_time_style(
            is_selected,
            session.duration_seconds,
            base_style,
        )),
        Cell::from(activity_wait_cell(session)).style(if is_selected {
            base_style
        } else if session.blocked_by_count > 0 {
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::DarkGray)
        }),
        Cell::from(activity_state_cell(session)).style(if is_selected {
            base_style
        } else if session.state.contains("idle in transaction") {
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD)
        } else if session.state == "active" {
            Style::default().fg(Color::Green)
        } else {
            Style::default().fg(Color::DarkGray)
        }),
        Cell::from(query_preview(&format_activity_query(session)).into_owned()).style(white_style),
    ])
    .style(base_style)
}

fn activity_time_style(is_selected: bool, duration_seconds: i64, selected_style: Style) -> Style {
    if is_selected {
        return selected_style;
    }

    if duration_seconds < 60 {
        Style::default().fg(Color::Green)
    } else if duration_seconds < 300 {
        Style::default().fg(Color::Yellow)
    } else {
        Style::default().fg(Color::Red).add_modifier(Modifier::BOLD)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_activity_time_style_uses_threshold_colors() {
        assert_eq!(
            activity_time_style(false, 59, Style::default()).fg,
            Some(Color::Green)
        );
        assert_eq!(
            activity_time_style(false, 299, Style::default()).fg,
            Some(Color::Yellow)
        );
        assert_eq!(
            activity_time_style(false, 301, Style::default()).fg,
            Some(Color::Red)
        );
    }

    #[test]
    fn test_subview_indicator_color_is_distinct_per_subview() {
        let colors: Vec<Color> = ActivitySubview::ALL
            .into_iter()
            .map(subview_indicator_color)
            .collect();
        assert_eq!(
            colors,
            vec![
                Color::White,
                Color::Green,
                Color::Yellow,
                Color::Magenta,
                Color::Cyan
            ]
        );
    }

    #[test]
    fn test_activity_sessions_title_highlights_active_subview() {
        let title = activity_sessions_title(7, ActivitySubview::Blocking);

        // The leading segment shows the session count.
        assert!(
            title
                .spans
                .first()
                .is_some_and(|span| span.content.as_ref().contains("Sessions (7)"))
        );

        // Every subview is listed, and only the active one is bold + accent-colored;
        // the inactive ones are dimmed (DarkGray, not bold).
        for subview in ActivitySubview::ALL {
            let label = format!("{}:{}", subview.label(), subview.name());
            let span = title
                .spans
                .iter()
                .find(|span| span.content.as_ref() == label);
            let styled_correctly = span.is_some_and(|span| {
                if subview == ActivitySubview::Blocking {
                    span.style.fg == Some(subview_indicator_color(subview))
                        && span.style.add_modifier.contains(Modifier::BOLD)
                } else {
                    span.style.fg == Some(Color::DarkGray)
                        && !span.style.add_modifier.contains(Modifier::BOLD)
                }
            });
            assert!(styled_correctly, "subview {label} styled incorrectly");
        }
    }

    fn session_with_state(state: &str) -> crate::pg::client::ActivitySession {
        crate::pg::client::ActivitySession {
            pid: "1".to_string(),
            backend_type: "client backend".to_string(),
            xmin: String::new(),
            database: "db".to_string(),
            application: "app".to_string(),
            user: "user".to_string(),
            client: "127.0.0.1".to_string(),
            duration_seconds: 0,
            wait_info: String::new(),
            state: state.to_string(),
            query: String::new(),
            blocked_by_count: 0,
            blocked_count: 0,
        }
    }

    #[test]
    fn test_session_state_color_distinguishes_aborted_idle_in_transaction() {
        // Aligns with pg_activity: aborted idle-in-transaction is the riskiest idle
        // state and must be visually distinct from a plain idle-in-transaction.
        let aborted = session_state_color(&session_with_state("idle in transaction (aborted)"));
        let idle_in_tx = session_state_color(&session_with_state("idle in transaction"));

        assert_eq!(aborted, Color::LightRed);
        assert_eq!(idle_in_tx, Color::Cyan);
        assert_ne!(aborted, idle_in_tx);

        // Sanity: the other states keep their established colors.
        assert_eq!(
            session_state_color(&session_with_state("active")),
            Color::Green
        );
        assert_eq!(
            session_state_color(&session_with_state("idle")),
            Color::DarkGray
        );
    }

    #[test]
    fn test_session_state_color_prioritizes_blocked_and_blocking() {
        let mut blocked = session_with_state("active");
        blocked.blocked_by_count = 1;
        assert_eq!(session_state_color(&blocked), Color::Red);

        let mut blocking = session_with_state("active");
        blocking.blocked_count = 2;
        assert_eq!(session_state_color(&blocking), Color::Magenta);
    }
}
