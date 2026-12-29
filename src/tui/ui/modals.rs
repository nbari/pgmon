//! Modal overlays for the interactive dashboard.

mod query;
mod settings;
mod table_definition;

pub(super) use query::{draw_explain_modal, draw_query_detail_modal};
pub(super) use settings::{
    draw_help_modal, draw_refresh_modal, draw_theme_modal, draw_top_n_modal,
};
pub(super) use table_definition::draw_table_definition_modal;

use super::common::centered_rect;
use crate::tui::app::App;
use ratatui::{
    Frame,
    layout::Alignment,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph, Wrap},
};

/// Show the current operation and its elapsed time.
pub fn draw_loading_modal(f: &mut Frame, app: &App) {
    let Some(loading_state) = app.loading_state.as_ref() else {
        return;
    };

    let area = centered_rect(f.area(), 70, 7);
    let elapsed = loading_state.started_at.elapsed().as_secs();
    let content = vec![
        Line::styled(
            "Connecting",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Line::raw(""),
        Line::raw(loading_state.message.as_str()),
        Line::raw(format!("Elapsed: {elapsed}s")),
        Line::raw("Press q to quit."),
    ];

    let modal = Paragraph::new(content).alignment(Alignment::Center).block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Connection ")
            .style(Style::default().bg(Color::Black)),
    );

    f.render_widget(Clear, area);
    f.render_widget(modal, area);
}

/// Show dependency lines and highlight circular waits.
pub fn draw_deadlock_modal(f: &mut Frame, app: &App) {
    let Some(deadlock) = app.deadlock_graph.as_ref() else {
        return;
    };

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let modal_height = (f64::from(f.area().height) * 0.9) as u16;
    let area = centered_rect(f.area(), 95, modal_height);
    f.render_widget(Clear, area);

    let block = Block::default()
        .borders(Borders::ALL)
        .title(Line::styled(
            " Deadlock Visualizer ",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ))
        .border_style(Style::default().fg(Color::Red))
        .style(Style::default().bg(Color::Black));
    let inner_area = block.inner(area);
    f.render_widget(block, area);

    let graph_text: Vec<Line> = deadlock
        .graph
        .iter()
        .map(|line| {
            let style = if line.contains("BLOCKER") {
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD)
            } else if line.contains("!!!") {
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::White)
            };
            Line::from(Span::styled(line, style))
        })
        .collect();

    let chunks = ratatui::layout::Layout::default()
        .direction(ratatui::layout::Direction::Vertical)
        .constraints([
            ratatui::layout::Constraint::Min(0),    // Graph
            ratatui::layout::Constraint::Length(1), // Footer
        ])
        .split(inner_area);

    if let (Some(graph_area), Some(footer_area)) = (chunks.first(), chunks.get(1)) {
        f.render_widget(
            Paragraph::new(graph_text).wrap(Wrap { trim: false }),
            *graph_area,
        );

        let footer = Line::from(vec![
            Span::styled(
                "Esc",
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
            ),
            Span::styled(":Close Visualizer", Style::default().fg(Color::Cyan)),
        ]);
        f.render_widget(
            Paragraph::new(footer).alignment(Alignment::Right),
            *footer_area,
        );
    }
}

/// Show the current error and recovery keys.
pub fn draw_error_modal(f: &mut Frame, app: &App) {
    let Some(error_state) = app.error_state.as_ref() else {
        return;
    };

    let area = centered_rect(f.area(), 80, 12);
    let content = vec![
        Line::styled(
            error_state.title.as_str(),
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ),
        Line::raw(""),
        Line::raw(error_state.details.as_str()),
        Line::raw(""),
        Line::styled(
            "Press r to retry or q to quit.",
            Style::default().fg(Color::Yellow),
        ),
    ];

    let modal = Paragraph::new(content)
        .alignment(Alignment::Left)
        .wrap(Wrap { trim: true })
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Error ")
                .style(Style::default().bg(Color::Black)),
        );

    f.render_widget(Clear, area);
    f.render_widget(modal, area);
}

/// Show the operation awaiting operator confirmation.
pub fn draw_confirm_modal(f: &mut Frame, app: &App) {
    let Some(action) = app.confirm_action.as_ref() else {
        return;
    };

    let area = centered_rect(f.area(), 80, 16);
    let content = vec![
        Line::styled(
            action.title.as_str(),
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Line::raw(""),
        Line::styled("COMMAND TO RUN:", Style::default().fg(Color::DarkGray)),
        Line::styled(action.query.as_str(), Style::default().fg(Color::Yellow)),
        Line::raw(""),
        Line::styled(
            action.description.as_str(),
            Style::default().fg(Color::LightBlue),
        ),
        Line::raw(""),
        Line::raw(""),
        Line::styled(
            "Press y to execute or n to cancel.",
            Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
        ),
    ];

    let modal = Paragraph::new(content)
        .alignment(Alignment::Center)
        .wrap(Wrap { trim: true })
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(Line::styled(
                    " Confirm Action ",
                    Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                ))
                .border_style(Style::default().fg(Color::Red))
                .style(Style::default().bg(Color::Black)),
        );

    f.render_widget(Clear, area);
    f.render_widget(modal, area);
}
