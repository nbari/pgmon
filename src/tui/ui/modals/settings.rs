//! Refresh, row count, theme, and keyboard help overlays.

use super::centered_rect;
use crate::tui::app::App;
use ratatui::{
    Frame,
    layout::Alignment,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph, Wrap},
};

/// Show refresh interval options and the highlighted choice.
pub fn draw_refresh_modal(f: &mut Frame, app: &App) {
    let Some(modal) = app.refresh_interval_modal.as_ref() else {
        return;
    };

    let area = centered_rect(f.area(), 40, 12);
    let mut lines = vec![
        Line::styled(
            "Select Refresh Interval",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Line::raw(""),
    ];

    for (i, &ms) in modal.options.iter().enumerate() {
        let is_selected = i == modal.selected_index;
        let is_current = ms == app.refresh_ms;

        let symbol = if is_selected { "> " } else { "  " };
        let current_tag = if is_current { " (current)" } else { "" };
        #[allow(clippy::cast_precision_loss)]
        let label = format!("{}{}s{}", symbol, ms as f64 / 1000.0, current_tag);

        let style = if is_selected {
            Style::default().fg(Color::Black).bg(Color::White)
        } else if is_current {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default()
        };

        lines.push(Line::styled(label, style));
    }

    lines.push(Line::raw(""));
    lines.push(Line::styled(
        "Enter:Select | Esc/r:Cancel",
        Style::default().fg(Color::DarkGray),
    ));

    let modal_widget = Paragraph::new(lines).alignment(Alignment::Center).block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Refresh Settings ")
            .border_style(Style::default().fg(Color::Cyan))
            .style(Style::default().bg(Color::Black)),
    );

    f.render_widget(Clear, area);
    f.render_widget(modal_widget, area);
}

/// Show row limits, including the option to show all rows.
pub fn draw_top_n_modal(f: &mut Frame, app: &App) {
    let Some(modal) = app.top_n_modal.as_ref() else {
        return;
    };

    let area = centered_rect(f.area(), 40, 10);
    let mut lines = vec![
        Line::styled(
            "Select Display Limit",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Line::raw(""),
    ];

    for (i, &n) in modal.options.iter().enumerate() {
        let is_selected = i == modal.selected_index;
        let is_current = n == app.top_n;

        let symbol = if is_selected { "> " } else { "  " };
        let current_tag = if is_current { " (current)" } else { "" };
        let label_text = if n == 0 {
            "All".to_string()
        } else {
            n.to_string()
        };
        let label = format!("{symbol}{label_text} {current_tag}");

        let style = if is_selected {
            Style::default().fg(Color::Black).bg(Color::White)
        } else if is_current {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default()
        };

        lines.push(Line::styled(label, style));
    }

    lines.push(Line::raw(""));
    lines.push(Line::styled(
        "Enter:Select | Esc/n:Cancel",
        Style::default().fg(Color::DarkGray),
    ));

    let modal_widget = Paragraph::new(lines).alignment(Alignment::Center).block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Top-N Limit ")
            .border_style(Style::default().fg(Color::Cyan))
            .style(Style::default().bg(Color::Black)),
    );

    f.render_widget(Clear, area);
    f.render_widget(modal_widget, area);
}

/// Show available themes and the highlighted choice.
pub fn draw_theme_modal(f: &mut Frame, app: &App) {
    let Some(modal) = app.theme_modal.as_ref() else {
        return;
    };

    let area = centered_rect(f.area(), 48, 12);
    let mut lines = vec![
        Line::styled(
            "Select Theme",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Line::raw(""),
    ];

    for (i, name) in modal.options.iter().enumerate() {
        let is_selected = i == modal.selected_index;
        let is_active = app.active_theme_name().is_some_and(|active| active == name);
        let symbol = if is_selected { "> " } else { "  " };
        let active_tag = if is_active { " (current)" } else { "" };
        let label = format!("{symbol}{name}{active_tag}");

        let style = if is_selected {
            Style::default().fg(Color::Black).bg(Color::White)
        } else if is_active {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default()
        };

        lines.push(Line::styled(label, style));
    }

    lines.push(Line::raw(""));
    lines.push(Line::styled(
        "Enter:Apply | Esc/T:Cancel",
        Style::default().fg(Color::DarkGray),
    ));
    lines.push(Line::styled(
        "Applies to the current session.",
        Style::default().fg(Color::DarkGray),
    ));

    let modal_widget = Paragraph::new(lines).alignment(Alignment::Center).block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Theme ")
            .border_style(Style::default().fg(Color::Cyan))
            .style(Style::default().bg(Color::Black)),
    );

    f.render_widget(Clear, area);
    f.render_widget(modal_widget, area);
}

/// Show shortcuts and status for the current view.
pub fn draw_help_modal(f: &mut Frame, app: &App) {
    let Some(modal) = app.help_modal.as_ref() else {
        return;
    };

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let modal_height = (f64::from(f.area().height) * 0.8) as u16;
    let area = centered_rect(f.area(), 82, modal_height);
    let mut lines = Vec::new();

    for section in &modal.sections {
        lines.push(Line::styled(
            section.heading.as_str(),
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ));
        for line in &section.lines {
            lines.push(Line::from(vec![
                Span::styled("- ", Style::default().fg(Color::DarkGray)),
                Span::styled(line.as_str(), Style::default().fg(Color::White)),
            ]));
        }
        lines.push(Line::raw(""));
    }

    lines.push(Line::styled(
        "Esc/?:Close",
        Style::default().fg(Color::DarkGray),
    ));

    let modal_widget = Paragraph::new(lines).wrap(Wrap { trim: true }).block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!(" {} ", modal.title))
            .border_style(Style::default().fg(Color::Cyan))
            .style(Style::default().bg(Color::Black)),
    );

    f.render_widget(Clear, area);
    f.render_widget(modal_widget, area);
}
