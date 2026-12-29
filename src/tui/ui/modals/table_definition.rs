//! Table metadata and index overlay.

use super::centered_rect;
use crate::tui::app::{App, TableDefinitionState};
use ratatui::{
    Frame,
    layout::{Alignment, Constraint, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Clear, Paragraph, Row, Table, Wrap},
};

/// Show table columns and indexes in the metadata overlay.
pub fn draw_table_definition_modal(f: &mut Frame, app: &App) {
    let Some(detail) = app.table_definition.as_ref() else {
        return;
    };

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let modal_height = (f64::from(f.area().height) * 0.9) as u16;
    let area = centered_rect(f.area(), 95, modal_height);
    f.render_widget(Clear, area);

    let block = Block::default()
        .borders(Borders::ALL)
        .title(Line::styled(
            format!(" Definition: {}.{} ", detail.schema, detail.name),
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ))
        .border_style(Style::default().fg(Color::Cyan))
        .style(Style::default().bg(Color::Black));
    let inner_area = block.inner(area);
    f.render_widget(block, area);

    let chunks = ratatui::layout::Layout::default()
        .direction(ratatui::layout::Direction::Vertical)
        .constraints([
            ratatui::layout::Constraint::Length(1), // Title
            ratatui::layout::Constraint::Min(0),    // Columns Table
            ratatui::layout::Constraint::Length(1), // Indexes Title
            ratatui::layout::Constraint::Length(5), // Indexes List (min)
            ratatui::layout::Constraint::Length(1), // Footer
        ])
        .split(inner_area);

    if let (
        Some(col_title_area),
        Some(col_table_area),
        Some(idx_title_area),
        Some(idx_list_area),
        Some(footer_area),
    ) = (
        chunks.first(),
        chunks.get(1),
        chunks.get(2),
        chunks.get(3),
        chunks.get(4),
    ) {
        draw_table_definition_columns(f, *col_title_area, *col_table_area, detail);
        draw_table_definition_indexes(f, *idx_title_area, *idx_list_area, detail);
        draw_close_footer(f, *footer_area);
    }
}

fn draw_table_definition_columns(
    f: &mut Frame,
    title_area: Rect,
    table_area: Rect,
    detail: &TableDefinitionState,
) {
    f.render_widget(section_title("Columns"), title_area);

    let col_headers = Row::new(vec!["Column", "Type", "Len", "Nullable", "Default"])
        .style(Style::default().fg(Color::Cyan))
        .bottom_margin(1);

    let col_rows = detail.columns.iter().map(|column| {
        Row::new(vec![
            styled_cell(column.first().cloned().unwrap_or_default(), Color::White),
            styled_cell(column.get(1).cloned().unwrap_or_default(), Color::White),
            styled_cell(column.get(2).cloned().unwrap_or_default(), Color::DarkGray),
            styled_cell(column.get(3).cloned().unwrap_or_default(), Color::DarkGray),
            styled_cell(column.get(4).cloned().unwrap_or_default(), Color::DarkGray),
        ])
    });

    let col_table = Table::new(
        col_rows,
        [
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Length(10),
            Constraint::Length(10),
            Constraint::Min(0),
        ],
    )
    .header(col_headers);
    f.render_widget(col_table, table_area);
}

fn draw_table_definition_indexes(
    f: &mut Frame,
    title_area: Rect,
    list_area: Rect,
    detail: &TableDefinitionState,
) {
    f.render_widget(section_title("Indexes"), title_area);

    let idx_text: Vec<Line> = detail
        .indexes
        .iter()
        .map(|index| Line::from(Span::styled(index, Style::default().fg(Color::White))))
        .collect();
    f.render_widget(
        Paragraph::new(idx_text).wrap(Wrap { trim: false }),
        list_area,
    );
}

fn draw_close_footer(f: &mut Frame, footer_area: Rect) {
    let footer = Line::from(vec![
        Span::styled(
            "Esc",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(":Close", Style::default().fg(Color::Cyan)),
    ]);
    f.render_widget(
        Paragraph::new(footer).alignment(Alignment::Right),
        footer_area,
    );
}

fn section_title(title: &'static str) -> Paragraph<'static> {
    Paragraph::new(Line::styled(
        title,
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    ))
}

fn styled_cell(value: String, color: Color) -> Cell<'static> {
    Cell::from(value).style(Style::default().fg(color))
}
