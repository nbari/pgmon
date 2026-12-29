//! Shared geometry and text formatting for dashboard widgets.

use ratatui::layout::{Constraint, Flex, Layout, Rect};
use std::borrow::Cow;

/// Fit query text on one table line without changing the SQL stored by the app.
pub(super) fn query_preview(sql: &str) -> Cow<'_, str> {
    if sql.contains(['\n', '\r', '\t']) {
        Cow::Owned(sql.split_whitespace().collect::<Vec<_>>().join(" "))
    } else {
        Cow::Borrowed(sql)
    }
}

/// Center a dialog with a percentage width and a fixed height.
pub fn centered_rect(area: Rect, width_percentage: u16, height: u16) -> Rect {
    let vertical = Layout::vertical([
        Constraint::Fill(1),
        Constraint::Length(height),
        Constraint::Fill(1),
    ])
    .flex(Flex::Center)
    .split(area);
    let Some(mid_row) = vertical.get(1) else {
        return area;
    };

    let horizontal = Layout::horizontal([
        Constraint::Fill(1),
        Constraint::Percentage(width_percentage),
        Constraint::Fill(1),
    ])
    .flex(Flex::Center)
    .split(*mid_row);

    horizontal.get(1).copied().unwrap_or(*mid_row)
}

/// Shorten a display string without splitting a UTF-8 character.
pub fn truncate_str(text: &str, max_len: usize) -> String {
    if text.len() <= max_len {
        return text.to_string();
    }
    if max_len <= 3 {
        return ".".repeat(max_len);
    }
    let end = text.floor_char_boundary(max_len - 3);
    format!("{}...", text.get(..end).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::truncate_str;

    #[test]
    fn test_truncate_str_keeps_multibyte_characters_intact() {
        assert_eq!(truncate_str("éclair", 4), "...");
        assert_eq!(truncate_str("éclair", 5), "é...");
        assert_eq!(truncate_str("éclair", 2), "..");
        assert_eq!(truncate_str("éclair", 20), "éclair");
    }
}
