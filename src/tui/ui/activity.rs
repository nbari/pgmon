//! Activity dashboard layout and history charts.

mod checkpoints;
mod sessions;
mod summary;

use self::{
    checkpoints::draw_checkpoints_panel, sessions::draw_activity_sessions_panel,
    summary::draw_activity_summary_panel,
};
use crate::tui::app::{ActivityChartMetric, App, format::format_bytes};
use ratatui::{
    Frame,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    symbols,
    text::{Line, Span},
    widgets::{Axis, Block, Borders, Chart, Dataset, GraphType},
};

/// Render the Activity chart, server summary, and filtered sessions.
pub fn draw_dashboard(f: &mut Frame, app: &mut App, area: Rect) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(18), // Overview + chart
            Constraint::Min(0),     // Session browser
        ])
        .split(area);

    if let (Some(top), Some(bottom)) = (rows.first(), rows.get(1)) {
        let panels = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(34), Constraint::Percentage(66)])
            .split(*top);

        if let (Some(left), Some(right)) = (panels.first(), panels.get(1)) {
            draw_activity_chart(f, app, *left);
            draw_activity_summary_panel(f, app, *right);
        }
        draw_activity_sessions_panel(f, app, *bottom);
    }
}

#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn draw_activity_chart(f: &mut Frame, app: &App, area: Rect) {
    let bounds = ChartBounds::new(area);

    match app.activity_chart_metric {
        ActivityChartMetric::Connections => {
            draw_connections_chart(f, app, area, bounds);
        }
        ActivityChartMetric::Tps => draw_scalar_chart(
            f,
            area,
            bounds,
            ActivityChartMetric::Tps,
            &app.dashboard.chart_history.tps,
            app.config
                .get_view_color("chart", "line1")
                .unwrap_or(Color::Cyan),
            false,
        ),
        ActivityChartMetric::Dml => draw_dml_chart(f, app, area, bounds),
        ActivityChartMetric::TempBytesPerSec => draw_scalar_chart(
            f,
            area,
            bounds,
            ActivityChartMetric::TempBytesPerSec,
            &app.dashboard.chart_history.temp_bytes_per_sec,
            app.config
                .get_view_color("chart", "line1")
                .unwrap_or(Color::Magenta),
            true,
        ),
        ActivityChartMetric::GrowthBytesPerSec => draw_scalar_chart(
            f,
            area,
            bounds,
            ActivityChartMetric::GrowthBytesPerSec,
            &app.dashboard.chart_history.growth_bytes_per_sec,
            app.config
                .get_view_color("chart", "line1")
                .unwrap_or(Color::LightBlue),
            true,
        ),
        ActivityChartMetric::Checkpoints => draw_checkpoints_panel(f, app, area),
    }
}

#[derive(Clone, Copy)]
struct ChartBounds {
    width: usize,
    x_max: f64,
}

impl ChartBounds {
    fn new(area: Rect) -> Self {
        let width_u16 = area.width.saturating_sub(10);
        Self {
            width: usize::from(width_u16),
            x_max: f64::from(width_u16.max(1)),
        }
    }
}

#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn draw_connections_chart(f: &mut Frame, app: &App, area: Rect, bounds: ChartBounds) {
    let history = &app.dashboard.chart_history.connections;
    let total_data = resample(history, bounds.width, |&(_, _, total)| total as f64);
    let idle_data = resample(history, bounds.width, |&(_, idle, _)| idle as f64);
    let (_, idle_now, total_now) = history.back().copied().unwrap_or((0, 0, 0));
    let observed_max = history
        .iter()
        .map(|(_, _, total)| *total)
        .max()
        .unwrap_or(0)
        .max(10);
    let max_y = (observed_max as f64 * 1.1).ceil();
    let idle_pct = if total_now > 0 {
        idle_now * 100 / total_now
    } else {
        0
    };
    let idle_color = if idle_pct > 80 {
        Color::Red
    } else if idle_pct > 50 {
        Color::Yellow
    } else {
        Color::Green
    };
    let line1_color = app
        .config
        .get_view_color("chart", "line1")
        .unwrap_or(Color::Cyan);
    let datasets = vec![
        single_line_dataset(&total_data, line1_color),
        single_line_dataset(&idle_data, idle_color),
    ];
    let title = Line::from(vec![
        chart_metric_title(ActivityChartMetric::Connections),
        Span::styled("━", Style::default().fg(line1_color)),
        Span::styled(
            format!(" total: {total_now}  "),
            Style::default()
                .fg(line1_color)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("━", Style::default().fg(idle_color)),
        Span::styled(
            format!(" idle: {idle_now} ({idle_pct}%)  "),
            Style::default().fg(idle_color).add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!("max: {} ", app.dashboard.summary.max_connections)),
    ]);
    render_chart(
        f,
        area,
        datasets,
        title,
        bounds.x_max,
        max_y,
        chart_axis_labels(max_y, false),
    );
}

fn draw_dml_chart(f: &mut Frame, app: &App, area: Rect, bounds: ChartBounds) {
    let history = &app.dashboard.chart_history;
    let insert_data = resample(&history.inserts_per_sec, bounds.width, |value| *value);
    let update_data = resample(&history.updates_per_sec, bounds.width, |value| *value);
    let delete_data = resample(&history.deletes_per_sec, bounds.width, |value| *value);
    let insert_now = history.inserts_per_sec.back().copied().unwrap_or(0.0);
    let update_now = history.updates_per_sec.back().copied().unwrap_or(0.0);
    let delete_now = history.deletes_per_sec.back().copied().unwrap_or(0.0);
    let max_y = chart_max(
        history
            .inserts_per_sec
            .iter()
            .chain(history.updates_per_sec.iter())
            .chain(history.deletes_per_sec.iter())
            .copied(),
        1.0,
    );
    let line1_color = app
        .config
        .get_view_color("chart", "line1")
        .unwrap_or(Color::Green);
    let line2_color = app
        .config
        .get_view_color("chart", "line2")
        .unwrap_or(Color::Yellow);
    let line3_color = app
        .config
        .get_view_color("chart", "line3")
        .unwrap_or(Color::Red);

    let datasets = vec![
        single_line_dataset(&insert_data, line1_color),
        single_line_dataset(&update_data, line2_color),
        single_line_dataset(&delete_data, line3_color),
    ];
    let title = Line::from(vec![
        chart_metric_title(ActivityChartMetric::Dml),
        Span::styled("━", Style::default().fg(line1_color)),
        Span::styled(
            format!(" ins: {}  ", format_rate_value(insert_now)),
            Style::default().fg(line1_color),
        ),
        Span::styled("━", Style::default().fg(line2_color)),
        Span::styled(
            format!(" upd: {}  ", format_rate_value(update_now)),
            Style::default().fg(line2_color),
        ),
        Span::styled("━", Style::default().fg(line3_color)),
        Span::styled(
            format!(" del: {} ", format_rate_value(delete_now)),
            Style::default().fg(line3_color),
        ),
    ]);
    render_chart(
        f,
        area,
        datasets,
        title,
        bounds.x_max,
        max_y,
        chart_axis_labels(max_y, false),
    );
}

/// Render a single sampled rate against the history chart's time axis.
fn draw_scalar_chart(
    f: &mut Frame,
    area: Rect,
    bounds: ChartBounds,
    metric: ActivityChartMetric,
    history: &std::collections::VecDeque<f64>,
    color: Color,
    bytes_mode: bool,
) {
    let data = resample(history, bounds.width, |value| *value);
    let current = history.back().copied().unwrap_or(0.0);
    let max_y = chart_max(history.iter().copied(), 1.0);
    let datasets = vec![single_line_dataset(&data, color)];
    let title = Line::from(vec![
        chart_metric_title(metric),
        Span::styled(
            format!("current: {}", format_chart_current(current, bytes_mode)),
            Style::default().fg(color),
        ),
    ]);
    render_chart(
        f,
        area,
        datasets,
        title,
        bounds.x_max,
        max_y,
        chart_axis_labels(max_y, bytes_mode),
    );
}

fn chart_metric_title(metric: ActivityChartMetric) -> Span<'static> {
    Span::styled(
        format!(" {} (m) ", metric.label()),
        Style::default()
            .fg(Color::White)
            .add_modifier(Modifier::BOLD),
    )
}

fn format_chart_current(value: f64, bytes_mode: bool) -> String {
    if bytes_mode {
        format!(
            "{}/s",
            format_bytes(round_to_i64_saturating(value.max(0.0)))
        )
    } else {
        format_rate_value(value)
    }
}

/// Linearly interpolate history into `target_len` evenly spaced points.
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn resample<T, F>(
    history: &std::collections::VecDeque<T>,
    target_len: usize,
    extract: F,
) -> Vec<(f64, f64)>
where
    F: Fn(&T) -> f64,
{
    if target_len == 0 {
        return Vec::new();
    }

    let Some(first) = history.front() else {
        return Vec::new();
    };

    if history.len() == 1 {
        let v = extract(first);
        return (0..target_len).map(|i| (i as f64, v)).collect();
    }

    let src_len = history.len();
    (0..target_len)
        .map(|i| {
            let t = i as f64 / (target_len - 1).max(1) as f64;
            let pos = t * (src_len - 1) as f64;
            let lo = (pos as usize).min(src_len - 2);
            let hi = lo + 1;
            let frac = pos - lo as f64;
            let lo_value = history.get(lo).map_or_else(|| extract(first), &extract);
            let hi_value = history.get(hi).map_or(lo_value, &extract);
            let v = lo_value * (1.0 - frac) + hi_value * frac;
            (i as f64, v)
        })
        .collect()
}

fn single_line_dataset(data: &[(f64, f64)], color: Color) -> Dataset<'_> {
    Dataset::default()
        .marker(symbols::Marker::HalfBlock)
        .graph_type(GraphType::Line)
        .style(Style::default().fg(color))
        .data(data)
}

fn chart_max(values: impl Iterator<Item = f64>, minimum: f64) -> f64 {
    let observed_max = values.fold(minimum, f64::max).max(minimum);
    (observed_max * 1.1).ceil()
}

fn chart_axis_labels(max_y: f64, bytes_mode: bool) -> Vec<Span<'static>> {
    let mid_y = max_y / 2.0;
    vec![
        Span::raw(format_chart_value(0.0, bytes_mode)),
        Span::raw(format_chart_value(mid_y, bytes_mode)),
        Span::raw(format_chart_value(max_y, bytes_mode)),
    ]
}

fn format_chart_value(value: f64, bytes_mode: bool) -> String {
    if bytes_mode {
        format_bytes(round_to_i64_saturating(value.max(0.0)))
    } else {
        format_rate_value(value)
    }
}

fn format_rate_value(value: f64) -> String {
    if value < 10.0 {
        format!("{value:.1}")
    } else {
        round_to_i64_saturating(value).to_string()
    }
}

fn round_to_i64_saturating(value: f64) -> i64 {
    const I64_MAX_F64: f64 = 9_223_372_036_854_775_807.0;
    const I64_MIN_F64: f64 = -9_223_372_036_854_775_808.0;

    if !value.is_finite() {
        return 0;
    }

    let rounded = value.round();
    if rounded >= I64_MAX_F64 {
        return i64::MAX;
    }
    if rounded <= I64_MIN_F64 {
        return i64::MIN;
    }

    format!("{rounded:.0}")
        .parse::<i64>()
        .unwrap_or(if rounded.is_sign_negative() {
            i64::MIN
        } else {
            i64::MAX
        })
}

fn render_chart(
    f: &mut Frame,
    area: Rect,
    datasets: Vec<Dataset<'_>>,
    title: Line<'_>,
    x_max: f64,
    max_y: f64,
    y_labels: Vec<Span<'static>>,
) {
    let chart = Chart::new(datasets)
        .block(Block::default().borders(Borders::ALL).title(title))
        .x_axis(
            Axis::default()
                .style(Style::default().fg(Color::DarkGray))
                .bounds([0.0, x_max]),
        )
        .y_axis(
            Axis::default()
                .style(Style::default().fg(Color::DarkGray))
                .bounds([0.0, max_y])
                .labels(y_labels),
        );

    f.render_widget(chart, area);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_chart_current_formats_rates_and_bytes() {
        assert_eq!(format_chart_current(1.25, false), "1.2");
        assert_eq!(format_chart_current(2048.0, true), "2.0 KiB/s");
    }

    #[test]
    fn test_chart_max_applies_minimum_and_headroom() {
        assert!((chart_max([0.0, 0.5].into_iter(), 1.0) - 2.0).abs() < f64::EPSILON);
        assert!((chart_max([12.0, 18.0].into_iter(), 1.0) - 20.0).abs() < f64::EPSILON);
    }
}
