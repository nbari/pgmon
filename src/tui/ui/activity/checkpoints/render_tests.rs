//! Rendering and unit conversions for the checkpoint panel.

use super::super::draw_dashboard;
use super::*;

#[test]
fn test_checkpoint_request_pct() {
    // No checkpoints yet → 0%.
    assert!((checkpoint_request_pct(0, 0) - 0.0).abs() < f64::EPSILON);
    // All timed → 0% requested (healthy: driven by checkpoint_timeout).
    assert!((checkpoint_request_pct(33, 0) - 0.0).abs() < f64::EPSILON);
    // All requested → 100% (driven by max_wal_size).
    assert!((checkpoint_request_pct(0, 5) - 100.0).abs() < f64::EPSILON);
    // Mixed.
    assert!((checkpoint_request_pct(3, 1) - 25.0).abs() < f64::EPSILON);
}

#[test]
fn test_format_seconds_short() {
    assert_eq!(format_seconds_short(30), "30s");
    assert_eq!(format_seconds_short(300), "5min");
    assert_eq!(format_seconds_short(90), "1m30s");
    assert_eq!(format_seconds_short(-5), "0s");
}

#[test]
fn test_format_megabytes() {
    assert_eq!(format_megabytes(1024), "1.0 GiB");
    assert_eq!(format_megabytes(0), "0 B");
}

#[test]
#[allow(clippy::unwrap_used)]
fn test_dashboard_renders_checkpoints_panel_when_selected() {
    use ratatui::{Terminal, backend::TestBackend};
    let mut app = crate::tui::app::App::new_for_test(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "",
        crate::config::Config::default(),
    );
    app.activity_chart_metric = crate::tui::app::ActivityChartMetric::Checkpoints;
    app.dashboard.summary.checkpoint.timed = 55;
    app.dashboard.summary.checkpoint.requested = 0;
    app.dashboard.summary.checkpoint.buffers_written = 20341;
    app.dashboard.summary.checkpoint.write_time_ms = 658_434.0;
    app.dashboard.summary.checkpoint.sync_time_ms = 363.0;
    app.dashboard.summary.checkpoint.checkpoint_timeout_seconds = 300;
    app.dashboard.summary.checkpoint.max_wal_size_mb = 1024;
    app.dashboard.summary.checkpoint.completion_target = 0.9;
    app.dashboard.summary.checkpoint.min_wal_size_mb = 80;
    app.dashboard.summary.checkpoint.wal_segment_size_bytes = 64 * 1024 * 1024;
    app.dashboard.summary.checkpoint.wal_bytes = 5 * 1024 * 1024 * 1024;
    app.dashboard.summary.checkpoint.wal_elapsed_seconds = 3600.0;

    let backend = TestBackend::new(120, 40);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|f| draw_dashboard(f, &mut app, f.area()))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(ratatui::buffer::Cell::symbol)
        .collect();
    assert!(text.contains("Checkpoints"), "panel title not visible");
    assert!(text.contains("Frequency"), "frequency row not visible");
    assert!(text.contains("I/O / ckpt"), "I/O row not visible");
    assert!(text.contains("WAL"), "WAL row not visible");
    assert!(text.contains("Segment"), "WAL segment row not visible");
    assert!(text.contains("seg"), "WAL segment size not visible");
    assert!(
        text.contains("64.0 MiB"),
        "64 MiB WAL segment size not rendered correctly"
    );
    assert!(text.contains("Healthy"), "verdict not visible");
}

#[test]
#[allow(clippy::unwrap_used)]
fn test_checkpoints_panel_low_write_is_healthy_not_max_wal() {
    // Reproduces the field false positive: a low-write node with 0 timed and
    // 100% requested checkpoints at the timeout cadence, flushing ~0.1 MB each,
    // must read Healthy rather than "raise max_wal_size".
    use jiff::SignedDuration;
    use ratatui::{Terminal, backend::TestBackend};
    let mut app = crate::tui::app::App::new_for_test(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "",
        crate::config::Config::default(),
    );
    app.activity_chart_metric = crate::tui::app::ActivityChartMetric::Checkpoints;
    let cp = &mut app.dashboard.summary.checkpoint;
    cp.timed = 0;
    cp.requested = 309;
    cp.buffers_written = 3918; // ~0.1 MB/ckpt
    cp.write_time_ms = 375_100.0;
    cp.sync_time_ms = 1087.0;
    cp.checkpoint_timeout_seconds = 1800;
    cp.max_wal_size_mb = 2048;
    cp.min_wal_size_mb = 512;
    cp.completion_target = 0.9;
    cp.wal_segment_size_bytes = 128 * 1024 * 1024;
    cp.wal_bytes = 36_949_392; // ~37 MB total
    cp.wal_elapsed_seconds = 362_671.0; // ~100 B/s
    // ~309 checkpoints over the elapsed window → ~20 min interval.
    cp.stats_reset = Some(Timestamp::now() - SignedDuration::from_secs(362_671));

    let backend = TestBackend::new(120, 40);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|f| draw_dashboard(f, &mut app, f.area()))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(ratatui::buffer::Cell::symbol)
        .collect();
    assert!(text.contains("Healthy"), "expected Healthy verdict");
    assert!(
        !text.contains("raise max_wal_size"),
        "must not recommend raising max_wal_size on a low-write node"
    );
}

#[test]
#[allow(clippy::unwrap_used)]
fn test_checkpoints_panel_flags_stalled_checkpointer() {
    // A checkpointer that hasn't completed in well over checkpoint_timeout is the
    // genuinely dangerous condition: it must be surfaced (red "lagging"), and the
    // "Last ckpt" age must be visible to the operator.
    use jiff::SignedDuration;
    use ratatui::{Terminal, backend::TestBackend};
    let mut app = crate::tui::app::App::new_for_test(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "",
        crate::config::Config::default(),
    );
    app.activity_chart_metric = crate::tui::app::ActivityChartMetric::Checkpoints;
    let cp = &mut app.dashboard.summary.checkpoint;
    cp.timed = 10;
    cp.requested = 5;
    cp.buffers_written = 5_000_000;
    cp.write_time_ms = 1_000_000.0;
    cp.sync_time_ms = 50_000.0;
    cp.checkpoint_timeout_seconds = 300; // 5 min
    cp.max_wal_size_mb = 1024;
    cp.completion_target = 0.9;
    cp.stats_reset = Some(Timestamp::now() - SignedDuration::from_secs(3600));
    // Last checkpoint completed 50 minutes ago vs a 5-minute timeout → stalled.
    cp.seconds_since_last_checkpoint = Some(3000);

    let backend = TestBackend::new(120, 40);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|f| draw_dashboard(f, &mut app, f.area()))
        .unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(ratatui::buffer::Cell::symbol)
        .collect();
    assert!(text.contains("Last ckpt"), "Last ckpt row not visible");
    assert!(
        text.contains("lagging"),
        "stalled checkpointer must be flagged as lagging"
    );
}

#[test]
fn test_checkpoint_mb_per() {
    // 20341 buffers (8 KiB) over 55 checkpoints ≈ 2.9 MB each.
    let mb = checkpoint_mb_per(20341, 55);
    assert!((mb - 2.89).abs() < 0.05, "got {mb}");
    assert!((checkpoint_mb_per(100, 0) - 0.0).abs() < f64::EPSILON);
}

#[test]
fn test_per_checkpoint_ms() {
    assert!((per_checkpoint_ms(363.0, 55) - 6.6).abs() < 0.1);
    assert!((per_checkpoint_ms(100.0, 0) - 0.0).abs() < f64::EPSILON);
}

#[test]
fn test_format_millis() {
    assert_eq!(format_millis(7.0), "7ms");
    assert_eq!(format_millis(1500.0), "1.5s");
}

#[test]
fn test_checkpoint_interval_seconds() {
    let reset = Some(Timestamp::constant(1_000_000, 0));
    let now = Timestamp::constant(1_003_000, 0);
    // 3000s elapsed over 10 total checkpoints → 300s interval.
    assert_eq!(checkpoint_interval_seconds(now, reset, 10), Some(300));
    // Even with 0 timed checkpoints, a non-zero total still yields an interval
    // (low-write systems skip scheduled checkpoints but still checkpoint).
    assert_eq!(checkpoint_interval_seconds(now, reset, 6), Some(500));
    // No checkpoints at all → no interval.
    assert_eq!(checkpoint_interval_seconds(now, reset, 0), None);
    assert_eq!(checkpoint_interval_seconds(now, None, 10), None);
}
