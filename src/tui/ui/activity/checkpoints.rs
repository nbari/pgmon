//! Checkpoint health, frequency, and I/O readout.

use super::{chart_metric_title, round_to_i64_saturating};
use crate::tui::app::{ActivityChartMetric, App, format::format_bytes};
use jiff::Timestamp;
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};

#[cfg(test)]
mod render_tests;
#[cfg(test)]
mod verdict_tests;

/// Render the Checkpoints readout (in place of a chart, since checkpoints are rare
/// discrete events). Shows whether checkpoints are timeout- or `max_wal_size`-driven
/// and how much I/O they cause, with an operator-facing verdict.
pub(super) fn draw_checkpoints_panel(f: &mut Frame, app: &App, area: Rect) {
    let cp = &app.dashboard.summary.checkpoint;
    let total = cp.timed.saturating_add(cp.requested);
    let req_pct = checkpoint_request_pct(cp.timed, cp.requested);
    let mb_per = checkpoint_mb_per(cp.buffers_written, total);
    let write_per = per_checkpoint_ms(cp.write_time_ms, total);
    let sync_per = per_checkpoint_ms(cp.sync_time_ms, total);
    let interval = checkpoint_interval_seconds(Timestamp::now(), cp.stats_reset, total);
    let wal_rate = wal_bytes_per_second(cp.wal_bytes, cp.wal_elapsed_seconds);
    let (verdict, verdict_color) = checkpoint_verdict(
        cp.in_recovery,
        cp.seconds_since_last_checkpoint,
        interval,
        cp.checkpoint_timeout_seconds,
        mb_per,
        write_per + sync_per,
        total,
    );

    let interval_str = interval.map_or_else(|| "-".to_string(), format_seconds_short);
    let last_ckpt_str = {
        let age = cp.seconds_since_last_checkpoint.map_or_else(
            || "-".to_string(),
            |age| format!("{} ago", format_seconds_short(age)),
        );
        if cp.in_recovery {
            format!("{age} (standby)")
        } else {
            age
        }
    };

    let lines = vec![
        checkpoint_metric_line(
            "Interval",
            format!(
                "{interval_str}  (timeout {})",
                format_seconds_short(cp.checkpoint_timeout_seconds)
            ),
        ),
        checkpoint_metric_line("Last ckpt", last_ckpt_str),
        checkpoint_metric_line(
            "Frequency",
            format!(
                "{} timed · {} req  ({req_pct:.0}% req)",
                cp.timed, cp.requested
            ),
        ),
        checkpoint_metric_line(
            "I/O / ckpt",
            format!(
                "{mb_per:.1} MB · write {} · sync {}",
                format_millis(write_per),
                format_millis(sync_per)
            ),
        ),
        checkpoint_metric_line(
            "WAL",
            format!(
                "{}/s · {}",
                format_bytes(round_to_i64_saturating(wal_rate)),
                format_bytes(cp.wal_bytes)
            ),
        ),
        checkpoint_metric_line(
            "Segment",
            format!(
                "seg {} · min {}",
                format_bytes(cp.wal_segment_size_bytes),
                format_megabytes(cp.min_wal_size_mb)
            ),
        ),
        checkpoint_metric_line(
            "Tuning",
            format!(
                "max_wal {} · compl {:.1}",
                format_megabytes(cp.max_wal_size_mb),
                cp.completion_target
            ),
        ),
        Line::from(vec![
            Span::styled("→ ", Style::default().fg(verdict_color)),
            Span::styled(
                verdict,
                Style::default()
                    .fg(verdict_color)
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
    ];

    let title = Line::from(chart_metric_title(ActivityChartMetric::Checkpoints));
    let block = Block::default().borders(Borders::ALL).title(title);
    f.render_widget(Paragraph::new(lines).block(block), area);
}

/// One `label  value` line for the checkpoints readout.
fn checkpoint_metric_line(label: &'static str, value: String) -> Line<'static> {
    Line::from(vec![
        Span::styled(
            format!(" {label:<11}"),
            Style::default().fg(Color::DarkGray),
        ),
        Span::styled(
            value,
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        ),
    ])
}

/// Average megabytes written per checkpoint (buffers are 8 KiB pages).
fn checkpoint_mb_per(buffers_written: i64, count: i64) -> f64 {
    if count <= 0 {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)]
    let bytes = buffers_written.max(0) as f64 * 8192.0;
    #[allow(clippy::cast_precision_loss)]
    let per = bytes / count as f64;
    per / (1024.0 * 1024.0)
}

/// Average milliseconds per checkpoint for a cumulative time counter.
fn per_checkpoint_ms(total_ms: f64, count: i64) -> f64 {
    if count <= 0 {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)]
    let divisor = count as f64;
    (total_ms.max(0.0)) / divisor
}

/// Average seconds between checkpoints since stats were last reset, using the
/// total checkpoint count (`timed + requested`). On low-write systems scheduled
/// checkpoints are often skipped (so `timed` can be 0) while the system still
/// checkpoints on a healthy cadence; dividing by the total reflects the real
/// interval instead of returning nothing.
fn checkpoint_interval_seconds(
    now: Timestamp,
    stats_reset: Option<Timestamp>,
    total: i64,
) -> Option<i64> {
    let reset = stats_reset?;
    if total <= 0 {
        return None;
    }
    let elapsed = now.duration_since(reset).as_secs();
    if elapsed <= 0 {
        return None;
    }
    Some(elapsed / total)
}

/// Average WAL bytes generated per second since `pg_stat_wal` was last reset. A
/// tiny rate is the decisive signal that `max_wal_size` cannot be the checkpoint
/// trigger, regardless of how `PostgreSQL` labels the checkpoints.
fn wal_bytes_per_second(wal_bytes: i64, elapsed_seconds: f64) -> f64 {
    if elapsed_seconds <= 0.0 {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)]
    let bytes = wal_bytes.max(0) as f64;
    bytes / elapsed_seconds
}

/// Format a millisecond duration compactly (`7ms`, `1.2s`).
fn format_millis(ms: f64) -> String {
    if ms < 1000.0 {
        format!("{ms:.0}ms")
    } else {
        format!("{:.1}s", ms / 1000.0)
    }
}

/// Threshold (MiB written per checkpoint) above which frequent checkpoints are
/// treated as genuine `max_wal_size` pressure rather than trivial-I/O churn.
/// Calibrated against a low-write production node that flushed ~0.1 MB/ckpt yet was
/// labelled "wal"/requested by `PostgreSQL` because of forced segment switches.
const CHECKPOINT_MB_PRESSURE_THRESHOLD: f64 = 16.0;

/// A checkpoint that has not completed in more than this multiple of
/// `checkpoint_timeout` indicates a lagging or stalled checkpointer — the genuinely
/// dangerous condition (a restart in this state can trigger very long WAL replay).
const CHECKPOINT_STALE_FACTOR: i64 = 2;

/// Operator verdict for the checkpoints readout, ordered by operational severity.
///
/// The dangerous condition is a **lagging/stalled checkpointer**, not the
/// `max_wal_size` label: if checkpoints stop completing (or take longer than a whole
/// cycle), a restart can force enormous WAL replay. So staleness and overrun are
/// checked first and flagged red. Frequency is only advisory — `PostgreSQL` removed
/// `checkpoint_warning` in 18 and short write bursts are normal — so frequent
/// checkpoints are yellow, and we only mention `max_wal_size` when they also flush
/// real I/O. On a standby the counters describe restartpoints, so the wording
/// adapts. Note: this tool never recommends changing `checkpoint_timeout`, which is
/// an availability/RTO trade-off rather than a throughput knob.
fn checkpoint_verdict(
    in_recovery: bool,
    seconds_since_last: Option<i64>,
    interval_seconds: Option<i64>,
    timeout_seconds: i64,
    mb_per_ckpt: f64,
    total_ms_per_ckpt: f64,
    total: i64,
) -> (&'static str, Color) {
    if total <= 0 {
        return ("No checkpoints yet", Color::DarkGray);
    }
    // 1) Stalled: nothing has completed in well over the timeout.
    let stalled = matches!(
        (seconds_since_last, timeout_seconds),
        (Some(age), timeout)
            if timeout > 0 && age > timeout.saturating_mul(CHECKPOINT_STALE_FACTOR)
    );
    if stalled {
        return if in_recovery {
            ("Restartpointer lagging (stale)", Color::Red)
        } else {
            ("Checkpointer lagging (stale)", Color::Red)
        };
    }
    // 2) Overrunning: an average checkpoint takes longer than a whole cycle to
    //    finish despite doing real I/O — storage cannot keep up.
    let total_ms = round_to_i64_saturating(total_ms_per_ckpt);
    let overrunning =
        timeout_seconds > 0 && mb_per_ckpt > 0.0 && total_ms > timeout_seconds.saturating_mul(1000);
    if overrunning {
        return if in_recovery {
            ("Restartpoints overrun timeout (I/O-bound)", Color::Red)
        } else {
            ("Checkpoints overrun timeout (I/O-bound)", Color::Red)
        };
    }
    // 3) Frequency is advisory: frequent + real I/O hints at max_wal_size; frequent
    //    + trivial I/O is manual/DDL/backup/segment churn, not max_wal_size.
    let too_frequent = matches!(
        (interval_seconds, timeout_seconds),
        (Some(interval), timeout) if timeout > 0 && interval.saturating_mul(2) < timeout
    );
    if too_frequent {
        if mb_per_ckpt >= CHECKPOINT_MB_PRESSURE_THRESHOLD {
            return ("Frequent + I/O: consider max_wal_size", Color::Yellow);
        }
        return ("Frequent low-I/O: manual/DDL/backup", Color::Yellow);
    }
    if in_recovery {
        ("Healthy (restartpoints keeping up)", Color::Green)
    } else {
        ("Healthy (timeout-paced)", Color::Green)
    }
}

/// Share of requested checkpoints, including manual checkpoints.
/// Interpret alongside the checkpoint interval and I/O per checkpoint.
fn checkpoint_request_pct(timed: i64, requested: i64) -> f64 {
    let total = timed.saturating_add(requested);
    if total <= 0 {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)]
    let pct = requested as f64 / total as f64 * 100.0;
    pct
}

/// Format a duration given in whole seconds compactly (e.g. `30s`, `5min`,
/// `1m30s`), used for the `checkpoint_timeout` setting.
fn format_seconds_short(seconds: i64) -> String {
    let seconds = seconds.max(0);
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds % 60 == 0 {
        format!("{}min", seconds / 60)
    } else {
        format!("{}m{}s", seconds / 60, seconds % 60)
    }
}

/// Format a size given in whole megabytes (as `PostgreSQL` reports `max_wal_size`)
/// using the shared byte formatter (e.g. `1.0 GiB`).
fn format_megabytes(megabytes: i64) -> String {
    format_bytes(megabytes.saturating_mul(1024 * 1024))
}
