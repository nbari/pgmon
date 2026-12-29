//! Boundary cases for checkpoint health and operator verdicts.

use super::*;

#[test]
fn test_checkpoint_verdict() {
    // Args: (in_recovery, age_since_last, interval, timeout, mb, total_ms, total).
    // No checkpoints yet.
    assert_eq!(
        checkpoint_verdict(false, None, None, 1800, 0.0, 0.0, 0).1,
        Color::DarkGray
    );

    // Field false positive: low-write, at-timeout, trivial I/O, recent ckpt.
    let (msg, color) = checkpoint_verdict(false, Some(600), Some(1200), 1800, 0.1, 1200.0, 309);
    assert_eq!(color, Color::Green);
    assert_eq!(msg, "Healthy (timeout-paced)");

    // Stalled checkpointer (age > 2x timeout) is the dangerous case → red.
    let (msg, color) = checkpoint_verdict(false, Some(4000), Some(1200), 1800, 0.1, 1200.0, 309);
    assert_eq!(color, Color::Red);
    assert_eq!(msg, "Checkpointer lagging (stale)");

    // Overrunning: average checkpoint exceeds a whole cycle, with real I/O → red.
    let (msg, color) =
        checkpoint_verdict(false, Some(600), Some(1700), 1800, 50.0, 2_000_000.0, 100);
    assert_eq!(color, Color::Red);
    assert_eq!(msg, "Checkpoints overrun timeout (I/O-bound)");

    // Frequent + real I/O → advisory yellow, mentions max_wal_size.
    let (msg, color) = checkpoint_verdict(false, Some(300), Some(300), 1800, 32.0, 500.0, 200);
    assert_eq!(color, Color::Yellow);
    assert_eq!(msg, "Frequent + I/O: consider max_wal_size");

    // Frequent + trivial I/O → manual/DDL/backup, not max_wal_size.
    let (msg, color) = checkpoint_verdict(false, Some(300), Some(300), 1800, 0.1, 50.0, 200);
    assert_eq!(color, Color::Yellow);
    assert_eq!(msg, "Frequent low-I/O: manual/DDL/backup");

    // Standby uses restartpoint wording.
    assert_eq!(
        checkpoint_verdict(true, Some(600), Some(1200), 1800, 0.1, 1200.0, 50).0,
        "Healthy (restartpoints keeping up)"
    );
    assert_eq!(
        checkpoint_verdict(true, Some(5000), Some(1200), 1800, 0.1, 1200.0, 50).0,
        "Restartpointer lagging (stale)"
    );

    // Unknown staleness/interval must not false-alarm.
    assert_eq!(
        checkpoint_verdict(false, None, None, 1800, 100.0, 10.0, 55).1,
        Color::Green
    );
}

#[test]
fn test_wal_bytes_per_second() {
    // ~37 MB over ~362k seconds ≈ 100 B/s (the observed low-write node).
    let rate = wal_bytes_per_second(36_949_392, 362_671.0);
    assert!((rate - 101.9).abs() < 1.0, "got {rate}");
    assert!((wal_bytes_per_second(1000, 0.0) - 0.0).abs() < f64::EPSILON);
    assert!((wal_bytes_per_second(-5, 10.0) - 0.0).abs() < f64::EPSILON);
}

/// Documented decision matrix for `checkpoint_verdict`, ordered by severity:
/// a lagging/stalled or overrunning checkpointer (red) is the dangerous case and
/// outranks frequency (yellow advisory). Only "frequent AND real I/O" mentions
/// `max_wal_size`. Timeout is 1800s unless noted, so: stale if age over 3600s,
/// overrun if avg total over 1.8M ms (with I/O), too-frequent if interval < 900s.
#[test]
#[allow(clippy::too_many_lines)]
fn test_checkpoint_verdict_matrix() {
    struct Case {
        name: &'static str,
        in_recovery: bool,
        age: Option<i64>,
        interval: Option<i64>,
        timeout: i64,
        mb: f64,
        total_ms: f64,
        total: i64,
        msg: &'static str,
        color: Color,
    }
    let cases = [
        Case {
            name: "no checkpoints since reset",
            in_recovery: false,
            age: None,
            interval: None,
            timeout: 1800,
            mb: 0.0,
            total_ms: 0.0,
            total: 0,
            msg: "No checkpoints yet",
            color: Color::DarkGray,
        },
        Case {
            name: "field false positive: 100% requested, at-timeout, trivial I/O",
            in_recovery: false,
            age: Some(600),
            interval: Some(1200),
            timeout: 1800,
            mb: 0.1,
            total_ms: 1200.0,
            total: 309,
            msg: "Healthy (timeout-paced)",
            color: Color::Green,
        },
        Case {
            name: "write-heavy but completes within the cycle: big I/O is normal",
            in_recovery: false,
            age: Some(1700),
            interval: Some(1800),
            timeout: 1800,
            mb: 200.0,
            total_ms: 600_000.0,
            total: 480,
            msg: "Healthy (timeout-paced)",
            color: Color::Green,
        },
        Case {
            name: "genuine WAL pressure: frequent + heavy I/O",
            in_recovery: false,
            age: Some(200),
            interval: Some(300),
            timeout: 1800,
            mb: 64.0,
            total_ms: 5000.0,
            total: 600,
            msg: "Frequent + I/O: consider max_wal_size",
            color: Color::Yellow,
        },
        Case {
            name: "frequent manual CHECKPOINT cron: low I/O, not max_wal_size",
            in_recovery: false,
            age: Some(200),
            interval: Some(300),
            timeout: 1800,
            mb: 0.1,
            total_ms: 50.0,
            total: 600,
            msg: "Frequent low-I/O: manual/DDL/backup",
            color: Color::Yellow,
        },
        Case {
            name: "frequent large-segment forced switches: low I/O",
            in_recovery: false,
            age: Some(100),
            interval: Some(120),
            timeout: 1800,
            mb: 0.1,
            total_ms: 50.0,
            total: 900,
            msg: "Frequent low-I/O: manual/DDL/backup",
            color: Color::Yellow,
        },
        Case {
            name: "stalled checkpointer: no completion in over 2x timeout",
            in_recovery: false,
            age: Some(5400),
            interval: Some(1200),
            timeout: 1800,
            mb: 0.1,
            total_ms: 1200.0,
            total: 309,
            msg: "Checkpointer lagging (stale)",
            color: Color::Red,
        },
        Case {
            name: "I/O-bound overrun: checkpoint takes longer than a whole cycle",
            in_recovery: false,
            age: Some(1700),
            interval: Some(1700),
            timeout: 1800,
            mb: 30.0,
            total_ms: 3_130_000.0,
            total: 100,
            msg: "Checkpoints overrun timeout (I/O-bound)",
            color: Color::Red,
        },
        Case {
            name: "precedence: stalled outranks frequency",
            in_recovery: false,
            age: Some(4000),
            interval: Some(200),
            timeout: 1800,
            mb: 64.0,
            total_ms: 5000.0,
            total: 700,
            msg: "Checkpointer lagging (stale)",
            color: Color::Red,
        },
        Case {
            name: "precedence: overrun outranks frequency",
            in_recovery: false,
            age: Some(600),
            interval: Some(200),
            timeout: 1800,
            mb: 64.0,
            total_ms: 2_000_000.0,
            total: 700,
            msg: "Checkpoints overrun timeout (I/O-bound)",
            color: Color::Red,
        },
        Case {
            name: "unknown interval, heavy I/O: cannot judge frequency, stay calm",
            in_recovery: false,
            age: Some(600),
            interval: None,
            timeout: 1800,
            mb: 500.0,
            total_ms: 100.0,
            total: 55,
            msg: "Healthy (timeout-paced)",
            color: Color::Green,
        },
        Case {
            name: "unknown timeout (misconfig): never trip any threshold",
            in_recovery: false,
            age: Some(99_999),
            interval: Some(1),
            timeout: 0,
            mb: 500.0,
            total_ms: 9_999_999.0,
            total: 55,
            msg: "Healthy (timeout-paced)",
            color: Color::Green,
        },
        Case {
            name: "standby healthy: restartpoints keeping up",
            in_recovery: true,
            age: Some(600),
            interval: Some(1200),
            timeout: 1800,
            mb: 0.1,
            total_ms: 1200.0,
            total: 50,
            msg: "Healthy (restartpoints keeping up)",
            color: Color::Green,
        },
        Case {
            name: "standby stalled: restartpointer lagging",
            in_recovery: true,
            age: Some(5400),
            interval: Some(1200),
            timeout: 1800,
            mb: 0.1,
            total_ms: 1200.0,
            total: 50,
            msg: "Restartpointer lagging (stale)",
            color: Color::Red,
        },
        Case {
            name: "standby overrun: restartpoints I/O-bound",
            in_recovery: true,
            age: Some(1700),
            interval: Some(1700),
            timeout: 1800,
            mb: 30.0,
            total_ms: 3_130_000.0,
            total: 100,
            msg: "Restartpoints overrun timeout (I/O-bound)",
            color: Color::Red,
        },
        Case {
            name: "short timeout (5min) low-write: 4min cadence is healthy",
            in_recovery: false,
            age: Some(240),
            interval: Some(240),
            timeout: 300,
            mb: 0.1,
            total_ms: 50.0,
            total: 200,
            msg: "Healthy (timeout-paced)",
            color: Color::Green,
        },
    ];
    for c in cases {
        let (msg, color) = checkpoint_verdict(
            c.in_recovery,
            c.age,
            c.interval,
            c.timeout,
            c.mb,
            c.total_ms,
            c.total,
        );
        assert_eq!(msg, c.msg, "msg for case: {}", c.name);
        assert_eq!(color, c.color, "color for case: {}", c.name);
    }
}

/// Exact threshold boundaries, so re-tuning a constant cannot silently flip a
/// verdict without a failing test.
#[test]
fn test_checkpoint_verdict_boundaries() {
    // Staleness boundary: stale iff age > STALE_FACTOR*timeout (strict).
    // age == 2*timeout is NOT stale; one second over is.
    assert_eq!(
        checkpoint_verdict(false, Some(3600), Some(1200), 1800, 0.1, 1200.0, 100).0,
        "Healthy (timeout-paced)",
        "age == 2x timeout must not be stale"
    );
    assert_eq!(
        checkpoint_verdict(false, Some(3601), Some(1200), 1800, 0.1, 1200.0, 100).0,
        "Checkpointer lagging (stale)",
        "age just over 2x timeout is stale"
    );

    // Overrun boundary: overrun iff avg total > timeout*1000 (strict) AND I/O > 0.
    assert_eq!(
        checkpoint_verdict(false, Some(600), Some(1700), 1800, 1.0, 1_800_000.0, 100).0,
        "Healthy (timeout-paced)",
        "total == timeout is not yet overrun"
    );
    assert_eq!(
        checkpoint_verdict(false, Some(600), Some(1700), 1800, 1.0, 1_800_001.0, 100).0,
        "Checkpoints overrun timeout (I/O-bound)",
        "total just over timeout is overrun"
    );
    assert_eq!(
        checkpoint_verdict(false, Some(600), Some(1700), 1800, 0.0, 5_000_000.0, 100).0,
        "Healthy (timeout-paced)",
        "overrun requires real I/O (mb > 0)"
    );

    // Frequency boundary: too_frequent iff interval*2 < timeout (strict).
    assert_eq!(
        checkpoint_verdict(false, Some(600), Some(900), 1800, 64.0, 50.0, 100).0,
        "Healthy (timeout-paced)",
        "interval == timeout/2 must not be too frequent"
    );
    assert_eq!(
        checkpoint_verdict(false, Some(600), Some(899), 1800, 64.0, 50.0, 100).0,
        "Frequent + I/O: consider max_wal_size",
        "interval just below timeout/2 must be too frequent"
    );

    // MB pressure boundary at exactly 16.0 (>= trips).
    assert_eq!(
        checkpoint_verdict(
            false,
            Some(600),
            Some(300),
            1800,
            CHECKPOINT_MB_PRESSURE_THRESHOLD,
            50.0,
            100
        )
        .0,
        "Frequent + I/O: consider max_wal_size",
        "mb == threshold counts as pressure"
    );
    assert_eq!(
        checkpoint_verdict(
            false,
            Some(600),
            Some(300),
            1800,
            CHECKPOINT_MB_PRESSURE_THRESHOLD - 0.1,
            50.0,
            100
        )
        .0,
        "Frequent low-I/O: manual/DDL/backup",
        "mb just below threshold is not pressure"
    );
}
