//! Row shaping, selection, and Activity samples.

use super::*;

#[test]
fn test_clamp_selected_row_handles_shorter_data() {
    assert_eq!(clamp_selected_row(Some(10), 5), Some(4));
    assert_eq!(clamp_selected_row(Some(2), 5), Some(2));
    assert_eq!(clamp_selected_row(Some(0), 0), None);
}

#[test]
fn test_count_sessions_tracks_waiting_and_idle_states() {
    let sessions = vec![
        create_test_session("1", "active", ""),
        create_test_session("2", "idle", ""),
        create_test_session("3", "active", "Lock: relation"),
    ];
    let counts = count_sessions(&sessions);
    assert_eq!(counts.total, 3);
    assert_eq!(counts.active, 2);
    assert_eq!(counts.idle, 1);
    assert_eq!(counts.waiting, 1);
}

#[test]
fn test_count_sessions_does_not_count_blockers_as_waiting() {
    let mut blocker = create_test_session("1", "active", "");
    blocker.blocked_count = 2;
    let mut waiter = create_test_session("2", "active", "");
    waiter.blocked_by_count = 1;

    let counts = count_sessions(&[blocker, waiter]);

    assert_eq!(counts.waiting, 1);
}

#[test]
#[allow(clippy::unwrap_used)]
fn test_filter_activity_sessions_active_includes_only_active_rows() {
    let sessions = vec![
        create_test_session("1", "active", ""),
        create_test_session("2", "idle", ""),
    ];
    let filtered = filter_activity_sessions(&sessions, ActivitySubview::Active);
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered.first().unwrap().pid, "1");
}

#[test]
fn test_filter_activity_sessions_all_includes_every_session() {
    // The "All" subview is unfiltered: every session, including plain idle, is kept.
    let sessions = vec![
        create_test_session("1", "active", ""),
        create_test_session("2", "idle", ""),
        create_test_session("3", "idle in transaction", ""),
    ];
    let filtered = filter_activity_sessions(&sessions, ActivitySubview::All);
    assert_eq!(filtered.len(), 3);
}

#[test]
#[allow(clippy::unwrap_used)]
fn test_sorted_activity_sessions_prefers_blocker_count_in_blocking_view() {
    let mut s1 = create_test_session("1", "active", "");
    s1.blocked_count = 5;
    let mut s2 = create_test_session("2", "active", "");
    s2.blocked_count = 10;

    let sorted = sorted_activity_sessions(vec![s1, s2], ActivitySubview::Blocking);
    assert_eq!(sorted.first().unwrap().pid, "2");
}

// Use the seven columns returned by PgClient::fetch_statements. Each sort key
// has a different winner, so accidentally sorting by an adjacent column fails.
fn statement_rows() -> Vec<Vec<String>> {
    [
        ["db", "most calls", "20", "2", "10", "0", "0"],
        ["db", "highest mean", "30", "30", "1", "0", "0"],
        ["db", "highest total", "40", "10", "4", "0", "0"],
    ]
    .into_iter()
    .map(|row| row.into_iter().map(str::to_owned).collect())
    .collect()
}

#[test]
fn test_sort_statement_rows_by_calls_desc() {
    let sorted = sort_statement_rows(statement_rows(), "calls");
    assert_eq!(
        sorted
            .first()
            .and_then(|row| row.get(1))
            .map(String::as_str),
        Some("most calls")
    );
}

#[test]
fn test_sort_statement_rows_by_total_time_desc() {
    let sorted = sort_statement_rows(statement_rows(), "total_time");
    assert_eq!(
        sorted
            .first()
            .and_then(|row| row.get(1))
            .map(String::as_str),
        Some("highest total")
    );
}

#[test]
fn test_sort_statement_rows_by_mean_time_desc() {
    let sorted = sort_statement_rows(statement_rows(), "mean_time");
    assert_eq!(
        sorted
            .first()
            .and_then(|row| row.get(1))
            .map(String::as_str),
        Some("highest mean")
    );
}

#[test]
fn test_format_activity_query_returns_replica_slot_label_for_walsender() {
    let mut session = create_test_session("1", "active", "");
    session.backend_type = "walsender".to_string();
    session.query = "START_REPLICATION SLOT \"replica_a\" 0/0 TIMELINE 1".to_string();

    assert_eq!(format_activity_query(&session), "replica replica_a");
}

#[test]
fn test_format_activity_query_preserves_regular_queries() {
    let session = create_test_session("1", "active", "");

    assert_eq!(format_activity_query(&session), "SELECT 1");
}

#[test]
fn test_prepare_table_data_sorts_statements_before_applying_top_n() {
    let app = App::new(
        String::new(),
        0,
        None,
        1000,
        1,
        "statements",
        "calls",
        crate::config::Config::default(),
    );
    let processed = app.prepare_table_data(statement_rows());
    assert_eq!(processed.len(), 1);
    assert_eq!(
        processed
            .first()
            .and_then(|row| row.get(1))
            .map(String::as_str),
        Some("most calls")
    );
}

#[test]
fn test_prepare_table_data_handles_all_tabs() {
    let app = App::new(
        String::new(),
        0,
        None,
        1000,
        10,
        "activity",
        "",
        crate::config::Config::default(),
    );

    let data = vec![vec!["row".into()]];
    let processed = app.prepare_table_data(data.clone());
    assert_eq!(processed.len(), 1);
}

#[test]
fn test_prepare_table_data_top_n_zero_shows_all_rows() {
    // top_n == 0 is the "All" sentinel: no truncation should occur.
    let app = App::new(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "",
        crate::config::Config::default(),
    );

    let data: Vec<Vec<String>> = (0..25).map(|i| vec![i.to_string()]).collect();
    let processed = app.prepare_table_data(data);
    assert_eq!(processed.len(), 25);
}

#[test]
fn test_prepare_table_data_top_n_limits_rows() {
    // A positive top_n caps the number of displayed rows.
    let app = App::new(
        String::new(),
        0,
        None,
        1000,
        3,
        "activity",
        "",
        crate::config::Config::default(),
    );

    let data: Vec<Vec<String>> = (0..25).map(|i| vec![i.to_string()]).collect();
    let processed = app.prepare_table_data(data);
    assert_eq!(processed.len(), 3);
}

#[test]
fn test_apply_activity_session_view_top_n_zero_keeps_all_sessions() {
    // top_n == 0 must keep every matching session in the Activity view.
    let mut app = App::new(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "",
        crate::config::Config::default(),
    );
    app.activity_sessions = (0..12)
        .map(|i| create_test_session(&i.to_string(), "active", ""))
        .collect();

    app.apply_activity_session_view();
    assert_eq!(app.dashboard.sessions.len(), 12);
}

#[test]
fn test_apply_activity_session_view_top_n_limits_sessions() {
    // A positive top_n caps the number of sessions shown in the Activity view.
    let mut app = App::new(
        String::new(),
        0,
        None,
        1000,
        4,
        "activity",
        "",
        crate::config::Config::default(),
    );
    app.activity_sessions = (0..12)
        .map(|i| create_test_session(&i.to_string(), "active", ""))
        .collect();

    app.apply_activity_session_view();
    assert_eq!(app.dashboard.sessions.len(), 4);
}

#[test]
fn test_handle_key_event_all_subview_includes_idle_sessions() {
    // Pressing 'A' selects the unfiltered "All" subview, which lists plain idle
    // sessions that the default "Active" subview hides.
    let mut app = App::new(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "",
        crate::config::Config::default(),
    );
    app.activity_sessions = vec![
        create_test_session("1", "active", ""),
        create_test_session("2", "idle", ""),
        create_test_session("3", "idle in transaction", ""),
    ];

    // Default subview is Active: only the active session is shown.
    app.apply_activity_session_view();
    assert_eq!(app.dashboard.sessions.len(), 1);

    app.handle_key_event(KeyEvent::new(KeyCode::Char('A'), KeyModifiers::SHIFT));

    assert_eq!(app.activity_subview, ActivitySubview::All);
    assert_eq!(app.dashboard.sessions.len(), 3);
    assert!(
        app.dashboard
            .sessions
            .iter()
            .any(|session| session.state == "idle")
    );
}

#[test]
fn test_top_n_modal_highlights_all_when_limit_is_zero() {
    // With the default limit of 0 ("All"), opening the display-limit modal should
    // pre-select the "All" entry (the 0 sentinel in the options list).
    let mut app = App::new(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "",
        crate::config::Config::default(),
    );

    app.toggle_top_n_modal();
    let selected_is_all = app
        .top_n_modal
        .as_ref()
        .is_some_and(|modal| modal.options.get(modal.selected_index) == Some(&0));
    assert!(selected_is_all);
}

#[test]
fn test_can_export_current_view_only_for_activity_and_statements() {
    let activity_app = App::new(
        String::new(),
        0,
        None,
        1000,
        10,
        "activity",
        "",
        crate::config::Config::default(),
    );
    assert!(activity_app.can_export_current_view());

    let statements_app = App::new(
        String::new(),
        0,
        None,
        1000,
        10,
        "statements",
        "",
        crate::config::Config::default(),
    );
    assert!(statements_app.can_export_current_view());

    let mut database_app = App::new(
        String::new(),
        0,
        None,
        1000,
        10,
        "activity",
        "",
        crate::config::Config::default(),
    );
    database_app.set_tab(Tab::Database);
    assert!(!database_app.can_export_current_view());
}

#[test]
fn test_parse_rate_value_defaults_invalid_values_to_zero() {
    assert!(parse_rate_value("-").abs() < f64::EPSILON);
    assert!(parse_rate_value("").abs() < f64::EPSILON);
    assert!(parse_rate_value("bad").abs() < f64::EPSILON);
    assert!((parse_rate_value("12.5") - 12.5).abs() < f64::EPSILON);
}

#[test]
fn test_push_activity_chart_history_parses_summary_rates() {
    let mut app = App::new(
        "postgres://localhost/postgres".to_string(),
        3000,
        None,
        1000,
        10,
        "activity",
        "total_time",
        crate::config::Config::default(),
    );
    app.dashboard.summary.session_counts.active = 3;
    app.dashboard.summary.session_counts.idle = 5;
    app.dashboard.summary.session_counts.total = 8;
    app.dashboard.summary.rates.tps = "12.5".to_string();
    app.dashboard.summary.rates.inserts_per_sec = "1.5".to_string();
    app.dashboard.summary.rates.updates_per_sec = "2.5".to_string();
    app.dashboard.summary.rates.deletes_per_sec = "3.5".to_string();
    app.dashboard.summary.rates.temp_bytes_per_sec = "-".to_string();
    app.dashboard.summary.rates.growth_bytes_per_sec = "2048".to_string();

    app.push_activity_chart_history();

    assert_eq!(
        app.dashboard.chart_history.connections.back(),
        Some(&(3, 5, 8))
    );
    assert_eq!(app.dashboard.chart_history.tps.back(), Some(&12.5));
    assert_eq!(
        app.dashboard.chart_history.inserts_per_sec.back(),
        Some(&1.5)
    );
    assert_eq!(
        app.dashboard.chart_history.updates_per_sec.back(),
        Some(&2.5)
    );
    assert_eq!(
        app.dashboard.chart_history.deletes_per_sec.back(),
        Some(&3.5)
    );
    assert_eq!(
        app.dashboard.chart_history.temp_bytes_per_sec.back(),
        Some(&0.0)
    );
    assert_eq!(
        app.dashboard.chart_history.growth_bytes_per_sec.back(),
        Some(&2048.0)
    );
}
