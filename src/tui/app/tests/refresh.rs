//! Request completion, offline recovery, and refresh timing.

use super::*;

#[test]
fn test_handle_refresh_result_keeps_last_data_when_refresh_fails_after_connect() {
    let mut app = App::new(
        "postgres://localhost/postgres".to_string(),
        3000,
        None,
        1000,
        10,
        "statements",
        "total_time",
        crate::config::Config::default(),
    );
    app.has_loaded_once = true;
    app.last_refresh = instant_secs_ago(3);
    app.data = vec![vec!["existing".to_string()]];

    let (tx, rx) = mpsc::channel();
    app.pending_request = Some(PendingRequest {
        kind: PendingRequestKind::Refresh,
        rx,
        started_at: Instant::now(),
        refresh_view: Some((app.current_tab, app.database_view.clone())),
    });
    let send_result = tx.send(Err(crate::pg::client::DbError::transient(
        "connection lost while refreshing activity",
    )));
    assert!(send_result.is_ok());

    app.handle_refresh_result();

    assert!(app.error_state.is_none());
    assert!(app.is_offline());
    assert_eq!(app.data, vec![vec!["existing".to_string()]]);
    assert!(app.pending_request.is_none());
}

#[test]
fn test_handle_refresh_result_startup_failure_remains_blocking() {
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

    let (tx, rx) = mpsc::channel();
    app.pending_request = Some(PendingRequest {
        kind: PendingRequestKind::Refresh,
        rx,
        started_at: Instant::now(),
        refresh_view: Some((app.current_tab, app.database_view.clone())),
    });
    let send_result = tx.send(Err(crate::pg::client::DbError::transient(
        "startup connect failed",
    )));
    assert!(send_result.is_ok());

    app.handle_refresh_result();

    assert!(app.error_state.is_some());
    assert!(!app.is_offline());
}

#[test]
fn test_handle_refresh_result_success_clears_offline_state() {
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
    app.has_loaded_once = true;
    app.connection_status = ConnectionStatus::Offline(OfflineState {
        last_error: "connection lost".to_string(),
        failed_attempts: 2,
        next_retry_at: Instant::now() + Duration::from_secs(5),
        last_successful_refresh_at: Some(instant_secs_ago(10)),
    });

    let (tx, rx) = mpsc::channel();
    app.pending_request = Some(PendingRequest {
        kind: PendingRequestKind::Refresh,
        rx,
        started_at: instant_secs_ago(2),
        refresh_view: Some((app.current_tab, app.database_view.clone())),
    });
    let send_result = tx.send(Ok(RefreshPayload::Explain(
        super::super::ExplainPlanState {
            plan: vec!["Seq Scan".to_string()],
            explain_mode: ExplainMode::Estimated,
            auto_explain_summary: "auto_explain: enabled".to_string(),
            auto_explain_hint: None,
        },
    )));
    assert!(send_result.is_ok());

    app.handle_refresh_result();

    assert!(!app.is_offline());
    assert!(app.error_state.is_none());
    assert!(app.explain_plan.is_some());
}

#[test]
fn test_handle_refresh_result_disconnected_refresh_sets_offline() {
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
    app.has_loaded_once = true;
    app.last_refresh = instant_secs_ago(2);

    let (tx, rx) = mpsc::channel::<DbResult<RefreshPayload>>();
    drop(tx);
    app.pending_request = Some(PendingRequest {
        kind: PendingRequestKind::Refresh,
        rx,
        started_at: Instant::now(),
        refresh_view: Some((app.current_tab, app.database_view.clone())),
    });

    app.handle_refresh_result();

    assert!(app.is_offline());
    assert!(app.error_state.is_none());
}

#[test]
fn test_handle_key_event_manual_reconnect_starts_request() {
    let mut app = App::new(
        "not a dsn".to_string(),
        3000,
        None,
        1000,
        10,
        "activity",
        "total_time",
        crate::config::Config::default(),
    );
    app.has_loaded_once = true;
    app.connection_status = ConnectionStatus::Offline(OfflineState {
        last_error: "connection lost".to_string(),
        failed_attempts: 1,
        next_retry_at: Instant::now() + Duration::from_secs(30),
        last_successful_refresh_at: Some(instant_secs_ago(5)),
    });

    app.handle_key_event(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::NONE));

    assert!(app.pending_request.is_some());
}

#[test]
fn test_handle_request_failure_refresh_tracks_offline_backoff() {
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
    app.has_loaded_once = true;
    app.last_refresh = instant_secs_ago(4);

    app.handle_request_failure(
        PendingRequestKind::Refresh,
        &crate::pg::client::DbError::transient("connection lost\nwith extra detail"),
    );

    let Some(offline) = app.offline_state() else {
        panic!("refresh failure should set offline state");
    };
    assert_eq!(offline.last_error, "connection lost");
    assert_eq!(offline.failed_attempts, 1);
    assert!(offline.next_retry_at > Instant::now());
    assert!(app.connection_health.last_error.is_some());
    assert!(app.connection_meta.is_none());
}

#[test]
fn test_handle_request_failure_refresh_timeout_keeps_stale_state() {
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
    app.has_loaded_once = true;
    app.last_refresh = instant_secs_ago(4);
    app.data = vec![vec!["existing".to_string()]];

    app.handle_request_failure(
        PendingRequestKind::Refresh,
        &crate::pg::client::DbError::Timeout,
    );

    assert!(!app.is_offline());
    assert!(app.error_state.is_none());
    assert_eq!(app.data, vec![vec!["existing".to_string()]]);
    assert_eq!(
        app.connection_health.last_error,
        Some("Refresh timed out".to_string())
    );
}

#[test]
fn test_can_manual_reconnect_requires_normal_mode_and_no_pending_request() {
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
    app.connection_status = ConnectionStatus::Offline(OfflineState {
        last_error: "lost".to_string(),
        failed_attempts: 1,
        next_retry_at: Instant::now() + Duration::from_secs(1),
        last_successful_refresh_at: Some(instant_secs_ago(1)),
    });
    assert!(app.can_manual_reconnect());

    app.input_mode = InputMode::Search;
    assert!(!app.can_manual_reconnect());

    app.input_mode = InputMode::Normal;
    let (_tx, rx) = mpsc::channel();
    app.pending_request = Some(PendingRequest {
        kind: PendingRequestKind::Refresh,
        rx,
        started_at: Instant::now(),
        refresh_view: Some((app.current_tab, app.database_view.clone())),
    });
    assert!(!app.can_manual_reconnect());
}

#[test]
fn test_current_view_capability_returns_statements_status() {
    let mut app = App::new(
        "postgres://localhost/postgres".to_string(),
        3000,
        None,
        1000,
        10,
        "statements",
        "total_time",
        crate::config::Config::default(),
    );
    app.capabilities.statements =
        CapabilityStatus::Unavailable("pg_stat_statements is not installed.".to_string());

    let capability = app.current_view_capability();

    assert!(matches!(
        capability,
        Some(CapabilityStatus::Unavailable(reason))
            if reason == "pg_stat_statements is not installed."
    ));
}

#[test]
fn test_effective_refresh_interval_uses_observed_latency() {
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
    app.connection_health.last_refresh_duration = Some(Duration::from_millis(2400));

    assert!(app.high_latency_detected());
    assert_eq!(
        app.effective_refresh_interval(),
        Duration::from_millis(2400)
    );
}

#[test]
fn test_refresh_discards_table_rows_after_switching_tabs() {
    let mut app = App::new(
        String::new(),
        0,
        None,
        1000,
        0,
        "statements",
        "calls",
        crate::config::Config::default(),
    );
    app.has_loaded_once = true;
    app.data = vec![vec!["previous statements".into()]];
    app.selected_row = Some(0);
    app.table_state.select(Some(0));

    let (tx, rx) = mpsc::channel();
    app.pending_request = Some(PendingRequest {
        kind: PendingRequestKind::Refresh,
        rx,
        started_at: Instant::now(),
        refresh_view: Some((app.current_tab, app.database_view.clone())),
    });

    app.set_tab(Tab::Tools);
    assert!(
        tx.send(Ok(RefreshPayload::Table(
            vec![vec!["late statements".into()]],
            crate::pg::client::ConnectionMeta::default(),
        )))
        .is_ok()
    );
    app.handle_refresh_result();

    assert_eq!(app.data, Vec::<Vec<String>>::new());
    assert_eq!(app.table_state.selected(), None);
    assert!(
        app.pending_request.is_some(),
        "refresh the current view right away"
    );
}

#[test]
fn test_refresh_ignores_errors_from_database_view_left_by_the_user() {
    let mut app = App::new(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "total_time",
        crate::config::Config::default(),
    );
    app.current_tab = Tab::Database;
    app.database_view = DatabaseView::Tables {
        database: "analytics".into(),
    };
    app.has_loaded_once = true;
    app.data = vec![vec!["previous table".into()]];
    app.selected_row = Some(0);

    let (tx, rx) = mpsc::channel();
    app.pending_request = Some(PendingRequest {
        kind: PendingRequestKind::Refresh,
        rx,
        started_at: Instant::now(),
        refresh_view: Some((app.current_tab, app.database_view.clone())),
    });

    app.handle_key_event(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
    assert_eq!(app.database_view, DatabaseView::Summary);
    assert_eq!(app.data, Vec::<Vec<String>>::new());
    assert!(
        tx.send(Err(crate::pg::client::DbError::transient(
            "previous view failed"
        )))
        .is_ok()
    );

    app.handle_refresh_result();
    assert!(!app.is_offline());
    assert!(app.error_state.is_none());
    assert!(app.pending_request.is_some());
}

#[test]
fn test_initial_refresh_timeout_displays_a_retryable_error() {
    let mut app = App::new(
        String::new(),
        0,
        None,
        1000,
        0,
        "activity",
        "total_time",
        crate::config::Config::default(),
    );
    app.handle_request_failure(
        PendingRequestKind::Refresh,
        &crate::pg::client::DbError::Timeout,
    );
    let Some(error) = app.error_state.as_ref() else {
        panic!("initial timeout must be visible");
    };
    assert!(error.details.contains("timed out"));

    app.handle_key_event(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE));
    assert!(app.pending_request.is_some());
}
