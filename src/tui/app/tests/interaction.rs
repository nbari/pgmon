//! Keyboard navigation and settings overlays.

use super::*;

#[test]
fn test_handle_key_event_opens_refresh_modal_with_restored_options() {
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

    app.handle_key_event(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE));

    let Some(modal) = app.refresh_interval_modal.as_ref() else {
        panic!("refresh modal should open");
    };
    assert_eq!(
        modal.options,
        vec![500, 1000, 2000, 3000, 4000, 5000, 10000]
    );
    assert_eq!(modal.selected_index, 1);
}

#[test]
fn test_handle_key_event_refresh_modal_preselects_and_applies_500ms() {
    let mut app = App::new(
        "not a dsn".to_string(),
        3000,
        None,
        500,
        10,
        "activity",
        "total_time",
        crate::config::Config::default(),
    );

    app.handle_key_event(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE));

    let Some(modal) = app.refresh_interval_modal.as_ref() else {
        panic!("refresh modal should open");
    };
    assert_eq!(modal.selected_index, 0);

    app.handle_key_event(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));

    assert_eq!(app.refresh_ms, 500);
    assert!(app.refresh_interval_modal.is_none());
}

#[test]
fn test_handle_key_event_cycles_activity_chart_metric() {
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

    assert_eq!(app.activity_chart_metric, ActivityChartMetric::Connections);

    app.handle_key_event(KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE));
    assert_eq!(app.activity_chart_metric, ActivityChartMetric::Tps);

    app.handle_key_event(KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE));
    assert_eq!(app.activity_chart_metric, ActivityChartMetric::Dml);

    app.handle_key_event(KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE));
    assert_eq!(
        app.activity_chart_metric,
        ActivityChartMetric::TempBytesPerSec
    );

    app.handle_key_event(KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE));
    assert_eq!(
        app.activity_chart_metric,
        ActivityChartMetric::GrowthBytesPerSec
    );

    app.handle_key_event(KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE));
    assert_eq!(app.activity_chart_metric, ActivityChartMetric::Checkpoints);

    app.handle_key_event(KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE));
    assert_eq!(app.activity_chart_metric, ActivityChartMetric::Connections);
}

#[test]
fn test_handle_key_event_does_not_cycle_metric_outside_activity() {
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
    app.set_tab(Tab::Statements);

    app.handle_key_event(KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE));

    assert_eq!(app.activity_chart_metric, ActivityChartMetric::Connections);
}

#[test]
fn test_handle_key_event_opens_theme_modal_when_themes_exist() {
    let mut app = App::new(
        "postgres://localhost/postgres".to_string(),
        3000,
        None,
        1000,
        10,
        "activity",
        "total_time",
        themed_config(),
    );

    app.handle_key_event(KeyEvent::new(KeyCode::Char('T'), KeyModifiers::SHIFT));

    assert!(app.theme_modal.is_some());
}

#[test]
fn test_handle_key_event_opens_theme_modal_with_builtin_themes() {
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

    app.handle_key_event(KeyEvent::new(KeyCode::Char('T'), KeyModifiers::SHIFT));

    assert!(app.theme_modal.is_some());
}

#[test]
fn test_handle_key_event_applies_selected_theme() {
    let mut app = App::new(
        "postgres://localhost/postgres".to_string(),
        3000,
        None,
        1000,
        10,
        "activity",
        "total_time",
        themed_config(),
    );

    app.handle_key_event(KeyEvent::new(KeyCode::Char('T'), KeyModifiers::SHIFT));
    let Some(modal) = app.theme_modal.as_mut() else {
        panic!("theme modal should open");
    };
    modal.selected_index = 0;
    if modal.options.first().is_some_and(|name| name == "mint") {
        modal.selected_index = 0;
    } else {
        modal.selected_index = 1;
    }

    app.handle_key_event(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));

    assert!(app.theme_modal.is_none());
    assert_eq!(app.active_theme_name(), Some("mint"));
    assert_eq!(app.config.ui.header_border_color, "#9db39d");
    assert!(app.notice_state.is_none());
}

#[test]
fn test_handle_key_event_opens_contextual_help_modal() {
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

    app.handle_key_event(KeyEvent::new(KeyCode::Char('?'), KeyModifiers::NONE));

    let Some(help) = app.help_modal.as_ref() else {
        panic!("help modal should open");
    };
    assert!(help.title.contains("Activity"));
    assert!(
        help.sections
            .iter()
            .any(|section| { section.lines.iter().any(|line| line.contains("DML/s")) })
    );
}

#[test]
fn test_handle_key_event_closes_help_modal() {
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
    app.handle_key_event(KeyEvent::new(KeyCode::Char('?'), KeyModifiers::NONE));

    app.handle_key_event(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));

    assert!(app.help_modal.is_none());
}

#[test]
fn test_handle_key_event_opens_statements_help_with_explain_note() {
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

    app.handle_key_event(KeyEvent::new(KeyCode::Char('?'), KeyModifiers::NONE));

    let Some(help) = app.help_modal.as_ref() else {
        panic!("help modal should open");
    };
    assert!(help.sections.iter().any(|section| {
        section
            .lines
            .iter()
            .any(|line| line.contains("generic estimated plan"))
    }));
}

#[test]
fn test_handle_key_event_help_modal_includes_capability_reason() {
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
        CapabilityStatus::Unavailable("pg_stat_statements extension is missing.".to_string());

    app.handle_key_event(KeyEvent::new(KeyCode::Char('?'), KeyModifiers::NONE));

    let Some(help) = app.help_modal.as_ref() else {
        panic!("help modal should open");
    };
    assert!(help.sections.iter().any(|section| {
        section
            .lines
            .iter()
            .any(|line| line.contains("pg_stat_statements extension is missing"))
    }));
}
