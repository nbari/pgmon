//! Render focused dashboard scenarios with an in-memory terminal.

use super::{ERROR_CONTROLS, activity_controls, statements_controls};

#[test]
fn test_activity_controls_include_info_binding() {
    assert!(activity_controls(true).contains("i:Info"));
    assert!(activity_controls(false).contains("i:Info"));
    assert!(!activity_controls(false).contains("1-8:Tabs"));
}

#[test]
fn test_statements_controls_include_info_binding() {
    assert!(statements_controls(true).contains("i:Info"));
    assert!(statements_controls(false).contains("i:Info"));
    assert!(!statements_controls(false).contains("1-8:Tabs"));
}

#[test]
fn test_error_controls_remove_tab_switch_hint() {
    assert_eq!(ERROR_CONTROLS, "q:Quit | r:Retry");
    assert!(!ERROR_CONTROLS.contains("1-8:Switch Tab"));
}

use super::{App, Tab, draw};
use crate::{
    config::Config,
    pg::client::CapabilityStatus,
    tui::app::{
        DatabaseView, ErrorState, ExplainPlanState, LoadingState, QueryDetailSource,
        QueryDetailState, TableDefinitionState,
    },
};
use ratatui::{Terminal, backend::TestBackend};
use std::time::Instant;

#[test]
fn test_draw_displays_each_tab_and_protects_query_source_text() -> anyhow::Result<()> {
    let mut app = test_app();
    for (tab, expected) in [
        (Tab::Activity, "Connections"),
        (Tab::Database, "Database View"),
        (Tab::Locks, "Locks View"),
        (Tab::IO, "IO View"),
        (Tab::Statements, "SELECT value FROM orders"),
        (Tab::Replication, "Standby Receiver"),
        (Tab::Settings, "Settings View"),
        (Tab::Tools, "Tools View"),
    ] {
        app.current_tab = tab;
        app.data = vec![vec!["demo".into(), "SELECT value\nFROM orders".into()]];
        assert!(render(&mut app)?.contains(expected), "{tab:?}: {expected}");
    }

    app.current_tab = Tab::Statements;
    assert_eq!(
        app.data
            .first()
            .and_then(|row| row.get(1))
            .map(String::as_str),
        Some("SELECT value\nFROM orders")
    );
    Ok(())
}

#[test]
fn test_draw_shows_the_selected_database_or_unavailable_view_reason() -> anyhow::Result<()> {
    let mut app = test_app();
    app.current_tab = Tab::Database;
    app.database_view = DatabaseView::Tables {
        database: "analytics".into(),
    };
    assert!(render(&mut app)?.contains("Database Tree | analytics"));

    app.current_tab = Tab::Statements;
    app.capabilities.statements =
        CapabilityStatus::Unavailable("Statistics extension disabled".into());
    assert!(render(&mut app)?.contains("Statistics extension disabled"));

    app.current_tab = Tab::Replication;
    app.capabilities.replication =
        CapabilityStatus::Unavailable("Replication view disabled".into());
    assert!(render(&mut app)?.contains("Replication view disabled"));
    Ok(())
}

#[test]
fn test_draw_prioritizes_errors_and_renders_loading() -> anyhow::Result<()> {
    let mut app = test_app();
    app.loading_state = Some(LoadingState {
        message: "Connecting to reporting".into(),
        started_at: Instant::now(),
    });
    assert!(render(&mut app)?.contains("Connecting to reporting"));

    app.error_state = Some(ErrorState {
        title: "Action Failed".into(),
        details: "Server closed the connection".into(),
    });
    let screen = render(&mut app)?;
    assert!(screen.contains("Server closed the connection"));
    assert!(!screen.contains("Connecting to reporting"));
    Ok(())
}

#[test]
fn test_draw_renders_table_and_statement_details() -> anyhow::Result<()> {
    let mut app = test_app();
    app.table_definition = Some(TableDefinitionState {
        schema: "sales".into(),
        name: "orders".into(),
        columns: vec![vec![
            "id".into(),
            "integer".into(),
            "NO".into(),
            String::new(),
        ]],
        indexes: vec!["orders_pkey".into()],
    });
    let table = render(&mut app)?;
    assert!(table.contains("sales.orders"));
    assert!(table.contains("orders_pkey"));

    app.table_definition = None;
    app.query_detail = Some(QueryDetailState {
        query: "SELECT * FROM orders".into(),
        database: "analytics".into(),
        source: QueryDetailSource::Statements,
        activity_pid: None,
        explain_mode: crate::pg::client::ExplainMode::Estimated,
        explain_unavailable_reason: None,
        stats: None,
        activity_detail: None,
        auto_explain_summary: String::new(),
        auto_explain_hint: None,
    });
    assert!(render(&mut app)?.contains("SELECT * FROM orders"));

    app.query_detail = None;
    app.explain_plan = Some(ExplainPlanState {
        plan: vec!["Seq Scan on orders".into()],
        explain_mode: crate::pg::client::ExplainMode::Estimated,
        auto_explain_summary: "auto_explain: unavailable".into(),
        auto_explain_hint: None,
    });
    assert!(render(&mut app)?.contains("Seq Scan on orders"));
    Ok(())
}

fn test_app() -> App {
    App::new_for_test(
        "host=reporting.example.test".into(),
        1000,
        None,
        1000,
        0,
        "activity",
        "total_time",
        Config::default(),
    )
}

fn render(app: &mut App) -> anyhow::Result<String> {
    let mut terminal = Terminal::new(TestBackend::new(160, 38))?;
    terminal.draw(|frame| draw(frame, app))?;
    Ok(terminal
        .backend()
        .buffer()
        .content()
        .iter()
        .map(ratatui::buffer::Cell::symbol)
        .collect())
}
