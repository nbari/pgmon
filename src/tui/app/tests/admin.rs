//! Table maintenance and lock dependency behavior.

use super::*;

#[test]
fn test_selected_table_definition_target_uses_current_database_view() {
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
    app.database_view = DatabaseView::Tables {
        database: "analytics".to_string(),
    };
    app.data = vec![vec![
        "  orders".to_string(),
        "table".to_string(),
        "123".to_string(),
        "32 kB".to_string(),
        "public".to_string(),
        "orders".to_string(),
        "1".to_string(),
    ]];
    app.selected_row = Some(0);

    let target = app.selected_table_definition_target();

    assert_eq!(
        target,
        Some((
            "analytics".to_string(),
            "public".to_string(),
            "orders".to_string()
        ))
    );
}

#[test]
fn test_table_maintenance_confirmation_identifies_the_selected_database() {
    let mut app = App::new(
        "postgresql://localhost/postgres".to_string(),
        3000,
        None,
        1000,
        10,
        "activity",
        "total_time",
        crate::config::Config::default(),
    );
    app.current_tab = Tab::Database;
    app.database_view = DatabaseView::Tables {
        database: "analytics".into(),
    };
    app.data = vec![vec![
        "orders".into(),
        "table".into(),
        "123".into(),
        "32 kB".into(),
        "sales".into(),
        "orders".into(),
        "1".into(),
    ]];
    app.selected_row = Some(0);

    app.prompt_vacuum_analyze();
    let Some(vacuum) = app.confirm_action.take() else {
        panic!("Vacuum should ask for confirmation");
    };
    assert_eq!(
        vacuum.description,
        "Run VACUUM ANALYZE on sales.orders in database analytics?"
    );
    assert_eq!(vacuum.database.as_deref(), Some("analytics"));

    app.prompt_reindex();
    let Some(reindex) = app.confirm_action.take() else {
        panic!("Reindex should ask for confirmation");
    };
    assert_eq!(
        reindex.description,
        "Run REINDEX TABLE on sales.orders in database analytics?"
    );
    assert_eq!(reindex.database.as_deref(), Some("analytics"));
}

#[test]
fn test_lock_graph_includes_a_cycle_alongside_a_rooted_chain() {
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
    app.current_tab = Tab::Locks;
    app.data = [("1", "2"), ("3", "4"), ("4", "3")]
        .into_iter()
        .map(|(blocker, waiter)| {
            vec![
                blocker.into(),
                waiter.into(),
                "user".into(),
                "orders".into(),
                "AccessExclusiveLock".into(),
            ]
        })
        .collect();

    app.generate_deadlock_graph();

    let Some(graph) = app.deadlock_graph else {
        panic!("lock graph should open");
    };
    assert!(graph.graph.iter().any(|line| line.contains("PID 1")));
    assert!(
        graph
            .graph
            .iter()
            .any(|line| line.contains("CIRCULAR DEPENDENCY"))
    );
}

#[test]
fn test_tools_confirmation_uses_the_dsn_database() {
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
    app.current_tab = Tab::Tools;
    app.database_view = DatabaseView::Tables {
        database: "analytics".into(),
    };
    app.data = vec![vec![
        "Refresh".into(),
        "Tool description".into(),
        "SELECT 1".into(),
    ]];
    app.selected_row = Some(0);

    app.prompt_tool_action();

    let Some(action) = app.confirm_action else {
        panic!("tool command should ask for confirmation");
    };
    assert_eq!(action.database, None);
    assert_eq!(action.query, "SELECT 1");
}
