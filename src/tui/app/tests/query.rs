//! Query selection, export paths, and EXPLAIN requests.

use super::*;

#[test]
#[allow(clippy::unwrap_used)]
fn test_query_output_path_uses_tab_name_and_sql_extension() {
    use super::super::query_output_path;
    let path = query_output_path(Tab::Statements, Path::new("/tmp")).unwrap();
    assert!(path.to_string_lossy().contains("statements"));
    assert!(path.to_string_lossy().ends_with(".sql"));
}

#[test]
#[allow(clippy::unwrap_used)]
fn test_save_query_to_directory_writes_query() {
    use super::super::save_query_to_directory;
    let dir = std::env::temp_dir();
    let query = "SELECT * FROM test;";
    let path = save_query_to_directory(Tab::Activity, query, &dir).unwrap();
    assert!(path.exists());
    let content = std::fs::read_to_string(&path).unwrap();
    assert_eq!(content, format!("{query}\n"));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn test_handle_key_event_starts_safe_explain_for_statement_query() {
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

    app.query_detail = Some(QueryDetailState {
        query: "SELECT * FROM accounts WHERE id = $1".to_string(),
        database: "postgres".to_string(),
        source: QueryDetailSource::Statements,
        activity_pid: None,
        explain_mode: ExplainMode::GenericEstimated,
        explain_unavailable_reason: None,
        stats: Some(QueryStats {
            total_time: "1".to_string(),
            mean_time: "1".to_string(),
            calls: "1".to_string(),
            read_time: "0".to_string(),
            write_time: "0".to_string(),
        }),
        activity_detail: None,
        auto_explain_summary: String::new(),
        auto_explain_hint: None,
    });

    app.handle_key_event(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE));

    assert!(app.notice_state.is_none());
    assert!(app.query_detail.is_none());
    assert!(app.loading_state.is_some());
    assert!(app.pending_request.is_some());
    assert!(app.explain_plan.is_none());
}

#[test]
fn test_handle_key_event_starts_generic_explain_for_normalized_activity_query() {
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

    app.query_detail = Some(QueryDetailState {
        query: "SELECT * FROM accounts WHERE id = $1".to_string(),
        database: "postgres".to_string(),
        source: QueryDetailSource::Activity,
        activity_pid: Some("123".into()),
        explain_mode: ExplainMode::GenericEstimated,
        explain_unavailable_reason: None,
        stats: None,
        activity_detail: None,
        auto_explain_summary: "auto_explain: loading...".to_string(),
        auto_explain_hint: None,
    });

    app.handle_key_event(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE));

    assert!(app.notice_state.is_none());
    assert!(app.query_detail.is_none());
    assert!(app.loading_state.is_some());
    assert!(app.pending_request.is_some());
    assert!(app.explain_plan.is_none());
}

#[test]
fn test_handle_key_event_keeps_info_open_when_explain_is_unavailable() {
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

    app.query_detail = Some(QueryDetailState {
        query: "SELECT * FROM accounts WHERE id = $1".to_string(),
        database: "postgres".to_string(),
        source: QueryDetailSource::Statements,
        activity_pid: None,
        explain_mode: ExplainMode::GenericEstimated,
        explain_unavailable_reason: Some(
            "Generic estimated plans require PostgreSQL 16+; this server is PostgreSQL 15."
                .to_string(),
        ),
        stats: None,
        activity_detail: None,
        auto_explain_summary: String::new(),
        auto_explain_hint: None,
    });

    app.handle_key_event(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE));

    assert!(app.loading_state.is_none());
    assert!(app.pending_request.is_none());
    assert!(app.query_detail.is_some());
    assert!(app.notice_state.is_some());
}

#[test]
fn test_explain_state_for_query_marks_generic_plan_unavailable_on_postgresql_15() {
    let (mode, reason) = super::super::explain_state_for_query(
        "SELECT * FROM accounts WHERE id = $1",
        Some(150_000),
    );

    assert_eq!(mode, ExplainMode::GenericEstimated);
    let reason = reason.unwrap_or_default();
    assert!(reason.contains("PostgreSQL 16+"));
}

#[test]
fn test_explain_state_for_query_rejects_multi_statement_input() {
    let (mode, reason) =
        super::super::explain_state_for_query("SELECT 1; DELETE FROM accounts", Some(160_000));

    assert_eq!(mode, ExplainMode::Estimated);
    let reason = reason.unwrap_or_default();
    assert!(reason.contains("single SQL statement"));
}

#[test]
fn test_export_statements_in_csv_and_json_preserves_query_text() -> anyhow::Result<()> {
    use crate::config::ExportFormat;

    let dir = ScratchDir::new()?;
    let sql = "SELECT 'a  b' AS value, -- preserve this break\n       1";
    let mut app = App::new(
        String::new(),
        0,
        Some(dir.0.clone()),
        1000,
        0,
        "statements",
        "total_time",
        crate::config::Config::default(),
    );
    app.data = vec![
        ["db", sql, "20", "2", "10", "0", "0"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
    ];

    app.config.ui.default_export_format = ExportFormat::Csv;
    app.export_current_table();
    let csv_path = export_file(&dir.0, "csv")?;
    let mut csv = csv::Reader::from_path(csv_path)?;
    assert_eq!(csv.headers()?.get(1), Some("Query"));
    let first_row = csv.records().next().transpose()?;
    assert_eq!(first_row.as_ref().and_then(|row| row.get(1)), Some(sql));

    app.config.ui.default_export_format = ExportFormat::Json;
    app.export_current_table();
    let json_path = export_file(&dir.0, "json")?;
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&fs::read(json_path)?)?;
    assert_eq!(
        rows.first()
            .and_then(|row| row.get("Query"))
            .and_then(serde_json::Value::as_str),
        Some(sql)
    );
    assert!(app.error_state.is_none());

    Ok(())
}

#[test]
fn test_save_selected_statement_preserves_original_whitespace() -> anyhow::Result<()> {
    let dir = ScratchDir::new()?;
    let sql = "SELECT 'a  b', -- continue below\n       1;";
    let mut app = App::new(
        String::new(),
        0,
        Some(dir.0.clone()),
        1000,
        0,
        "statements",
        "total_time",
        crate::config::Config::default(),
    );
    app.selected_row = Some(0);
    app.data = vec![vec!["db".into(), sql.into()]];

    app.handle_key_event(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));

    assert_eq!(
        fs::read_to_string(export_file(&dir.0, "sql")?)?,
        format!("{sql}\n")
    );
    assert!(app.notice_state.is_some());
    Ok(())
}

#[test]
fn test_export_reports_a_missing_destination() -> anyhow::Result<()> {
    let dir = ScratchDir::new()?;
    let mut app = App::new(
        String::new(),
        0,
        Some(dir.0.join("missing")),
        1000,
        0,
        "statements",
        "total_time",
        crate::config::Config::default(),
    );
    app.data = vec![vec!["db".into(), "SELECT 1".into()]];

    app.export_current_table();

    assert_eq!(
        app.error_state.as_ref().map(|error| error.title.as_str()),
        Some("Export Failed")
    );
    assert!(app.notice_state.is_none());
    Ok(())
}

struct ScratchDir(std::path::PathBuf);

impl ScratchDir {
    fn new() -> anyhow::Result<Self> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "pgmon-export-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir)?;
        Ok(Self(dir))
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn export_file(dir: &Path, extension: &str) -> anyhow::Result<std::path::PathBuf> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == extension) {
            return Ok(path);
        }
    }
    Err(anyhow::anyhow!("No .{extension} file in {}", dir.display()))
}

#[test]
fn test_activity_inspection_result_matches_the_backend_in_the_modal() {
    use super::super::{fetch::ActivityInspectionPayload, state::ActivityDetail};
    use crate::pg::client::AutoExplainInfo;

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
    app.dashboard.sessions = vec![create_test_session("42", "active", "")];
    app.selected_row = Some(0);
    app.query_detail = app.selected_activity_detail();

    for pid in ["17", "42"] {
        app.apply_refresh_payload(RefreshPayload::ActivityDetail(Box::new(
            ActivityInspectionPayload {
                detail: ActivityDetail {
                    pid: pid.into(),
                    usename: String::new(),
                    application_name: String::new(),
                    client_addr: String::new(),
                    client_port: String::new(),
                    backend_start: String::new(),
                    state: "active".into(),
                    wait_event_type: String::new(),
                    wait_event: String::new(),
                    xact_start: String::new(),
                    state_change: String::new(),
                    query: "SELECT 1".into(),
                    blocking_pids: String::new(),
                    blockers: Vec::new(),
                    locks: Vec::new(),
                },
                auto_explain: AutoExplainInfo {
                    summary: "auto_explain: off".into(),
                    hint: None,
                },
            },
        )));
        let visible_backend = app
            .query_detail
            .as_ref()
            .and_then(|state| state.activity_detail.as_ref())
            .map(|detail| detail.pid.as_str());
        assert_eq!(visible_backend, (pid == "42").then_some("42"));
    }
}
