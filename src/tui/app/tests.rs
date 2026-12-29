//! Hermetic application tests with synthetic requests and dashboard data.
#![allow(clippy::panic)]

mod admin;
mod data;
mod interaction;
mod query;
mod refresh;

use super::format::{
    count_sessions, filter_activity_sessions, format_activity_query, sort_statement_rows,
    sorted_activity_sessions,
};
use super::{
    ActivityChartMetric, ActivitySession, ActivitySubview, App as RawApp, CapabilityStatus,
    ConnectionStatus, DatabaseView, InputMode, OfflineState, PendingRequest, PendingRequestKind,
    QueryDetailSource, QueryDetailState, QueryStats, RefreshPayload, Tab, clamp_selected_row,
    parse_rate_value,
};
use crate::pg::client::{DbResult, ExplainMode};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use std::{
    fs,
    path::Path,
    sync::mpsc,
    time::{Duration, Instant},
};

fn instant_secs_ago(seconds: u64) -> Instant {
    Instant::now()
        .checked_sub(Duration::from_secs(seconds))
        .unwrap_or_else(Instant::now)
}

fn themed_config() -> crate::config::Config {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let path = std::env::temp_dir().join(format!("pgmon-theme-{unique}.yaml"));
    let write_result = fs::write(
        &path,
        "theme: sky\nthemes:\n  sky:\n    ui:\n      header_border_color: \"#8fa1b3\"\n      footer_border_color: \"#93a8a3\"\n  mint:\n    ui:\n      header_border_color: \"#9db39d\"\n      footer_border_color: \"#9eb1ac\"\n",
    );
    assert!(write_result.is_ok());

    let config_result = crate::config::Config::load(Some(&path));
    let _ = fs::remove_file(&path);
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("theme config should load");
    };
    config
}

struct App;

impl App {
    #[allow(clippy::new_ret_no_self, clippy::too_many_arguments)]
    fn new(
        dsn: String,
        connect_timeout_ms: u64,
        query_output_dir: Option<std::path::PathBuf>,
        refresh_ms: u64,
        top_n: u32,
        home_view: &str,
        sort: &str,
        config: crate::config::Config,
    ) -> RawApp {
        RawApp::new_for_test(
            dsn,
            connect_timeout_ms,
            query_output_dir,
            refresh_ms,
            top_n,
            home_view,
            sort,
            config,
        )
    }
}

fn create_test_session(pid: &str, state: &str, wait_info: &str) -> ActivitySession {
    ActivitySession {
        pid: pid.to_string(),
        backend_type: "client backend".to_string(),
        xmin: String::new(),
        database: "db".to_string(),
        application: "app".to_string(),
        user: "user".to_string(),
        client: "127.0.0.1".to_string(),
        duration_seconds: 10,
        wait_info: wait_info.to_string(),
        state: state.to_string(),
        query: "SELECT 1".to_string(),
        blocked_by_count: 0,
        blocked_count: 0,
    }
}
