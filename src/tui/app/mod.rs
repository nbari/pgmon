//! Interactive dashboard state and terminal lifecycle.

mod admin;
pub mod fetch;
pub mod format;
mod input;
mod options;
mod query;
mod requests;
pub mod state;
pub mod ui_state;
mod views;

#[cfg(test)]
mod tests;

use crate::{
    config::Config,
    pg::{
        client::{ActivitySession, ConnectionMeta, DbRuntime, ExplainMode, ReplicationSnapshot},
        conninfo::describe_host,
    },
};
use anyhow::Result;
use crossterm::{
    event::{self, DisableMouseCapture, EnableMouseCapture, Event},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{Terminal, backend::CrosstermBackend, widgets::TableState};
use std::{
    io,
    path::PathBuf,
    sync::mpsc,
    time::{Duration, Instant},
};

use crate::pg::client::{CapabilityStatus, DbError, DbExecutor};
use fetch::RefreshPayload;
use format::ActivityCounterSample;
pub use state::{
    ActivityChartMetric, ActivitySubview, CapabilitySummary, ConfirmActionState,
    ConnectionHealthState, ConnectionStatus, DashboardStats, DatabaseView, DeadlockGraphState,
    ErrorState, ExplainPlanState, HelpSection, HelpState, InputMode, LoadingState, NoticeState,
    OfflineState, QueryDetailSource, QueryDetailState, QueryStats, RefreshIntervalState, Tab,
    TableDefinitionState, ThemeState, TopNState,
};
pub use ui_state::{ActivitySummaryMetric, ActivitySummarySection};

#[cfg(test)]
use query::{explain_state_for_query, query_output_path, save_query_to_directory};
#[cfg(test)]
use views::{clamp_selected_row, parse_rate_value};

const NOTICE_DURATION: Duration = Duration::from_secs(6);
const CONN_HISTORY_SIZE: usize = 600;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingRequestKind {
    Refresh,
    Explain,
    AdminAction,
    TableDefinition,
    ActivityDetail,
}

struct PendingRequest {
    kind: PendingRequestKind,
    rx: mpsc::Receiver<crate::pg::client::DbResult<RefreshPayload>>,
    started_at: Instant,
    // Refresh results are valid only for the tab and database view that requested them.
    refresh_view: Option<(Tab, DatabaseView)>,
}

/// State for one interactive monitoring session.
pub struct App {
    pub dsn: String,
    pub connect_timeout_ms: u64,
    pub query_output_dir: PathBuf,
    pub refresh_ms: u64,
    pub top_n: u32,
    pub sort: String,
    pub current_tab: Tab,
    pub activity_chart_metric: ActivityChartMetric,
    pub activity_subview: ActivitySubview,
    pub database_view: DatabaseView,
    pub data: Vec<Vec<String>>,
    pub dashboard: DashboardStats,
    pub should_quit: bool,
    pub last_refresh: Instant,
    pub selected_row: Option<usize>,
    pub table_state: TableState,
    pub loading_state: Option<LoadingState>,
    pub error_state: Option<ErrorState>,
    pub notice_state: Option<NoticeState>,
    pub query_detail: Option<QueryDetailState>,
    pub explain_plan: Option<ExplainPlanState>,
    pub deadlock_graph: Option<DeadlockGraphState>,
    pub table_definition: Option<TableDefinitionState>,
    pub confirm_action: Option<ConfirmActionState>,
    pub refresh_interval_modal: Option<RefreshIntervalState>,
    pub top_n_modal: Option<TopNState>,
    pub theme_modal: Option<ThemeState>,
    pub help_modal: Option<HelpState>,
    pub input_mode: InputMode,
    pub search_query: String,
    pub has_loaded_once: bool,
    pub(crate) replication: ReplicationSnapshot,
    pub(crate) capabilities: CapabilitySummary,
    pub(crate) connection_health: ConnectionHealthState,
    pub(crate) config: Config,
    pub(crate) connection_status: ConnectionStatus,
    connection_meta: Option<ConnectionMeta>,
    activity_sessions: Vec<ActivitySession>,
    previous_activity_sample: Option<ActivityCounterSample>,
    pending_request: Option<PendingRequest>,
    db_runtime: DbRuntime,
}

impl App {
    /// Create dashboard state and the database runtime before entering the terminal.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dsn: String,
        connect_timeout_ms: u64,
        query_output_dir: Option<PathBuf>,
        refresh_ms: u64,
        top_n: u32,
        home_view: &str,
        sort: &str,
        config: Config,
    ) -> Result<Self> {
        let current_tab = match home_view {
            "statements" => Tab::Statements,
            _ => Tab::Activity,
        };
        let connection_target = describe_host(&dsn);
        let db_runtime = DbRuntime::new()?;

        Ok(Self {
            dsn,
            connect_timeout_ms,
            query_output_dir: query_output_dir.unwrap_or_else(std::env::temp_dir),
            refresh_ms,
            top_n,
            sort: sort.to_string(),
            current_tab,
            activity_chart_metric: ActivityChartMetric::default(),
            activity_subview: ActivitySubview::Active,
            database_view: DatabaseView::Summary,
            data: Vec::new(),
            dashboard: DashboardStats::default(),
            should_quit: false,
            last_refresh: Instant::now(),
            selected_row: None,
            table_state: TableState::default(),
            loading_state: None,
            error_state: None,
            notice_state: None,
            query_detail: None,
            explain_plan: None,
            deadlock_graph: None,
            table_definition: None,
            confirm_action: None,
            refresh_interval_modal: None,
            top_n_modal: None,
            theme_modal: None,
            help_modal: None,
            input_mode: InputMode::Normal,
            search_query: String::new(),
            has_loaded_once: false,
            replication: ReplicationSnapshot::default(),
            capabilities: CapabilitySummary::default(),
            connection_health: ConnectionHealthState {
                target: connection_target,
                last_refresh_duration: None,
                last_refresh_at: None,
                last_error: None,
                last_error_at: None,
            },
            config,
            connection_status: ConnectionStatus::Online,
            connection_meta: None,
            activity_sessions: Vec::new(),
            previous_activity_sample: None,
            pending_request: None,
            db_runtime,
        })
    }

    #[cfg(test)]
    #[allow(clippy::panic)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_for_test(
        dsn: String,
        connect_timeout_ms: u64,
        query_output_dir: Option<PathBuf>,
        refresh_ms: u64,
        top_n: u32,
        home_view: &str,
        sort: &str,
        config: Config,
    ) -> Self {
        match Self::new(
            dsn,
            connect_timeout_ms,
            query_output_dir,
            refresh_ms,
            top_n,
            home_view,
            sort,
            config,
        ) {
            Ok(app) => app,
            Err(error) => panic!("test app should initialize: {error:#}"),
        }
    }

    /// Run the dashboard in the alternate screen and restore the terminal on exit.
    pub fn run(&mut self) -> Result<()> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
        let backend = CrosstermBackend::new(stdout);
        let mut terminal = Terminal::new(backend)?;
        terminal.clear()?;

        self.request_refresh();

        let run_result = self.run_loop(&mut terminal);

        disable_raw_mode()?;
        execute!(
            terminal.backend_mut(),
            LeaveAlternateScreen,
            DisableMouseCapture
        )?;
        terminal.show_cursor()?;

        run_result
    }

    fn run_loop(&mut self, terminal: &mut Terminal<CrosstermBackend<io::Stdout>>) -> Result<()> {
        while !self.should_quit {
            self.prune_notice();
            self.handle_refresh_result();
            terminal.draw(|f| crate::tui::ui::draw(f, self))?;

            if event::poll(Duration::from_millis(100))?
                && let Event::Key(key) = event::read()?
            {
                self.handle_key_event(key);
            }

            if self.should_request_background_refresh() {
                self.request_refresh();
            }
        }

        Ok(())
    }
}
