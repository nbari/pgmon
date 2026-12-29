//! Background database requests and connection health.

use super::{
    App, CapabilityStatus, ConfirmActionState, ConnectionStatus, DbError, DbExecutor, ErrorState,
    ExplainMode, InputMode, LoadingState, OfflineState, PendingRequest, PendingRequestKind,
    RefreshPayload, Tab, fetch,
};
use crate::pg::conninfo::describe_connection_target;
use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

impl App {
    fn can_request_refresh(&self) -> bool {
        self.pending_request.is_none() && !self.has_blocking_modal_open()
    }

    pub(super) fn should_request_background_refresh(&self) -> bool {
        if !self.has_loaded_once || !self.can_request_refresh() {
            return false;
        }

        if let Some(state) = self.offline_state() {
            return Instant::now() >= state.next_retry_at;
        }

        // A timeout leaves the last successful refresh intact. Wait before
        // closing and replacing another connection.
        let last_attempt = self
            .connection_health
            .last_error_at
            .map_or(self.last_refresh, |error_at| {
                error_at.max(self.last_refresh)
            });
        last_attempt.elapsed() >= self.effective_refresh_interval()
    }

    fn has_blocking_modal_open(&self) -> bool {
        self.error_state.is_some()
            || self.confirm_action.is_some()
            || self.query_detail.is_some()
            || self.explain_plan.is_some()
            || self.deadlock_graph.is_some()
            || self.table_definition.is_some()
    }

    pub(super) fn request_refresh(&mut self) {
        if self.pending_request.is_some() {
            return;
        }

        if !self.has_loaded_once {
            self.loading_state = Some(LoadingState {
                message: format!("Connecting to {}...", describe_connection_target(&self.dsn)),
                started_at: Instant::now(),
            });
        }

        let tab = self.current_tab;
        let database_view = self.database_view.clone();
        let (tx, rx) = mpsc::channel();
        self.pending_request = Some(PendingRequest {
            kind: PendingRequestKind::Refresh,
            rx,
            started_at: Instant::now(),
            refresh_view: Some((tab, database_view.clone())),
        });

        let dsn = self.dsn.clone();
        let timeout = self.connect_timeout_ms;
        let refresh_ms = self.refresh_ms;
        if self.is_offline() {
            self.connection_meta = None;
        }
        let executor = self.db_executor();
        let request_executor = executor.clone();
        executor.spawn_request(tx, move || {
            request_executor.block_on(fetch::load_refresh_payload(
                request_executor.clone(),
                &dsn,
                timeout,
                refresh_ms,
                tab,
                &database_view,
            ))
        });
    }

    pub(super) fn handle_refresh_result(&mut self) {
        let Some(pending) = self.pending_request.as_ref() else {
            return;
        };
        let result = match pending.rx.try_recv() {
            Ok(result) => result,
            Err(mpsc::TryRecvError::Empty) => return,
            Err(mpsc::TryRecvError::Disconnected) => {
                Err(DbError::transient("Background refresh worker disconnected"))
            }
        };
        let kind = pending.kind;
        let started_at = pending.started_at;
        let view_changed = pending
            .refresh_view
            .as_ref()
            .is_some_and(|(tab, database)| {
                *tab != self.current_tab || *database != self.database_view
            });
        self.pending_request = None;
        self.loading_state = None;

        if view_changed {
            self.request_refresh();
            return;
        }

        match result {
            Ok(payload) => {
                if kind == PendingRequestKind::Refresh {
                    let completed_at = Instant::now();
                    self.last_refresh = completed_at;
                    self.connection_health.last_refresh_at = Some(completed_at);
                    self.connection_health.last_refresh_duration =
                        Some(completed_at.saturating_duration_since(started_at));
                }
                self.error_state = None;
                self.clear_offline_state();
                self.apply_refresh_payload(payload);
                self.has_loaded_once = true;
            }
            Err(error) => self.handle_request_failure(kind, &error),
        }
    }

    pub(super) fn handle_request_failure(&mut self, kind: PendingRequestKind, error: &DbError) {
        if kind == PendingRequestKind::Refresh && error == &DbError::Timeout && self.has_loaded_once
        {
            self.connection_health.last_error = Some("Refresh timed out".to_string());
            self.connection_health.last_error_at = Some(Instant::now());
            return;
        }

        let details = format!("{error}");
        if kind == PendingRequestKind::Refresh {
            let summary = summarize_error(&details);
            self.connection_health.last_error = Some(summary.clone());
            self.connection_health.last_error_at = Some(Instant::now());
            self.connection_meta = None;
            if self.has_loaded_once {
                let failed_attempts = self
                    .offline_state()
                    .map_or(1, |state| state.failed_attempts.saturating_add(1));

                self.connection_status = ConnectionStatus::Offline(OfflineState {
                    last_error: summary,
                    failed_attempts,
                    next_retry_at: Instant::now() + reconnect_delay(failed_attempts),
                    last_successful_refresh_at: Some(self.last_refresh),
                });
                return;
            }
        }

        self.error_state = Some(ErrorState {
            title: request_error_title(kind).to_string(),
            details,
        });
    }

    pub(crate) fn is_offline(&self) -> bool {
        matches!(self.connection_status, ConnectionStatus::Offline(_))
    }

    pub(crate) fn offline_state(&self) -> Option<&OfflineState> {
        match &self.connection_status {
            ConnectionStatus::Offline(state) => Some(state),
            ConnectionStatus::Online => None,
        }
    }

    pub(crate) fn is_reconnecting(&self) -> bool {
        self.is_offline()
            && self
                .pending_request
                .as_ref()
                .is_some_and(|pending| pending.kind == PendingRequestKind::Refresh)
    }

    pub(crate) fn can_manual_reconnect(&self) -> bool {
        self.is_offline() && self.pending_request.is_none() && self.input_mode == InputMode::Normal
    }

    pub(crate) fn has_theme_options(&self) -> bool {
        self.config.has_themes()
    }

    pub(crate) fn active_theme_name(&self) -> Option<&str> {
        self.config.active_theme_name()
    }

    pub(crate) fn offline_retry_remaining(&self) -> Option<Duration> {
        self.offline_state().map(|state| {
            state
                .next_retry_at
                .saturating_duration_since(Instant::now())
        })
    }

    pub(crate) fn offline_last_success_elapsed(&self) -> Option<Duration> {
        self.offline_state().and_then(|state| {
            state
                .last_successful_refresh_at
                .map(|instant| instant.elapsed())
        })
    }

    pub(crate) fn offline_error_summary(&self) -> Option<&str> {
        self.offline_state().map(|state| state.last_error.as_str())
    }

    pub(crate) fn current_view_capability(&self) -> Option<&CapabilityStatus> {
        match self.current_tab {
            Tab::Statements => Some(&self.capabilities.statements),
            Tab::IO => Some(&self.capabilities.io),
            Tab::Replication => Some(&self.capabilities.replication),
            _ => None,
        }
    }

    pub(crate) fn connection_target(&self) -> &str {
        &self.connection_health.target
    }

    pub(crate) fn connection_last_refresh_duration(&self) -> Option<Duration> {
        self.connection_health.last_refresh_duration
    }

    pub(crate) fn connection_last_refresh_elapsed(&self) -> Option<Duration> {
        self.connection_health
            .last_refresh_at
            .map(|instant| instant.elapsed())
    }

    pub(crate) fn high_latency_detected(&self) -> bool {
        self.connection_last_refresh_duration()
            .is_some_and(|duration| duration > Duration::from_millis(self.refresh_ms))
    }

    fn clear_offline_state(&mut self) {
        self.connection_status = ConnectionStatus::Online;
    }

    fn db_executor(&self) -> DbExecutor {
        self.db_runtime.executor()
    }

    fn request_refresh_worker(
        &mut self,
        kind: PendingRequestKind,
        request: impl FnOnce() -> crate::pg::client::DbResult<RefreshPayload> + Send + 'static,
    ) {
        let (tx, rx) = mpsc::channel();
        self.pending_request = Some(PendingRequest {
            kind,
            rx,
            started_at: Instant::now(),
            refresh_view: None,
        });
        self.db_executor().spawn_request(tx, request);
    }

    pub(super) fn start_explain_request(
        &mut self,
        dsn: String,
        timeout: u64,
        database: String,
        query: String,
        explain_mode: ExplainMode,
    ) {
        let executor = self.db_executor();
        self.request_refresh_worker(PendingRequestKind::Explain, move || {
            executor.block_on(fetch::load_explain_payload(
                executor.clone(),
                dsn,
                timeout,
                database,
                query,
                explain_mode,
            ))
        });
    }

    pub(super) fn request_activity_detail(&mut self, pid: i32, database: String) {
        let dsn = self.dsn.clone();
        let timeout = self.connect_timeout_ms;
        let executor = self.db_executor();

        self.request_refresh_worker(PendingRequestKind::ActivityDetail, move || {
            executor.block_on(fetch::load_activity_detail_payload(
                executor.clone(),
                dsn,
                timeout,
                database,
                pid,
            ))
        });
    }

    pub(super) fn start_admin_action_request(
        &mut self,
        dsn: String,
        timeout: u64,
        action: ConfirmActionState,
    ) {
        let executor = self.db_executor();
        self.request_refresh_worker(PendingRequestKind::AdminAction, move || {
            executor.block_on(fetch::execute_admin_action_payload(
                executor.clone(),
                dsn,
                timeout,
                action,
            ))
        });
    }

    pub(super) fn start_table_definition_request(
        &mut self,
        dsn: String,
        timeout: u64,
        database: String,
        schema: String,
        table: String,
    ) {
        let executor = self.db_executor();
        self.request_refresh_worker(PendingRequestKind::TableDefinition, move || {
            executor.block_on(fetch::load_table_definition_payload(
                executor.clone(),
                dsn,
                timeout,
                database,
                schema,
                table,
            ))
        });
    }
}

const RECONNECT_BACKOFF_STEPS: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(30),
];

fn reconnect_delay(failed_attempts: u32) -> Duration {
    let index = failed_attempts.saturating_sub(1) as usize;
    RECONNECT_BACKOFF_STEPS
        .get(index)
        .copied()
        .unwrap_or(Duration::from_secs(30))
}

fn request_error_title(_kind: PendingRequestKind) -> &'static str {
    "Action Failed"
}

fn summarize_error(details: &str) -> String {
    details.lines().next().unwrap_or(details).trim().to_string()
}
