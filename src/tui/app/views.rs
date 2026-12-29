//! View refresh results, row selection, and Activity history.

use super::format::{
    ActivityCounterSample, build_activity_summary, count_sessions, filter_activity_sessions,
    format_activity_query, is_fuzzy_match, limit_activity_sessions, limit_rows,
    sort_statement_rows, sorted_activity_sessions,
};
use super::{
    App, CONN_HISTORY_SIZE, CapabilityStatus, ConnectionMeta, DatabaseView, RefreshPayload, Tab,
    TableDefinitionState,
};
use crate::pg::client::{ActivitySnapshot, ReplicationSnapshot};
use std::time::Duration;

impl App {
    pub(super) fn open_selected_database_tree(&mut self) {
        if self.database_view != DatabaseView::Summary {
            return;
        }

        let Some(database) = self
            .selected_row
            .and_then(|selected_row| self.data.get(selected_row))
            .and_then(|row| row.first())
            .filter(|database| !database.is_empty())
            .cloned()
        else {
            return;
        };

        self.database_view = DatabaseView::Tables { database };
        self.refresh_changed_view();
    }

    /// Clear shared table rows before changing what their columns mean.
    pub(super) fn refresh_changed_view(&mut self) {
        self.data.clear();
        self.selected_row = None;
        self.table_state.select(None);
        self.request_refresh();
    }

    pub(super) fn current_row_count(&self) -> usize {
        if self.current_tab == Tab::Activity {
            self.dashboard.sessions.len()
        } else {
            self.data.len()
        }
    }

    pub(super) fn apply_refresh_payload(&mut self, payload: RefreshPayload) {
        match payload {
            RefreshPayload::Activity(activity, connection_meta) => {
                self.sync_capabilities_from_meta(&connection_meta);
                self.connection_meta = Some(connection_meta);
                self.apply_activity_snapshot(*activity);
            }
            RefreshPayload::Replication(replication, connection_meta) => {
                self.sync_capabilities_from_meta(&connection_meta);
                self.connection_meta = Some(connection_meta);
                self.apply_replication_snapshot(*replication);
            }
            RefreshPayload::Table(data, connection_meta) => {
                self.sync_capabilities_from_meta(&connection_meta);
                self.connection_meta = Some(connection_meta);
                self.data = self.prepare_table_data(data);
            }
            RefreshPayload::Explain(plan) => {
                self.explain_plan = Some(plan);
            }
            RefreshPayload::TableDefinition(schema, name, columns, indexes) => {
                self.table_definition = Some(TableDefinitionState {
                    schema,
                    name,
                    columns,
                    indexes,
                });
            }
            RefreshPayload::ActivityDetail(payload) => {
                let payload = *payload;
                if let Some(query_detail) = self.query_detail.as_mut()
                    && query_detail.activity_pid.as_deref() == Some(payload.detail.pid.as_str())
                {
                    query_detail.activity_detail = Some(payload.detail);
                    query_detail.auto_explain_summary = payload.auto_explain.summary;
                    query_detail.auto_explain_hint = payload.auto_explain.hint;
                }
            }
        }

        let len = self.current_row_count();
        self.selected_row = clamp_selected_row(self.selected_row, len);
        self.table_state.select(self.selected_row);

        if self.current_tab == Tab::Statements && self.query_detail.is_some() {
            self.query_detail = self.selected_statement_detail();
        }
    }

    pub(super) fn prepare_table_data(&self, data: Vec<Vec<String>>) -> Vec<Vec<String>> {
        let mut rows = match self.current_tab {
            Tab::Statements => sort_statement_rows(data, &self.sort),
            _ => data,
        };

        if !self.search_query.is_empty() {
            rows.retain(|row| {
                row.iter()
                    .any(|cell| is_fuzzy_match(cell, &self.search_query))
            });
        }

        match self.current_tab {
            Tab::Settings | Tab::Tools => rows,
            Tab::Database if self.database_view != DatabaseView::Summary => rows,
            _ => {
                if self.top_n == 0 {
                    rows
                } else {
                    limit_rows(rows, self.top_n)
                }
            }
        }
    }

    fn apply_activity_snapshot(&mut self, snapshot: ActivitySnapshot) {
        let session_counts = count_sessions(&snapshot.sessions);
        self.dashboard.summary = build_activity_summary(
            &snapshot.summary,
            &snapshot.process,
            &snapshot.checkpoint,
            session_counts,
            self.previous_activity_sample.as_ref(),
        );
        self.previous_activity_sample = Some(ActivityCounterSample::from(&snapshot.summary));
        self.activity_sessions = snapshot.sessions;
        self.apply_activity_session_view();
        self.push_activity_chart_history();
        self.data.clear();
    }

    fn apply_replication_snapshot(&mut self, snapshot: ReplicationSnapshot) {
        self.capabilities.replication = snapshot.capability.clone();
        self.replication = snapshot;
        self.selected_row = None;
        self.data.clear();
    }

    fn sync_capabilities_from_meta(&mut self, meta: &ConnectionMeta) {
        merge_capability_status(&mut self.capabilities.io, meta.io_capability.clone());
        merge_capability_status(
            &mut self.capabilities.statements,
            meta.statements_capability.clone(),
        );
        merge_capability_status(
            &mut self.capabilities.replication,
            meta.replication_capability.clone(),
        );
    }

    pub(super) fn current_server_version_num(&self) -> Option<i32> {
        self.connection_meta
            .as_ref()
            .map(|meta| meta.server_version_num)
    }

    pub(super) fn effective_refresh_interval(&self) -> Duration {
        let base = Duration::from_millis(self.refresh_ms);
        let Some(last_duration) = self.connection_last_refresh_duration() else {
            return base;
        };
        if last_duration <= base {
            return base;
        }

        let delay_ms = last_duration.as_millis().min(30_000);
        Duration::from_millis(u64::try_from(delay_ms).unwrap_or(30_000))
    }

    pub(super) fn apply_activity_session_view(&mut self) {
        let mut filtered = filter_activity_sessions(&self.activity_sessions, self.activity_subview);

        if !self.search_query.is_empty() {
            filtered.retain(|s| {
                is_fuzzy_match(&s.pid, &self.search_query)
                    || is_fuzzy_match(&s.database, &self.search_query)
                    || is_fuzzy_match(&s.application, &self.search_query)
                    || is_fuzzy_match(&s.user, &self.search_query)
                    || is_fuzzy_match(&s.client, &self.search_query)
                    || is_fuzzy_match(&s.state, &self.search_query)
                    || is_fuzzy_match(&format_activity_query(s), &self.search_query)
            });
        }

        let mut sorted = sorted_activity_sessions(filtered, self.activity_subview);
        if self.top_n > 0 {
            sorted = limit_activity_sessions(sorted, self.top_n);
        }
        self.dashboard.sessions = sorted;
        self.selected_row = clamp_selected_row(self.selected_row, self.dashboard.sessions.len());
    }

    pub(super) fn push_activity_chart_history(&mut self) {
        let session_counts = &self.dashboard.summary.session_counts;
        let history = &mut self.dashboard.chart_history;
        if history.connections.len() >= CONN_HISTORY_SIZE {
            let _ = history.connections.pop_front();
            let _ = history.tps.pop_front();
            let _ = history.inserts_per_sec.pop_front();
            let _ = history.updates_per_sec.pop_front();
            let _ = history.deletes_per_sec.pop_front();
            let _ = history.temp_bytes_per_sec.pop_front();
            let _ = history.growth_bytes_per_sec.pop_front();
        }
        history.connections.push_back((
            session_counts.active,
            session_counts.idle,
            session_counts.total,
        ));
        history
            .tps
            .push_back(parse_rate_value(&self.dashboard.summary.rates.tps));
        history.inserts_per_sec.push_back(parse_rate_value(
            &self.dashboard.summary.rates.inserts_per_sec,
        ));
        history.updates_per_sec.push_back(parse_rate_value(
            &self.dashboard.summary.rates.updates_per_sec,
        ));
        history.deletes_per_sec.push_back(parse_rate_value(
            &self.dashboard.summary.rates.deletes_per_sec,
        ));
        history.temp_bytes_per_sec.push_back(parse_rate_value(
            &self.dashboard.summary.rates.temp_bytes_per_sec,
        ));
        history.growth_bytes_per_sec.push_back(parse_rate_value(
            &self.dashboard.summary.rates.growth_bytes_per_sec,
        ));
    }

    pub(super) fn cycle_activity_chart_metric(&mut self) {
        self.activity_chart_metric = self.activity_chart_metric.next();
    }
}

pub(super) fn parse_rate_value(value: &str) -> f64 {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed == "-" {
        return 0.0;
    }

    trimmed.parse::<f64>().unwrap_or(0.0)
}

fn merge_capability_status(current: &mut CapabilityStatus, incoming: CapabilityStatus) {
    if !matches!(incoming, CapabilityStatus::Unknown) {
        *current = incoming;
    }
}

pub(super) fn clamp_selected_row(selected_row: Option<usize>, len: usize) -> Option<usize> {
    if len == 0 {
        None
    } else {
        selected_row.map(|selected_row| selected_row.min(len - 1))
    }
}
