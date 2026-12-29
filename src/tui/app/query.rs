//! Selected query details, EXPLAIN requests, and result export.

use super::format::{
    activity_state_cell, activity_wait_cell, format_activity_query, format_duration_hms,
    sender_to_row, table_header_cells,
};
use super::{
    App, ErrorState, ExplainMode, LoadingState, NOTICE_DURATION, NoticeState, QueryDetailSource,
    QueryDetailState, QueryStats, Tab,
};
use crate::{config::ExportFormat, pg::client::analyze_explain_query};
use anyhow::{Context, Result};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

impl App {
    pub(super) fn handle_explain(&mut self, detail: &QueryDetailState) {
        if let Some(reason) = detail.explain_unavailable_reason.as_ref() {
            self.notice_state = Some(NoticeState {
                message: reason.clone(),
                created_at: Instant::now(),
            });
            return;
        }

        let dsn = self.dsn.clone();
        let timeout = self.connect_timeout_ms;
        let database = detail.database.clone();
        let query = detail.query.clone();
        let server_version_num = self.current_server_version_num();

        let explain_mode = match analyze_explain_query(&query, server_version_num) {
            Ok(mode) => mode,
            Err(error) => {
                self.notice_state = Some(NoticeState {
                    message: error.to_string(),
                    created_at: Instant::now(),
                });
                return;
            }
        };

        self.query_detail = None;
        self.loading_state = Some(LoadingState {
            message: match explain_mode {
                ExplainMode::Estimated => "Running EXPLAIN...".to_string(),
                ExplainMode::GenericEstimated => "Running EXPLAIN (GENERIC_PLAN)...".to_string(),
            },
            started_at: Instant::now(),
        });

        self.start_explain_request(dsn, timeout, database, query, explain_mode);
    }

    pub(super) fn selected_activity_detail(&self) -> Option<QueryDetailState> {
        let session = self
            .selected_row
            .and_then(|selected_row| self.dashboard.sessions.get(selected_row))?;
        let (explain_mode, explain_unavailable_reason) =
            explain_state_for_query(&session.query, self.current_server_version_num());
        Some(QueryDetailState {
            query: session.query.clone(),
            database: session.database.clone(),
            source: QueryDetailSource::Activity,
            activity_pid: Some(session.pid.clone()),
            explain_mode,
            explain_unavailable_reason,
            stats: None,
            activity_detail: None,
            auto_explain_summary: "auto_explain: loading...".to_string(),
            auto_explain_hint: None,
        })
    }

    pub(super) fn selected_statement_detail(&self) -> Option<QueryDetailState> {
        let row = self
            .selected_row
            .and_then(|selected_row| self.data.get(selected_row))?;

        let db = row.first()?.clone();
        let query = row.get(1)?.clone();
        let (explain_mode, explain_unavailable_reason) =
            explain_state_for_query(&query, self.current_server_version_num());

        Some(QueryDetailState {
            query,
            database: db,
            source: QueryDetailSource::Statements,
            activity_pid: None,
            explain_mode,
            explain_unavailable_reason,
            stats: Some(QueryStats {
                total_time: row.get(2)?.clone(),
                mean_time: row.get(3)?.clone(),
                calls: row.get(4)?.clone(),
                read_time: row.get(5)?.clone(),
                write_time: row.get(6)?.clone(),
            }),
            activity_detail: None,
            auto_explain_summary: String::new(),
            auto_explain_hint: None,
        })
    }

    fn selected_query(&self) -> Option<&str> {
        if let Some(detail) = self.query_detail.as_ref() {
            return Some(&detail.query);
        }

        match self.current_tab {
            Tab::Activity => self
                .selected_row
                .and_then(|selected_row| self.dashboard.sessions.get(selected_row))
                .map(|session| session.query.as_str()),
            Tab::Statements => self
                .selected_row
                .and_then(|selected_row| self.data.get(selected_row))
                .and_then(|row| row.get(1))
                .map(String::as_str),
            _ => None,
        }
    }

    pub(super) fn prune_notice(&mut self) {
        if self
            .notice_state
            .as_ref()
            .is_some_and(|notice| notice.created_at.elapsed() >= NOTICE_DURATION)
        {
            self.notice_state = None;
        }
    }

    pub(super) fn save_selected_query(&mut self) {
        let Some(query) = self.selected_query() else {
            return;
        };

        match save_query_to_directory(self.current_tab, query, &self.query_output_dir) {
            Ok(path) => {
                self.notice_state = Some(NoticeState {
                    message: format!("Saved query to {}", path.display()),
                    created_at: Instant::now(),
                });
            }
            Err(error) => {
                self.error_state = Some(ErrorState {
                    title: "Save Failed".to_string(),
                    details: format!("{error:#}"),
                });
            }
        }
    }

    pub(super) fn can_export_current_view(&self) -> bool {
        matches!(self.current_tab, Tab::Activity | Tab::Statements)
    }

    pub(super) fn export_current_table(&mut self) {
        let tab = self.current_tab;
        if !self.can_export_current_view() {
            return;
        }
        let format = self.config.ui.default_export_format;

        let headers = table_header_cells(tab, &self.database_view);
        let data = if tab == Tab::Activity {
            self.dashboard
                .sessions
                .iter()
                .map(|s| {
                    vec![
                        s.pid.clone(),
                        s.xmin.clone(),
                        s.database.clone(),
                        s.application.clone(),
                        s.user.clone(),
                        s.client.clone(),
                        format_duration_hms(s.duration_seconds),
                        activity_wait_cell(s),
                        activity_state_cell(s),
                        format_activity_query(s),
                    ]
                })
                .collect()
        } else if tab == Tab::Replication {
            self.replication.senders.iter().map(sender_to_row).collect()
        } else {
            self.data.clone()
        };

        if data.is_empty() {
            return;
        }

        match self.save_export(&headers, &data, format) {
            Ok(path) => {
                self.notice_state = Some(NoticeState {
                    message: format!("Exported {} rows to {}", data.len(), path.display()),
                    created_at: Instant::now(),
                });
            }
            Err(e) => {
                self.error_state = Some(ErrorState {
                    title: "Export Failed".to_string(),
                    details: format!("{e:#}"),
                });
            }
        }
    }

    fn save_export(
        &self,
        headers: &[&str],
        data: &[Vec<String>],
        format: ExportFormat,
    ) -> Result<PathBuf> {
        let path = export_output_path(self.current_tab, &self.query_output_dir, format)?;

        match format {
            ExportFormat::Csv => {
                let mut wtr = csv::Writer::from_path(&path)?;
                wtr.write_record(headers)?;
                for row in data {
                    wtr.write_record(row)?;
                }
                wtr.flush()?;
            }
            ExportFormat::Json => {
                let mut json_data = Vec::new();
                for row in data {
                    let mut map = serde_json::Map::new();
                    for (i, header) in headers.iter().enumerate() {
                        let value = row.get(i).cloned().unwrap_or_default();
                        map.insert((*header).to_string(), serde_json::Value::String(value));
                    }
                    json_data.push(serde_json::Value::Object(map));
                }
                let file = fs::File::create(&path)?;
                serde_json::to_writer_pretty(file, &json_data)?;
            }
        }

        Ok(path)
    }
}

pub fn save_query_to_directory(tab: Tab, query: &str, directory: &Path) -> Result<PathBuf> {
    let path = query_output_path(tab, directory)?;
    let mut contents = query.to_string();
    if !contents.ends_with('\n') {
        contents.push('\n');
    }

    fs::write(&path, contents)
        .with_context(|| format!("Failed to write query file at {}", path.display()))?;
    Ok(path)
}

pub(super) fn explain_state_for_query(
    query: &str,
    server_version_num: Option<i32>,
) -> (ExplainMode, Option<String>) {
    let explain_mode = analyze_explain_query(query, None).unwrap_or(ExplainMode::Estimated);
    let explain_unavailable_reason = analyze_explain_query(query, server_version_num)
        .err()
        .map(|error| error.to_string());
    (explain_mode, explain_unavailable_reason)
}

pub(super) fn query_output_path(tab: Tab, directory: &Path) -> Result<PathBuf> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("System clock is before the Unix epoch")?
        .as_millis();
    let tab_name = match tab {
        Tab::Activity => "activity",
        Tab::Database => "database",
        Tab::Locks => "locks",
        Tab::IO => "io",
        Tab::Statements => "statements",
        Tab::Replication => "replication",
        Tab::Settings => "settings",
        Tab::Tools => "tools",
    };

    Ok(directory.join(format!("pgmon-query-{tab_name}-{timestamp}.sql")))
}

fn export_output_path(tab: Tab, directory: &Path, format: ExportFormat) -> Result<PathBuf> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("System clock is before the Unix epoch")?
        .as_millis();
    let tab_name = match tab {
        Tab::Activity => "activity",
        Tab::Database => "database",
        Tab::Locks => "locks",
        Tab::IO => "io",
        Tab::Statements => "statements",
        Tab::Replication => "replication",
        Tab::Settings => "settings",
        Tab::Tools => "tools",
    };

    let extension = match format {
        ExportFormat::Csv => "csv",
        ExportFormat::Json => "json",
    };

    Ok(directory.join(format!("pgmon-export-{tab_name}-{timestamp}.{extension}")))
}
