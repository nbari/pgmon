//! Administrative confirmations, table definitions, and lock graphs.

use super::{
    App, ConfirmActionState, DatabaseView, DeadlockGraphState, LoadingState, NoticeState, Tab,
};
use std::time::Instant;

impl App {
    pub(super) fn prompt_tool_action(&mut self) {
        let Some(selected_row) = self.selected_row else {
            return;
        };
        let Some(row) = self.data.get(selected_row) else {
            return;
        };

        let title = row.first().cloned().unwrap_or_default();
        let description = row.get(1).cloned().unwrap_or_default();
        let query = row.get(2).cloned().unwrap_or_default();

        self.confirm_action = Some(ConfirmActionState {
            title,
            description,
            query,
            database: None,
        });
    }

    pub(super) fn prompt_vacuum_analyze(&mut self) {
        self.prompt_table_maintenance("Vacuum Analyze", "VACUUM ANALYZE");
    }

    pub(super) fn prompt_reindex(&mut self) {
        self.prompt_table_maintenance("Reindex Table", "REINDEX TABLE");
    }

    // Capture the database with the qualified name so the prompt and the
    // background worker address the same table.
    fn prompt_table_maintenance(&mut self, title: &str, command: &str) {
        let Some((database, schema, table)) = self.selected_table_definition_target() else {
            return;
        };
        let quoted_schema = schema.replace('"', "\"\"");
        let quoted_table = table.replace('"', "\"\"");
        self.confirm_action = Some(ConfirmActionState {
            title: title.to_string(),
            description: format!("Run {command} on {schema}.{table} in database {database}?"),
            query: format!("{command} \"{quoted_schema}\".\"{quoted_table}\""),
            database: Some(database),
        });
    }

    pub(super) fn generate_deadlock_graph(&mut self) {
        if self.current_tab != Tab::Locks || self.data.is_empty() {
            return;
        }

        let mut blocking_map: std::collections::HashMap<String, Vec<String>> =
            std::collections::HashMap::new();
        let mut pid_info: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();

        for row in &self.data {
            let blocking = row.first().cloned().unwrap_or_default();
            let blocked = row.get(1).cloned().unwrap_or_default();
            let target = row.get(3).cloned().unwrap_or_default();
            let mode = row.get(4).cloned().unwrap_or_default();

            if !blocking.is_empty() {
                blocking_map
                    .entry(blocking.clone())
                    .or_default()
                    .push(blocked.clone());
                pid_info.insert(
                    blocked.clone(),
                    format!("waiting for {blocking} on {target} ({mode})"),
                );
            }
        }

        if blocking_map.is_empty() {
            self.notice_state = Some(NoticeState {
                message: "No active blocking relationships found.".to_string(),
                created_at: Instant::now(),
            });
            return;
        }

        let mut graph = Vec::new();
        graph.push("Dependency Graph (Who is blocking whom):".to_string());
        graph.push(String::new());

        let all_blocked: std::collections::HashSet<_> = pid_info.keys().cloned().collect();
        let mut roots: Vec<_> = blocking_map
            .keys()
            .filter(|p| !all_blocked.contains(*p))
            .cloned()
            .collect();
        roots.sort();

        if roots.is_empty() {
            graph.push("WARNING: Potential DEADLOCK detected (circular dependencies)!".to_string());
        }

        // Render rooted chains first, then any remaining components. A cycle
        // can have no root even when another part of the graph has one.
        let mut remaining: Vec<_> = blocking_map.keys().cloned().collect();
        remaining.sort();
        let mut rendered = std::collections::HashSet::new();
        for pid in roots.into_iter().chain(remaining) {
            if !rendered.contains(&pid) {
                render_dependency_tree(
                    &mut graph,
                    &blocking_map,
                    &pid_info,
                    &pid,
                    0,
                    &mut std::collections::HashSet::new(),
                    &mut rendered,
                );
            }
        }

        self.deadlock_graph = Some(DeadlockGraphState { graph });
    }

    pub(super) fn execute_confirmed_action(&mut self, action: ConfirmActionState) {
        let dsn = self.dsn.clone();
        let timeout = self.connect_timeout_ms;

        self.loading_state = Some(LoadingState {
            message: "Executing administrative action...".to_string(),
            started_at: Instant::now(),
        });

        self.start_admin_action_request(dsn, timeout, action);
    }

    pub(super) fn handle_show_table_definition(&mut self) {
        if let Some((database, schema, table)) = self.selected_table_definition_target() {
            let dsn = self.dsn.clone();
            let timeout = self.connect_timeout_ms;

            self.loading_state = Some(LoadingState {
                message: format!("Fetching definition for {schema}.{table}..."),
                started_at: Instant::now(),
            });

            self.start_table_definition_request(dsn, timeout, database, schema, table);
        }
    }

    pub(super) fn selected_table_definition_target(&self) -> Option<(String, String, String)> {
        let DatabaseView::Tables { database } = &self.database_view else {
            return None;
        };
        let row = self.selected_row.and_then(|idx| self.data.get(idx))?;
        let depth = row.get(6).and_then(|d| d.parse::<i32>().ok()).unwrap_or(0);
        if depth != 1 {
            return None;
        }

        Some((
            database.clone(),
            row.get(4).cloned().unwrap_or_default(),
            row.get(5).cloned().unwrap_or_default(),
        ))
    }
}

fn render_dependency_tree(
    graph: &mut Vec<String>,
    map: &std::collections::HashMap<String, Vec<String>>,
    info: &std::collections::HashMap<String, String>,
    pid: &str,
    depth: usize,
    visited: &mut std::collections::HashSet<String>,
    rendered: &mut std::collections::HashSet<String>,
) {
    let indent = "  ".repeat(depth);
    let prefix = if depth == 0 { "" } else { "└─ " };
    let node_info = info
        .get(pid)
        .cloned()
        .unwrap_or_else(|| "active (blocking others)".to_string());

    graph.push(format!(
        "{}{}{} PID {}: {}",
        indent,
        prefix,
        if depth == 0 { "BLOCKER" } else { "BLOCKED" },
        pid,
        node_info
    ));

    if visited.contains(pid) {
        graph.push(format!("  {indent}└─ !!! CIRCULAR DEPENDENCY DETECTED !!!"));
        return;
    }

    visited.insert(pid.to_string());
    rendered.insert(pid.to_string());

    if let Some(blocked_pids) = map.get(pid) {
        let mut sorted_blocked = blocked_pids.clone();
        sorted_blocked.sort();
        for next_pid in sorted_blocked {
            render_dependency_tree(graph, map, info, &next_pid, depth + 1, visited, rendered);
        }
    }

    visited.remove(pid);
}
