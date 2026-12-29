//! Keyboard dispatch and navigation between dashboard views.

use super::{ActivitySubview, App, ConfirmActionState, DatabaseView, InputMode, NoticeState, Tab};
use crossterm::event::KeyCode;
use std::time::Instant;

impl App {
    #[allow(clippy::too_many_lines)]
    pub(super) fn handle_key_event(&mut self, key: crossterm::event::KeyEvent) {
        // 1. Error Modal (Highest Priority)
        if self.error_state.is_some() {
            match key.code {
                KeyCode::Char('q') => self.should_quit = true,
                KeyCode::Char('r') | KeyCode::Esc => {
                    self.error_state = None;
                    if key.code == KeyCode::Char('r') {
                        self.request_refresh();
                    }
                }
                _ => {}
            }
            return;
        }

        // 2. Confirm Action Modal
        if let Some(action) = self.confirm_action.clone() {
            match key.code {
                KeyCode::Char('y') | KeyCode::Enter => {
                    self.confirm_action = None;
                    self.execute_confirmed_action(action);
                }
                KeyCode::Char('n' | 'q') | KeyCode::Esc => {
                    self.confirm_action = None;
                }
                _ => {}
            }
            return;
        }

        // 3. Explain Plan Modal
        if self.explain_plan.is_some() {
            if key.code == KeyCode::Esc || key.code == KeyCode::Char('q') {
                self.explain_plan = None;
            }
            return;
        }

        // 3.1 Deadlock Graph Modal
        if self.deadlock_graph.is_some() {
            if key.code == KeyCode::Esc || key.code == KeyCode::Char('q') {
                self.deadlock_graph = None;
            }
            return;
        }

        // 3.2 Table Definition Modal
        if self.table_definition.is_some() {
            if key.code == KeyCode::Esc || key.code == KeyCode::Char('q') {
                self.table_definition = None;
            }
            return;
        }

        // 4. Query Detail Modal
        if let Some(detail) = self.query_detail.clone() {
            match key.code {
                KeyCode::Esc | KeyCode::Char('q') => {
                    self.query_detail = None;
                }
                KeyCode::Enter => {
                    self.save_selected_query();
                }
                KeyCode::Char('x') if detail.query.trim().is_empty() => {
                    self.notice_state = Some(NoticeState {
                        message: "Explain is unavailable because the selected query text is empty."
                            .to_string(),
                        created_at: Instant::now(),
                    });
                }
                KeyCode::Char('x') => {
                    self.handle_explain(&detail);
                }
                KeyCode::Char('K') => {
                    if let Some(act) = &detail.activity_detail {
                        self.confirm_action = Some(ConfirmActionState {
                            title: "Terminate Session".to_string(),
                            description: format!(
                                "Are you sure you want to terminate session with PID {}?",
                                act.pid
                            ),
                            query: format!("SELECT pg_terminate_backend({});", act.pid),
                            database: None,
                        });
                        self.query_detail = None;
                    }
                }

                _ => {}
            }
            return;
        }

        // 5. Refresh Interval Modal
        if let Some(modal) = self.refresh_interval_modal.as_mut() {
            match key.code {
                KeyCode::Esc | KeyCode::Char('q' | 'r') => {
                    self.refresh_interval_modal = None;
                }
                KeyCode::Enter => {
                    if let Some(&ms) = modal.options.get(modal.selected_index) {
                        self.refresh_ms = ms;
                        self.refresh_interval_modal = None;
                        self.request_refresh();
                    }
                }
                KeyCode::Down | KeyCode::Char('j')
                    if modal.selected_index < modal.options.len() - 1 =>
                {
                    modal.selected_index += 1;
                }
                KeyCode::Up | KeyCode::Char('k') if modal.selected_index > 0 => {
                    modal.selected_index -= 1;
                }
                _ => {}
            }
            return;
        }

        // 6. Top-N Modal
        if let Some(modal) = self.top_n_modal.as_mut() {
            match key.code {
                KeyCode::Esc | KeyCode::Char('q' | 'n') => {
                    self.top_n_modal = None;
                }
                KeyCode::Enter => {
                    if let Some(&n) = modal.options.get(modal.selected_index) {
                        self.top_n = n;
                        self.top_n_modal = None;
                        self.request_refresh();
                    }
                }
                KeyCode::Down | KeyCode::Char('j')
                    if modal.selected_index < modal.options.len() - 1 =>
                {
                    modal.selected_index += 1;
                }
                KeyCode::Up | KeyCode::Char('k') if modal.selected_index > 0 => {
                    modal.selected_index -= 1;
                }
                _ => {}
            }
            return;
        }

        // 6.1 Theme Modal
        if self.theme_modal.is_some() {
            let mut close_modal = false;
            let mut selected_theme = None;
            if let Some(modal) = self.theme_modal.as_mut() {
                match key.code {
                    KeyCode::Esc | KeyCode::Char('q' | 'T') => {
                        close_modal = true;
                    }
                    KeyCode::Enter => {
                        selected_theme = modal.options.get(modal.selected_index).cloned();
                    }
                    KeyCode::Down | KeyCode::Char('j')
                        if modal.selected_index < modal.options.len().saturating_sub(1) =>
                    {
                        modal.selected_index += 1;
                    }
                    KeyCode::Up | KeyCode::Char('k') if modal.selected_index > 0 => {
                        modal.selected_index -= 1;
                    }
                    _ => {}
                }
            }
            if close_modal {
                self.theme_modal = None;
            }
            if let Some(theme_name) = selected_theme.as_deref() {
                self.apply_theme_selection(theme_name);
            }
            return;
        }

        // 6.2 Help Modal
        if self.help_modal.is_some() {
            if matches!(key.code, KeyCode::Esc | KeyCode::Char('q' | '?')) {
                self.help_modal = None;
            }
            return;
        }

        // 7. Input Mode handling
        match self.input_mode {
            InputMode::Normal => match key.code {
                KeyCode::Char('q') => {
                    self.should_quit = true;
                }
                KeyCode::Char('1') => self.set_tab(Tab::Activity),
                KeyCode::Char('2') => self.set_tab(Tab::Database),
                KeyCode::Char('3') => self.set_tab(Tab::Locks),
                KeyCode::Char('4') => self.set_tab(Tab::IO),
                KeyCode::Char('5') => self.set_tab(Tab::Statements),
                KeyCode::Char('6') => self.set_tab(Tab::Replication),
                KeyCode::Char('7') => self.set_tab(Tab::Settings),
                KeyCode::Char('8') => self.set_tab(Tab::Tools),
                KeyCode::Char('e') if self.can_export_current_view() => {
                    self.export_current_table();
                }
                KeyCode::Char('s') => {
                    if let (Tab::Database, DatabaseView::Tables { .. }) =
                        (self.current_tab, &self.database_view)
                    {
                        self.handle_show_table_definition();
                    }
                }
                KeyCode::Char('i') => match self.current_tab {
                    Tab::Activity => {
                        if let Some(session) = self
                            .selected_row
                            .and_then(|i| self.dashboard.sessions.get(i))
                            && let Ok(pid) = session.pid.parse::<i32>()
                        {
                            self.request_activity_detail(pid, session.database.clone());
                            self.query_detail = self.selected_activity_detail();
                        }
                    }
                    Tab::Statements => {
                        self.query_detail = self.selected_statement_detail();
                    }
                    Tab::Locks => {
                        self.generate_deadlock_graph();
                    }
                    _ => {}
                },
                KeyCode::Char('v') => {
                    if let (Tab::Database, DatabaseView::Tables { .. }) =
                        (self.current_tab, &self.database_view)
                    {
                        self.prompt_vacuum_analyze();
                    }
                }
                KeyCode::Char('R') => {
                    if let (Tab::Database, DatabaseView::Tables { .. }) =
                        (self.current_tab, &self.database_view)
                    {
                        self.prompt_reindex();
                    }
                }
                KeyCode::Char('h') => self.set_tab(self.current_tab.prev()),
                KeyCode::Char('l') => self.set_tab(self.current_tab.next()),
                KeyCode::Down | KeyCode::Char('j') => {
                    let len = self.current_row_count();
                    if let Some(selected_row) = self.selected_row {
                        if selected_row < len.saturating_sub(1) {
                            self.selected_row = Some(selected_row + 1);
                        }
                    } else if len > 0 {
                        self.selected_row = Some(0);
                    }
                    self.table_state.select(self.selected_row);
                }
                KeyCode::Up | KeyCode::Char('k') => {
                    if let Some(selected_row) = self.selected_row {
                        if selected_row > 0 {
                            self.selected_row = Some(selected_row - 1);
                        }
                    } else {
                        let len = self.current_row_count();
                        if len > 0 {
                            self.selected_row = Some(len - 1);
                        }
                    }
                    self.table_state.select(self.selected_row);
                }
                KeyCode::Char('n') => self.toggle_top_n_modal(),
                KeyCode::Char('m') if self.current_tab == Tab::Activity => {
                    self.cycle_activity_chart_metric();
                }
                KeyCode::Char('?') => self.toggle_help_modal(),
                KeyCode::Char('T') => self.toggle_theme_modal(),
                KeyCode::Char('c') if self.is_offline() => {
                    self.request_refresh();
                }
                KeyCode::Esc => {
                    self.search_query.clear();
                    self.handle_escape_key();
                }
                KeyCode::Char('r') => self.toggle_refresh_modal(),
                KeyCode::Char('/') => {
                    self.input_mode = InputMode::Search;
                    self.search_query.clear();
                }
                KeyCode::Char('A') => self.set_activity_subview(ActivitySubview::All),
                KeyCode::Char('a') => self.set_activity_subview(ActivitySubview::Active),
                KeyCode::Char('w') => self.set_activity_subview(ActivitySubview::Waiting),
                KeyCode::Char('b') => self.set_activity_subview(ActivitySubview::Blocking),
                KeyCode::Char('t') => {
                    self.set_activity_subview(ActivitySubview::IdleInTransaction);
                }
                KeyCode::Enter => {
                    self.handle_enter_key();
                }
                _ => {}
            },
            InputMode::Search => match key.code {
                KeyCode::Enter => {
                    self.input_mode = InputMode::Normal;
                }
                KeyCode::Char(c) => {
                    self.search_query.push(c);
                    if self.current_tab == Tab::Activity {
                        self.apply_activity_session_view();
                    }
                }
                KeyCode::Backspace => {
                    self.search_query.pop();
                    if self.current_tab == Tab::Activity {
                        self.apply_activity_session_view();
                    }
                }
                KeyCode::Esc => {
                    self.input_mode = InputMode::Normal;
                    self.search_query.clear();
                    if self.current_tab == Tab::Activity {
                        self.apply_activity_session_view();
                    }
                }
                _ => {}
            },
        }
    }

    fn handle_escape_key(&mut self) {
        if self.current_tab == Tab::Database && self.database_view != DatabaseView::Summary {
            self.database_view = DatabaseView::Summary;
            self.refresh_changed_view();
        }
    }

    fn handle_enter_key(&mut self) {
        match self.current_tab {
            Tab::Activity | Tab::Statements => {
                self.save_selected_query();
            }
            Tab::Database => {
                self.open_selected_database_tree();
            }
            Tab::Tools => {
                self.prompt_tool_action();
            }
            _ => {}
        }
    }

    pub(super) fn set_tab(&mut self, tab: Tab) {
        if self.current_tab == tab {
            return;
        }
        self.current_tab = tab;
        self.search_query.clear();
        self.query_detail = None;
        self.refresh_changed_view();
    }

    fn set_activity_subview(&mut self, subview: ActivitySubview) {
        if self.current_tab != Tab::Activity || self.activity_subview == subview {
            return;
        }
        self.activity_subview = subview;
        self.apply_activity_session_view();
    }
}
