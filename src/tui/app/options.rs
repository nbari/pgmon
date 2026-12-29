//! Settings dialogs and contextual keyboard help.

use super::{
    App, CapabilityStatus, DatabaseView, ErrorState, HelpSection, HelpState, NoticeState,
    RefreshIntervalState, Tab, ThemeState, TopNState,
};
use std::time::Instant;

impl App {
    pub(super) fn toggle_refresh_modal(&mut self) {
        if self.refresh_interval_modal.is_some() {
            self.refresh_interval_modal = None;
        } else {
            let options = vec![500, 1000, 2000, 3000, 4000, 5000, 10000];
            let selected_index = options
                .iter()
                .position(|&ms| ms == self.refresh_ms)
                .unwrap_or(0);
            self.refresh_interval_modal = Some(RefreshIntervalState {
                options,
                selected_index,
            });
        }
    }

    pub(super) fn toggle_top_n_modal(&mut self) {
        if self.top_n_modal.is_some() {
            self.top_n_modal = None;
        } else {
            let options = vec![5, 10, 20, 50, 0];
            let selected_index = options.iter().position(|&n| n == self.top_n).unwrap_or(1);
            self.top_n_modal = Some(TopNState {
                options,
                selected_index,
            });
        }
    }

    pub(super) fn toggle_theme_modal(&mut self) {
        if self.theme_modal.is_some() {
            self.theme_modal = None;
            return;
        }

        let options = self
            .config
            .theme_names()
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        if options.is_empty() {
            self.notice_state = Some(NoticeState {
                message: "No named themes are configured in pgmon.yaml or pgmon.yml.".to_string(),
                created_at: Instant::now(),
            });
            return;
        }

        let selected_index = self
            .config
            .active_theme_name()
            .and_then(|theme| options.iter().position(|option| option == theme))
            .unwrap_or(0);
        self.theme_modal = Some(ThemeState {
            options,
            selected_index,
        });
    }

    pub(super) fn toggle_help_modal(&mut self) {
        if self.help_modal.is_some() {
            self.help_modal = None;
            return;
        }

        self.help_modal = Some(self.build_help_state());
    }

    fn build_help_state(&self) -> HelpState {
        let mut sections = Self::global_help_sections();
        sections.extend(self.current_view_help_sections());
        if let Some(section) = self.capability_help_section() {
            sections.push(section);
        }
        if let Some(section) = self.offline_help_section() {
            sections.push(section);
        }

        HelpState {
            title: format!("Help: {}", self.current_tab.label()),
            sections,
        }
    }

    fn global_help_sections() -> Vec<HelpSection> {
        vec![HelpSection {
            heading: "Global".to_string(),
            lines: vec![
                "1-8 switch tabs; h/l move between tabs; j/k move the current selection."
                    .to_string(),
                "/ enters search for the current view; Esc closes search or the current modal."
                    .to_string(),
                "r opens refresh interval choices; n opens the Top-N picker; T opens the theme picker when themes exist."
                    .to_string(),
            ],
        }]
    }

    fn current_view_help_sections(&self) -> Vec<HelpSection> {
        match self.current_tab {
            Tab::Activity => Self::activity_help_sections(),
            Tab::Statements => vec![Self::statements_help_section()],
            Tab::Database => vec![self.database_help_section()],
            Tab::Locks => vec![Self::locks_help_section()],
            Tab::IO => vec![Self::io_help_section()],
            Tab::Replication => vec![Self::replication_help_section()],
            Tab::Settings => vec![Self::settings_help_section()],
            Tab::Tools => vec![Self::tools_help_section()],
        }
    }

    fn activity_help_sections() -> Vec<HelpSection> {
        vec![
            HelpSection {
                heading: "Activity".to_string(),
                lines: vec![
                    "A shows all sessions (including idle); a/w/b/t switch between active, waiting, blocking, and idle-in-transaction sessions.".to_string(),
                    "i opens info for the selected backend query; x runs safe Explain from that info modal.".to_string(),
                    "On PostgreSQL 16+, parameterized SQL uses a generic estimated plan; on PostgreSQL 14/15 pgmon leaves those statements as info-only.".to_string(),
                    "The info modal also shows whether auto_explain is enabled for real execution plans.".to_string(),
                    "Enter saves the selected query; e exports the current Activity table; m cycles the main chart metric.".to_string(),
                ],
            },
            HelpSection {
                heading: "Metrics".to_string(),
                lines: vec![
                    "TPS is transactions per second (commits plus rollbacks).".to_string(),
                    "DML/s shows INSERT, UPDATE, and DELETE rates per second.".to_string(),
                    "Temp Bytes/s tracks temporary file bytes written per second when queries spill to disk.".to_string(),
                    "Growth Bytes/s estimates database size growth per second across sampled refreshes.".to_string(),
                ],
            },
        ]
    }

    fn statements_help_section() -> HelpSection {
        HelpSection {
            heading: "Statements".to_string(),
            lines: vec![
                "i opens info for the selected pg_stat_statements entry with aggregated timings."
                    .to_string(),
                "x runs safe Explain from the info modal; normalized SQL uses a generic estimated plan on PostgreSQL 16+."
                    .to_string(),
                "Enter saves the selected SQL text; e exports the current Statements table."
                    .to_string(),
            ],
        }
    }

    fn database_help_section(&self) -> HelpSection {
        let mut lines = vec![
            "Enter opens the selected database and browses schemas/tables.".to_string(),
            "Esc returns from the table tree to the database summary.".to_string(),
        ];
        if matches!(self.database_view, DatabaseView::Tables { .. }) {
            lines.push(
                "s shows the selected table definition; v runs VACUUM ANALYZE; R runs REINDEX after confirmation."
                    .to_string(),
            );
        }

        HelpSection {
            heading: "Database".to_string(),
            lines,
        }
    }

    fn locks_help_section() -> HelpSection {
        HelpSection {
            heading: "Locks".to_string(),
            lines: vec![
                "i opens the deadlock/blocking visualizer for the current lock snapshot."
                    .to_string(),
                "Use this view to find blockers and blocked sessions quickly before drilling into Activity."
                    .to_string(),
            ],
        }
    }

    fn io_help_section() -> HelpSection {
        HelpSection {
            heading: "IO".to_string(),
            lines: vec![
                "This view summarizes pg_stat_io metrics when PostgreSQL exposes them."
                    .to_string(),
                "If the view is unavailable, pgmon will say so explicitly; pg_stat_io requires PostgreSQL 16+."
                    .to_string(),
            ],
        }
    }

    fn replication_help_section() -> HelpSection {
        HelpSection {
            heading: "Replication".to_string(),
            lines: vec![
                "Shows WAL senders, standby receiver status, and replication slots when replication is enabled."
                    .to_string(),
                "If replication is not configured on the server, the view shows a capability message instead of empty panels."
                    .to_string(),
            ],
        }
    }

    fn settings_help_section() -> HelpSection {
        HelpSection {
            heading: "Settings".to_string(),
            lines: vec![
                "Use / to filter configuration rows and inspect server settings quickly."
                    .to_string(),
            ],
        }
    }

    fn tools_help_section() -> HelpSection {
        HelpSection {
            heading: "Tools".to_string(),
            lines: vec![
                "Enter opens a confirmation prompt for the selected administrative statement."
                    .to_string(),
                "Use y to confirm or n/Esc to cancel once the confirmation modal is open."
                    .to_string(),
            ],
        }
    }

    fn capability_help_section(&self) -> Option<HelpSection> {
        match self.current_view_capability() {
            Some(CapabilityStatus::Unavailable(reason)) => Some(HelpSection {
                heading: "Capability".to_string(),
                lines: vec![reason.clone()],
            }),
            _ => None,
        }
    }

    fn offline_help_section(&self) -> Option<HelpSection> {
        if !self.is_offline() {
            return None;
        }

        Some(HelpSection {
            heading: "Connection".to_string(),
            lines: vec![
                "The app keeps the last successful data on screen while reconnecting.".to_string(),
                "Use c to trigger an immediate reconnect attempt when the footer shows OFFLINE."
                    .to_string(),
            ],
        })
    }

    pub(super) fn apply_theme_selection(&mut self, theme_name: &str) {
        match self.config.apply_theme_by_name(theme_name) {
            Ok(()) => {
                self.theme_modal = None;
            }
            Err(error) => {
                self.theme_modal = None;
                self.error_state = Some(ErrorState {
                    title: "Theme Change Failed".to_string(),
                    details: format!("{error:#}"),
                });
            }
        }
    }
}
