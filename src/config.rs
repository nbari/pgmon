//! Configuration loading and UI customization support for `pgmon`.

use anyhow::{Context, Result, anyhow};
use ratatui::style::Color;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

/// Runtime configuration loaded from `pgmon.yaml` or `pgmon.yml`.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Config {
    /// Named `PostgreSQL` connection aliases.
    #[serde(default)]
    pub connections: HashMap<String, ConnectionConfig>,
    /// Default connection alias used when no CLI alias is provided.
    #[serde(default)]
    pub default_connection: Option<String>,
    /// Per-view customization settings keyed by view name.
    #[serde(default)]
    pub views: HashMap<String, ViewConfig>,
    /// Global UI preferences.
    #[serde(default)]
    pub ui: UIConfig,
    #[serde(skip)]
    active_theme: Option<String>,
    #[serde(skip)]
    themes: HashMap<String, ThemeConfig>,
    #[serde(skip)]
    ui_overrides: Option<PartialUIConfig>,
    #[serde(skip)]
    view_overrides: HashMap<String, ViewConfig>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            connections: HashMap::new(),
            default_connection: None,
            views: HashMap::new(),
            ui: UIConfig::default(),
            active_theme: None,
            themes: crate::themes::built_in_themes(),
            ui_overrides: None,
            view_overrides: HashMap::new(),
        }
    }
}

#[derive(Debug, Deserialize, Default, Clone)]
struct RawConfig {
    #[serde(default)]
    connections: HashMap<String, ConnectionConfig>,
    #[serde(default)]
    default_connection: Option<String>,
    #[serde(default)]
    theme: Option<String>,
    #[serde(default)]
    themes: HashMap<String, ThemeConfig>,
    #[serde(default)]
    views: HashMap<String, ViewConfig>,
    #[serde(default)]
    ui: Option<PartialUIConfig>,
}

/// Supported output formats for table exports.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ExportFormat {
    /// Export data as CSV.
    #[default]
    Csv,
    /// Export data as JSON.
    Json,
}

/// Global UI preferences that can be customized via config.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct UIConfig {
    /// Whether to render the controls footer.
    #[serde(default = "default_true")]
    pub show_controls: bool,
    /// Border color for the header panel.
    #[serde(default = "default_header_color")]
    pub header_border_color: String,
    /// Border color for the footer panel.
    #[serde(default = "default_footer_color")]
    pub footer_border_color: String,
    /// Default format used when exporting table data.
    #[serde(default)]
    pub default_export_format: ExportFormat,
}

/// Optional settings let a theme override only the fields it supplies.
#[derive(Debug, Deserialize, Default, Clone)]
pub(crate) struct PartialUIConfig {
    #[serde(default)]
    show_controls: Option<bool>,
    #[serde(default)]
    header_border_color: Option<String>,
    #[serde(default)]
    footer_border_color: Option<String>,
    #[serde(default)]
    default_export_format: Option<ExportFormat>,
}

impl PartialUIConfig {
    /// Build the border overrides for a built-in theme.
    pub(crate) fn new(header_border_color: &str, footer_border_color: &str) -> Self {
        Self {
            show_controls: None,
            header_border_color: Some(header_border_color.to_string()),
            footer_border_color: Some(footer_border_color.to_string()),
            default_export_format: None,
        }
    }
}

impl Default for UIConfig {
    fn default() -> Self {
        Self {
            show_controls: true,
            header_border_color: "cyan".to_string(),
            footer_border_color: "cyan".to_string(),
            default_export_format: ExportFormat::default(),
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_header_color() -> String {
    "cyan".to_string()
}
fn default_footer_color() -> String {
    "cyan".to_string()
}

/// View-specific customization settings.
#[derive(Debug, Serialize, Deserialize, Default, Clone)]
pub struct ViewConfig {
    /// Arbitrary color overrides keyed by UI element name.
    #[serde(default)]
    pub colors: HashMap<String, String>,
}

impl ViewConfig {
    /// Collect the color entries for a built-in view.
    pub(crate) fn from_pairs<'a>(colors: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        Self {
            colors: colors
                .into_iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        }
    }
}

/// Named theme defaults applied before top-level user overrides.
#[derive(Debug, Deserialize, Default, Clone)]
pub(crate) struct ThemeConfig {
    #[serde(default)]
    pub(crate) ui: Option<PartialUIConfig>,
    #[serde(default)]
    pub(crate) views: HashMap<String, ViewConfig>,
}

/// Named connection settings stored in `pgmon.yaml` or `pgmon.yml`.
#[derive(Debug, Serialize, Deserialize, Default, Clone)]
pub struct ConnectionConfig {
    /// `PostgreSQL` DSN associated with the alias.
    pub dsn: String,
}

impl Config {
    /// Load configuration from an explicit path or from the supported search path.
    pub fn load(config_path: Option<&Path>) -> Result<Self> {
        if let Some(path) = resolved_config_path(config_path) {
            return Self::load_path(&path);
        }

        Ok(Self::default())
    }

    /// Resolve a configured color for a given view and key.
    pub fn get_view_color(&self, view: &str, key: &str) -> Option<Color> {
        self.views
            .get(view)
            .and_then(|v| v.colors.get(key))
            .and_then(|c| parse_color(c))
    }

    /// Resolve a configured DSN alias to its DSN string.
    pub fn get_connection_dsn(&self, alias: &str) -> Option<&str> {
        self.connections
            .get(alias)
            .map(|connection| connection.dsn.as_str())
    }

    /// Return the configured default connection alias, if any.
    pub fn default_connection_alias(&self) -> Option<&str> {
        self.default_connection
            .as_deref()
            .map(str::trim)
            .filter(|alias| !alias.is_empty())
    }

    /// Return all configured connection alias names in sorted order.
    pub fn connection_aliases(&self) -> Vec<&str> {
        let mut aliases = self
            .connections
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        aliases.sort_unstable();
        aliases
    }

    /// Return all configured theme names in sorted order.
    pub fn theme_names(&self) -> Vec<&str> {
        let mut names = self.themes.keys().map(String::as_str).collect::<Vec<_>>();
        names.sort_unstable();
        names
    }

    /// Return the currently selected theme name, if any.
    pub fn active_theme_name(&self) -> Option<&str> {
        self.active_theme
            .as_deref()
            .map(str::trim)
            .filter(|theme| !theme.is_empty())
    }

    /// Whether the config defines any named themes.
    pub fn has_themes(&self) -> bool {
        !self.themes.is_empty()
    }

    /// Collect alias and color issues for the configuration report.
    pub(crate) fn validate(&self) -> Result<()> {
        let mut issues = Vec::new();

        if let Some(alias) = self.default_connection_alias()
            && !self.connections.contains_key(alias)
        {
            issues.push(format!(
                "default_connection '{alias}' does not match any configured connection alias."
            ));
        }

        for (alias, connection) in &self.connections {
            if connection.dsn.trim().is_empty() {
                issues.push(format!("connection '{alias}' has an empty dsn value."));
            }
        }

        validate_color_setting(
            "ui.header_border_color",
            &self.ui.header_border_color,
            &mut issues,
        );
        validate_color_setting(
            "ui.footer_border_color",
            &self.ui.footer_border_color,
            &mut issues,
        );

        for (view_name, view_config) in &self.views {
            for (key, value) in &view_config.colors {
                validate_color_setting(
                    &format!("views.{view_name}.colors.{key}"),
                    value,
                    &mut issues,
                );
            }
        }

        if issues.is_empty() {
            Ok(())
        } else {
            Err(anyhow!(issues.join("\n")))
        }
    }

    /// Apply a configured theme by name and rebuild the effective runtime colors.
    pub fn apply_theme_by_name(&mut self, theme_name: &str) -> Result<()> {
        let trimmed = theme_name.trim();
        if trimmed.is_empty() {
            return Err(anyhow!("Theme name cannot be empty."));
        }

        self.ensure_theme_exists(trimmed)?;
        self.active_theme = Some(trimmed.to_string());
        self.rebuild_effective_theme()
    }

    fn load_path(path: &Path) -> Result<Self> {
        let content = fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;
        let raw: RawConfig = serde_saphyr::from_str(&content)
            .with_context(|| format!("Failed to parse config file: {}", path.display()))?;
        raw.into_config()
    }
}

/// Parse a configured color name or `#RRGGBB` value into a `ratatui` color.
pub fn parse_color(value: &str) -> Option<Color> {
    let trimmed = value.trim();
    Color::from_str(trimmed)
        .ok()
        .or_else(|| parse_hex_color(trimmed))
}

impl RawConfig {
    fn into_config(self) -> Result<Config> {
        let mut themes = crate::themes::built_in_themes();
        themes.extend(self.themes);

        let mut config = Config {
            connections: self.connections,
            default_connection: self.default_connection,
            views: HashMap::new(),
            ui: UIConfig::default(),
            active_theme: self
                .theme
                .as_deref()
                .map(str::trim)
                .filter(|theme| !theme.is_empty())
                .map(str::to_string),
            themes,
            ui_overrides: self.ui,
            view_overrides: self.views,
        };
        config.rebuild_effective_theme()?;
        Ok(config)
    }
}

impl Config {
    /// Rebuild from defaults so switching themes cannot retain old theme colors.
    fn rebuild_effective_theme(&mut self) -> Result<()> {
        self.ui = UIConfig::default();
        self.views.clear();

        if let Some(theme_name) = self.active_theme.as_deref() {
            let theme = self.ensure_theme_exists(theme_name)?.clone();
            apply_theme(self, &theme);
        }

        if let Some(ui) = self.ui_overrides.as_ref() {
            apply_ui_overrides(&mut self.ui, ui);
        }
        merge_view_overrides(&mut self.views, &self.view_overrides);

        Ok(())
    }

    fn ensure_theme_exists(&self, theme_name: &str) -> Result<&ThemeConfig> {
        self.themes
            .get(theme_name)
            .ok_or_else(|| unknown_theme_error(theme_name, &self.themes))
    }
}

fn apply_theme(config: &mut Config, theme: &ThemeConfig) {
    if let Some(ui) = theme.ui.as_ref() {
        apply_ui_overrides(&mut config.ui, ui);
    }
    merge_view_overrides(&mut config.views, &theme.views);
}

fn unknown_theme_error(theme_name: &str, themes: &HashMap<String, ThemeConfig>) -> anyhow::Error {
    let mut available = themes.keys().map(String::as_str).collect::<Vec<_>>();
    available.sort_unstable();
    if available.is_empty() {
        anyhow!("Unknown theme '{theme_name}'. No themes are defined in pgmon.yaml or pgmon.yml.")
    } else {
        anyhow!(
            "Unknown theme '{theme_name}'. Available themes: {}.",
            available.join(", ")
        )
    }
}

fn apply_ui_overrides(target: &mut UIConfig, source: &PartialUIConfig) {
    if let Some(show_controls) = source.show_controls {
        target.show_controls = show_controls;
    }
    if let Some(color) = source.header_border_color.as_ref() {
        target.header_border_color.clone_from(color);
    }
    if let Some(color) = source.footer_border_color.as_ref() {
        target.footer_border_color.clone_from(color);
    }
    if let Some(format) = source.default_export_format {
        target.default_export_format = format;
    }
}

fn merge_view_overrides(
    target: &mut HashMap<String, ViewConfig>,
    source: &HashMap<String, ViewConfig>,
) {
    for (view_name, view_config) in source {
        target
            .entry(view_name.clone())
            .or_default()
            .colors
            .extend(view_config.colors.clone());
    }
}

fn parse_hex_color(value: &str) -> Option<Color> {
    let hex = value.strip_prefix('#')?;
    // Each pair of hex digits must also end on a UTF-8 character boundary.
    if hex.len() != 6 || !hex.is_ascii() {
        return None;
    }

    let red = u8::from_str_radix(&hex[0..2], 16).ok()?;
    let green = u8::from_str_radix(&hex[2..4], 16).ok()?;
    let blue = u8::from_str_radix(&hex[4..6], 16).ok()?;
    Some(Color::Rgb(red, green, blue))
}

/// Honor an explicit path even if missing so loading reports the error.
pub(crate) fn resolved_config_path(config_path: Option<&Path>) -> Option<PathBuf> {
    if let Some(path) = config_path {
        return Some(path.to_path_buf());
    }

    default_config_paths()
        .into_iter()
        .find(|path| path.exists())
}

fn default_config_paths() -> Vec<PathBuf> {
    vec![
        PathBuf::from("pgmon.yaml"),
        PathBuf::from("pgmon.yml"),
        dirs::home_dir().map_or_else(PathBuf::new, |h| h.join(".config/pgmon/pgmon.yaml")),
        dirs::home_dir().map_or_else(PathBuf::new, |h| h.join(".config/pgmon/pgmon.yml")),
    ]
}

fn validate_color_setting(name: &str, value: &str, issues: &mut Vec<String>) {
    if parse_color(value).is_none() {
        issues.push(format!(
            "{name} uses unsupported color '{value}'. Use a named color or #RRGGBB."
        ));
    }
}

#[cfg(test)]
#[allow(clippy::panic)]
mod tests;
