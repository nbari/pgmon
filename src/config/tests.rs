use super::{Config, ExportFormat, RawConfig, parse_color};
use ratatui::style::Color;
use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

#[test]
fn test_config_deserialization_applies_defaults() {
    let raw_result = serde_saphyr::from_str("ui:\n  show_controls: false\n");
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    assert!(!config.ui.show_controls);
    assert_eq!(config.ui.header_border_color, "cyan");
    assert_eq!(config.ui.footer_border_color, "cyan");
    assert_eq!(config.ui.default_export_format, ExportFormat::Csv);
    assert!(config.connections.is_empty());
    assert_eq!(config.default_connection_alias(), None);
    assert!(config.has_themes());
    assert_eq!(
        config.theme_names(),
        vec!["calibrachoa", "mint", "retro", "sky"]
    );
}

#[test]
fn test_get_view_color_returns_configured_color() {
    let raw_result =
        serde_saphyr::from_str("views:\n  settings:\n    colors:\n      value: blue\n");
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    assert_eq!(
        config.get_view_color("settings", "value"),
        Some(Color::Blue)
    );
    assert_eq!(config.get_view_color("settings", "missing"), None);
}

#[test]
fn test_config_deserialization_supports_connection_aliases() {
    let raw_result = serde_saphyr::from_str(
        "connections:\n  prod:\n    dsn: postgresql://prod.example.com/postgres\n",
    );
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    assert_eq!(
        config.get_connection_dsn("prod"),
        Some("postgresql://prod.example.com/postgres")
    );
}

#[test]
fn test_connection_aliases_returns_sorted_aliases() {
    let raw_result = serde_saphyr::from_str(
        "connections:\n  staging:\n    dsn: postgres://staging\n  prod:\n    dsn: postgres://prod\n",
    );
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    assert_eq!(config.connection_aliases(), vec!["prod", "staging"]);
}

#[test]
fn test_config_deserialization_supports_default_connection() {
    let raw_result = serde_saphyr::from_str(
        "default_connection: local\nconnections:\n  local:\n    dsn: postgresql://localhost/postgres\n",
    );
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    assert_eq!(config.default_connection_alias(), Some("local"));
    assert_eq!(
        config.get_connection_dsn("local"),
        Some("postgresql://localhost/postgres")
    );
}

#[test]
fn test_load_reads_explicit_config_path() {
    let path = temp_config_path("explicit");
    let write_result = fs::write(
        &path,
        "default_connection: prod\nconnections:\n  prod:\n    dsn: postgresql://prod.example.com/postgres\n",
    );
    assert!(write_result.is_ok());

    let config_result = Config::load(Some(&path));
    let _ = fs::remove_file(&path);

    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should load");
    };
    assert_eq!(
        config.get_connection_dsn("prod"),
        Some("postgresql://prod.example.com/postgres")
    );
    assert_eq!(config.default_connection_alias(), Some("prod"));
}

#[test]
fn test_load_reads_default_yml_config_path() {
    let temp_dir = temp_config_dir("default-yml");
    let previous_dir = std::env::current_dir();
    assert!(previous_dir.is_ok());
    let Ok(previous_dir) = previous_dir else {
        panic!("current dir should resolve");
    };

    let create_dir_result = fs::create_dir_all(&temp_dir);
    assert!(create_dir_result.is_ok());
    let path = temp_dir.join("pgmon.yml");
    let write_result = fs::write(
        &path,
        "connections:\n  prod:\n    dsn: postgresql://prod.example.com/postgres\n",
    );
    assert!(write_result.is_ok());

    let set_dir_result = std::env::set_current_dir(&temp_dir);
    assert!(set_dir_result.is_ok());
    let config_result = Config::load(None);
    let reset_dir_result = std::env::set_current_dir(&previous_dir);
    let _ = fs::remove_file(&path);
    let _ = fs::remove_dir(&temp_dir);
    assert!(reset_dir_result.is_ok());

    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should load from pgmon.yml");
    };
    assert_eq!(
        config.get_connection_dsn("prod"),
        Some("postgresql://prod.example.com/postgres")
    );
}

#[test]
fn test_theme_merges_muted_hex_colors() {
    let raw_result = serde_saphyr::from_str(
        "theme: sky\nthemes:\n  sky:\n    ui:\n      header_border_color: \"#8fa1b3\"\n      footer_border_color: \"#93a8a3\"\n    views:\n      settings:\n        colors:\n          value: \"#b7a8ba\"\n",
    );
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should load");
    };

    assert_eq!(config.ui.header_border_color, "#8fa1b3");
    assert_eq!(config.ui.footer_border_color, "#93a8a3");
    assert_eq!(
        config.get_view_color("settings", "value"),
        Some(Color::Rgb(183, 168, 186))
    );
}

#[test]
fn test_top_level_ui_and_view_colors_override_theme() {
    let raw_result = serde_saphyr::from_str(
        "theme: sky\nthemes:\n  sky:\n    ui:\n      header_border_color: \"#8fa1b3\"\n    views:\n      settings:\n        colors:\n          value: \"#b7a8ba\"\nui:\n  header_border_color: yellow\nviews:\n  settings:\n    colors:\n      value: blue\n",
    );
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should load");
    };

    assert_eq!(config.ui.header_border_color, "yellow");
    assert_eq!(
        config.get_view_color("settings", "value"),
        Some(Color::Blue)
    );
}

#[test]
fn test_theme_names_returns_sorted_theme_names() {
    let raw_result = serde_saphyr::from_str(
        "themes:\n  mint:\n    ui:\n      header_border_color: \"#9db39d\"\n  sky:\n    ui:\n      header_border_color: \"#8fa1b3\"\n",
    );
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should load");
    };

    assert_eq!(
        config.theme_names(),
        vec!["calibrachoa", "mint", "retro", "sky"]
    );
}

#[test]
fn test_apply_theme_by_name_reapplies_overrides() {
    let raw_result = serde_saphyr::from_str(
        "theme: sky\nthemes:\n  sky:\n    ui:\n      header_border_color: \"#8fa1b3\"\n      footer_border_color: \"#93a8a3\"\n    views:\n      settings:\n        colors:\n          value: \"#b7a8ba\"\n  mint:\n    ui:\n      header_border_color: \"#9db39d\"\n      footer_border_color: \"#9eb1ac\"\n    views:\n      settings:\n        colors:\n          value: \"#adb4c7\"\nui:\n  footer_border_color: yellow\nviews:\n  settings:\n    colors:\n      value: blue\n",
    );
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(mut config) = config_result else {
        panic!("config should load");
    };

    let apply_result = config.apply_theme_by_name("mint");
    assert!(apply_result.is_ok());

    assert_eq!(config.active_theme_name(), Some("mint"));
    assert_eq!(config.ui.header_border_color, "#9db39d");
    assert_eq!(config.ui.footer_border_color, "yellow");
    assert_eq!(
        config.get_view_color("settings", "value"),
        Some(Color::Blue)
    );
}

#[test]
fn test_builtin_theme_available_without_yaml_theme_block() {
    let raw_result = serde_saphyr::from_str("theme: mint\n");
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should load");
    };

    assert_eq!(config.active_theme_name(), Some("mint"));
    assert_eq!(config.ui.header_border_color, "#9db39d");
    assert_eq!(config.ui.footer_border_color, "#9eb1ac");
}

#[test]
fn test_yaml_theme_overrides_builtin_theme_name() {
    let raw_result = serde_saphyr::from_str(
        "theme: mint\nthemes:\n  mint:\n    ui:\n      header_border_color: \"#111111\"\n      footer_border_color: \"#222222\"\n",
    );
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should load");
    };

    assert_eq!(config.active_theme_name(), Some("mint"));
    assert_eq!(config.ui.header_border_color, "#111111");
    assert_eq!(config.ui.footer_border_color, "#222222");
}

#[test]
fn test_unknown_theme_returns_error() {
    let raw_result = serde_saphyr::from_str("theme: missing\n");
    assert!(raw_result.is_ok());
    let Ok(raw): Result<RawConfig, _> = raw_result else {
        panic!("raw config should parse");
    };

    let config_result = raw.into_config();
    assert!(config_result.is_err());
    let Err(error) = config_result else {
        panic!("missing theme should fail");
    };
    assert!(
        error
            .to_string()
            .contains("Available themes: calibrachoa, mint, retro, sky.")
    );
}

#[test]
fn test_parse_color_supports_hex_rgb_values() {
    assert_eq!(parse_color("#89b4fa"), Some(Color::Rgb(137, 180, 250)));
    assert_eq!(parse_color("cyan"), Some(Color::Cyan));
    assert_eq!(parse_color("not-a-color"), None);
}

#[test]
fn test_parse_color_rejects_non_ascii_hex_without_panicking() {
    assert_eq!(parse_color("#aéabc"), None);
}

fn temp_config_path(suffix: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    std::env::temp_dir().join(format!("pgmon-config-{suffix}-{nanos}.yaml"))
}

fn temp_config_dir(suffix: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    std::env::temp_dir().join(format!("pgmon-config-dir-{suffix}-{nanos}"))
}
