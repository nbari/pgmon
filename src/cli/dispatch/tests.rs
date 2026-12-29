//! End-to-end CLI argument and check-config report tests.
#![allow(clippy::panic)]

use super::handler;
use crate::{cli::actions::Action, cli::commands, config::Config};

#[test]
fn test_handler_resolves_alias_from_config() {
    let matches = commands::new().get_matches_from(vec!["pgmon", "prod"]);
    let config_result: Result<Config, _> = serde_saphyr::from_str(
        "connections:\n  prod:\n    dsn: postgresql://prod.example.com/postgres\n",
    );
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    let action = handler(&matches, config, None);

    assert!(action.is_ok());
}

#[test]
fn test_handler_rejects_unknown_alias() {
    let matches = commands::new().get_matches_from(vec!["pgmon", "missing"]);
    let result = handler(&matches, Config::default(), None);
    assert!(result.is_err());
    let Err(error) = result else {
        panic!("alias should fail");
    };

    assert!(
        error
            .to_string()
            .contains("Unknown connection alias 'missing'")
    );
}

#[test]
fn test_handler_uses_default_connection_when_alias_is_missing() {
    let matches = commands::new().get_matches_from(vec!["pgmon"]);
    let config_result: Result<Config, _> = serde_saphyr::from_str(
        "default_connection: local\nconnections:\n  local:\n    dsn: postgresql://localhost/postgres\n",
    );
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    let action = handler(&matches, config, None);

    assert!(action.is_ok());
}

#[test]
fn test_handler_rejects_unknown_default_connection() {
    let matches = commands::new().get_matches_from(vec!["pgmon"]);
    let config_result: Result<Config, _> = serde_saphyr::from_str("default_connection: missing\n");
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    let result = handler(&matches, config, None);

    assert!(result.is_err());
    let Err(error) = result else {
        panic!("default connection should fail");
    };
    assert!(
        error
            .to_string()
            .contains("Unknown connection default_connection 'missing'")
    );
}

#[test]
fn test_handler_explicit_dsn_ignores_invalid_default_connection() {
    let matches =
        commands::new().get_matches_from(vec!["pgmon", "--dsn", "postgresql://localhost/postgres"]);
    let config_result: Result<Config, _> = serde_saphyr::from_str("default_connection: missing\n");
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    let action = handler(&matches, config, None);

    assert!(action.is_ok());
}

#[test]
fn test_handler_builds_check_config_action() {
    let matches = commands::new().get_matches_from(vec![
        "pgmon",
        "check-config",
        "--dsn",
        "postgresql://localhost/postgres",
    ]);

    let action = handler(&matches, Config::default(), None);

    assert!(action.is_ok());
    let Ok(Action::CheckConfig { success, report }) = action else {
        panic!("check-config action should be returned");
    };
    assert!(success);
    assert!(report.contains("Effective source: --dsn"));
    assert!(report.contains("\nTLS\n- Backend: rustls (ring)\n- Root certificates: "));
}

#[test]
fn test_check_config_reports_verify_ca_upgrade_and_warning() {
    let dsn = concat!(
        "postgresql://localhost/postgres?sslmode=require&sslrootcert=",
        env!("CARGO_MANIFEST_DIR"),
        "/Cargo.toml"
    );
    let matches = commands::new().get_matches_from(vec!["pgmon", "check-config", "--dsn", dsn]);

    let action = handler(&matches, Config::default(), None);

    let Ok(Action::CheckConfig { success, report }) = action else {
        panic!("check-config action should be returned");
    };
    assert!(success);
    assert!(
        report.contains("- Effective sslmode: verify-ca (require with an existing sslrootcert")
    );
    assert!(report.contains("- Warning: sslmode=verify-ca does not check the hostname"));
}

#[test]
fn test_check_config_fails_on_invalid_sslmode() {
    let matches = commands::new().get_matches_from(vec![
        "pgmon",
        "check-config",
        "--dsn",
        "postgresql://localhost/postgres?sslmode=bogus",
    ]);

    let action = handler(&matches, Config::default(), None);

    let Ok(Action::CheckConfig { success, report }) = action else {
        panic!("check-config action should be returned");
    };
    assert!(!success);
    assert!(report.contains("- Resolution: failed"));
}

#[test]
fn test_handler_reports_invalid_config_in_check_config() {
    let matches = commands::new().get_matches_from(vec![
        "pgmon",
        "check-config",
        "--dsn",
        "postgresql://localhost/postgres",
    ]);
    let config_result: Result<Config, _> =
        serde_saphyr::from_str("ui:\n  header_border_color: not-a-color\n");
    assert!(config_result.is_ok());
    let Ok(config) = config_result else {
        panic!("config should parse");
    };

    let action = handler(&matches, config, None);

    assert!(action.is_ok());
    let Ok(Action::CheckConfig { success, report }) = action else {
        panic!("check-config action should be returned");
    };
    assert!(!success);
    assert!(report.contains("ui.header_border_color"));
}

#[test]
fn test_check_config_accepts_dsn_before_or_after_the_subcommand() {
    let dsn = "postgresql://reporting.example.test/postgres";
    for args in [
        ["pgmon", "--dsn", dsn, "check-config"],
        ["pgmon", "check-config", "--dsn", dsn],
    ] {
        let matches = commands::new().get_matches_from(args);
        let result = handler(&matches, Config::default(), None);
        let Ok(Action::CheckConfig { success, report }) = result else {
            panic!("check-config action should be returned");
        };
        assert!(success, "{report}");
        assert!(report.contains("Effective source: --dsn"));
        assert!(report.contains("reporting.example.test"));
    }
}
