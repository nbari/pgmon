use super::super::prepare_connection_target;
use super::{
    RootCert, RootCertSetting, classify_root_cert, effective_ssl_mode, resolve_ssl_mode,
    root_cert_setting, ssl_mode_name, ssl_mode_warning,
};
use sqlx::postgres::PgSslMode;
use url::Url;

mod fallback;

/// A root certificate path that exists whenever the tests run.
const EXISTING_FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
/// A root certificate path that never exists.
const MISSING_FILE: &str = "/nonexistent/pgmon-test-ca.crt";
/// A root certificate path that exists but is not a readable file, whatever
/// user runs the tests.
const EXISTING_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src");

fn url(value: &str) -> Url {
    match Url::parse(value) {
        Ok(url) => url,
        Err(error) => panic!("test URL should parse: {error}"),
    }
}

#[test]
fn test_effective_ssl_mode_upgrades_require_only_with_available_root_cert() {
    assert_eq!(
        ssl_mode_name(effective_ssl_mode(PgSslMode::Require, &RootCert::Available)),
        "verify-ca"
    );
    for root_cert in [RootCert::Unset, RootCert::Missing(MISSING_FILE.to_string())] {
        assert_eq!(
            ssl_mode_name(effective_ssl_mode(PgSslMode::Require, &root_cert)),
            "require"
        );
    }
}

#[test]
fn test_effective_ssl_mode_keeps_other_modes_with_root_cert() {
    for mode in [
        PgSslMode::Disable,
        PgSslMode::Allow,
        PgSslMode::Prefer,
        PgSslMode::VerifyCa,
        PgSslMode::VerifyFull,
    ] {
        assert_eq!(
            ssl_mode_name(effective_ssl_mode(mode, &RootCert::Available)),
            ssl_mode_name(mode)
        );
    }
}

#[test]
fn test_root_cert_setting_uses_last_dsn_value_like_sqlx() {
    let setting = root_cert_setting(
        &url("postgresql://localhost/postgres?sslrootcert=/first.crt&ssl-ca=/last.crt"),
        None,
    );
    assert_eq!(setting, Some(RootCertSetting::Dsn("/last.crt".to_string())));

    let setting = root_cert_setting(
        &url("postgresql://localhost/postgres?sslrootcert=/valid.crt&ssl-root-cert="),
        None,
    );
    assert_eq!(setting, Some(RootCertSetting::Dsn(String::new())));
}

#[test]
fn test_root_cert_setting_prefers_dsn_over_environment() {
    let env = Some("/env.crt".to_string());

    let setting = root_cert_setting(&url("postgresql://localhost/postgres"), env.clone());
    assert_eq!(setting, Some(RootCertSetting::Env("/env.crt".to_string())));

    let setting = root_cert_setting(&url("postgresql://localhost/postgres?sslrootcert="), env);
    assert_eq!(setting, Some(RootCertSetting::Dsn(String::new())));
}

#[test]
fn test_classify_root_cert_matches_libpq_file_rule() {
    let dsn = |value: &str| RootCertSetting::Dsn(value.to_string());

    assert_eq!(classify_root_cert(None), RootCert::Unset);
    assert_eq!(classify_root_cert(Some(&dsn(""))), RootCert::Unset);
    assert_eq!(classify_root_cert(Some(&dsn("system"))), RootCert::System);
    assert_eq!(
        classify_root_cert(Some(&RootCertSetting::Env("system".to_string()))),
        RootCert::System
    );
    assert_eq!(
        classify_root_cert(Some(&dsn(EXISTING_FILE))),
        RootCert::Available
    );
    assert_eq!(
        classify_root_cert(Some(&dsn(MISSING_FILE))),
        RootCert::Missing(MISSING_FILE.to_string())
    );
    assert_eq!(
        classify_root_cert(Some(&dsn(EXISTING_DIR))),
        RootCert::Unreadable(EXISTING_DIR.to_string())
    );
}

#[test]
fn test_classify_root_cert_accepts_inline_pem_only_from_environment() {
    let pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n";

    assert_eq!(
        classify_root_cert(Some(&RootCertSetting::Env(pem.to_string()))),
        RootCert::Available
    );
    assert_eq!(
        classify_root_cert(Some(&RootCertSetting::Dsn(pem.to_string()))),
        RootCert::Missing(pem.to_string())
    );
}

#[test]
fn test_prepare_connection_target_verifies_require_with_existing_root_cert() {
    let dsn = format!(
        "postgresql://pgmon@localhost/postgres?sslmode=require&sslrootcert={EXISTING_FILE}"
    );
    let target = match prepare_connection_target(&dsn, None) {
        Ok(target) => target,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(target.key.ssl_mode, "VerifyCa");
    assert_eq!(ssl_mode_name(target.options.get_ssl_mode()), "verify-ca");
}

#[test]
fn test_prepare_connection_target_keeps_require_with_missing_root_cert() {
    let dsn =
        format!("postgresql://pgmon@localhost/postgres?sslmode=require&sslrootcert={MISSING_FILE}");
    let target = match prepare_connection_target(&dsn, None) {
        Ok(target) => target,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(target.key.ssl_mode, "Require");
}

#[test]
fn test_prepare_connection_target_rejects_system_root_cert() {
    let result = prepare_connection_target(
        "postgresql://pgmon@localhost/postgres?sslmode=verify-full&sslrootcert=system",
        None,
    );

    assert!(result.is_err_and(|error| error.to_string().contains("sslrootcert=system")));
}

#[test]
fn test_resolve_ssl_mode_reports_require_upgrade_in_conninfo() {
    let dsn =
        format!("host=localhost dbname=postgres sslmode=require sslrootcert='{EXISTING_FILE}'");
    let resolution = match resolve_ssl_mode(&dsn) {
        Ok(resolution) => resolution,
        Err(error) => panic!("conninfo should parse: {error}"),
    };

    assert_eq!(resolution.requested, "require");
    assert_eq!(resolution.effective, "verify-ca");
    assert!(
        resolution
            .warnings
            .iter()
            .any(|warning| warning.contains("use verify-full"))
    );
}

#[test]
fn test_resolve_ssl_mode_warns_about_missing_root_cert() {
    let dsn =
        format!("postgresql://pgmon@localhost/postgres?sslmode=require&sslrootcert={MISSING_FILE}");
    let resolution = match resolve_ssl_mode(&dsn) {
        Ok(resolution) => resolution,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(resolution.effective, "require");
    assert_eq!(
        resolution.warnings,
        vec![format!(
            "sslrootcert {MISSING_FILE} does not exist, so the server certificate is not \
                 verified (libpq does the same)."
        )]
    );
}

#[test]
fn test_resolve_ssl_mode_warns_that_verify_full_root_cert_is_additive() {
    let dsn = format!(
        "postgresql://pgmon@localhost/postgres?sslmode=verify-full&sslrootcert={EXISTING_FILE}"
    );
    let resolution = match resolve_ssl_mode(&dsn) {
        Ok(resolution) => resolution,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(resolution.effective, "verify-full");
    assert!(matches!(
        resolution.warnings.as_slice(),
        [warning] if warning.contains("in addition to the")
    ));
}

#[test]
fn test_resolve_ssl_mode_has_no_warning_for_verify_full_without_root_cert() {
    let resolution = match resolve_ssl_mode(
        "postgresql://pgmon@localhost/postgres?sslmode=verify-full&sslrootcert=",
    ) {
        Ok(resolution) => resolution,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(resolution.effective, "verify-full");
    assert_eq!(resolution.warnings, Vec::<String>::new());
}

#[test]
fn test_ssl_mode_warning_flags_plaintext_capable_modes() {
    for mode in [PgSslMode::Disable, PgSslMode::Allow, PgSslMode::Prefer] {
        assert!(
            ssl_mode_warning(mode).is_some_and(|warning| warning.contains("unencrypted")),
            "{} should warn about plaintext",
            ssl_mode_name(mode)
        );
    }
    assert_eq!(ssl_mode_warning(PgSslMode::Require), None);
}

#[test]
fn test_resolve_ssl_mode_rejects_invalid_sslmode() {
    assert!(resolve_ssl_mode("postgresql://pgmon@localhost/postgres?sslmode=bogus").is_err());
}
