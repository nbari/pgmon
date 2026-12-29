use super::super::{
    first_attempt_ssl_mode, retries_with_tls_fallback, tls_fallback_detail, tls_fallback_mode,
};
use super::{
    EXISTING_DIR, EXISTING_FILE, RootCert, effective_ssl_mode, prepare_connection_target,
    resolve_ssl_mode, ssl_mode_name,
};
use sqlx::postgres::PgSslMode;
use std::{borrow::Cow, error::Error as StdError, fmt, io};

/// A server error carrying only a SQLSTATE, for the retry decision tests.
#[derive(Debug)]
struct ServerError(&'static str);

impl fmt::Display for ServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "server error {}", self.0)
    }
}

impl StdError for ServerError {}

impl sqlx::error::DatabaseError for ServerError {
    fn message(&self) -> &'static str {
        "server error"
    }

    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(self.0))
    }

    fn as_error(&self) -> &(dyn StdError + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn StdError + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn StdError + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}

fn server_error(code: &'static str) -> sqlx::Error {
    sqlx::Error::Database(Box::new(ServerError(code)))
}

fn io_error(kind: io::ErrorKind) -> sqlx::Error {
    sqlx::Error::Io(io::Error::from(kind))
}

#[test]
fn test_tls_fallback_mode_matches_libpq() {
    let name = |mode: Option<PgSslMode>| mode.map(ssl_mode_name);

    assert_eq!(
        name(tls_fallback_mode(PgSslMode::Prefer, &RootCert::Unset)),
        Some("disable")
    );
    assert_eq!(
        name(tls_fallback_mode(PgSslMode::Allow, &RootCert::Unset)),
        Some("require")
    );
    assert_eq!(
        name(tls_fallback_mode(PgSslMode::Allow, &RootCert::Available)),
        Some("verify-ca")
    );
    for mode in [
        PgSslMode::Disable,
        PgSslMode::Require,
        PgSslMode::VerifyCa,
        PgSslMode::VerifyFull,
    ] {
        assert_eq!(name(tls_fallback_mode(mode, &RootCert::Available)), None);
    }
}

#[test]
fn test_prefer_retries_after_tls_and_authorization_failures() {
    for error in [
        sqlx::Error::Tls("server does not support TLS".into()),
        io_error(io::ErrorKind::InvalidData),
        server_error("28000"),
        server_error("28P01"),
    ] {
        assert!(
            retries_with_tls_fallback(PgSslMode::Prefer, &error),
            "prefer should retry after {error}"
        );
    }
}

#[test]
fn test_prefer_does_not_retry_network_or_unrelated_errors() {
    for error in [
        io_error(io::ErrorKind::ConnectionRefused),
        io_error(io::ErrorKind::TimedOut),
        // Indistinguishable from a drop after the handshake, which libpq
        // does not retry.
        io_error(io::ErrorKind::UnexpectedEof),
        io_error(io::ErrorKind::ConnectionReset),
        io_error(io::ErrorKind::ConnectionAborted),
        io_error(io::ErrorKind::PermissionDenied),
        server_error("3D000"),
        server_error("53300"),
        sqlx::Error::PoolTimedOut,
    ] {
        assert!(
            !retries_with_tls_fallback(PgSslMode::Prefer, &error),
            "prefer should not retry after {error}"
        );
    }
}

#[test]
fn test_allow_retries_only_after_authorization_failures() {
    assert!(retries_with_tls_fallback(
        PgSslMode::Allow,
        &server_error("28000")
    ));
    assert!(!retries_with_tls_fallback(
        PgSslMode::Allow,
        &io_error(io::ErrorKind::InvalidData)
    ));
    assert!(!retries_with_tls_fallback(
        PgSslMode::Allow,
        &server_error("3D000")
    ));
}

#[test]
fn test_strict_modes_never_retry() {
    for mode in [
        PgSslMode::Disable,
        PgSslMode::Require,
        PgSslMode::VerifyCa,
        PgSslMode::VerifyFull,
    ] {
        assert!(!retries_with_tls_fallback(mode, &server_error("28000")));
        assert!(!retries_with_tls_fallback(
            mode,
            &io_error(io::ErrorKind::InvalidData)
        ));
    }
}

#[test]
fn test_prepare_connection_target_builds_tls_fallback_options() {
    let fallback_mode = |dsn: &str| match prepare_connection_target(dsn, None) {
        Ok(target) => target
            .tls_fallback
            .map(|fallback| ssl_mode_name(fallback.options.get_ssl_mode())),
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(
        fallback_mode("postgresql://pgmon@localhost/postgres?sslmode=prefer"),
        Some("disable")
    );
    assert_eq!(
        fallback_mode(&format!(
            "postgresql://pgmon@localhost/postgres?sslmode=allow&sslrootcert={EXISTING_FILE}"
        )),
        Some("verify-ca")
    );
    assert_eq!(
        fallback_mode("postgresql://pgmon@localhost/postgres?sslmode=require"),
        None
    );
}

#[test]
fn test_tls_fallback_detail_names_both_attempts() {
    let detail = tls_fallback_detail(
        PgSslMode::Prefer,
        PgSslMode::Disable,
        &server_error("28000"),
    );

    assert_eq!(
        detail,
        "retried with sslmode=disable after sslmode=prefer failed: error returned from \
             database: server error 28000"
    );
}

#[test]
fn test_prefer_with_root_cert_verifies_first_and_falls_back_to_plaintext() {
    let dsn =
        format!("postgresql://pgmon@localhost/postgres?sslmode=prefer&sslrootcert={EXISTING_FILE}");
    let target = match prepare_connection_target(&dsn, None) {
        Ok(target) => target,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(ssl_mode_name(target.options.get_ssl_mode()), "verify-ca");
    assert_eq!(target.key.ssl_mode, "Prefer");
    let Some(fallback) = target.tls_fallback else {
        panic!("prefer should have a TLS fallback");
    };
    assert_eq!(ssl_mode_name(fallback.mode), "prefer");
    assert_eq!(ssl_mode_name(fallback.options.get_ssl_mode()), "disable");
}

#[test]
fn test_pool_key_separates_prefer_from_verify_ca() {
    let key = |sslmode: &str| {
        let dsn = format!(
            "postgresql://pgmon@localhost/postgres?sslmode={sslmode}&sslrootcert={EXISTING_FILE}"
        );
        match prepare_connection_target(&dsn, None) {
            Ok(target) => target.key,
            Err(error) => panic!("URL should parse: {error}"),
        }
    };

    assert_ne!(key("prefer"), key("verify-ca"));
    assert_eq!(key("require"), key("verify-ca"));
}

#[test]
fn test_resolve_ssl_mode_warns_that_prefer_verification_can_fall_back() {
    let dsn =
        format!("postgresql://pgmon@localhost/postgres?sslmode=prefer&sslrootcert={EXISTING_FILE}");
    let resolution = match resolve_ssl_mode(&dsn) {
        Ok(resolution) => resolution,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(resolution.effective, "prefer");
    assert!(
        resolution
            .warnings
            .iter()
            .any(|warning| warning.contains("a failed check falls back"))
    );
}

#[test]
fn test_unreadable_root_cert_follows_libpq_failed_tls_setup() {
    let unreadable = RootCert::Unreadable(EXISTING_DIR.to_string());
    let name = |mode: Option<PgSslMode>| mode.map(ssl_mode_name);

    // prefer: TLS setup fails, so libpq ends up without TLS and no retry.
    assert_eq!(
        ssl_mode_name(first_attempt_ssl_mode(PgSslMode::Prefer, &unreadable)),
        "disable"
    );
    assert_eq!(
        name(tls_fallback_mode(PgSslMode::Prefer, &unreadable)),
        None
    );
    // require and allow's TLS retry still try to verify, and fail.
    assert_eq!(
        ssl_mode_name(effective_ssl_mode(PgSslMode::Require, &unreadable)),
        "verify-ca"
    );
    assert_eq!(
        name(tls_fallback_mode(PgSslMode::Allow, &unreadable)),
        Some("verify-ca")
    );
}

#[test]
fn test_resolve_ssl_mode_warns_about_unreadable_root_cert() {
    let dsn =
        format!("postgresql://pgmon@localhost/postgres?sslmode=prefer&sslrootcert={EXISTING_DIR}");
    let resolution = match resolve_ssl_mode(&dsn) {
        Ok(resolution) => resolution,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(resolution.effective, "prefer");
    assert!(
        resolution
            .warnings
            .iter()
            .any(|warning| warning.contains("cannot be read, so pgmon connects without TLS"))
    );
}

#[test]
fn test_pool_key_changes_when_root_cert_appears() {
    let root_cert = std::env::temp_dir().join(format!(
        "pgmon-test-root-cert-appears-{}.crt",
        std::process::id()
    ));
    let dsn = format!(
        "postgresql://pgmon@localhost/postgres?sslmode=prefer&sslrootcert={}",
        root_cert.display()
    );
    let key = || match prepare_connection_target(&dsn, None) {
        Ok(target) => target.key,
        Err(error) => panic!("URL should parse: {error}"),
    };

    let _ = std::fs::remove_file(&root_cert);
    let before = key();
    if let Err(error) = std::fs::write(&root_cert, "not checked by this test") {
        panic!("test root certificate should be writable: {error}");
    }
    let after = key();
    let _ = std::fs::remove_file(&root_cert);

    assert_eq!(before.ssl_attempts, "Prefer then Some(Disable)");
    assert_eq!(after.ssl_attempts, "VerifyCa then Some(Disable)");
    assert_ne!(before, after);
}
