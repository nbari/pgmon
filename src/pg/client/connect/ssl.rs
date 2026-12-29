//! Resolve TLS modes, certificate availability and retry policy for connection setup.

use super::{
    DbError, DbResult, conninfo_to_url, describe_connection_target, looks_like_postgres_url,
    url_query_params,
};
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use std::{collections::BTreeMap, fs::File, path::Path, str::FromStr};
use url::Url;

/// Connection parameter names sqlx accepts for the TLS root certificate.
const ROOT_CERT_PARAMS: [&str; 3] = ["sslrootcert", "ssl-root-cert", "ssl-ca"];

/// The `sslmode` a DSN asks for and the one pgmon connects with, for
/// `check-config`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SslModeResolution {
    /// Mode from the DSN, or from `PGSSLMODE` when the DSN sets none, in libpq
    /// spelling.
    pub(crate) requested: &'static str,
    /// Mode pgmon applies after [`effective_ssl_mode`], in libpq spelling.
    pub(crate) effective: &'static str,
    /// Ways the effective settings may not protect the session, most
    /// important first.
    pub(crate) warnings: Vec<String>,
}

/// The root certificate sqlx will load, classified the way libpq decides
/// whether `sslmode=require` verifies the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RootCert {
    /// No root certificate, or an empty value.
    Unset,
    /// libpq's special value `system`, which sqlx would read as a file name.
    System,
    /// Inline PEM or a path to an existing file.
    Available,
    /// A path that does not exist.
    Missing(String),
    /// A path that exists but cannot be read as a file, such as one without
    /// read permission or a directory.
    Unreadable(String),
}

/// Where the root certificate value sqlx will use comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RootCertSetting {
    /// A root parameter in the DSN, which sqlx always reads as a file path.
    Dsn(String),
    /// `PGSSLROOTCERT`, which sqlx also accepts as inline PEM.
    Env(String),
}

/// Resolve the `sslmode` pgmon will use for `dsn` without connecting.
///
/// # Errors
///
/// Returns an error when `dsn` cannot be parsed into connection settings or
/// uses a root certificate setting pgmon does not support.
pub(crate) fn resolve_ssl_mode(dsn: &str) -> DbResult<SslModeResolution> {
    let (options, _, root_cert) = parse_connect_options(dsn)?;
    let requested = options.get_ssl_mode();
    let effective = effective_ssl_mode(requested, &root_cert);

    Ok(SslModeResolution {
        requested: ssl_mode_name(requested),
        effective: ssl_mode_name(effective),
        warnings: ssl_mode_warning(effective)
            .into_iter()
            .chain(root_cert_warning(effective, &root_cert))
            .collect(),
    })
}

/// Parse `dsn`, URL or key/value form, into sqlx options, its raw parameters,
/// and the root certificate sqlx will load.
pub(super) fn parse_connect_options(
    dsn: &str,
) -> DbResult<(PgConnectOptions, BTreeMap<String, String>, RootCert)> {
    let url = if looks_like_postgres_url(dsn) {
        dsn.to_string()
    } else {
        conninfo_to_url(dsn)?
    };

    let parsed = Url::parse(&url).map_err(|error| {
        DbError::fatal(format!(
            "Failed to parse PostgreSQL connection URL: {error}"
        ))
    })?;
    let params = url_query_params(&parsed);
    let options = PgConnectOptions::from_str(&url).map_err(|error| {
        DbError::fatal(format!(
            "Failed to parse Postgres connection settings for {}: {error}",
            describe_connection_target(dsn)
        ))
    })?;

    let root_cert = classify_root_cert(
        root_cert_setting(&parsed, std::env::var("PGSSLROOTCERT").ok()).as_ref(),
    );
    if root_cert == RootCert::System {
        return Err(DbError::fatal(format!(
            "Unsupported Postgres connection settings for {}: sslrootcert=system is not \
             supported, because sqlx would read it as a file named \"system\". Remove \
             sslrootcert and use sslmode=verify-full, which verifies against the {}.",
            describe_connection_target(dsn),
            crate::tls::root_store()
        )));
    }

    Ok((options, params, root_cert))
}

/// Apply libpq's rule that `sslmode=require` verifies the server certificate
/// when a root certificate is available.
///
/// libpq treats `require` as `verify-ca` whenever the root CA file exists.
/// sqlx skips certificate verification for `require` and ignores
/// `sslrootcert`, so without this a DSN copied from `psql` would silently drop
/// its CA check. Every other mode is returned unchanged.
pub(super) const fn effective_ssl_mode(requested: PgSslMode, root_cert: &RootCert) -> PgSslMode {
    match (requested, root_cert) {
        // An unreadable file still exists, so libpq still tries to verify and
        // then fails; sqlx does the same once it is asked to verify.
        (PgSslMode::Require, RootCert::Available | RootCert::Unreadable(_)) => PgSslMode::VerifyCa,
        (other, _) => other,
    }
}

/// The `sslmode` of the first connection attempt for the libpq-level `mode`.
///
/// libpq verifies the certificate chain whenever the root CA file exists and
/// TLS is used, including under `prefer`, where a failed check then falls back
/// to plaintext through [`tls_fallback_mode`]. sqlx's `prefer` never verifies,
/// so pgmon starts `prefer` as `verify-ca` in that case.
///
/// An existing but unreadable root file makes libpq's TLS setup fail before the
/// handshake, after which `prefer` continues without TLS; pgmon goes straight
/// to that outcome, since sqlx would fail reading the file with an I/O error
/// it cannot tell apart from a network failure.
pub(super) const fn first_attempt_ssl_mode(mode: PgSslMode, root_cert: &RootCert) -> PgSslMode {
    match (mode, root_cert) {
        (PgSslMode::Prefer, RootCert::Available) => PgSslMode::VerifyCa,
        (PgSslMode::Prefer, RootCert::Unreadable(_)) => PgSslMode::Disable,
        (other, _) => other,
    }
}

/// The `sslmode` libpq retries with when a connection in `mode` fails.
///
/// libpq tries `prefer` with TLS and, if that attempt fails, once more
/// without it; it tries `allow` without TLS and, if the server rejects that,
/// once more with it. sqlx does neither, so pgmon performs the retry itself.
/// The TLS retry for `allow` verifies the chain when a root certificate is
/// available, as `require` does.
pub(super) const fn tls_fallback_mode(mode: PgSslMode, root_cert: &RootCert) -> Option<PgSslMode> {
    match (mode, root_cert) {
        (PgSslMode::Allow, _) => Some(effective_ssl_mode(PgSslMode::Require, root_cert)),
        // With an unreadable root file the first attempt is already without
        // TLS; see `first_attempt_ssl_mode`.
        (PgSslMode::Prefer, RootCert::Unreadable(_))
        | (
            PgSslMode::Disable | PgSslMode::Require | PgSslMode::VerifyCa | PgSslMode::VerifyFull,
            _,
        ) => None,
        (PgSslMode::Prefer, _) => Some(PgSslMode::Disable),
    }
}

/// Whether a connection attempt in `mode` that failed with `error` gets
/// libpq's retry with the other TLS choice.
///
/// `prefer` retries after a TLS failure, including a server without TLS or a
/// failed certificate check when its first attempt verifies the chain, or an
/// authorization error, which is how `pg_hba.conf` rules that treat TLS and
/// plaintext differently show up.
/// `allow` retries only after an authorization error, since its first attempt
/// does not use TLS. Network errors before any TLS exchange, such as a refused
/// connection, and unrelated server errors, such as an unknown database, are
/// not retried: the other TLS choice cannot change their outcome.
pub(in crate::pg::client) fn retries_with_tls_fallback(
    mode: PgSslMode,
    error: &sqlx::Error,
) -> bool {
    match mode {
        PgSslMode::Prefer => is_tls_failure(error) || is_authorization_failure(error),
        PgSslMode::Allow => is_authorization_failure(error),
        PgSslMode::Disable | PgSslMode::Require | PgSslMode::VerifyCa | PgSslMode::VerifyFull => {
            false
        }
    }
}

/// Whether `error` came from setting up TLS rather than from the network or
/// the server.
///
/// sqlx reports TLS setup problems, including a server without TLS, as
/// `Error::Tls`, and rustls reports a failed handshake, such as a TLS alert from
/// the server or a failed certificate check, as `InvalidData`. A dropped or
/// reset connection is not counted: rustls returns the same bare error for one
/// during the handshake and one after it, and libpq does not retry the latter.
fn is_tls_failure(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Tls(_) => true,
        sqlx::Error::Io(io_error) => io_error.kind() == std::io::ErrorKind::InvalidData,
        _ => false,
    }
}

/// Whether the server rejected the session with SQLSTATE class 28 (invalid
/// authorization), which covers `pg_hba.conf` rejections and failed password or
/// certificate authentication.
fn is_authorization_failure(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Database(database_error) => database_error
            .code()
            .is_some_and(|code| code.starts_with("28")),
        _ => false,
    }
}

/// Note appended to the final error when the TLS retry also failed, so both
/// attempts are visible.
pub(in crate::pg::client) fn tls_fallback_detail(
    requested: PgSslMode,
    fallback: PgSslMode,
    first_error: &sqlx::Error,
) -> String {
    format!(
        "retried with sslmode={} after sslmode={} failed: {first_error}",
        ssl_mode_name(fallback),
        ssl_mode_name(requested)
    )
}

/// The root certificate value sqlx will use: the last root parameter in the
/// URL, otherwise `PGSSLROOTCERT`.
///
/// sqlx starts from the environment and lets every root parameter it parses
/// overwrite the previous value, so a DSN value, even an empty one, hides the
/// environment. libpq's default `~/.postgresql/root.crt` is not consulted
/// because sqlx never loads it.
fn root_cert_setting(url: &Url, env_root_cert: Option<String>) -> Option<RootCertSetting> {
    url.query_pairs()
        .filter(|(key, _)| ROOT_CERT_PARAMS.contains(&key.as_ref()))
        .last()
        .map(|(_, value)| RootCertSetting::Dsn(value.into_owned()))
        .or_else(|| env_root_cert.map(RootCertSetting::Env))
}

/// Classify a root certificate setting as libpq would for `sslmode=require`.
///
/// libpq decides with `stat`, so a path that exists counts even when it cannot
/// be read; such a path is kept apart as `Unreadable`.
///
/// Empty values count as unset: under `require` sqlx never reads the file, so
/// they must not trigger the `verify-ca` upgrade. Inline PEM counts only from
/// `PGSSLROOTCERT`, where sqlx applies the PEM heuristic of its
/// `CertificateInput`; a DSN value is always read as a file path.
fn classify_root_cert(setting: Option<&RootCertSetting>) -> RootCert {
    let (value, inline_pem_allowed) = match setting {
        Some(RootCertSetting::Dsn(value)) => (value.as_str(), false),
        Some(RootCertSetting::Env(value)) => (value.as_str(), true),
        None => return RootCert::Unset,
    };
    if value.is_empty() {
        return RootCert::Unset;
    }
    if value == "system" {
        return RootCert::System;
    }

    let trimmed = value.trim();
    if inline_pem_allowed && trimmed.starts_with("-----BEGIN") && trimmed.ends_with("-----") {
        return RootCert::Available;
    }

    let path = Path::new(value);
    match path.metadata() {
        Err(_) => RootCert::Missing(value.to_string()),
        Ok(metadata) if metadata.is_file() && File::open(path).is_ok() => RootCert::Available,
        Ok(_) => RootCert::Unreadable(value.to_string()),
    }
}

/// libpq spelling of an sqlx `sslmode`.
const fn ssl_mode_name(mode: PgSslMode) -> &'static str {
    match mode {
        PgSslMode::Disable => "disable",
        PgSslMode::Allow => "allow",
        PgSslMode::Prefer => "prefer",
        PgSslMode::Require => "require",
        PgSslMode::VerifyCa => "verify-ca",
        PgSslMode::VerifyFull => "verify-full",
    }
}

/// Explain how `mode`, as sqlx implements it, can leave a session exposed.
///
/// `allow` and `prefer` fall back between TLS and plaintext as in libpq (see
/// [`tls_fallback_mode`]), and sqlx's `verify-ca` trusts the compiled-in root
/// store in addition to `sslrootcert`.
fn ssl_mode_warning(mode: PgSslMode) -> Option<String> {
    match mode {
        PgSslMode::Disable => {
            Some("sslmode=disable never uses TLS; the connection is unencrypted.".to_string())
        }
        PgSslMode::Allow => Some(
            "sslmode=allow connects unencrypted and uses TLS only if the server rejects \
             that; use require or stricter when encryption is mandatory."
                .to_string(),
        ),
        PgSslMode::Prefer => Some(
            "sslmode=prefer connects unencrypted when the server does not offer TLS or \
             rejects the TLS attempt; use require or stricter when encryption is mandatory."
                .to_string(),
        ),
        PgSslMode::VerifyCa => Some(format!(
            "sslmode=verify-ca does not check the hostname and also trusts every CA in \
             the {}; use verify-full to pin the server identity.",
            crate::tls::root_store()
        )),
        PgSslMode::Require | PgSslMode::VerifyFull => None,
    }
}

/// Explain how the root certificate changes what `mode` verifies, if it does.
///
/// sqlx adds `sslrootcert` to the compiled-in root store instead of trusting
/// it alone, which matters most under `verify-full`, where libpq would accept
/// only certificates from that CA. `verify-ca` already warns about this in
/// [`ssl_mode_warning`].
fn root_cert_warning(mode: PgSslMode, root_cert: &RootCert) -> Option<String> {
    match (mode, root_cert) {
        (PgSslMode::Prefer, RootCert::Available) => Some(
            "sslrootcert verifies the certificate chain when TLS is used, but a failed \
             check falls back to an unencrypted connection, as in libpq; use verify-full \
             to require a verified server."
                .to_string(),
        ),
        (PgSslMode::VerifyFull, RootCert::Available) => Some(format!(
            "sslrootcert is trusted in addition to the {}, not instead of it as in \
             libpq, so a certificate for this host from any of those CAs is also accepted.",
            crate::tls::root_store()
        )),
        (PgSslMode::Require, RootCert::Missing(path)) => Some(format!(
            "sslrootcert {path} does not exist, so the server certificate is not \
             verified (libpq does the same)."
        )),
        (PgSslMode::VerifyCa | PgSslMode::VerifyFull, RootCert::Missing(path)) => Some(format!(
            "sslrootcert {path} does not exist, so the connection will fail until it does."
        )),
        (PgSslMode::Prefer, RootCert::Unreadable(path)) => Some(format!(
            "sslrootcert {path} cannot be read, so pgmon connects without TLS, as libpq \
             does when it cannot set up TLS."
        )),
        (PgSslMode::Allow, RootCert::Unreadable(path)) => Some(format!(
            "sslrootcert {path} cannot be read, so the TLS retry after a rejected \
             unencrypted attempt will fail."
        )),
        (PgSslMode::VerifyCa | PgSslMode::VerifyFull, RootCert::Unreadable(path)) => Some(format!(
            "sslrootcert {path} cannot be read, so the connection will fail until it can."
        )),
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::panic)]
mod tests;
