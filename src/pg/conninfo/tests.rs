use super::{ResolveDsnError, parse_pgpass, resolve_dsn_from_path};
use std::{
    error::Error,
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

#[test]
fn test_explicit_dsn_takes_precedence() -> Result<(), Box<dyn Error>> {
    let path = PathBuf::from("/tmp/does-not-matter.pgpass");
    let resolved = resolve_dsn_from_path(
        Some("postgresql://localhost/postgres"),
        Some("postgresql://alias/postgres"),
        Some("postgresql://env/postgres"),
        Some(path),
    )?;
    assert_eq!(resolved, "postgresql://localhost/postgres");
    Ok(())
}

#[test]
fn test_alias_dsn_takes_precedence_over_env_and_pgpass() -> Result<(), Box<dyn Error>> {
    let path = write_temp_pgpass("db.example.com:5432:metrics:postgres:s3cret\n")?;

    let resolved = resolve_dsn_from_path(
        None,
        Some("postgresql://alias.example.com/postgres"),
        Some("postgresql://env.example.com/postgres"),
        Some(path.clone()),
    )?;

    assert_eq!(resolved, "postgresql://alias.example.com/postgres");

    fs::remove_file(path)?;
    Ok(())
}

#[test]
fn test_env_dsn_takes_precedence_over_pgpass() -> Result<(), Box<dyn Error>> {
    let path = write_temp_pgpass("db.example.com:5432:metrics:postgres:s3cret\n")?;

    let resolved = resolve_dsn_from_path(
        None,
        None,
        Some("postgresql://env.example.com/postgres"),
        Some(path.clone()),
    )?;

    assert_eq!(resolved, "postgresql://env.example.com/postgres");

    fs::remove_file(path)?;
    Ok(())
}

#[test]
fn test_blank_sources_fall_back_to_next_available_value() -> Result<(), Box<dyn Error>> {
    let resolved = resolve_dsn_from_path(
        Some("   "),
        Some(""),
        Some("postgresql://env.example.com/postgres"),
        Some(PathBuf::from("/tmp/does-not-matter.pgpass")),
    )?;

    assert_eq!(resolved, "postgresql://env.example.com/postgres");
    Ok(())
}

#[test]
fn test_resolve_dsn_from_pgpass_first_entry() -> Result<(), Box<dyn Error>> {
    let path = write_temp_pgpass(
        "db.example.com:5432:metrics:postgres:s3cret\nlocalhost:*:*:*:fallback\n",
    )?;

    let resolved = resolve_dsn_from_path(None, None, None, Some(path.clone()))?;

    assert_eq!(
        resolved,
        "host='db.example.com' port='5432' dbname='metrics' user='postgres' password='s3cret'"
    );

    fs::remove_file(path)?;
    Ok(())
}

#[test]
fn test_resolve_dsn_uses_wildcards_as_defaults() -> Result<(), Box<dyn Error>> {
    let path = write_temp_pgpass("*:*:*:postgres:secret\n")?;

    let resolved = resolve_dsn_from_path(None, None, None, Some(path.clone()))?;

    assert_eq!(resolved, "user='postgres' password='secret'");

    fs::remove_file(path)?;
    Ok(())
}

#[test]
fn test_parse_pgpass_supports_escaped_colons() -> Result<(), Box<dyn Error>> {
    let entries = parse_pgpass(r"localhost:5432:metrics:postgres:pa\:ss\\word")?;

    assert_eq!(entries.len(), 1);
    let entry = entries.first().ok_or("expected one entry")?;
    assert_eq!(entry.password, r"pa:ss\word");
    Ok(())
}

#[test]
fn test_missing_dsn_and_pgpass_returns_error() {
    let result = resolve_dsn_from_path(
        None,
        None,
        None,
        Some(PathBuf::from("/tmp/pgmon-missing.pgpass")),
    );
    assert!(matches!(
        result,
        Err(ResolveDsnError::MissingConnectionSettings { .. })
    ));
}

#[test]
fn test_empty_pgpass_returns_error() -> Result<(), Box<dyn Error>> {
    let path = write_temp_pgpass("# comment only\n\n")?;
    let result = resolve_dsn_from_path(None, None, None, Some(path.clone()));

    assert!(matches!(result, Err(ResolveDsnError::EmptyPgPass { .. })));

    fs::remove_file(path)?;
    Ok(())
}

#[test]
fn test_describe_connection_target() {
    use super::describe_connection_target;

    assert_eq!(
        describe_connection_target("postgresql://user:pass@localhost:5432/mydb?sslmode=disable"),
        "host=localhost:5432 dbname=mydb user=user"
    );
    assert_eq!(
        describe_connection_target(
            "host=localhost port=5432 dbname=mydb user=postgres password=secret"
        ),
        "host=localhost port=5432 dbname=mydb user=postgres"
    );
    assert_eq!(
        describe_connection_target("host='my host' user=postgres"),
        "host=my host user=postgres"
    );
    assert_eq!(
        describe_connection_target("postgresql://localhost?target_session_attrs=read-write"),
        "host=localhost"
    );
    assert_eq!(
        describe_connection_target("postgresql:///dbname?host=/var/run/postgresql"),
        "dbname=dbname"
    );
    assert_eq!(describe_connection_target("not a dsn"), "PostgreSQL");
}

#[test]
fn test_describe_host() {
    use super::describe_host;

    assert_eq!(
        describe_host("postgresql://user:pass@localhost:5432/mydb?sslmode=disable"),
        "host=localhost:5432"
    );
    assert_eq!(
        describe_host("host=localhost port=5432 dbname=mydb user=postgres password=secret"),
        "host=localhost"
    );
    assert_eq!(
        describe_host("host='my host' user=postgres"),
        "host=my host"
    );
    assert_eq!(
        describe_host("postgresql://localhost?target_session_attrs=read-write"),
        "host=localhost"
    );
}

fn write_temp_pgpass(content: &str) -> Result<PathBuf, Box<dyn Error>> {
    // A nanosecond timestamp alone is not unique enough: on some platforms
    // (notably macOS) the clock granularity is coarse, so parallel tests can
    // collide on the same filename and clobber each other's file. Add a
    // per-process atomic counter to guarantee uniqueness.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let filename = format!(
        "pgmon-test-{}-{}-{}.pgpass",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
        COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let path = std::env::temp_dir().join(filename);
    fs::write(&path, content)?;
    Ok(path)
}
