use super::{PoolKey, conninfo_to_url, parse_conninfo_params, prepare_connection_target};

#[test]
fn test_parse_conninfo_params_handles_quotes_and_escapes() {
    let params = match parse_conninfo_params(
        "host='my host' dbname=metrics user=postgres password='pa\\'ss'",
    ) {
        Ok(params) => params,
        Err(error) => panic!("conninfo should parse: {error}"),
    };

    assert_eq!(params.get("host"), Some(&"my host".to_string()));
    assert_eq!(params.get("password"), Some(&"pa'ss".to_string()));
}

#[test]
fn test_conninfo_to_url_uses_query_parameters() {
    let url = match conninfo_to_url("host=localhost dbname=postgres user=pgmon password=secret") {
        Ok(url) => url,
        Err(error) => panic!("conninfo should convert to a URL: {error}"),
    };

    assert_eq!(
        url,
        "postgresql://?dbname=postgres&host=localhost&password=secret&user=pgmon"
    );
}

#[test]
fn test_prepare_connection_target_overrides_database_in_pool_key() {
    let target =
        match prepare_connection_target("postgresql://pgmon@localhost/postgres", Some("analytics"))
        {
            Ok(target) => target,
            Err(error) => panic!("URL should parse: {error}"),
        };

    assert_eq!(target.key.database, "analytics");
}

#[test]
fn test_pool_key_distinguishes_password_fingerprint() {
    let first =
        match prepare_connection_target("postgresql://pgmon:secret@localhost/postgres", None) {
            Ok(target) => target,
            Err(error) => panic!("URL should parse: {error}"),
        };
    let second =
        match prepare_connection_target("postgresql://pgmon:secret-2@localhost/postgres", None) {
            Ok(target) => target,
            Err(error) => panic!("URL should parse: {error}"),
        };

    assert_ne!(first.key, second.key);
}

#[test]
fn test_pool_key_captures_socket_and_ssl_mode() {
    let target = match prepare_connection_target(
        "postgresql:///?host=/var/run/postgresql&dbname=postgres&user=pgmon&sslmode=disable",
        None,
    ) {
        Ok(target) => target,
        Err(error) => panic!("URL should parse: {error}"),
    };

    assert_eq!(
        target.key,
        PoolKey {
            host: "/var/run/postgresql".to_string(),
            hostaddr: None,
            port: 5432,
            database: "postgres".to_string(),
            user: "pgmon".to_string(),
            socket: Some("/var/run/postgresql".to_string()),
            ssl_mode: "Disable".to_string(),
            ssl_attempts: "Disable then None".to_string(),
            ssl_root_cert: None,
            ssl_cert: None,
            ssl_key: None,
            options: None,
            application_name: None,
            target_session_attrs: None,
            password_fingerprint: None,
        }
    );
}
