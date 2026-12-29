use super::{DbError, DbRuntime, connect_pool, prepare_connection_target};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread::{self, JoinHandle},
    time::Duration,
};

/// The last four bytes of a PostgreSQL `SSLRequest` (request code 80877103).
const SSL_REQUEST_CODE: [u8; 4] = [0x04, 0xd2, 0x16, 0x2f];
/// Sent by the test to stop the fake server once the client is done.
const STOP: [u8; 8] = *b"STOPSTOP";

/// How the fake server answers one connection.
#[derive(Clone, Copy)]
enum Reply {
    /// Accept the TLS request, then answer the handshake with non-TLS bytes.
    TlsThenGarbage,
    /// Accept the TLS request, then close during the handshake.
    TlsThenClose,
    /// Refuse TLS with `N` and close.
    RefuseTls,
    /// Refuse TLS with `N`, then reject the startup with this SQLSTATE.
    RefuseTlsThenError(&'static str),
    /// Reject a plaintext startup with this SQLSTATE.
    Error(&'static str),
    /// Read the request and then answer nothing until the client gives up.
    Stall,
}

/// A one-shot fake PostgreSQL server that answers connections with
/// `replies` in order and records whether each connection opened with a
/// TLS request (`"tls"`) or a plaintext startup (`"startup"`).
fn fake_server(replies: Vec<Reply>) -> (u16, JoinHandle<Vec<&'static str>>) {
    let listener = match TcpListener::bind("127.0.0.1:0") {
        Ok(listener) => listener,
        Err(error) => panic!("fake server should bind: {error}"),
    };
    let port = match listener.local_addr() {
        Ok(address) => address.port(),
        Err(error) => panic!("fake server should have an address: {error}"),
    };

    let handle = thread::spawn(move || {
        let mut seen = Vec::new();
        let mut replies = replies.into_iter();
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut head = [0_u8; 8];
            if stream.read_exact(&mut head).is_err() {
                continue;
            }
            if head == STOP {
                break;
            }
            let tls_request = head.ends_with(&SSL_REQUEST_CODE);
            seen.push(if tls_request { "tls" } else { "startup" });
            let Some(reply) = replies.next() else { break };
            if !tls_request {
                skip_message_body(&mut stream, &head);
            }
            answer(&mut stream, reply);
        }
        seen
    });

    (port, handle)
}

fn answer(stream: &mut TcpStream, reply: Reply) {
    let mut client_hello = [0_u8; 4096];
    match reply {
        Reply::TlsThenGarbage => {
            let _ = stream.write_all(b"S");
            let _ = stream.read(&mut client_hello);
            let _ = stream.write_all(b"this is not a TLS record");
            thread::sleep(Duration::from_millis(200));
        }
        Reply::TlsThenClose => {
            let _ = stream.write_all(b"S");
            let _ = stream.read(&mut client_hello);
        }
        Reply::RefuseTls => {
            let _ = stream.write_all(b"N");
            thread::sleep(Duration::from_millis(200));
        }
        Reply::RefuseTlsThenError(code) => {
            let _ = stream.write_all(b"N");
            let mut length = [0_u8; 4];
            if stream.read_exact(&mut length).is_ok() {
                skip_message_body(stream, &length);
            }
            let _ = stream.write_all(&error_response(code));
        }
        Reply::Error(code) => {
            let _ = stream.write_all(&error_response(code));
        }
        Reply::Stall => thread::sleep(Duration::from_millis(1500)),
    }
}

/// Read the rest of a startup message whose first bytes are `head`.
fn skip_message_body(stream: &mut TcpStream, head: &[u8]) {
    let mut length = [0_u8; 4];
    for (slot, byte) in length.iter_mut().zip(head) {
        *slot = *byte;
    }
    let total = usize::try_from(u32::from_be_bytes(length)).unwrap_or(0);
    let remaining = total.saturating_sub(head.len());
    let mut body = vec![0_u8; remaining];
    let _ = stream.read_exact(&mut body);
}

/// A FATAL `ErrorResponse` with SQLSTATE `code`.
fn error_response(code: &str) -> Vec<u8> {
    let mut body = Vec::new();
    for (field, value) in [
        (b'S', "FATAL"),
        (b'V', "FATAL"),
        (b'C', code),
        (b'M', "rejected by the fake server"),
    ] {
        body.push(field);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);

    let length = match u32::try_from(body.len() + 4) {
        Ok(length) => length,
        Err(error) => panic!("error response should fit in a message: {error}"),
    };
    let mut message = vec![b'E'];
    message.extend_from_slice(&length.to_be_bytes());
    message.extend(body);
    message
}

/// Connect to a fake server with the DSN query `params`, then return
/// pgmon's error and what each connection the server saw opened with.
fn connect_to_fake_server(params: &str, replies: Vec<Reply>) -> (DbError, Vec<&'static str>) {
    connect_to_fake_server_within(params, replies, 3000)
}

/// [`connect_to_fake_server`] with a connect timeout per attempt.
fn connect_to_fake_server_within(
    params: &str,
    replies: Vec<Reply>,
    connect_timeout_ms: u64,
) -> (DbError, Vec<&'static str>) {
    let (port, server) = fake_server(replies);
    let dsn = format!("postgresql://pgmon@127.0.0.1:{port}/postgres?{params}");
    let target = match prepare_connection_target(&dsn, None) {
        Ok(target) => target,
        Err(error) => panic!("test DSN should parse: {error}"),
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => panic!("test runtime should build: {error}"),
    };

    // Database-specific pools keep no idle connection, so sqlx's pool
    // maintenance does not open extra connections behind the test's back.
    let result = runtime.block_on(connect_pool(&target, connect_timeout_ms, true));
    if let Ok(mut stop) = TcpStream::connect(("127.0.0.1", port)) {
        let _ = stop.write_all(&STOP);
    }
    let Ok(seen) = server.join() else {
        panic!("fake server thread should not panic");
    };
    match result {
        Ok(_) => panic!("the fake server never accepts a session"),
        Err(error) => (error, seen),
    }
}

#[test]
fn test_connect_pool_prefer_retries_without_tls_after_tls_failure() {
    let (error, seen) = connect_to_fake_server(
        "sslmode=prefer",
        vec![Reply::TlsThenGarbage, Reply::Error("3D000")],
    );

    assert_eq!(seen, vec!["tls", "startup"]);
    let message = error.to_string();
    assert!(message.contains("rejected by the fake server"), "{message}");
    assert!(
        message.contains("retried with sslmode=disable after sslmode=prefer failed"),
        "{message}"
    );
}

#[test]
fn test_connect_pool_prefer_does_not_retry_a_dropped_connection() {
    // rustls reports a drop during the handshake exactly like one after it,
    // and libpq does not retry the latter.
    let (error, seen) = connect_to_fake_server("sslmode=prefer", vec![Reply::TlsThenClose]);

    assert_eq!(seen, vec!["tls"]);
    assert!(!error.to_string().contains("retried"), "{error}");
}

#[test]
fn test_connect_pool_prefer_retries_without_tls_after_authorization_failure() {
    let (_, seen) = connect_to_fake_server(
        "sslmode=prefer",
        vec![Reply::RefuseTlsThenError("28000"), Reply::Error("3D000")],
    );

    assert_eq!(seen, vec!["tls", "startup"]);
}

#[test]
fn test_connect_pool_prefer_does_not_retry_unrelated_server_error() {
    let (error, seen) =
        connect_to_fake_server("sslmode=prefer", vec![Reply::RefuseTlsThenError("3D000")]);

    assert_eq!(seen, vec!["tls"]);
    assert!(!error.to_string().contains("retried"));
}

#[test]
fn test_connect_pool_allow_retries_with_tls_after_authorization_failure() {
    let (error, seen) = connect_to_fake_server(
        "sslmode=allow",
        vec![Reply::Error("28000"), Reply::RefuseTls],
    );

    assert_eq!(seen, vec!["startup", "tls"]);
    let message = error.to_string();
    assert!(message.contains("server does not support TLS"), "{message}");
    assert!(message.contains("after sslmode=allow failed"), "{message}");
}

#[test]
fn test_connect_pool_strict_modes_do_not_retry() {
    let (_, seen) = connect_to_fake_server("sslmode=require", vec![Reply::RefuseTls]);
    assert_eq!(seen, vec!["tls"]);

    let (_, seen) = connect_to_fake_server("sslmode=disable", vec![Reply::Error("28000")]);
    assert_eq!(seen, vec!["startup"]);
}

#[test]
fn test_db_runtime_initializes() {
    let runtime = match DbRuntime::new() {
        Ok(runtime) => runtime,
        Err(error) => panic!("runtime should initialize: {error:#}"),
    };

    assert_eq!(runtime.executor().pool_count(), 0);
}

#[test]
fn test_connect_pool_prefer_with_root_cert_falls_back_when_server_has_no_tls() {
    let params = concat!(
        "sslmode=prefer&sslrootcert=",
        env!("CARGO_MANIFEST_DIR"),
        "/Cargo.toml"
    );
    let (error, seen) =
        connect_to_fake_server(params, vec![Reply::RefuseTls, Reply::Error("3D000")]);

    assert_eq!(seen, vec!["tls", "startup"]);
    assert!(
        error
            .to_string()
            .contains("retried with sslmode=disable after sslmode=prefer failed"),
        "{error}"
    );
}

#[test]
fn test_connect_pool_reports_first_error_when_retry_times_out() {
    let (error, seen) = connect_to_fake_server_within(
        "sslmode=allow",
        vec![Reply::Error("28000"), Reply::Stall],
        500,
    );

    // sqlx's acquire timeout usually fires first ("pool timed out"); pgmon's
    // own timeout is the backstop ("the retry timed out"). Either way the
    // failure is transient and names the first attempt.
    assert_eq!(seen, vec!["startup", "tls"]);
    assert!(matches!(error, DbError::Transient(_)), "{error:?}");
    let message = error.to_string();
    assert!(message.contains("timed out"), "{message}");
    assert!(
        message.contains("retried with sslmode=require after sslmode=allow failed")
            && message.contains("rejected by the fake server"),
        "{message}"
    );
}
