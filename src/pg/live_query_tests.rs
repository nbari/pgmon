//! Opt-in query contracts against a live PostgreSQL server.

use super::queries::{ACTIVITY_BLOCKING_QUERY, ACTIVITY_SESSIONS_QUERY, LOCKS_QUERY};
use anyhow::Result;
use sqlx::{Connection, PgConnection, Row};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const LOCK_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn test_pg_query_contract_reports_only_actual_lock_blockers() -> Result<()> {
    let Some(dsn) = live_dsn() else {
        return Ok(());
    };
    runtime()?.block_on(async {
        let mut observer = PgConnection::connect(&dsn).await?;
        let mut holder = PgConnection::connect(&dsn).await?;
        let mut first = PgConnection::connect(&dsn).await?;
        let mut second = PgConnection::connect(&dsn).await?;
        let key = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros())?;
        let holder_pid = backend_pid(&mut holder).await?;
        let first_pid = backend_pid(&mut first).await?;
        let second_pid = backend_pid(&mut second).await?;

        let mut transaction = holder.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(key)
            .execute(&mut *transaction)
            .await?;

        let first_waiter = tokio::spawn(acquire_lock(first, key));
        wait_for_blocker(&mut observer, first_pid, holder_pid).await?;
        let second_waiter = tokio::spawn(acquire_lock(second, key));
        wait_for_blocker(&mut observer, second_pid, first_pid).await?;

        let rows = sqlx::query(LOCKS_QUERY).fetch_all(&mut observer).await?;
        let blocked_by_first: Vec<String> = sqlx::query_scalar(ACTIVITY_BLOCKING_QUERY)
            .bind(first_pid)
            .fetch_all(&mut observer)
            .await?;
        let blocked_by_second: Vec<String> = sqlx::query_scalar(ACTIVITY_BLOCKING_QUERY)
            .bind(second_pid)
            .fetch_all(&mut observer)
            .await?;
        let first_pid = first_pid.to_string();
        let second_pid = second_pid.to_string();
        let holder_pid = holder_pid.to_string();
        let mut first_blockers = Vec::new();
        let mut second_blockers = Vec::new();
        for row in rows {
            let waiter: String = row.try_get("blocked_pid")?;
            let blocker: String = row.try_get("blocking_pid")?;
            if waiter == first_pid {
                first_blockers.push(blocker);
            } else if waiter == second_pid {
                second_blockers.push(blocker);
            }
        }

        transaction.rollback().await?;
        tokio::time::timeout(LOCK_WAIT_TIMEOUT, first_waiter).await???;
        tokio::time::timeout(LOCK_WAIT_TIMEOUT, second_waiter).await???;
        assert_eq!(first_blockers, std::slice::from_ref(&holder_pid));
        second_blockers.sort_unstable();
        let mut expected = [holder_pid, first_pid];
        expected.sort_unstable();
        assert_eq!(second_blockers, expected);
        assert_eq!(blocked_by_first, [second_pid]);
        assert_eq!(blocked_by_second, Vec::<String>::new());
        Ok(())
    })
}

#[test]
fn test_pg_query_contract_activity_preserves_original_query_text() -> Result<()> {
    let Some(dsn) = live_dsn() else {
        return Ok(());
    };
    runtime()?.block_on(async {
        let mut observer = PgConnection::connect(&dsn).await?;
        let mut session = PgConnection::connect(&dsn).await?;
        let pid = backend_pid(&mut session).await?.to_string();
        let original = "SELECT 'a  b', -- keep the following newline\n       1";
        sqlx::query(original).execute(&mut session).await?;

        let rows = sqlx::query(ACTIVITY_SESSIONS_QUERY)
            .fetch_all(&mut observer)
            .await?;
        let mut captured = None;
        for row in rows {
            if row.try_get::<String, _>(0)? == pid {
                captured = Some(row.try_get::<String, _>(10)?);
                break;
            }
        }
        assert_eq!(captured.as_deref(), Some(original));
        Ok(())
    })
}

fn live_dsn() -> Option<String> {
    std::env::var("PGMON_TEST_DSN")
        .ok()
        .filter(|dsn| !dsn.trim().is_empty())
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?)
}

async fn backend_pid(connection: &mut PgConnection) -> sqlx::Result<i32> {
    sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(connection)
        .await
}

async fn acquire_lock(mut connection: PgConnection, key: i64) -> sqlx::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(key)
        .execute(&mut connection)
        .await?;
    Ok(())
}

async fn wait_for_blocker(observer: &mut PgConnection, waiter: i32, blocker: i32) -> Result<()> {
    // Wait for the server to queue the request, so session scheduling does not
    // determine the expected order of the two waiting backends.
    tokio::time::timeout(LOCK_WAIT_TIMEOUT, async {
        loop {
            let queued: bool = sqlx::query_scalar("SELECT $2 = ANY(pg_blocking_pids($1))")
                .bind(waiter)
                .bind(blocker)
                .fetch_one(&mut *observer)
                .await?;
            if queued {
                return Ok::<(), sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}
