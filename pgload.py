#!/usr/bin/env python3
"""
pgload.py - PostgreSQL load generator for pgmon testing.

Usage:
    python3 pgload.py [DSN]

Default DSN: postgresql://postgres:postgres@127.0.0.1:5432/postgres

This script creates a mixed workload:
  - idle / idle-in-transaction / blocking / deadlock sessions for Activity demos
  - larger demo tables with intentionally missing secondary indexes so pgmon can
    surface slow statements, generic plans, obvious sequential scans, and
    explicit demo index status

Connection breakdown:
  IDLE_CONNS       = 10  open connections, never run a query     → state: idle
  IDLE_IN_TX       = 10  open transaction, never committed       → state: idle in transaction
  BLOCKING_ITX     = 5   idle in transaction holding a lock      → state: idle in transaction (blocking others)
  BLOCKED_SESSIONS = 5   trying to get a lock held by blocker    → state: active (wait_event_type: Lock)
  DEADLOCK_WORKERS = 4   trying to cause a deadlock periodically
  ACTIVE_WORKERS   = 10  run realistic read/write queries via pool → state: active / idle
"""

import os
import random
import signal
import sys
import textwrap
import threading
import time

import psycopg2
from psycopg2 import pool as pg_pool

from pgload_workload import (
    DEMO_ACCOUNTS,
    DEMO_AUDIT_ROWS,
    DEMO_INDEXES,
    DEMO_ORDERS,
    build_fast_query,
    build_long_query,
    build_slow_query,
    execute_query,
    setup,
    teardown,
)

DEFAULT_DSN     = "postgresql://postgres:postgres@127.0.0.1:5432/postgres"
DSN             = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("PGMON_DSN", DEFAULT_DSN)

# ── tunables ──────────────────────────────────────────────────────────────────
IDLE_CONNS       = 10
IDLE_IN_TX       = 10
BLOCKING_ITX     = 5
BLOCKED_SESSIONS = 5
DEADLOCK_WORKERS = 4
ACTIVE_WORKERS   = 10
POOL_MIN         =  5
POOL_MAX         = 15
SLOW_EVERY       = 12
LONG_QUERY_PROBABILITY = 0.05
INDEX_STATUS_INTERVAL  = 30


stop_event = threading.Event()
stop_requested = False
_lock      = threading.Lock()
_print_lock = threading.Lock()
stats      = {"queries": 0, "errors": 0}


def log_lines(lines, leading_newline=False):
    """Write a complete status message without interleaving worker output."""
    with _print_lock:
        if leading_newline:
            sys.stderr.write("\n")
        for line in lines:
            sys.stderr.write(f"{line}\n")
        sys.stderr.flush()


def normalize_definition(definition):
    """Normalize catalog output for comparison with a demo index definition."""
    return " ".join(definition.lower().split())


def fetch_demo_index_definitions():
    """Read the current schema's index definitions for the demo tables."""
    conn = psycopg2.connect(DSN, application_name="pgload-index-status")
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("""
        SELECT tablename, indexdef
        FROM pg_indexes
        WHERE schemaname = current_schema()
          AND tablename IN ('pgload_accounts', 'pgload_orders', 'pgload_audit_log')
        ORDER BY tablename, indexname
    """)
    definitions = {}
    for table_name, indexdef in cur.fetchall():
        definitions.setdefault(table_name, set()).add(normalize_definition(indexdef))
    conn.close()
    return definitions


def print_demo_index_status(reason, leading_newline=False):
    """Show which demo queries still lack a supporting index."""
    try:
        definitions = fetch_demo_index_definitions()
        lines = [f"[pgload] demo index status ({reason}):"]
        for table_name, label, match_tail, create_stmt in DEMO_INDEXES:
            present = any(
                indexdef.endswith(match_tail)
                for indexdef in definitions.get(table_name, set())
            )
            status = "PRESENT" if present else "MISSING"
            lines.append(f"[pgload]   {status:<7} {table_name} {label}")
            if not present:
                lines.append(f"[pgload]     fix: {create_stmt}")
        log_lines(lines, leading_newline=leading_newline)
    except Exception as exc:
        log_lines(
            [f"[pgload] demo index status ({reason}): unavailable ({exc})"],
            leading_newline=leading_newline,
        )


def print_demo_hints():
    """Print the queries and views used in the walkthrough."""
    log_lines(textwrap.dedent(f"""
        [pgload] demo data        : accounts={DEMO_ACCOUNTS:,} orders={DEMO_ORDERS:,} audit={DEMO_AUDIT_ROWS:,}
        [pgload] index status     : startup + every {INDEX_STATUS_INTERVAL}s
        [pgload] pgmon workflow   : open Statements, inspect pgload_* queries with i:Info, then x:Explain
        [pgload] missing-index demo queries:
        [pgload]   - SELECT ... FROM pgload_accounts WHERE email = ?
        [pgload]   - SELECT ... FROM pgload_orders WHERE account_id = ? ORDER BY created_at DESC
        [pgload]   - SELECT ... FROM pgload_orders WHERE status = ? AND created_at >= ...
        [pgload]   - SELECT ... FROM pgload_audit_log WHERE account_id = ? AND created_at >= ...
        [pgload] formatting demo  : look for /* pgload-long:* */ statements in pgmon
    """).strip().splitlines())


def index_status_worker():
    """Refresh index status periodically until shutdown."""
    while not stop_event.wait(INDEX_STATUS_INTERVAL):
        print_demo_index_status("periodic", leading_newline=True)

# ── workers ───────────────────────────────────────────────────────────────────

def idle_holder(wid):
    """Open one connection and do absolutely nothing. Always state=idle."""
    try:
        conn = psycopg2.connect(DSN, application_name=f"pgload-idle-{wid:02d}")
        stop_event.wait()
        conn.close()
    except Exception:
        pass


def idle_in_tx_holder(wid):
    """Open a transaction and never commit. Always state=idle in transaction."""
    try:
        conn = psycopg2.connect(DSN, application_name=f"pgload-itx-{wid:02d}")
        conn.autocommit = False
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM pgload_scratch")
        stop_event.wait()
        conn.rollback()
        conn.close()
    except Exception:
        pass

def blocking_itx_holder(wid):
    """Idle in transaction while holding an exclusive row lock."""
    try:
        conn = psycopg2.connect(DSN, application_name=f"pgload-blocker-{wid:02d}")
        conn.autocommit = False
        cur = conn.cursor()
        row_id = (wid % BLOCKING_ITX) + 1
        cur.execute(f"SELECT * FROM pgload_scratch WHERE id = {row_id} FOR UPDATE")
        stop_event.wait()
        conn.rollback()
        conn.close()
    except Exception:
        pass

def blocked_session_holder(wid):
    """Try to update a row held by a blocker. Will show as active & waiting on Lock."""
    try:
        conn = psycopg2.connect(DSN, application_name=f"pgload-blocked-{wid:02d}")
        conn.autocommit = False
        cur = conn.cursor()
        row_id = (wid % BLOCKING_ITX) + 1
        cur.execute(f"UPDATE pgload_scratch SET val = val + 1 WHERE id = {row_id}")
        if not stop_event.is_set():
            conn.commit()
        conn.close()
    except Exception:
        pass

def deadlock_worker(wid):
    """Attempt to cause a deadlock by locking rows in different orders."""
    while not stop_event.is_set():
        conn = None
        try:
            conn = psycopg2.connect(DSN, application_name=f"pgload-deadlock-{wid:02d}")
            conn.autocommit = False
            cur = conn.cursor()

            # Switch order based on worker ID to cause deadlock
            first, second = (1, 2) if wid % 2 == 0 else (2, 1)

            cur.execute(f"SELECT * FROM pgload_deadlock WHERE id = {first} FOR UPDATE")
            time.sleep(1) # Wait for others to get their first lock
            cur.execute(f"SELECT * FROM pgload_deadlock WHERE id = {second} FOR UPDATE")

            conn.commit()
        except psycopg2.errors.DeadlockDetected:
            try:
                if conn:
                    conn.rollback()
            except Exception:
                pass
        except Exception:
            try:
                if conn:
                    conn.rollback()
            except Exception:
                pass
        finally:
            try:
                if conn:
                    conn.close()
            except Exception:
                pass
        time.sleep(random.uniform(2, 5))


def active_worker(wid, the_pool):
    """Borrow conn from pool → run query → return → sleep. Oscillates active↔idle."""
    last_slow = time.time() + random.uniform(0, SLOW_EVERY)
    while not stop_event.is_set():
        conn = None
        try:
            conn = the_pool.getconn()
            conn.autocommit = False
            now = time.time()
            cur = conn.cursor()
            if random.random() < LONG_QUERY_PROBABILITY:
                sql, params = build_long_query()
            elif now - last_slow >= SLOW_EVERY:
                sql, params = build_slow_query()
                last_slow = now
            else:
                sql, params = build_fast_query()
            execute_query(cur, sql, params)
            conn.commit()
            with _lock:
                stats["queries"] += 1
        except pg_pool.PoolError:
            pass
        except Exception:
            with _lock:
                stats["errors"] += 1
            try:
                conn and conn.rollback()
            except Exception:
                pass
        finally:
            if conn:
                try:
                    the_pool.putconn(conn)
                except Exception:
                    pass
        time.sleep(random.uniform(0.4, 1.5))


def printer():
    """Report backend states and worker counters while the workload runs."""
    start = time.time()
    while not stop_event.is_set():
        time.sleep(3)
        elapsed = int(time.time() - start)
        with _lock:
            q, e = stats["queries"], stats["errors"]
        try:
            c = psycopg2.connect(DSN, application_name="pgload-mon")
            c.autocommit = True
            cur = c.cursor()
            cur.execute("""
                SELECT coalesce(state,'bg'), count(*)
                FROM pg_stat_activity
                WHERE pid <> pg_backend_pid()
                GROUP BY 1 ORDER BY 2 DESC
            """)
            counts = "  ".join(f"{s}:{n}" for s, n in cur.fetchall())
            c.close()
        except Exception:
            counts = "?"
        with _print_lock:
            sys.stderr.write(
                f"\r[{elapsed:4d}s]  {counts}   queries={q} errors={e}   "
            )
            sys.stderr.flush()


def handle_signal(_sig, _frame):
    """Record shutdown without acquiring a lock from a signal handler."""
    global stop_requested
    stop_requested = True


# ── main ──────────────────────────────────────────────────────────────────────
def print_startup():
    """Show the configured worker counts before opening connections."""
    print(textwrap.dedent(f"""
        [pgload] idle holders   : {IDLE_CONNS:>3}
        [pgload] idle-in-tx     : {IDLE_IN_TX:>3}
        [pgload] blocking itx   : {BLOCKING_ITX:>3}
        [pgload] blocked sessions: {BLOCKED_SESSIONS:>3}
        [pgload] deadlock workers: {DEADLOCK_WORKERS:>3}
        [pgload] active workers : {ACTIVE_WORKERS:>3}
        [pgload] Ctrl-C to stop
    """), file=sys.stderr)

def main():
    """Start the demo workload and clean up on shutdown."""
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    print_startup()
    setup(DSN)
    print_demo_hints()
    print_demo_index_status("startup")

    the_pool = pg_pool.ThreadedConnectionPool(POOL_MIN, POOL_MAX, DSN,
                                              application_name="pgload-pool")

    threads = []
    for i in range(IDLE_CONNS):
        t = threading.Thread(target=idle_holder, args=(i,), daemon=True)
        t.start(); threads.append(t)

    for i in range(IDLE_IN_TX):
        t = threading.Thread(target=idle_in_tx_holder, args=(i,), daemon=True)
        t.start(); threads.append(t)

    for i in range(BLOCKING_ITX):
        t = threading.Thread(target=blocking_itx_holder, args=(i,), daemon=True)
        t.start(); threads.append(t)

    for i in range(BLOCKED_SESSIONS):
        t = threading.Thread(target=blocked_session_holder, args=(i,), daemon=True)
        t.start(); threads.append(t)

    for i in range(DEADLOCK_WORKERS):
        t = threading.Thread(target=deadlock_worker, args=(i,), daemon=True)
        t.start(); threads.append(t)

    for i in range(ACTIVE_WORKERS):
        t = threading.Thread(target=active_worker, args=(i, the_pool), daemon=True)
        t.start(); threads.append(t)

    printer_thread = threading.Thread(target=printer, daemon=True)
    printer_thread.start()
    status_thread = threading.Thread(target=index_status_worker, daemon=True)
    status_thread.start()

    # A signal can interrupt the main thread while it holds the print lock or
    # waits on the event. Wake the workers and report shutdown in normal code.
    while not stop_requested and not stop_event.wait(0.25):
        pass
    stop_event.set()
    log_lines(["[pgload] stopping…"], leading_newline=True)
    for t in threads:
        t.join(timeout=1)
    status_thread.join(timeout=1)

    the_pool.closeall()
    teardown(DSN)
    log_lines(["[pgload] done."], leading_newline=True)


if __name__ == "__main__":
    main()
