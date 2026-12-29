"""Schema, seed data, and statement templates for the pgload demo."""

import random
import sys

import psycopg2

DEMO_ACCOUNTS    = 15_000
DEMO_ORDERS      = 180_000
DEMO_AUDIT_ROWS  = 300_000

REGIONS = ("us-east", "us-west", "eu-central", "ap-south")
ORDER_STATUSES = ("pending", "paid", "shipped", "cancelled")
DEMO_INDEXES = (
    (
        "pgload_accounts",
        "(email)",
        "using btree (email)",
        "CREATE INDEX ON pgload_accounts (email);",
    ),
    (
        "pgload_accounts",
        "(tenant_id, created_at DESC)",
        "using btree (tenant_id, created_at desc)",
        "CREATE INDEX ON pgload_accounts (tenant_id, created_at DESC);",
    ),
    (
        "pgload_orders",
        "(account_id, created_at DESC)",
        "using btree (account_id, created_at desc)",
        "CREATE INDEX ON pgload_orders (account_id, created_at DESC);",
    ),
    (
        "pgload_orders",
        "(status, created_at DESC)",
        "using btree (status, created_at desc)",
        "CREATE INDEX ON pgload_orders (status, created_at DESC);",
    ),
    (
        "pgload_audit_log",
        "(account_id, created_at DESC)",
        "using btree (account_id, created_at desc)",
        "CREATE INDEX ON pgload_audit_log (account_id, created_at DESC);",
    ),
)


def setup(dsn):
    """Create and seed the demo tables on the selected database."""
    c = psycopg2.connect(dsn, application_name="pgload-setup")
    c.autocommit = True
    c.cursor().execute("""
        CREATE TABLE IF NOT EXISTS pgload_scratch (
            id  SERIAL PRIMARY KEY,
            val DOUBLE PRECISION,
            ts  TIMESTAMPTZ DEFAULT now()
        );
        CREATE TABLE IF NOT EXISTS pgload_deadlock (
            id INT PRIMARY KEY
        );
        CREATE TABLE IF NOT EXISTS pgload_accounts (
            id          SERIAL PRIMARY KEY,
            tenant_id   INT NOT NULL,
            email       TEXT NOT NULL,
            region      TEXT NOT NULL,
            status      TEXT NOT NULL,
            created_at  TIMESTAMPTZ NOT NULL,
            last_seen_at TIMESTAMPTZ NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pgload_orders (
            id          BIGSERIAL PRIMARY KEY,
            account_id  INT NOT NULL REFERENCES pgload_accounts(id),
            status      TEXT NOT NULL,
            created_at  TIMESTAMPTZ NOT NULL,
            total       NUMERIC(10,2) NOT NULL,
            shipped_at  TIMESTAMPTZ,
            notes       TEXT
        );
        CREATE TABLE IF NOT EXISTS pgload_audit_log (
            id          BIGSERIAL PRIMARY KEY,
            account_id  INT NOT NULL REFERENCES pgload_accounts(id),
            event_type  TEXT NOT NULL,
            created_at  TIMESTAMPTZ NOT NULL,
            payload     TEXT NOT NULL
        );

        TRUNCATE
            pgload_audit_log,
            pgload_orders,
            pgload_accounts,
            pgload_scratch,
            pgload_deadlock
        RESTART IDENTITY CASCADE;

        INSERT INTO pgload_scratch (val)
            SELECT random()*1000 FROM generate_series(1,500);

        INSERT INTO pgload_deadlock VALUES (1), (2);

        INSERT INTO pgload_accounts (tenant_id, email, region, status, created_at, last_seen_at)
        SELECT
            1 + mod(i, 50),
            'user' || lpad(i::text, 5, '0') || '@example.test',
            (ARRAY['us-east', 'us-west', 'eu-central', 'ap-south'])[1 + mod(i, 4)],
            (ARRAY['active', 'trial', 'suspended'])[1 + mod(i, 3)],
            now() - (mod(i, 365) || ' days')::interval - (mod(i, 86400) || ' seconds')::interval,
            now() - (mod(i, 90) || ' days')::interval - (mod(i, 7200) || ' seconds')::interval
        FROM generate_series(1, %(accounts)s) s(i);

        INSERT INTO pgload_orders (account_id, status, created_at, total, shipped_at, notes)
        SELECT
            1 + mod(i * 37, %(accounts)s),
            (ARRAY['pending', 'pending', 'pending', 'paid', 'paid', 'shipped', 'cancelled'])[1 + mod(i, 7)],
            now() - (mod(i, 180) || ' days')::interval - (mod(i, 86400) || ' seconds')::interval,
            round((10 + mod(i, 5000))::numeric / 3, 2),
            CASE WHEN mod(i, 7) = 5 THEN now() - (mod(i, 120) || ' days')::interval ELSE NULL END,
            repeat(md5((i * 17)::text), 2)
        FROM generate_series(1, %(orders)s) s(i);

        INSERT INTO pgload_audit_log (account_id, event_type, created_at, payload)
        SELECT
            1 + mod(i * 53, %(accounts)s),
            (ARRAY['login', 'page_view', 'cart_add', 'checkout', 'support', 'refund'])[1 + mod(i, 6)],
            now() - (mod(i, 120) || ' days')::interval - (mod(i, 86400) || ' seconds')::interval,
            repeat(md5((i * 97)::text), 2)
        FROM generate_series(1, %(audit_rows)s) s(i);

        ANALYZE pgload_scratch;
        ANALYZE pgload_accounts;
        ANALYZE pgload_orders;
        ANALYZE pgload_audit_log;
    """, {
        "accounts": DEMO_ACCOUNTS,
        "orders": DEMO_ORDERS,
        "audit_rows": DEMO_AUDIT_ROWS,
    })
    c.close()
    print("[pgload] demo tables ready (secondary indexes intentionally missing)", file=sys.stderr)

def teardown(dsn):
    """Remove the demo tables after the worker connections close."""
    try:
        c = psycopg2.connect(dsn, application_name="pgload-teardown")
        c.autocommit = True
        c.cursor().execute("""
            DROP TABLE IF EXISTS
                pgload_audit_log,
                pgload_orders,
                pgload_accounts,
                pgload_scratch,
                pgload_deadlock
            CASCADE;
        """)
        c.close()
    except Exception as e:
        print(f"[pgload] teardown: {e}", file=sys.stderr)


def random_account_id():
    """Choose one of the seeded account IDs."""
    return random.randint(1, DEMO_ACCOUNTS)


def random_email(account_id=None):
    """Return the email stored for a seeded account."""
    account_id = account_id or random_account_id()
    return f"user{account_id:05d}@example.test"


def build_fast_query():
    """Choose a typical short statement and its parameters."""
    account_id = random_account_id()
    return random.choice([
        ("SELECT count(*) FROM pgload_scratch", None),
        ("SELECT avg(val), max(val) FROM pgload_scratch", None),
        ("SELECT * FROM pgload_scratch ORDER BY val DESC LIMIT 10", None),
        ("SELECT count(*) FROM pg_stat_activity", None),
        ("SELECT count(*) FROM pg_locks", None),
        ("SELECT sum(xact_commit) FROM pg_stat_database", None),
        ("UPDATE pgload_scratch SET val=random()*1000 WHERE id = %s",
         (random.randint(1, 500),)),
        ("INSERT INTO pgload_scratch (val) VALUES (%s)",
         (random.uniform(1, 1000),)),
        ("SELECT id, email, region FROM pgload_accounts WHERE email = %s",
         (random_email(account_id),)),
        ("SELECT id, account_id, status, created_at "
         "FROM pgload_orders WHERE account_id = %s "
         "ORDER BY created_at DESC LIMIT 25",
         (account_id,)),
        ("SELECT count(*) FROM pgload_orders "
         "WHERE status = %s AND created_at >= now() - interval '7 days'",
         (random.choice(ORDER_STATUSES),)),
        ("SELECT event_type, count(*) "
         "FROM pgload_audit_log "
         "WHERE account_id = %s AND created_at >= now() - interval '30 days' "
         "GROUP BY event_type ORDER BY count(*) DESC",
         (account_id,)),
        ("SELECT id, tenant_id, email "
         "FROM pgload_accounts "
         "WHERE tenant_id = %s AND created_at >= now() - interval '60 days' "
         "ORDER BY created_at DESC LIMIT 40",
         (random.randint(1, 50),)),
    ])


def build_long_query():
    """Choose a long statement for the query detail and planner demos."""
    account_id = random_account_id()
    return random.choice([
        (
            "/* pgload-long:accounts */ "
            "SELECT a.id, a.tenant_id, a.email, a.region, a.status, a.created_at, a.last_seen_at, "
            "CASE "
            "WHEN a.last_seen_at >= now() - interval '1 day' THEN 'hot' "
            "WHEN a.last_seen_at >= now() - interval '7 days' THEN 'warm' "
            "WHEN a.last_seen_at >= now() - interval '30 days' THEN 'cool' "
            "ELSE 'stale' "
            "END AS activity_bucket, "
            "to_char(a.created_at, 'YYYY-MM-DD HH24:MI:SS TZ') AS created_label, "
            "to_char(a.last_seen_at, 'YYYY-MM-DD HH24:MI:SS TZ') AS last_seen_label, "
            "coalesce(nullif(substr(a.email, 1, 32), ''), 'n/a') AS email_preview "
            "FROM pgload_accounts a "
            "WHERE a.tenant_id = %s "
            "AND a.created_at >= now() - interval '60 days' "
            "ORDER BY a.created_at DESC LIMIT 40",
            (random.randint(1, 50),),
        ),
        (
            "/* pgload-long:audit */ "
            "SELECT l.account_id, l.event_type, count(*) AS event_count, "
            "min(l.created_at) AS first_seen_at, max(l.created_at) AS last_seen_at, "
            "left(string_agg(substr(l.payload, 1, 12), ',' ORDER BY l.created_at DESC), 120) "
            "AS payload_preview "
            "FROM pgload_audit_log l "
            "WHERE l.account_id = %s "
            "AND l.created_at >= now() - interval '30 days' "
            "GROUP BY l.account_id, l.event_type "
            "ORDER BY event_count DESC, last_seen_at DESC, l.event_type",
            (account_id,),
        ),
    ])


def build_slow_query():
    """Choose a statement that demonstrates missing secondary indexes."""
    account_id = random_account_id()
    return random.choice([
        ("SELECT pg_sleep(%s)", (round(random.uniform(2, 5), 1),)),
        ("WITH delay AS (SELECT pg_sleep(%s)) "
         "SELECT count(*) FROM pgload_scratch, delay",
         (round(random.uniform(2, 5), 1),)),
        ("SELECT count(*) FROM pgload_scratch a, pgload_scratch b WHERE a.val + b.val > 999",
         None),
        ("SELECT account_id, count(*) "
         "FROM pgload_orders "
         "WHERE created_at >= now() - interval '30 days' "
         "GROUP BY account_id ORDER BY count(*) DESC LIMIT 50",
         None),
        ("SELECT event_type, count(*) "
         "FROM pgload_audit_log "
         "WHERE account_id = %s AND created_at >= now() - interval '90 days' "
         "GROUP BY event_type ORDER BY count(*) DESC",
         (account_id,)),
        ("SELECT a.region, count(*) "
         "FROM pgload_orders o "
         "JOIN pgload_accounts a ON a.id = o.account_id "
         "WHERE o.status = %s AND o.created_at >= now() - interval '30 days' "
         "GROUP BY a.region ORDER BY count(*) DESC",
         (random.choice(ORDER_STATUSES),)),
    ])


def execute_query(cur, sql, params):
    """Execute a statement and consume any returned rows."""
    if params is None:
        cur.execute(sql)
    else:
        cur.execute(sql, params)

    if cur.description is not None:
        cur.fetchall()
