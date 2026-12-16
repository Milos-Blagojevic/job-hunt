"""SQLite store for the dashboard (hunt.db).

Two kinds of tables:
- Derived (DERIVED_TABLES): copies of the pipeline files (out/, discovered.csv, watch_state.json, companies.csv,
  discover_state.json, interviews/, mail/, kits/), rebuilt by `ingest`. A schema change bumps SCHEMA_VERSION, which
  drops and recreates them.
- User (tracking, side_projects, jobs, mail_decisions, mail_applications): the owner's statuses, notes, side
  projects, dashboard-started jobs, answers to email suggestions and the applications added from them. They cannot
  be rebuilt, so they are never dropped; change them only by appending to USER_MIGRATIONS.
"""

import sqlite3
from pathlib import Path

DB_FILE = "hunt.db"
SCHEMA_VERSION = 9  # 9: lead_signals (what discover --early-stage found); a rollback to 8 leaves it unread
BUSY_TIMEOUT = 10  # seconds a statement waits for another connection's write to finish before "database is locked"

DERIVED_TABLES = ("runs", "results", "roles", "watch_postings", "leads", "lead_signals", "interviews", "mail_updates",
                  "kits", "meta")

# Applied in order, each once; the number applied is kept in user_schema. Never edit an applied entry.
USER_MIGRATIONS = [
    """
    CREATE TABLE tracking (
        kind TEXT NOT NULL,           -- posting (ref = posting URL) | company (ref = domain, no posting)
        ref TEXT NOT NULL,
        status TEXT NOT NULL,         -- see app.STATUSES; "new" rows are not stored
        notes TEXT NOT NULL DEFAULT '',
        applied_at TEXT,              -- first time the status became applied
        updated_at TEXT NOT NULL,
        PRIMARY KEY (kind, ref)
    );
    CREATE TABLE side_projects (
        id INTEGER PRIMARY KEY,
        title TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        gap TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL,         -- idea | active | done | dropped | dismissed (a hidden scorer suggestion)
        source TEXT NOT NULL,         -- manual | scorer
        idea_key TEXT UNIQUE,         -- scorer suggestions: queries.idea_key(domain, text); NULL for manual
        origin_domain TEXT,
        origin_name TEXT,
        repo_url TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    );
    CREATE TABLE jobs (
        id INTEGER PRIMARY KEY,
        kind TEXT NOT NULL,           -- run | discover | watch | send
        args TEXT NOT NULL,           -- JSON list of hunt.py arguments
        label TEXT NOT NULL,
        estimate TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL,         -- running | succeeded | failed | cancelled | interrupted
        exit_code INTEGER,
        run_id TEXT,                  -- out/<run_id>/ the job saved, parsed from its log
        started_at TEXT NOT NULL,
        finished_at TEXT
    );
    """,
    """
    CREATE TABLE mail_decisions (
        update_id TEXT PRIMARY KEY,   -- mail_updates.id: the email's Internet message ID
        decision TEXT NOT NULL,       -- applied | dismissed
        kind TEXT,                    -- applied: the tracked item whose status was set (tracking.kind, ref)
        ref TEXT,
        status TEXT,                  -- applied: the status set
        decided_at TEXT NOT NULL
    );
    """,
    # Company cards are keyed by runs.normalize_domain(domain) since results.domain is normalised at ingest; refs
    # saved under an earlier spelling (www., upper case, a URL) follow. When a row's normalised twin already exists,
    # OR IGNORE skips the conflicting step instead of failing the migration: the row is kept, under a ref no card
    # matches, and the twin keeps the card.
    """
    UPDATE OR IGNORE tracking SET ref = lower(ref) WHERE kind = 'company';
    UPDATE OR IGNORE tracking SET ref = substr(ref, 9) WHERE kind = 'company' AND ref LIKE 'https://%';
    UPDATE OR IGNORE tracking SET ref = substr(ref, 8) WHERE kind = 'company' AND ref LIKE 'http://%';
    UPDATE OR IGNORE tracking SET ref = substr(ref, 5) WHERE kind = 'company' AND ref LIKE 'www.%';
    UPDATE OR IGNORE tracking SET ref = substr(ref, 1, instr(ref, '/') - 1) WHERE kind = 'company' AND instr(ref, '/') > 0;
    UPDATE mail_decisions SET ref = lower(ref) WHERE kind = 'company';
    UPDATE mail_decisions SET ref = substr(ref, 9) WHERE kind = 'company' AND ref LIKE 'https://%';
    UPDATE mail_decisions SET ref = substr(ref, 8) WHERE kind = 'company' AND ref LIKE 'http://%';
    UPDATE mail_decisions SET ref = substr(ref, 5) WHERE kind = 'company' AND ref LIKE 'www.%';
    UPDATE mail_decisions SET ref = substr(ref, 1, instr(ref, '/') - 1) WHERE kind = 'company' AND instr(ref, '/') > 0;
    """,
    # Applications added to Pipeline from an email update that matched nothing tracked (email_updates.decide, "add"):
    # each has a tracking row of kind 'email' with ref = update_id, which its mail_decisions row names too. What the
    # card shows is copied here: mail_updates is rebuilt from the mail/ files, and hunt.db can outlive them.
    """
    CREATE TABLE mail_applications (
        update_id TEXT PRIMARY KEY,   -- mail_updates.id of the email the application was added from
        company TEXT NOT NULL,        -- as the email names it; "" if it does not
        role TEXT NOT NULL,           -- "" if the email names none
        sender TEXT NOT NULL,         -- "Name <address>": shown when the email names no company
        web_link TEXT                 -- the email in Outlook
    );
    """,
]

SCHEMA = """
CREATE TABLE runs (
    id TEXT PRIMARY KEY,          -- out/<id>/, a %Y%m%d-%H%M%S timestamp
    mode TEXT,                    -- research_only | dry_run | deliver; NULL for runs saved before the manifest
    fiber INTEGER NOT NULL,       -- 1: open roles were also asked from Fiber (run --fiber)
    started_at TEXT,
    saved_at TEXT NOT NULL,
    companies INTEGER NOT NULL,
    errors INTEGER NOT NULL,
    exa_requests INTEGER,
    exa_dollars REAL,
    model TEXT,
    tokens_in INTEGER,
    tokens_out INTEGER
);
CREATE TABLE results (
    run_id TEXT NOT NULL REFERENCES runs(id),
    domain TEXT NOT NULL,
    name TEXT NOT NULL,
    verified INTEGER,
    business_summary TEXT,
    signals TEXT,
    role_source TEXT,
    dead_roles TEXT,              -- JSON [{"title", "url"}]
    third_party_roles TEXT,       -- JSON [{"title", "url", "location", ...}]: seen only on third-party sites
    grounding TEXT,               -- JSON {field: {"confidence", "urls"}}
    warnings TEXT,                -- JSON [str]: research warnings, e.g. a failed ATS fallback search
    score INTEGER,                -- NULL when not scored (research-only run or error)
    verdict TEXT,
    best_role_title TEXT,
    best_role_url TEXT,
    location_assessment TEXT,
    next_step TEXT,
    gap_note TEXT,
    scope_note TEXT,
    reasons TEXT,                 -- JSON list
    concerns TEXT,                -- JSON list
    proof_ideas TEXT,             -- JSON list
    error TEXT,
    PRIMARY KEY (run_id, domain)
);
CREATE INDEX results_domain ON results(domain, run_id);
CREATE TABLE roles (
    run_id TEXT NOT NULL,
    domain TEXT NOT NULL,
    url TEXT NOT NULL,
    title TEXT NOT NULL,
    location TEXT,
    remote_or_relocation TEXT,
    link_status TEXT,             -- live | unverified
    PRIMARY KEY (run_id, domain, url)
);
CREATE TABLE watch_postings (
    board TEXT NOT NULL,
    job_id TEXT NOT NULL,
    title TEXT NOT NULL,
    location TEXT,                -- NULL for entries saved before watch stored it
    remote INTEGER,
    url TEXT,
    first_seen TEXT NOT NULL,
    PRIMARY KEY (board, job_id)
);
CREATE TABLE leads (
    domain TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    why TEXT,
    focus TEXT,
    discovered_at TEXT,
    in_companies INTEGER NOT NULL -- listed in companies.csv, so the next run researches it
);
CREATE TABLE lead_signals (       -- discover_state.json: what discover --early-stage found about a company
    domain TEXT NOT NULL,         -- normalised, as leads.domain
    kind TEXT NOT NULL,           -- posting | post (LinkedIn) | web | funding
    date TEXT NOT NULL,           -- YYYY-MM-DD, or '' when unknown
    title TEXT NOT NULL,
    url TEXT NOT NULL             -- an http(s) link, or ''
);
CREATE TABLE interviews (
    id TEXT PRIMARY KEY,          -- interviews/<id>/
    company TEXT NOT NULL,
    domain TEXT,
    role TEXT NOT NULL,
    stage TEXT NOT NULL,
    scheduled_at TEXT,            -- local date and time; NULL if not set
    sort_at TEXT NOT NULL,        -- scheduled_at, else created_at
    interview TEXT NOT NULL,      -- JSON: interview.json
    transcript TEXT,              -- JSON: transcript.json without its turns, plus measured metrics; NULL if none
    prep TEXT,                    -- JSON: prep.json; NULL if none
    review TEXT                   -- JSON: review.json; NULL if none
);
CREATE TABLE mail_updates (
    id TEXT PRIMARY KEY,          -- the email's Internet message ID; a re-sent update keeps the first file's row
    file TEXT NOT NULL,           -- mail/<file>
    received_at TEXT NOT NULL,    -- local time
    sender TEXT NOT NULL,         -- "Name <address>"
    from_address TEXT NOT NULL,
    subject TEXT NOT NULL,
    web_link TEXT,
    outcome TEXT NOT NULL,        -- mail.SUGGESTED_STATUS keys: applied | rejected | interview
    company TEXT NOT NULL,        -- as the email names it; "" if it does not
    role TEXT NOT NULL,
    summary TEXT NOT NULL
);
CREATE TABLE kits (
    domain TEXT PRIMARY KEY,      -- kits/<domain>.json: one application kit per company, the latest written
    created_at TEXT NOT NULL,
    url TEXT,                     -- the posting it was written for
    title TEXT,
    kit TEXT NOT NULL             -- JSON: the saved file
);
CREATE TABLE meta (
    key TEXT PRIMARY KEY,
    value TEXT
);
"""


def connect(root):
    """Opens <root>/hunt.db: recreates the derived tables when SCHEMA_VERSION changed, applies new user migrations."""
    conn = sqlite3.connect(Path(root) / DB_FILE, timeout=BUSY_TIMEOUT)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")  # readers do not block the job watcher's writes
    # With WAL, NORMAL waits for the disk at checkpoints only, not at every commit: on Railway's volume one wait can
    # take seconds. A commit still survives the dashboard crashing; only a crash of the machine itself (power, kernel)
    # can lose the last commits before a checkpoint, and it cannot corrupt the database.
    conn.execute("PRAGMA synchronous = NORMAL")
    if conn.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION:
        drops = "".join(f"DROP TABLE IF EXISTS {table};" for table in DERIVED_TABLES)
        conn.executescript(f"BEGIN; {drops} {SCHEMA} PRAGMA user_version = {SCHEMA_VERSION}; COMMIT;")
    conn.execute("CREATE TABLE IF NOT EXISTS user_schema (version INTEGER NOT NULL)")
    row = conn.execute("SELECT version FROM user_schema").fetchone()
    applied = row[0] if row else 0
    for version, script in enumerate(USER_MIGRATIONS[applied:], start=applied + 1):
        conn.executescript(
            f"BEGIN; {script} DELETE FROM user_schema; INSERT INTO user_schema VALUES ({version}); COMMIT;"
        )
    return conn
