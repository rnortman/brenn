//! SQLite data layer: the connection handle, the base schema, and the DAOs over
//! the tables that schema creates.
//!
//! The crate owns exactly the tables its own production code touches: the base
//! tables ([`run_base_migrations`]) and `pwa_push_subscriptions`
//! ([`push_subscriptions`]) — the latter written here because
//! `unenroll_device` deletes its rows inside the unenroll transaction.
//! [`run_migrations`] runs both, so any caller that has run it can call any
//! function in this crate.

use std::path::Path;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OpenFlags};
use tokio::sync::Mutex;

pub mod auth;
pub mod cc_profile_events;
pub mod conversation;
pub mod cost_samples;
pub mod push_subscriptions;

/// App-wide database handle. Single mutex-guarded connection.
/// Two users — there's no contention worth optimizing for.
pub type Db = Arc<Mutex<Connection>>;

/// Format a UTC timestamp for storage in SQLite.
///
/// Always emits RFC 3339 with the `+00:00` offset form (e.g.
/// `"2026-05-14T12:00:00+00:00"`), never the `Z` shorthand.
/// The distinction matters for `MAX(ts)` / `MIN(ts)` queries because `Z`
/// (0x5A) lex-compares *greater than* `+` (0x2B), so a `Z`-form row would
/// sort above a same-instant `+00:00`-form row.
pub fn format_ts_for_db(ts: DateTime<Utc>) -> String {
    // SecondsFormat::Secs + use_z=false: structurally enforces +00:00, never Z.
    ts.to_rfc3339_opts(chrono::SecondsFormat::Secs, false)
}

/// How long any connection to this store waits on a held lock before giving up.
///
/// WAL admits one writer and many readers, but a checkpoint or a commit still
/// holds the lock for a moment. One number for every connection: a reader that
/// waited less than the writer holds would report a missing row rather than a
/// busy database.
const BUSY_TIMEOUT_MS: i32 = 5000;

/// Open (or create) the SQLite database file with the production pragmas set,
/// and no migrations run.
///
/// The caller runs the migrations it needs and wraps the connection in a [`Db`].
pub fn open_connection(path: &Path) -> Connection {
    let conn = Connection::open(path).expect("failed to open database");

    // WAL mode: better concurrency, crash safety.
    conn.pragma_update(None, "journal_mode", "WAL")
        .expect("failed to set WAL mode");
    // Enforce foreign key constraints (SQLite has them off by default).
    conn.pragma_update(None, "foreign_keys", "ON")
        .expect("failed to enable foreign keys");
    // Busy timeout: wait if the DB is locked (WAL writer contention).
    conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)
        .expect("failed to set busy timeout");

    conn
}

/// Open an existing database read-only, for a reader out of process while the
/// server holds the store.
///
/// Never creates and never migrates: `SQLITE_OPEN_READ_ONLY` without
/// `SQLITE_OPEN_CREATE` fails on a missing file rather than minting an empty
/// one, and `query_only` makes the read-only-ness a property of the connection
/// as well as of the flags, so a statement that would write is refused by
/// sqlite instead of by review.
///
/// Returns the sqlite error rather than panicking: the caller is a command-line
/// tool whose whole job is to say which of "wrong path", "not a brenn store"
/// and "nothing published yet" happened.
pub fn open_connection_read_only(path: &Path) -> Result<Connection, rusqlite::Error> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)?;
    conn.pragma_update(None, "query_only", true)?;
    Ok(conn)
}

/// Open an existing database read-write and hold it exclusively, for a writer
/// out of process that must not run while any other connection, the server's
/// included, has the store open.
///
/// Never creates and never migrates: without `SQLITE_OPEN_CREATE` a missing
/// file is an error rather than a fresh empty store. Sets `foreign_keys` and the
/// shared busy timeout; the journal mode is the file's own (the server sets
/// WAL).
///
/// The lock is taken here, under the busy timeout, and held until the
/// connection is dropped. Every open WAL connection holds a shared lock on the
/// file, so while the server runs this returns `SQLITE_BUSY` after the timeout.
/// That refusal is the point: a server transaction that reads before it writes
/// does not wait on another process's write lock, it fails at once, so no
/// writer may run beside the server.
///
/// Returns the sqlite error rather than panicking, for the command-line tool
/// that reports it.
pub fn open_connection_existing(path: &Path) -> Result<Connection, rusqlite::Error> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)?;
    conn.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
    conn.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))?;
    Ok(conn)
}

/// Open an in-memory database with the same pragmas and no migrations run.
pub fn open_connection_memory() -> Connection {
    let conn = Connection::open_in_memory().expect("failed to open in-memory database");

    conn.pragma_update(None, "foreign_keys", "ON")
        .expect("failed to enable foreign keys");

    conn
}

/// Wrap a connection in the app-wide mutex-guarded handle.
pub fn into_db(conn: Connection) -> Db {
    Arc::new(Mutex::new(conn))
}

/// Run every migration this crate owns: the base tables and the
/// push-subscription table. Idempotent.
///
/// This is the whole set a caller needs before calling anything in this crate.
pub fn run_migrations(conn: &Connection) {
    run_base_migrations(conn);
    push_subscriptions::run_push_subscription_migrations(conn);
    // Device positions are retained on the bus, not in a table; a database
    // that carried the table loses it here, its index with it.
    conn.execute_batch("DROP TABLE IF EXISTS device_locations;")
        .expect("drop device_locations");
}

/// Open an in-memory database carrying this crate's tables only.
#[cfg(test)]
pub(crate) fn init_db_memory() -> Db {
    let conn = open_connection_memory();
    run_migrations(&conn);
    into_db(conn)
}

/// Run base (non-messaging) schema migrations. Idempotent — uses IF NOT EXISTS on all DDL.
///
/// Creates users, sessions, invite_codes, conversations, messages, and all other
/// core tables. Does NOT create messaging tables. Used by test helpers that need
/// the base schema without the messaging schema (e.g., migration tests that set
/// up a legacy messaging schema by hand).
pub fn run_base_migrations(conn: &Connection) {
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY,
            username TEXT NOT NULL UNIQUE,
            password_hash TEXT NOT NULL,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id),
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL,
            csrf_token TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS invite_codes (
            code TEXT PRIMARY KEY,
            created_at TEXT NOT NULL,
            used_by INTEGER REFERENCES users(id),
            used_at TEXT
        );

        CREATE TABLE IF NOT EXISTS conversations (
            id INTEGER PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id),
            cc_session_id TEXT,
            title TEXT,
            model TEXT,
            cwd TEXT,
            status TEXT NOT NULL DEFAULT 'active',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            total_cost_usd REAL,
            app_slug TEXT NOT NULL DEFAULT '',
            shared INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY,
            conversation_id INTEGER NOT NULL REFERENCES conversations(id),
            seq INTEGER NOT NULL,
            direction TEXT NOT NULL,
            msg_type TEXT NOT NULL,
            cc_uuid TEXT,
            parent_tool_use_id TEXT,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            sender_user_id INTEGER REFERENCES users(id),
            sender_tz TEXT,
            UNIQUE(conversation_id, seq)
        );

        CREATE INDEX IF NOT EXISTS idx_conversations_user_id ON conversations(user_id);
        CREATE INDEX IF NOT EXISTS idx_conversations_cc_session_id ON conversations(cc_session_id);
        CREATE INDEX IF NOT EXISTS idx_conversations_app_slug ON conversations(app_slug);
        CREATE INDEX IF NOT EXISTS idx_conversations_app_shared ON conversations(app_slug, shared);
        -- idx_messages_conversation_id covers (conversation_id, rowid) implicitly via
        -- SQLite's rowid alias for INTEGER PRIMARY KEY. It handles both the conversation
        -- filter and ORDER BY id DESC without a sort step, so idx_messages_conv_id
        -- (conversation_id, id) is structurally redundant. Dropped below.
        CREATE INDEX IF NOT EXISTS idx_messages_conversation_id ON messages(conversation_id);
        -- Composite index for bounded history replay queries (seam detection,
        -- replayable message counting, artifact cache, simplified pagination).
        CREATE INDEX IF NOT EXISTS idx_messages_conv_type_seq ON messages(conversation_id, msg_type, seq);

        CREATE TABLE IF NOT EXISTS message_attachments (
            upload_id TEXT PRIMARY KEY,
            message_id INTEGER NOT NULL REFERENCES messages(id),
            filename TEXT NOT NULL,
            media_type TEXT NOT NULL,
            size INTEGER NOT NULL,
            disk_filename TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_message_attachments_message_id
            ON message_attachments(message_id);

        CREATE TABLE IF NOT EXISTS app_models (
            app_slug TEXT PRIMARY KEY,
            models_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS approval_rules (
            id INTEGER PRIMARY KEY,
            app_slug TEXT NOT NULL,
            conversation_id INTEGER REFERENCES conversations(id),
            tool_name TEXT NOT NULL,
            pattern TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_approval_rules_app
            ON approval_rules(app_slug) WHERE conversation_id IS NULL;
        CREATE INDEX IF NOT EXISTS idx_approval_rules_conversation
            ON approval_rules(conversation_id) WHERE conversation_id IS NOT NULL;

        CREATE TABLE IF NOT EXISTS pending_tool_requests (
            request_id TEXT PRIMARY KEY,
            conversation_id INTEGER NOT NULL REFERENCES conversations(id),
            tool_name TEXT NOT NULL,
            tool_input TEXT NOT NULL,
            extra TEXT,
            status TEXT NOT NULL DEFAULT 'pending'
                CHECK(status IN ('pending', 'completed', 'denied')),
            result TEXT,
            delivered_to_cc INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            resolved_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_pending_tool_requests_conversation
            ON pending_tool_requests(conversation_id, status);

        -- Max context-window size keyed by model slug (including suffix).
        -- Seeded from result.modelUsage.contextWindow on each turn completion.
        -- Used at session start to supply an initial max_tokens before the
        -- first result frame arrives.
        CREATE TABLE IF NOT EXISTS model_window_cache (
            model_slug  TEXT PRIMARY KEY,
            max_tokens  INTEGER NOT NULL,
            cc_version  TEXT,
            updated_at  TEXT NOT NULL
        );

        -- Per-turn cost samples for the 24-hour rolling-window aggregate.
        -- Pruned eagerly on every turn completion (rows older than 24h deleted).
        -- `created_at` is Unix epoch seconds (INTEGER) for fast integer comparison.
        CREATE TABLE IF NOT EXISTS cost_samples (
            id              INTEGER PRIMARY KEY,
            conversation_id INTEGER NOT NULL REFERENCES conversations(id),
            turn_cost_usd   REAL NOT NULL,
            created_at      INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_cost_samples_created
            ON cost_samples(created_at);

        -- One row per CC init frame observed: the conversation's CC process
        -- reported `cc_session_id` while running under `profile`. The state
        -- holds until the conversation's next row (by observed_at_ms, id).
        -- `profile` NULL: the app declares no claude_profiles.
        -- `observed_at_ms` is Unix epoch milliseconds, UTC.
        -- `origin`: 'live' written by the server, 'log' by the log backfill.
        CREATE TABLE IF NOT EXISTS cc_profile_events (
            id              INTEGER PRIMARY KEY,
            conversation_id INTEGER NOT NULL REFERENCES conversations(id),
            cc_session_id   TEXT    NOT NULL,
            profile         TEXT,
            observed_at_ms  INTEGER NOT NULL,
            origin          TEXT    NOT NULL CHECK (origin IN ('live', 'log'))
        );
        CREATE INDEX IF NOT EXISTS idx_cc_profile_events_conv
            ON cc_profile_events(conversation_id, observed_at_ms, id);

        -- Persistent per-browser-profile device records.
        -- `token` is a 64-char hex CSPRNG value (32 bytes), globally unique.
        -- `guessed_slug` is computed once at creation from UA + platform; globally unique.
        CREATE TABLE IF NOT EXISTS devices (
            id              INTEGER PRIMARY KEY,
            token           TEXT NOT NULL UNIQUE,
            guessed_slug    TEXT NOT NULL,
            platform        TEXT,
            user_agent      TEXT,
            screen_width    INTEGER,
            screen_height   INTEGER,
            last_seen_at    TEXT NOT NULL,
            created_at      TEXT NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_devices_guessed_slug
            ON devices(guessed_slug);

        -- Many:many join between devices and users.
        -- `assigned_slug` is the LLM-assigned per-user human-friendly name.
        -- `slug_prompted_at` is the per-(user,device) rate-limit cursor for
        --   the unassigned-slug nudge.
        CREATE TABLE IF NOT EXISTS device_users (
            device_id        INTEGER NOT NULL REFERENCES devices(id),
            user_id          INTEGER NOT NULL REFERENCES users(id),
            assigned_slug    TEXT,
            first_seen_at    TEXT NOT NULL,
            last_seen_at     TEXT NOT NULL,
            slug_prompted_at TEXT,
            PRIMARY KEY (device_id, user_id)
        );
        CREATE INDEX IF NOT EXISTS idx_device_users_user
            ON device_users(user_id);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_device_users_user_slug
            ON device_users(user_id, assigned_slug)
            WHERE assigned_slug IS NOT NULL;
        -- Serves the current-user correlated subquery (MAX(last_seen_at)
        -- WHERE device_id = ?) that the push-target query runs. Without it
        -- that query scans all device_users rows for a device, O(N) per
        -- outer row.
        CREATE INDEX IF NOT EXISTS idx_device_users_device_last_seen
            ON device_users(device_id, last_seen_at DESC);
        ",
    )
    .expect("failed to run database migrations");

    // Drop the redundant composite index added before the rowid-alias equivalence was
    // recognized. idx_messages_conversation_id already covers (conversation_id, rowid)
    // via SQLite's INTEGER PRIMARY KEY rowid alias, so idx_messages_conv_id is dead weight.
    // IF EXISTS makes this idempotent — new DBs never had it; existing DBs drop it once.
    conn.execute_batch("DROP INDEX IF EXISTS idx_messages_conv_id;")
        .expect("drop idx_messages_conv_id");

    // Migrate cost_samples.created_at from TEXT to INTEGER if needed.
    //
    // This table was introduced with `created_at TEXT`; cycle 23 changed it to INTEGER.
    // `CREATE TABLE IF NOT EXISTS` is a no-op on existing databases — the column type on
    // disk stays TEXT. Fix: detect the old column type and rebuild the table.
    //
    // cost_samples holds only ephemeral 24-hour rolling-window data. Dropping the old
    // rows on upgrade is acceptable; losing at most 24h of cost history does not affect
    // correctness (the 24h aggregate starts fresh and self-heals within one day).
    if column_has_type(conn, "cost_samples", "created_at", "TEXT") {
        conn.execute_batch(
            "DROP TABLE IF EXISTS cost_samples;
             CREATE TABLE cost_samples (
                 id              INTEGER PRIMARY KEY,
                 conversation_id INTEGER NOT NULL REFERENCES conversations(id),
                 turn_cost_usd   REAL NOT NULL,
                 created_at      INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_cost_samples_created
                 ON cost_samples(created_at);",
        )
        .expect("migrate cost_samples.created_at TEXT→INTEGER");
    }

    // Add sender_device_id column to messages if not present.
    add_column_if_missing(
        conn,
        "messages",
        "sender_device_id",
        "INTEGER REFERENCES devices(id)",
    );

    // Add unenrolled_at column to devices if not present.
    // NULL means enrolled; a non-NULL ms-epoch integer records when the device
    // was unenrolled. Added as a nullable column so no backfill is needed —
    // all existing rows are implicitly enrolled (NULL).
    add_column_if_missing(conn, "devices", "unenrolled_at", "INTEGER");

    // Add timezone-override columns to device_users if not present.
    // `tz_override` is a nullable IANA zone name; NULL means no override (use browser TZ).
    // `tz_override_expires_at` is a nullable Unix epoch seconds value; NULL means no expiry.
    // Both default NULL — no backfill needed; existing rows have no override.
    add_column_if_missing(conn, "device_users", "tz_override", "TEXT");
    add_column_if_missing(conn, "device_users", "tz_override_expires_at", "INTEGER");
    // Device zones travel with each location fix on the bus; a database that
    // carried a per-pair `browser_tz` column loses it here.
    drop_column_if_present(conn, "device_users", "browser_tz");

    // Add the epoch column to conversations if not present: the conversation
    // epoch a singleton successor was minted under. NULL for every row created
    // any other way — born before any epoch. No backfill needed.
    add_column_if_missing(conn, "conversations", "epoch", "TEXT");

    // The CC session that has the conversation's context facts in its context.
    // NULL when none is known to, which is right for every existing row.
    add_column_if_missing(conn, "conversations", "facts_session_id", "TEXT");

    // The list that session was given: `brenn` for a list that Brenn keeps, else
    // the path the agent knows it by and the file on the host. NULL when unknown.
    add_column_if_missing(conn, "conversations", "facts_list", "TEXT");

    // 1 while the stored CC session started with nothing and has not been given
    // the context facts and the end of the chat. Unknown for existing rows,
    // whose sessions are taken to have history.
    add_column_if_missing(
        conn,
        "conversations",
        "session_unbriefed",
        "INTEGER NOT NULL DEFAULT 0",
    );

    // Add the secret flag to message_attachments if not present: 1 when the
    // upload was delivered to the agent's secrets directory and has no
    // retrieval route. Every pre-existing row is a normal attachment.
    add_column_if_missing(
        conn,
        "message_attachments",
        "secret",
        "INTEGER NOT NULL DEFAULT 0",
    );

    // NULL for the primary agent's cards and for every row written before the
    // column existed, so no backfill is needed.
    add_column_if_missing(conn, "pending_tool_requests", "subagent", "TEXT");

    // Active-devices view: the safe default for any query that should exclude
    // unenrolled devices. SQLite views are syntactic rewrites; the query planner
    // inlines `WHERE unenrolled_at IS NULL` at compile time, so there is no
    // runtime overhead relative to querying `devices` directly with the predicate.
    //
    // Rule: use `active_devices` for all read paths (listing, slug resolution,
    // visibility sets). Use `devices` directly only for admin/audit operations:
    // unenroll_device, assign_guessed_slug_in_tx, find_device_by_token, and
    // load_device / load_device_user (which are gated by auth middleware).
    conn.execute_batch(
        "CREATE VIEW IF NOT EXISTS active_devices AS \
         SELECT id, token, guessed_slug, platform, user_agent, \
                screen_width, screen_height, last_seen_at, created_at \
         FROM devices \
         WHERE unenrolled_at IS NULL;",
    )
    .expect("create active_devices view");
}

/// Whether a table named `table` exists. Returns an error rather than
/// panicking, so callers may run it on a file not yet confirmed to be a store.
pub fn table_exists(conn: &Connection, table: &str) -> Result<bool, rusqlite::Error> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [table],
        |r| r.get(0),
    )
}

/// Check whether a column exists in a table (via PRAGMA table_info).
pub fn column_exists(conn: &Connection, table: &str, column: &str) -> bool {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .expect("prepare PRAGMA table_info");
    stmt.query_map([], |row| row.get::<_, String>(1))
        .expect("query table_info")
        .any(|r| r.expect("read column name") == column)
}

/// Check whether a column in a table has the specified declared type (case-insensitive).
/// Returns false if the table or column does not exist.
fn column_has_type(conn: &Connection, table: &str, column: &str, col_type: &str) -> bool {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .expect("prepare PRAGMA table_info");
    stmt.query_map([], |row| {
        Ok((row.get::<_, String>(1)?, row.get::<_, String>(2)?))
    })
    .expect("query table_info")
    .any(|r| {
        let (name, ty) = r.expect("read column info");
        name == column && ty.eq_ignore_ascii_case(col_type)
    })
}

/// Add a column to a table if it does not already exist.
/// `col_def` is the column name + type + constraints (everything after the column name).
fn add_column_if_missing(conn: &Connection, table: &str, column: &str, col_def: &str) {
    if !column_exists(conn, table, column) {
        conn.execute_batch(&format!(
            "ALTER TABLE {table} ADD COLUMN {column} {col_def}"
        ))
        .unwrap_or_else(|e| panic!("add_column_if_missing {table}.{column}: {e}"));
    }
}

/// Drop a column from a table if it exists. The column must carry no index,
/// view or trigger: SQLite refuses the drop otherwise, and that panics here.
pub fn drop_column_if_present(conn: &Connection, table: &str, column: &str) {
    if column_exists(conn, table, column) {
        conn.execute_batch(&format!("ALTER TABLE {table} DROP COLUMN {column}"))
            .unwrap_or_else(|e| panic!("drop_column_if_present {table}.{column}: {e}"));
    }
}

/// Save the available model list for an app (upsert).
pub fn save_app_models(conn: &Connection, app_slug: &str, models: &[brenn_ws_types::ModelInfo]) {
    let json = serde_json::to_string(models).expect("serialize models");
    let now = format_ts_for_db(chrono::Utc::now());
    conn.execute(
        "INSERT INTO app_models (app_slug, models_json, updated_at) VALUES (?1, ?2, ?3)
         ON CONFLICT(app_slug) DO UPDATE SET models_json = ?2, updated_at = ?3",
        rusqlite::params![app_slug, json, now],
    )
    .expect("save_app_models");
}

/// Load the available model list for an app. Returns empty vec if none stored.
pub fn load_app_models(conn: &Connection, app_slug: &str) -> Vec<brenn_ws_types::ModelInfo> {
    conn.query_row(
        "SELECT models_json FROM app_models WHERE app_slug = ?1",
        rusqlite::params![app_slug],
        |row| {
            let json: String = row.get(0)?;
            Ok(serde_json::from_str(&json).unwrap_or_default())
        },
    )
    .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Approval rules
// ---------------------------------------------------------------------------

/// Insert a new approval rule. Returns the new row id.
///
/// `conversation_id` is `None` for app-wide (permanent) rules,
/// `Some(id)` for conversation-scoped rules.
pub fn insert_approval_rule(
    conn: &Connection,
    app_slug: &str,
    conversation_id: Option<i64>,
    tool_name: &str,
    pattern: &str,
) -> i64 {
    let now = format_ts_for_db(chrono::Utc::now());
    conn.execute(
        "INSERT INTO approval_rules (app_slug, conversation_id, tool_name, pattern, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        rusqlite::params![app_slug, conversation_id, tool_name, pattern, now],
    )
    .expect("insert_approval_rule");
    conn.last_insert_rowid()
}

/// Load approval rules for a bridge: app-wide rules (conversation_id IS NULL)
/// plus conversation-specific rules for the given conversation.
pub fn load_approval_rules(
    conn: &Connection,
    app_slug: &str,
    conversation_id: i64,
) -> Vec<brenn_approval_rules::ApprovalRuleRow> {
    let mut stmt = conn
        .prepare(
            "SELECT id, app_slug, conversation_id, tool_name, pattern
             FROM approval_rules
             WHERE app_slug = ?1 AND (conversation_id IS NULL OR conversation_id = ?2)
             ORDER BY id",
        )
        .expect("prepare load_approval_rules");
    let rows = stmt
        .query_map(rusqlite::params![app_slug, conversation_id], |row| {
            Ok(brenn_approval_rules::ApprovalRuleRow {
                id: row.get(0)?,
                app_slug: row.get(1)?,
                conversation_id: row.get(2)?,
                tool_name: row.get(3)?,
                pattern: row.get(4)?,
            })
        })
        .expect("query load_approval_rules");
    rows.map(|r| r.expect("read approval_rules row")).collect()
}

/// Delete an approval rule by id.
pub fn delete_approval_rule(conn: &Connection, id: i64) {
    conn.execute(
        "DELETE FROM approval_rules WHERE id = ?1",
        rusqlite::params![id],
    )
    .expect("delete_approval_rule");
}

/// Load all cached model lists, keyed by app slug.
pub fn load_all_app_models(
    conn: &Connection,
) -> std::collections::HashMap<String, Vec<brenn_ws_types::ModelInfo>> {
    let mut stmt = conn
        .prepare("SELECT app_slug, models_json FROM app_models")
        .expect("prepare load_all_app_models");
    let rows = stmt
        .query_map([], |row| {
            let slug: String = row.get(0)?;
            let json: String = row.get(1)?;
            let models: Vec<brenn_ws_types::ModelInfo> =
                serde_json::from_str(&json).unwrap_or_default();
            Ok((slug, models))
        })
        .expect("query load_all_app_models");
    rows.filter_map(|r| r.ok()).collect()
}

// ---------------------------------------------------------------------------
// Pending tool requests (async interactive tools)
// ---------------------------------------------------------------------------

/// A pending interactive tool request stored in the database.
#[derive(Debug, Clone)]
pub struct PendingToolRequest {
    pub request_id: String,
    pub conversation_id: i64,
    pub tool_name: String,
    pub tool_input: String,
    pub extra: Option<String>,
    pub status: String,
    pub result: Option<String>,
    pub delivered_to_cc: bool,
    pub created_at: String,
    pub resolved_at: Option<String>,
    /// Serialized label of the subagent whose tool call raised the card;
    /// `None` for the primary agent.
    pub subagent: Option<String>,
}

/// Insert a new pending tool request. Panics on DB errors (fail-fast).
/// `subagent` is the serialized label of the subagent whose tool call raised
/// the card, `None` for the primary agent.
pub fn insert_pending_tool_request(
    conn: &Connection,
    request_id: &str,
    conversation_id: i64,
    tool_name: &str,
    tool_input: &str,
    extra: Option<&str>,
    subagent: Option<&str>,
) {
    let now = format_ts_for_db(chrono::Utc::now());
    conn.execute(
        "INSERT INTO pending_tool_requests \
         (request_id, conversation_id, tool_name, tool_input, extra, created_at, subagent) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        rusqlite::params![
            request_id,
            conversation_id,
            tool_name,
            tool_input,
            extra,
            now,
            subagent
        ],
    )
    .expect("insert_pending_tool_request");
}

/// Atomically resolve a pending request. Returns true if a row was updated
/// (status was 'pending'), false if already resolved (race guard). `None` for
/// `result` claims the request for an action that is still to run.
pub fn resolve_pending_tool_request(
    conn: &Connection,
    request_id: &str,
    new_status: &str,
    result: Option<&str>,
) -> bool {
    let now = format_ts_for_db(chrono::Utc::now());
    let rows = conn
        .execute(
            "UPDATE pending_tool_requests \
             SET status = ?1, result = ?2, resolved_at = ?3 \
             WHERE request_id = ?4 AND status = 'pending'",
            rusqlite::params![new_status, result, now, request_id],
        )
        .expect("resolve_pending_tool_request");
    rows > 0
}

/// Store the result and status of a request that was claimed without a result
/// via `resolve_pending_tool_request`.
pub fn update_pending_tool_result(
    conn: &Connection,
    request_id: &str,
    new_status: &str,
    result: &str,
) {
    conn.execute(
        "UPDATE pending_tool_requests SET status = ?1, result = ?2 WHERE request_id = ?3",
        rusqlite::params![new_status, result, request_id],
    )
    .expect("update_pending_tool_result");
}

/// Load a single pending tool request by request_id. Returns None if not found.
/// Panics on unexpected DB errors (fail-fast).
pub fn get_pending_tool_request(conn: &Connection, request_id: &str) -> Option<PendingToolRequest> {
    match conn.query_row(
        "SELECT request_id, conversation_id, tool_name, tool_input, \
         extra, status, result, delivered_to_cc, created_at, resolved_at, subagent \
         FROM pending_tool_requests WHERE request_id = ?1",
        rusqlite::params![request_id],
        |row| Ok(row_to_pending_tool_request(row)),
    ) {
        Ok(row) => Some(row),
        Err(rusqlite::Error::QueryReturnedNoRows) => None,
        Err(e) => panic!("get_pending_tool_request: {e}"),
    }
}

/// Load all pending tool requests for a conversation (status = 'pending'),
/// ordered by creation time.
pub fn get_pending_tool_requests_for_conversation(
    conn: &Connection,
    conversation_id: i64,
) -> Vec<PendingToolRequest> {
    let mut stmt = conn
        .prepare(
            "SELECT request_id, conversation_id, tool_name, tool_input, \
             extra, status, result, delivered_to_cc, created_at, resolved_at, subagent \
             FROM pending_tool_requests \
             WHERE conversation_id = ?1 AND status = 'pending' \
             ORDER BY created_at",
        )
        .expect("prepare get_pending_tool_requests_for_conversation");
    stmt.query_map(rusqlite::params![conversation_id], |row| {
        Ok(row_to_pending_tool_request(row))
    })
    .expect("query pending_tool_requests")
    .map(|r| r.expect("read pending_tool_request row"))
    .collect()
}

/// Answer every claimed request that has no result, and return how many there
/// were. Only for server start: no action runs then, so those that claimed
/// these requests ended with an earlier server process.
pub fn answer_interrupted_tool_requests(conn: &Connection) -> usize {
    let mut stmt = conn
        .prepare(
            "SELECT request_id, status FROM pending_tool_requests \
             WHERE status IN ('completed', 'denied') AND result IS NULL",
        )
        .expect("prepare answer_interrupted_tool_requests");
    let interrupted: Vec<(String, String)> = stmt
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("query interrupted tool requests")
        .map(|row| row.expect("read interrupted tool request row"))
        .collect();
    for (request_id, status) in &interrupted {
        let result = if status == "denied" {
            serde_json::json!({
                "request_id": request_id,
                "status": "denied",
                "reason": "not recorded: Brenn stopped as the user answered",
            })
        } else {
            serde_json::json!({
                "request_id": request_id,
                "status": "error",
                "error": "The user approved this, but Brenn stopped while it was carried out. \
                          The outcome is unknown: check what was done before you try again.",
            })
        };
        update_pending_tool_result(conn, request_id, status, &result.to_string());
    }
    interrupted.len()
}

/// Load completed/denied requests that haven't been delivered to CC yet. One
/// without a `result` is claimed by an action that is still running.
pub fn get_undelivered_results(conn: &Connection, conversation_id: i64) -> Vec<PendingToolRequest> {
    let mut stmt = conn
        .prepare(
            "SELECT request_id, conversation_id, tool_name, tool_input, \
             extra, status, result, delivered_to_cc, created_at, resolved_at, subagent \
             FROM pending_tool_requests \
             WHERE conversation_id = ?1 AND status IN ('completed', 'denied') \
             AND delivered_to_cc = 0 \
             ORDER BY created_at",
        )
        .expect("prepare get_undelivered_results");
    stmt.query_map(rusqlite::params![conversation_id], |row| {
        Ok(row_to_pending_tool_request(row))
    })
    .expect("query undelivered results")
    .map(|r| r.expect("read undelivered result row"))
    .collect()
}

/// Mark a request as delivered to CC.
pub fn mark_delivered_to_cc(conn: &Connection, request_id: &str) {
    conn.execute(
        "UPDATE pending_tool_requests SET delivered_to_cc = 1 WHERE request_id = ?1",
        rusqlite::params![request_id],
    )
    .expect("mark_delivered_to_cc");
}

fn row_to_pending_tool_request(row: &rusqlite::Row) -> PendingToolRequest {
    PendingToolRequest {
        request_id: row.get(0).expect("request_id"),
        conversation_id: row.get(1).expect("conversation_id"),
        tool_name: row.get(2).expect("tool_name"),
        tool_input: row.get(3).expect("tool_input"),
        extra: row.get(4).expect("extra"),
        status: row.get(5).expect("status"),
        result: row.get(6).expect("result"),
        delivered_to_cc: row.get::<_, i64>(7).expect("delivered_to_cc") != 0,
        created_at: row.get(8).expect("created_at"),
        resolved_at: row.get(9).expect("resolved_at"),
        subagent: row.get(10).expect("subagent"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrations_drop_the_location_table_and_the_browser_zone_column() {
        let conn = open_connection_memory();
        run_migrations(&conn);
        // A database written by a build that kept positions in a table and
        // the browser's zone on the pair.
        conn.execute_batch(
            "CREATE TABLE device_locations (
                 device_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
                 latitude REAL NOT NULL, longitude REAL NOT NULL,
                 accuracy_m REAL NOT NULL, reported_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (device_id, user_id));
             CREATE INDEX idx_device_locations_user ON device_locations(user_id);
             ALTER TABLE device_users ADD COLUMN browser_tz TEXT;",
        )
        .unwrap();
        assert!(table_exists(&conn, "device_locations").unwrap());
        assert!(column_exists(&conn, "device_users", "browser_tz"));

        run_migrations(&conn);
        assert!(!table_exists(&conn, "device_locations").unwrap());
        assert!(!column_exists(&conn, "device_users", "browser_tz"));
        let index: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'idx_device_locations_user'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(index, 0);

        // Idempotent on a database that no longer has either.
        run_migrations(&conn);
        assert!(!table_exists(&conn, "device_locations").unwrap());
        assert!(column_exists(&conn, "device_users", "tz_override"));
    }

    #[test]
    fn migrations_create_cc_profile_events_idempotently() {
        let conn = open_connection_memory();
        run_migrations(&conn);
        run_migrations(&conn);
        assert!(table_exists(&conn, "cc_profile_events").unwrap());
        let uid = auth::user::create_user(&conn, "alice", "$argon2id$fake");
        let conv = conversation::create_conversation(&conn, uid, "demo", false);
        conn.execute(
            "INSERT INTO cc_profile_events
                 (conversation_id, cc_session_id, profile, observed_at_ms, origin)
             VALUES (?1, 's', 'alpha', 1, 'live'), (?1, 's', 'alpha', 2, 'log')",
            [conv],
        )
        .unwrap();
        let err = conn
            .execute(
                "INSERT INTO cc_profile_events
                     (conversation_id, cc_session_id, profile, observed_at_ms, origin)
                 VALUES (?1, 's', 'alpha', 3, 'other')",
                [conv],
            )
            .unwrap_err();
        assert!(err.to_string().contains("CHECK"), "{err}");
    }

    #[test]
    fn open_connection_existing_refuses_a_missing_path_and_creates_nothing() {
        let path =
            std::env::temp_dir().join(format!("brenn-db-missing-{}.db", uuid::Uuid::new_v4()));
        assert!(open_connection_existing(&path).is_err());
        assert!(!path.exists());
    }

    #[test]
    fn open_connection_existing_opens_a_store_read_write_with_foreign_keys() {
        let path =
            std::env::temp_dir().join(format!("brenn-db-existing-{}.db", uuid::Uuid::new_v4()));
        {
            let conn = open_connection(&path);
            run_migrations(&conn);
        }
        let conn = open_connection_existing(&path).unwrap();
        let fk: i64 = conn
            .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fk, 1);
        // A row naming no conversation is refused by the foreign key.
        let err = conn
            .execute(
                "INSERT INTO cc_profile_events
                     (conversation_id, cc_session_id, profile, observed_at_ms, origin)
                 VALUES (999, 's', NULL, 1, 'log')",
                [],
            )
            .unwrap_err();
        assert!(err.to_string().contains("FOREIGN KEY"), "{err}");
        drop(conn);
        remove_store(&path);
    }

    /// A database whose `pending_tool_requests` predates the `subagent` column
    /// gains it on migration; its old rows read back unlabelled and new rows
    /// store the label.
    #[test]
    fn migration_adds_the_subagent_column_to_pending_tool_requests() {
        let conn = open_connection_memory();
        conn.execute_batch(
            "CREATE TABLE pending_tool_requests (
                request_id TEXT PRIMARY KEY,
                conversation_id INTEGER NOT NULL,
                tool_name TEXT NOT NULL,
                tool_input TEXT NOT NULL,
                extra TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                result TEXT,
                delivered_to_cc INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                resolved_at TEXT
            );
            INSERT INTO pending_tool_requests
                (request_id, conversation_id, tool_name, tool_input, created_at)
                VALUES ('req-old', 1, 'T', '{}', 'now');",
        )
        .unwrap();
        assert!(!column_exists(&conn, "pending_tool_requests", "subagent"));

        run_migrations(&conn);

        assert!(column_exists(&conn, "pending_tool_requests", "subagent"));
        let old = get_pending_tool_request(&conn, "req-old").unwrap();
        assert_eq!(old.subagent, None);
        insert_pending_tool_request(&conn, "req-new", 1, "T", "{}", None, Some("{\"x\":1}"));
        let new = get_pending_tool_request(&conn, "req-new").unwrap();
        assert_eq!(new.subagent.as_deref(), Some("{\"x\":1}"));
    }

    #[test]
    fn open_connection_existing_is_refused_while_another_connection_holds_the_store() {
        let path = std::env::temp_dir().join(format!("brenn-db-held-{}.db", uuid::Uuid::new_v4()));
        let server = open_connection(&path);
        run_migrations(&server);

        // An idle WAL connection still holds its shared lock on the file.
        let err = open_connection_existing(&path).unwrap_err();
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy),
            "{err}"
        );
        // The refused open left the holder free to write.
        server
            .execute(
                "INSERT INTO users (username, password_hash, created_at) VALUES ('alice', 'x', 'now')",
                [],
            )
            .unwrap();
        drop(server);

        // With the holder gone the exclusive open succeeds, and keeps others out.
        let holder = open_connection_existing(&path).unwrap();
        let other = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        other.pragma_update(None, "busy_timeout", 0).unwrap();
        let err = other
            .query_row("SELECT count(*) FROM users", [], |r| r.get::<_, i64>(0))
            .unwrap_err();
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy),
            "{err}"
        );
        drop(other);
        drop(holder);
        remove_store(&path);
    }

    fn remove_store(path: &Path) {
        for suffix in ["", "-wal", "-shm"] {
            let mut p = path.as_os_str().to_owned();
            p.push(suffix);
            if Path::new(&p).exists() {
                std::fs::remove_file(&p).unwrap();
            }
        }
    }

    #[test]
    fn format_ts_for_db_never_emits_z() {
        use chrono::TimeZone;
        let ts = chrono::Utc.with_ymd_and_hms(2026, 1, 15, 12, 0, 0).unwrap();
        let s = format_ts_for_db(ts);
        assert!(
            !s.ends_with('Z'),
            "format_ts_for_db must never emit Z-form; got: {s}"
        );
        assert!(
            s.ends_with("+00:00"),
            "format_ts_for_db must end with +00:00; got: {s}"
        );
    }

    #[test]
    fn approval_rules_crud() {
        let db = init_db_memory();
        let conn = db.blocking_lock();

        // Insert a conversation row first (FK target).
        conn.execute(
            "INSERT INTO users (id, username, password_hash, created_at) VALUES (1, 'test', 'hash', '2024-01-01')",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO conversations (id, user_id, status, created_at, updated_at) VALUES (1, 1, 'active', '2024-01-01', '2024-01-01')",
            [],
        ).unwrap();

        // Insert app-wide rule.
        let id1 = insert_approval_rule(&conn, "pfin", None, "Bash", "git status\\b.*");
        assert!(id1 > 0);

        // Insert conversation-scoped rule.
        let id2 = insert_approval_rule(&conn, "pfin", Some(1), "Bash", "cargo test\\b.*");
        assert!(id2 > id1);

        // Load rules for this conversation — should get both.
        let rules = load_approval_rules(&conn, "pfin", 1);
        assert_eq!(rules.len(), 2);
        assert!(rules[0].conversation_id.is_none());
        assert_eq!(rules[1].conversation_id, Some(1));

        // Load rules for a different conversation — should only get the app-wide rule.
        let rules = load_approval_rules(&conn, "pfin", 999);
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0].pattern, "git status\\b.*");

        // Delete.
        delete_approval_rule(&conn, id2);
        let rules = load_approval_rules(&conn, "pfin", 1);
        assert_eq!(rules.len(), 1);
    }

    /// Verify that run_migrations correctly rebuilds cost_samples when the
    /// existing table has the old `created_at TEXT` column type.
    ///
    /// Simulates the upgrade path on a pre-cycle-23 database: start with a
    /// fresh DB (gets INTEGER), then manually tear the table back to TEXT to
    /// reproduce the old schema, run migrations again, and assert that the
    /// column is restored to INTEGER and insert/sum_since work correctly.
    #[test]
    fn cost_samples_created_at_migration_from_text() {
        use crate::cost_samples;

        let conn = Connection::open_in_memory().expect("open");
        conn.pragma_update(None, "foreign_keys", "ON").expect("fk");

        // First pass: fresh database gets the correct INTEGER column.
        run_migrations(&conn);
        assert!(
            column_has_type(&conn, "cost_samples", "created_at", "INTEGER"),
            "fresh DB: created_at must be INTEGER after first migration"
        );

        // Simulate a pre-cycle-23 upgrade: drop and recreate cost_samples with
        // the old TEXT column and a stale RFC3339 row.
        conn.pragma_update(None, "foreign_keys", "OFF")
            .expect("fk off");
        conn.execute_batch(
            "DROP TABLE IF EXISTS idx_cost_samples_created;
             DROP INDEX IF EXISTS idx_cost_samples_created;
             DROP TABLE IF EXISTS cost_samples;
             CREATE TABLE cost_samples (
                 id              INTEGER PRIMARY KEY,
                 conversation_id INTEGER NOT NULL,
                 turn_cost_usd   REAL NOT NULL,
                 created_at      TEXT NOT NULL
             );
             INSERT INTO cost_samples (conversation_id, turn_cost_usd, created_at)
                 VALUES (1, 0.99, '2026-05-15T03:25:14+00:00');",
        )
        .expect("recreate cost_samples with old TEXT schema");
        conn.pragma_update(None, "foreign_keys", "ON")
            .expect("fk on");

        // Verify we now have the old TEXT column and a stale row.
        assert!(
            column_has_type(&conn, "cost_samples", "created_at", "TEXT"),
            "pre-migration pass 2: created_at should be TEXT"
        );
        let pre_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM cost_samples", [], |r| r.get(0))
            .expect("count");
        assert_eq!(
            pre_count, 1,
            "stale RFC3339 row should exist before migration"
        );

        // Second run_migrations must detect and rebuild the table.
        run_migrations(&conn);

        // Old TEXT column must be gone; INTEGER column must be present.
        assert!(
            !column_has_type(&conn, "cost_samples", "created_at", "TEXT"),
            "post-migration: created_at TEXT column must not exist"
        );
        assert!(
            column_has_type(&conn, "cost_samples", "created_at", "INTEGER"),
            "post-migration: created_at INTEGER column must exist"
        );

        // Old TEXT row was dropped (acceptable for ephemeral 24h data).
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM cost_samples", [], |r| r.get(0))
            .expect("count");
        assert_eq!(count, 0, "old TEXT rows must be dropped during migration");

        // insert and sum_since must work correctly with epoch integers on the rebuilt table.
        // Seed a user + conversation so the FK constraint on cost_samples is satisfied.
        let conv_id = {
            let uid = crate::auth::user::create_user(&conn, "mig-test", "$argon2id$fake");
            crate::conversation::create_conversation(&conn, uid, "mig-test", false)
        };
        let cutoff = chrono::Utc::now() - chrono::Duration::hours(24);
        cost_samples::insert(&conn, conv_id, 0.42);
        let total = cost_samples::sum_since(&conn, cutoff);
        assert!(
            (total - 0.42).abs() < 1e-9,
            "sum_since must return the inserted value after migration; got {total}"
        );
    }

    #[test]
    fn conversation_epoch_column_migrates_onto_an_existing_table() {
        let conn = Connection::open_in_memory().expect("open");
        conn.pragma_update(None, "foreign_keys", "ON").expect("fk");

        // A database from before the column existed: `conversations` without
        // `epoch`, holding one row.
        conn.execute_batch(
            "CREATE TABLE users (
                 id INTEGER PRIMARY KEY,
                 username TEXT NOT NULL UNIQUE,
                 password_hash TEXT NOT NULL,
                 created_at TEXT NOT NULL
             );
             CREATE TABLE conversations (
                 id INTEGER PRIMARY KEY,
                 user_id INTEGER NOT NULL REFERENCES users(id),
                 cc_session_id TEXT,
                 title TEXT,
                 model TEXT,
                 cwd TEXT,
                 status TEXT NOT NULL DEFAULT 'active',
                 created_at TEXT NOT NULL,
                 updated_at TEXT NOT NULL,
                 total_cost_usd REAL,
                 app_slug TEXT NOT NULL DEFAULT '',
                 shared INTEGER NOT NULL DEFAULT 0
             );
             INSERT INTO users (id, username, password_hash, created_at)
                 VALUES (1, 'alice', '$argon2id$fake', '2026-01-01T00:00:00+00:00');
             INSERT INTO conversations (id, user_id, created_at, updated_at, app_slug)
                 VALUES (1, 1, '2026-01-01T00:00:00+00:00',
                         '2026-01-01T00:00:00+00:00', 'pa');",
        )
        .expect("create the pre-epoch schema");
        assert!(!column_exists(&conn, "conversations", "epoch"));

        run_migrations(&conn);

        assert!(column_exists(&conn, "conversations", "epoch"));
        assert_eq!(crate::conversation::get_conversation(&conn, 1).epoch, None);

        // Idempotent on a database that already has the column.
        run_migrations(&conn);
        assert!(column_exists(&conn, "conversations", "epoch"));
    }

    #[test]
    fn pending_tool_request_claim_then_update() {
        let db = init_db_memory();
        let conn = db.blocking_lock();
        conn.execute(
            "INSERT INTO users (id, username, password_hash, created_at) VALUES (1, 'test', 'hash', '2024-01-01')",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO conversations (id, user_id, status, created_at, updated_at) VALUES (1, 1, 'active', '2024-01-01', '2024-01-01')",
            [],
        ).unwrap();

        insert_pending_tool_request(&conn, "req-1", 1, "TestTool", "{}", None, None);

        assert!(resolve_pending_tool_request(
            &conn,
            "req-1",
            "completed",
            None
        ));

        assert!(!resolve_pending_tool_request(
            &conn,
            "req-1",
            "completed",
            Some("{}")
        ));

        update_pending_tool_result(&conn, "req-1", "completed", r#"{"status":"ok"}"#);

        let req = get_pending_tool_request(&conn, "req-1").unwrap();
        assert_eq!(req.status, "completed");
        assert_eq!(req.result.as_deref(), Some(r#"{"status":"ok"}"#));
    }

    #[test]
    fn interrupted_tool_requests_are_answered_once() {
        let db = init_db_memory();
        let conn = db.blocking_lock();
        conn.execute_batch(
            "INSERT INTO users (id, username, password_hash, created_at)
                 VALUES (1, 'test', 'hash', '2024-01-01');
             INSERT INTO conversations (id, user_id, status, created_at, updated_at)
                 VALUES (1, 1, 'active', '2024-01-01', '2024-01-01');",
        )
        .unwrap();
        for id in ["open", "done", "approved", "denied"] {
            insert_pending_tool_request(&conn, id, 1, "T", "{}", None, None);
        }
        resolve_pending_tool_request(&conn, "done", "completed", Some("{\"ok\":1}"));
        resolve_pending_tool_request(&conn, "approved", "completed", None);
        resolve_pending_tool_request(&conn, "denied", "denied", None);

        assert_eq!(answer_interrupted_tool_requests(&conn), 2);
        assert_eq!(answer_interrupted_tool_requests(&conn), 0);
        let row = |id| get_pending_tool_request(&conn, id).unwrap();
        let result = |id| row(id).result.unwrap();
        assert_eq!(row("open").status, "pending");
        assert_eq!(result("done"), "{\"ok\":1}");
        assert!(result("approved").contains("outcome is unknown"));
        assert!(result("approved").contains("\"request_id\":\"approved\""));
        assert_eq!(row("denied").status, "denied");
        assert!(result("denied").contains("\"status\":\"denied\""));
    }

    #[test]
    fn pending_tool_request_denied_status() {
        let db = init_db_memory();
        let conn = db.blocking_lock();
        conn.execute(
            "INSERT INTO users (id, username, password_hash, created_at) VALUES (1, 'test', 'hash', '2024-01-01')",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO conversations (id, user_id, status, created_at, updated_at) VALUES (1, 1, 'active', '2024-01-01', '2024-01-01')",
            [],
        ).unwrap();

        insert_pending_tool_request(&conn, "req-d", 1, "TestTool", "{}", None, None);
        assert!(resolve_pending_tool_request(
            &conn,
            "req-d",
            "denied",
            Some(r#"{"reason":"no"}"#)
        ));

        let req = get_pending_tool_request(&conn, "req-d").unwrap();
        assert_eq!(req.status, "denied");
        assert!(!req.delivered_to_cc);
    }

    #[test]
    fn undelivered_results_only_returns_undelivered() {
        let db = init_db_memory();
        let conn = db.blocking_lock();
        conn.execute(
            "INSERT INTO users (id, username, password_hash, created_at) VALUES (1, 'test', 'hash', '2024-01-01')",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO conversations (id, user_id, status, created_at, updated_at) VALUES (1, 1, 'active', '2024-01-01', '2024-01-01')",
            [],
        ).unwrap();

        // Two requests: one delivered, one not.
        insert_pending_tool_request(&conn, "req-a", 1, "T", "{}", None, None);
        insert_pending_tool_request(&conn, "req-b", 1, "T", "{}", None, None);

        resolve_pending_tool_request(&conn, "req-a", "completed", Some("{}"));
        resolve_pending_tool_request(&conn, "req-b", "completed", Some("{}"));

        mark_delivered_to_cc(&conn, "req-a");

        let undelivered = get_undelivered_results(&conn, 1);
        assert_eq!(undelivered.len(), 1);
        assert_eq!(undelivered[0].request_id, "req-b");
    }

    #[test]
    fn pending_requests_excludes_resolved() {
        let db = init_db_memory();
        let conn = db.blocking_lock();
        conn.execute(
            "INSERT INTO users (id, username, password_hash, created_at) VALUES (1, 'test', 'hash', '2024-01-01')",
            [],
        ).unwrap();
        conn.execute(
            "INSERT INTO conversations (id, user_id, status, created_at, updated_at) VALUES (1, 1, 'active', '2024-01-01', '2024-01-01')",
            [],
        ).unwrap();

        insert_pending_tool_request(&conn, "req-p", 1, "T", "{}", None, None);
        insert_pending_tool_request(&conn, "req-c", 1, "T", "{}", None, None);

        resolve_pending_tool_request(&conn, "req-c", "completed", Some("{}"));

        let pending = get_pending_tool_requests_for_conversation(&conn, 1);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].request_id, "req-p");
    }
}
