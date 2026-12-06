//! Opening the sqlite store from an out-of-process `brenn` subcommand, with
//! the open's failures said in the operator's terms.
//!
//! Neither opener creates a file: the open is the existence check, so asking
//! the filesystem first would only add a window in which the answer changes
//! between the two calls.

use std::path::Path;

use rusqlite::Connection;

/// A reader's connection to the store; it never writes, so it runs while the
/// server holds the database.
pub(crate) fn open_read_only(db: &Path) -> Result<Connection, String> {
    brenn_db::open_connection_read_only(db).map_err(|e| describe(db, &e, " read-only"))
}

/// A writer's connection to an existing store, without migrations, holding it
/// exclusively; refused while the server or any other process has it open.
// TODO(cc-profile-backfill-retire): remove with the backfill, its one caller.
pub(crate) fn open_existing(db: &Path) -> Result<Connection, String> {
    brenn_db::open_connection_existing(db).map_err(|e| describe(db, &e, ""))
}

/// `mode` follows the path in the generic sentence, e.g. `" read-only"`.
fn describe(db: &Path, e: &rusqlite::Error, mode: &str) -> String {
    if cant_open(e) {
        format!(
            "Error: no database at {}. --db names the store the server was \
             started against (DB_PATH in the deploy conf).",
            db.display(),
        )
    } else if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) {
        format!(
            "Error: {} is open in another process, most likely the brenn server. \
             Stop the server first; nothing written.",
            db.display(),
        )
    } else {
        format!("Error: cannot open {}{mode}: {e}", db.display())
    }
}

/// Whether sqlite refused the open because there is nothing there to open —
/// which is the operator pointing `--db` at the wrong path, and the one arm
/// worth its own sentence.
fn cant_open(e: &rusqlite::Error) -> bool {
    matches!(
        e,
        rusqlite::Error::SqliteFailure(failure, _)
            if failure.code == rusqlite::ErrorCode::CannotOpen
    )
}
