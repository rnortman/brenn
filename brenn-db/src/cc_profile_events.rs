//! Which Claude profile each conversation's CC process ran under, and when.
//!
//! A row is one observation: at `observed_at_ms` the CC process serving
//! `conversation_id` emitted an init frame reporting `cc_session_id` while
//! running under `profile`. The server writes one `live` row per init frame
//! ([`record`]); the log backfill writes `log` rows ([`insert_from_log`]). The
//! observed state holds until the conversation's next row, ordered by
//! `observed_at_ms` then `id`. Rows are never updated or deleted.
//!
//! [`spans`] folds the rows into account intervals: adjacent rows of one
//! conversation with the same session and profile are one span.

use std::collections::BTreeSet;
use std::fmt;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension};

/// Who wrote a row: the server on an init frame, or the backfill from a log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Live,
    Log,
}

impl Origin {
    pub fn as_str(self) -> &'static str {
        match self {
            Origin::Live => "live",
            Origin::Log => "log",
        }
    }

    fn from_db(s: &str) -> Origin {
        match s {
            "live" => Origin::Live,
            "log" => Origin::Log,
            other => panic!("cc_profile_events.origin holds {other:?}, which its CHECK forbids"),
        }
    }
}

/// Record one init frame as a `live` row.
///
/// The stored time is the later of `at` and the conversation's greatest stored
/// `observed_at_ms`, so a backwards wall-clock step never places an observation
/// before the one it follows. Every call inserts a row.
pub fn record(
    conn: &Connection,
    conversation_id: i64,
    cc_session_id: &str,
    profile: Option<&str>,
    at: DateTime<Utc>,
) {
    let at_ms = at.timestamp_millis();
    let latest: Option<i64> = conn
        .query_row(
            "SELECT MAX(observed_at_ms) FROM cc_profile_events WHERE conversation_id = ?1",
            [conversation_id],
            |row| row.get(0),
        )
        .expect("cc_profile_events::record: read latest time");
    let stored_ms = latest.map_or(at_ms, |latest| latest.max(at_ms));
    conn.execute(
        "INSERT INTO cc_profile_events
             (conversation_id, cc_session_id, profile, observed_at_ms, origin)
         VALUES (?1, ?2, ?3, ?4, 'live')",
        rusqlite::params![conversation_id, cc_session_id, profile, stored_ms],
    )
    .expect("cc_profile_events::record: insert");
}

/// One init line parsed from a server log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observation {
    pub conversation_id: i64,
    pub cc_session_id: String,
    pub profile: Option<String>,
    pub at_ms: i64,
}

/// What a backfill run did, or would do under `dry_run`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillReport {
    /// Observations handed in.
    pub given: usize,
    /// `log` rows inserted.
    pub inserted: usize,
    /// Observations that matched a row already stored, this run's included.
    pub already_recorded: usize,
    /// Distinct conversations at least one inserted row belongs to.
    pub conversations_gained: usize,
    /// Earliest observation time given, `None` when nothing was given.
    pub first_at_ms: Option<i64>,
    /// Latest observation time given, `None` when nothing was given.
    pub last_at_ms: Option<i64>,
}

/// Why a backfill run wrote nothing.
#[derive(Debug)]
pub enum BackfillError {
    /// Observations name conversations this store does not have, so the logs
    /// belong to another store. Sorted, distinct.
    UnknownConversations(Vec<i64>),
    /// The store refused a statement (busy past the timeout, I/O, and so on).
    Sqlite(rusqlite::Error),
}

impl fmt::Display for BackfillError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackfillError::UnknownConversations(ids) => write!(
                f,
                "the logs name conversations this store does not have: {ids:?}"
            ),
            BackfillError::Sqlite(e) => write!(f, "database error: {e}"),
        }
    }
}

impl std::error::Error for BackfillError {}

impl From<rusqlite::Error> for BackfillError {
    fn from(e: rusqlite::Error) -> Self {
        BackfillError::Sqlite(e)
    }
}

/// Insert a `log` row for every observation not already recorded, in one
/// transaction, committed unless `dry_run`.
///
/// An observation is already recorded when a row of either origin has the same
/// conversation, `observed_at_ms`, session and profile (`IS`, so `NULL` matches
/// `NULL`); rows this run inserted count. Nothing else is compared, and no row
/// is updated or deleted. Every conversation named must exist, or nothing is
/// written.
pub fn insert_from_log(
    conn: &Connection,
    observations: &[Observation],
    dry_run: bool,
) -> Result<BackfillReport, BackfillError> {
    let tx = conn.unchecked_transaction()?;

    let named: BTreeSet<i64> = observations.iter().map(|o| o.conversation_id).collect();
    let mut unknown = Vec::new();
    {
        let mut exists = tx.prepare("SELECT 1 FROM conversations WHERE id = ?1")?;
        for id in &named {
            if exists.query_row([id], |_| Ok(())).optional()?.is_none() {
                unknown.push(*id);
            }
        }
    }
    if !unknown.is_empty() {
        return Err(BackfillError::UnknownConversations(unknown));
    }

    let mut inserted = 0;
    let mut already_recorded = 0;
    let mut gained = BTreeSet::new();
    {
        let mut recorded = tx.prepare(
            "SELECT EXISTS(SELECT 1 FROM cc_profile_events
                           WHERE conversation_id = ?1 AND observed_at_ms = ?2
                             AND cc_session_id = ?3 AND profile IS ?4)",
        )?;
        let mut insert = tx.prepare(
            "INSERT INTO cc_profile_events
                 (conversation_id, cc_session_id, profile, observed_at_ms, origin)
             VALUES (?1, ?2, ?3, ?4, 'log')",
        )?;
        for o in observations {
            let found: bool = recorded.query_row(
                rusqlite::params![o.conversation_id, o.at_ms, o.cc_session_id, o.profile],
                |row| row.get(0),
            )?;
            if found {
                already_recorded += 1;
            } else {
                insert.execute(rusqlite::params![
                    o.conversation_id,
                    o.cc_session_id,
                    o.profile,
                    o.at_ms
                ])?;
                inserted += 1;
                gained.insert(o.conversation_id);
            }
        }
    }

    if dry_run {
        tx.rollback()?;
    } else {
        tx.commit()?;
    }

    Ok(BackfillReport {
        given: observations.len(),
        inserted,
        already_recorded,
        conversations_gained: gained.len(),
        first_at_ms: observations.iter().map(|o| o.at_ms).min(),
        last_at_ms: observations.iter().map(|o| o.at_ms).max(),
    })
}

/// One account interval: a conversation's CC process ran session
/// `cc_session_id` under `profile` from `from_ms` until `until_ms`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Span {
    pub conversation_id: i64,
    pub app_slug: String,
    pub cc_session_id: String,
    pub profile: Option<String>,
    pub from_ms: i64,
    /// The next span's `from_ms` in the same conversation; `None` for the
    /// conversation's current state.
    pub until_ms: Option<i64>,
    /// `Live` when any row in the span is `live`, otherwise `Log`.
    pub origin: Origin,
}

/// Every row folded into spans, ordered by conversation, then time.
///
/// Rows are read in `conversation_id, observed_at_ms, id` order; a row with the
/// same conversation, session and profile as the span being built joins it,
/// any other row closes it and opens the next.
pub fn spans(conn: &Connection) -> Vec<Span> {
    let mut stmt = conn
        .prepare(
            "SELECT e.conversation_id, c.app_slug, e.cc_session_id, e.profile,
                    e.observed_at_ms, e.origin
             FROM cc_profile_events e
             JOIN conversations c ON c.id = e.conversation_id
             ORDER BY e.conversation_id, e.observed_at_ms, e.id",
        )
        .expect("cc_profile_events::spans: prepare");
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?,
            ))
        })
        .expect("cc_profile_events::spans: query");

    let mut out: Vec<Span> = Vec::new();
    for row in rows {
        let (conversation_id, app_slug, cc_session_id, profile, at_ms, origin) =
            row.expect("cc_profile_events::spans: row");
        let origin = Origin::from_db(&origin);
        if let Some(last) = out.last_mut()
            && last.conversation_id == conversation_id
        {
            if last.cc_session_id == cc_session_id && last.profile == profile {
                if origin == Origin::Live {
                    last.origin = Origin::Live;
                }
                continue;
            }
            last.until_ms = Some(at_ms);
        }
        out.push(Span {
            conversation_id,
            app_slug,
            cc_session_id,
            profile,
            from_ms: at_ms,
            until_ms: None,
            origin,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{auth, conversation, open_connection_memory, run_migrations};
    use chrono::TimeZone;

    fn setup() -> Connection {
        let conn = open_connection_memory();
        run_migrations(&conn);
        auth::user::create_user(&conn, "alice", "$argon2id$fake");
        conn
    }

    fn conv(conn: &Connection, app: &str) -> i64 {
        let uid: i64 = conn
            .query_row("SELECT id FROM users WHERE username = 'alice'", [], |r| {
                r.get(0)
            })
            .unwrap();
        conversation::create_conversation(conn, uid, app, false)
    }

    fn ms(at_ms: i64) -> DateTime<Utc> {
        Utc.timestamp_millis_opt(at_ms).unwrap()
    }

    /// Every row in storage order: (conversation, session, profile, time, origin).
    type Row = (i64, String, Option<String>, i64, String);

    fn rows(conn: &Connection) -> Vec<Row> {
        let mut stmt = conn
            .prepare(
                "SELECT conversation_id, cc_session_id, profile, observed_at_ms, origin
                 FROM cc_profile_events ORDER BY id",
            )
            .unwrap();
        stmt.query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
    }

    fn row(c: i64, s: &str, p: Option<&str>, t: i64, origin: &str) -> Row {
        (c, s.into(), p.map(Into::into), t, origin.into())
    }

    fn obs(c: i64, s: &str, p: Option<&str>, t: i64) -> Observation {
        Observation {
            conversation_id: c,
            cc_session_id: s.into(),
            profile: p.map(Into::into),
            at_ms: t,
        }
    }

    fn insert_raw(conn: &Connection, c: i64, s: &str, p: Option<&str>, t: i64, origin: &str) {
        conn.execute(
            "INSERT INTO cc_profile_events
                 (conversation_id, cc_session_id, profile, observed_at_ms, origin)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![c, s, p, t, origin],
        )
        .unwrap();
    }

    /// Spans reduced to (session, profile, from, until, origin).
    type Brief = (String, Option<String>, i64, Option<i64>, Origin);

    fn brief(conn: &Connection) -> Vec<Brief> {
        spans(conn)
            .into_iter()
            .map(|s| (s.cc_session_id, s.profile, s.from_ms, s.until_ms, s.origin))
            .collect()
    }

    fn b(s: &str, p: Option<&str>, from: i64, until: Option<i64>, o: Origin) -> Brief {
        (s.into(), p.map(Into::into), from, until, o)
    }

    // ---- record ----

    #[test]
    fn record_inserts_a_live_row_for_every_call() {
        let conn = setup();
        let c = conv(&conn, "demo");
        record(&conn, c, "s1", Some("alpha"), ms(1000));
        record(&conn, c, "s1", Some("alpha"), ms(2000));
        record(&conn, c, "s1", Some("beta"), ms(3000));
        record(&conn, c, "s2", Some("beta"), ms(4000));
        record(&conn, c, "s2", None, ms(5000));
        record(&conn, c, "s2", None, ms(6000));
        assert_eq!(
            rows(&conn),
            vec![
                row(c, "s1", Some("alpha"), 1000, "live"),
                row(c, "s1", Some("alpha"), 2000, "live"),
                row(c, "s1", Some("beta"), 3000, "live"),
                row(c, "s2", Some("beta"), 4000, "live"),
                row(c, "s2", None, 5000, "live"),
                row(c, "s2", None, 6000, "live"),
            ]
        );
    }

    #[test]
    fn record_clamps_to_the_conversations_greatest_time() {
        let conn = setup();
        let c = conv(&conn, "demo");
        let other = conv(&conn, "demo");
        // The greatest time is not the last-inserted row's.
        insert_raw(&conn, c, "s1", Some("alpha"), 5000, "log");
        insert_raw(&conn, c, "s1", Some("alpha"), 3000, "log");
        // Another conversation's later time does not clamp this one.
        insert_raw(&conn, other, "s9", Some("alpha"), 9000, "live");

        record(&conn, c, "s1", Some("beta"), ms(4000));
        record(&conn, c, "s1", Some("beta"), ms(7000));
        record(&conn, other, "s9", Some("beta"), ms(9500));
        let stored: Vec<(i64, i64)> = rows(&conn)
            .into_iter()
            .skip(3)
            .map(|(c, _, _, t, _)| (c, t))
            .collect();
        assert_eq!(stored, vec![(c, 5000), (c, 7000), (other, 9500)]);
    }

    // ---- spans ----

    #[test]
    fn spans_merge_adjacent_rows_of_one_state() {
        let conn = setup();
        let c = conv(&conn, "demo");
        record(&conn, c, "s1", Some("alpha"), ms(1000));
        record(&conn, c, "s1", Some("alpha"), ms(2000));
        record(&conn, c, "s1", Some("beta"), ms(3000));
        record(&conn, c, "s1", Some("beta"), ms(3500));
        record(&conn, c, "s1", Some("alpha"), ms(4000));
        record(&conn, c, "s2", Some("alpha"), ms(5000));
        assert_eq!(
            brief(&conn),
            vec![
                b("s1", Some("alpha"), 1000, Some(3000), Origin::Live),
                b("s1", Some("beta"), 3000, Some(4000), Origin::Live),
                b("s1", Some("alpha"), 4000, Some(5000), Origin::Live),
                b("s2", Some("alpha"), 5000, None, Origin::Live),
            ]
        );
    }

    #[test]
    fn spans_do_not_bleed_across_conversations() {
        let conn = setup();
        let c1 = conv(&conn, "demo");
        let c2 = conv(&conn, "other");
        // Same session and profile in both, interleaved in time.
        record(&conn, c1, "s", Some("alpha"), ms(1000));
        record(&conn, c2, "s", Some("alpha"), ms(1500));
        record(&conn, c1, "s", Some("alpha"), ms(2000));
        record(&conn, c2, "s", Some("beta"), ms(2500));
        let got = spans(&conn);
        assert_eq!(got.len(), 3);
        assert_eq!(
            (got[0].conversation_id, got[0].app_slug.as_str()),
            (c1, "demo")
        );
        assert_eq!((got[0].from_ms, got[0].until_ms), (1000, None));
        assert_eq!(
            (got[1].conversation_id, got[1].app_slug.as_str()),
            (c2, "other")
        );
        assert_eq!((got[1].from_ms, got[1].until_ms), (1500, Some(2500)));
        assert_eq!(got[2].conversation_id, c2);
        assert_eq!(got[2].profile.as_deref(), Some("beta"));
        assert_eq!((got[2].from_ms, got[2].until_ms), (2500, None));
    }

    #[test]
    fn spans_merge_null_profiles_with_each_other_only() {
        let conn = setup();
        let c = conv(&conn, "demo");
        record(&conn, c, "s", None, ms(1000));
        record(&conn, c, "s", None, ms(2000));
        record(&conn, c, "s", Some("alpha"), ms(3000));
        record(&conn, c, "s", None, ms(4000));
        assert_eq!(
            brief(&conn),
            vec![
                b("s", None, 1000, Some(3000), Origin::Live),
                b("s", Some("alpha"), 3000, Some(4000), Origin::Live),
                b("s", None, 4000, None, Origin::Live),
            ]
        );
    }

    #[test]
    fn spans_order_equal_times_by_id() {
        let conn = setup();
        let c = conv(&conn, "demo");
        insert_raw(&conn, c, "s", Some("alpha"), 1000, "log");
        insert_raw(&conn, c, "s", Some("beta"), 1000, "log");
        insert_raw(&conn, c, "s", Some("beta"), 1000, "log");
        assert_eq!(
            brief(&conn),
            vec![
                b("s", Some("alpha"), 1000, Some(1000), Origin::Log),
                b("s", Some("beta"), 1000, None, Origin::Log),
            ]
        );
    }

    #[test]
    fn spans_origin_is_live_when_any_row_is_live() {
        let conn = setup();
        let c = conv(&conn, "demo");
        // log only
        insert_raw(&conn, c, "s", Some("alpha"), 1000, "log");
        insert_raw(&conn, c, "s", Some("alpha"), 1100, "log");
        // live only
        insert_raw(&conn, c, "s", Some("beta"), 2000, "live");
        insert_raw(&conn, c, "s", Some("beta"), 2100, "live");
        // mixed, log first
        insert_raw(&conn, c, "s", Some("alpha"), 3000, "log");
        insert_raw(&conn, c, "s", Some("alpha"), 3001, "live");
        // mixed, live first
        insert_raw(&conn, c, "s", Some("beta"), 4000, "live");
        insert_raw(&conn, c, "s", Some("beta"), 4100, "log");
        let origins: Vec<Origin> = spans(&conn).into_iter().map(|s| s.origin).collect();
        assert_eq!(
            origins,
            vec![Origin::Log, Origin::Live, Origin::Live, Origin::Live]
        );
    }

    #[test]
    fn spans_of_an_empty_table_are_empty() {
        let conn = setup();
        assert!(spans(&conn).is_empty());
    }

    // ---- insert_from_log ----

    #[test]
    fn insert_from_log_inserts_every_observation_not_recorded() {
        let conn = setup();
        let c1 = conv(&conn, "demo");
        let c2 = conv(&conn, "demo");
        let report = insert_from_log(
            &conn,
            &[
                obs(c1, "s1", Some("alpha"), 1000),
                obs(c2, "s2", Some("beta"), 1100),
                obs(c1, "s1", Some("alpha"), 2000),
                obs(c2, "s2", Some("beta"), 2100),
            ],
            false,
        )
        .unwrap();
        assert_eq!(
            report,
            BackfillReport {
                given: 4,
                inserted: 4,
                already_recorded: 0,
                conversations_gained: 2,
                first_at_ms: Some(1000),
                last_at_ms: Some(2100),
            }
        );
        assert_eq!(
            rows(&conn),
            vec![
                row(c1, "s1", Some("alpha"), 1000, "log"),
                row(c2, "s2", Some("beta"), 1100, "log"),
                row(c1, "s1", Some("alpha"), 2000, "log"),
                row(c2, "s2", Some("beta"), 2100, "log"),
            ]
        );
        assert_eq!(
            brief(&conn),
            vec![
                b("s1", Some("alpha"), 1000, None, Origin::Log),
                b("s2", Some("beta"), 1100, None, Origin::Log),
            ]
        );
    }

    #[test]
    fn insert_from_log_beside_a_live_row_of_the_same_init() {
        let conn = setup();
        let c = conv(&conn, "demo");
        record(&conn, c, "s", Some("alpha"), ms(1005));
        let report = insert_from_log(&conn, &[obs(c, "s", Some("alpha"), 1000)], false).unwrap();
        assert_eq!(report.inserted, 1);
        assert_eq!(
            rows(&conn),
            vec![
                row(c, "s", Some("alpha"), 1005, "live"),
                row(c, "s", Some("alpha"), 1000, "log"),
            ]
        );
        assert_eq!(
            brief(&conn),
            vec![b("s", Some("alpha"), 1000, None, Origin::Live)]
        );
    }

    #[test]
    fn insert_from_log_same_millisecond_as_an_existing_row() {
        for origin in ["live", "log"] {
            let conn = setup();
            let c = conv(&conn, "demo");
            insert_raw(&conn, c, "s", Some("alpha"), 1000, origin);
            // Same state: already recorded.
            let report =
                insert_from_log(&conn, &[obs(c, "s", Some("alpha"), 1000)], false).unwrap();
            assert_eq!((report.inserted, report.already_recorded), (0, 1));
            // Different state: inserted, ordered after the existing row.
            let report = insert_from_log(&conn, &[obs(c, "s", Some("beta"), 1000)], false).unwrap();
            assert_eq!((report.inserted, report.already_recorded), (1, 0));
            assert_eq!(
                brief(&conn),
                vec![
                    b(
                        "s",
                        Some("alpha"),
                        1000,
                        Some(1000),
                        Origin::from_db(origin)
                    ),
                    b("s", Some("beta"), 1000, None, Origin::Log),
                ]
            );
        }
    }

    #[test]
    fn insert_from_log_identical_observations_insert_once() {
        let conn = setup();
        let c = conv(&conn, "demo");
        let report = insert_from_log(
            &conn,
            &[
                obs(c, "s", Some("alpha"), 1000),
                obs(c, "s", Some("alpha"), 1000),
            ],
            false,
        )
        .unwrap();
        assert_eq!((report.inserted, report.already_recorded), (1, 1));
        assert_eq!(rows(&conn).len(), 1);
    }

    #[test]
    fn insert_from_log_differing_observations_in_one_millisecond_keep_input_order() {
        let conn = setup();
        let c = conv(&conn, "demo");
        insert_from_log(
            &conn,
            &[
                obs(c, "s", Some("beta"), 1000),
                obs(c, "s", Some("alpha"), 1000),
            ],
            false,
        )
        .unwrap();
        assert_eq!(
            brief(&conn),
            vec![
                b("s", Some("beta"), 1000, Some(1000), Origin::Log),
                b("s", Some("alpha"), 1000, None, Origin::Log),
            ]
        );
    }

    #[test]
    fn insert_from_log_null_profile_matches_null() {
        let conn = setup();
        let c = conv(&conn, "demo");
        record(&conn, c, "s", None, ms(1000));
        let report = insert_from_log(
            &conn,
            &[obs(c, "s", None, 1000), obs(c, "s", Some("alpha"), 1000)],
            false,
        )
        .unwrap();
        assert_eq!((report.inserted, report.already_recorded), (1, 1));
    }

    #[test]
    fn insert_from_log_is_additive() {
        let conn = setup();
        let c = conv(&conn, "demo");
        record(&conn, c, "s", Some("alpha"), ms(1000));
        insert_raw(&conn, c, "s", Some("beta"), 2000, "log");
        let before = rows(&conn);

        let file_a = [
            obs(c, "s", Some("alpha"), 500),
            obs(c, "s", Some("beta"), 1500),
        ];
        let file_b = [obs(c, "s", Some("alpha"), 2500)];
        let all: Vec<Observation> = file_a.iter().chain(&file_b).cloned().collect();
        insert_from_log(&conn, &all, false).unwrap();
        let after_first = rows(&conn);
        assert_eq!(&after_first[..before.len()], &before[..]);
        assert_eq!(after_first.len(), before.len() + 3);

        let report = insert_from_log(&conn, &file_b, false).unwrap();
        assert_eq!((report.inserted, report.already_recorded), (0, 1));
        assert_eq!(rows(&conn), after_first);
    }

    #[test]
    fn insert_from_log_is_idempotent_with_rows_between_existing_ones() {
        let conn = setup();
        let c = conv(&conn, "demo");
        record(&conn, c, "s", Some("alpha"), ms(1000));
        record(&conn, c, "s", Some("alpha"), ms(3000));
        let input = [
            obs(c, "s", Some("beta"), 2000),
            obs(c, "s", Some("alpha"), 2500),
            obs(c, "s", Some("alpha"), 3000),
        ];
        let first = insert_from_log(&conn, &input, false).unwrap();
        assert_eq!((first.inserted, first.already_recorded), (2, 1));
        let after_first = rows(&conn);
        let second = insert_from_log(&conn, &input, false).unwrap();
        assert_eq!((second.inserted, second.already_recorded), (0, 3));
        assert_eq!(second.conversations_gained, 0);
        assert_eq!(rows(&conn), after_first);
    }

    #[test]
    fn insert_from_log_over_any_set_of_files_leaves_no_state_standing_too_long() {
        // A live X, a rollback period whose log shows Y then X, a live X
        // after the roll-forward.
        let rollback_log = [
            obs(1, "s", Some("beta"), 2000),
            obs(1, "s", Some("alpha"), 3000),
        ];
        let expected_full = vec![
            b("s", Some("alpha"), 1000, Some(2000), Origin::Live),
            b("s", Some("beta"), 2000, Some(3000), Origin::Log),
            b("s", Some("alpha"), 3000, None, Origin::Live),
        ];
        let expected_partial = vec![
            b("s", Some("alpha"), 1000, Some(2000), Origin::Live),
            b("s", Some("beta"), 2000, Some(4000), Origin::Log),
            b("s", Some("alpha"), 4000, None, Origin::Live),
        ];

        for (input, expected) in [
            (&rollback_log[..], expected_full),
            (&rollback_log[..1], expected_partial),
        ] {
            let conn = setup();
            let c = conv(&conn, "demo");
            assert_eq!(c, 1);
            record(&conn, c, "s", Some("alpha"), ms(1000));
            record(&conn, c, "s", Some("alpha"), ms(4000));
            insert_from_log(&conn, input, false).unwrap();
            assert_eq!(brief(&conn), expected);
        }
    }

    #[test]
    fn insert_from_log_refuses_unknown_conversations_and_writes_nothing() {
        let conn = setup();
        let c = conv(&conn, "demo");
        let err = insert_from_log(
            &conn,
            &[
                obs(c, "s", Some("alpha"), 1000),
                obs(77, "s", Some("alpha"), 1000),
                obs(42, "s", Some("alpha"), 1000),
                obs(77, "s", Some("alpha"), 2000),
            ],
            false,
        )
        .unwrap_err();
        match err {
            BackfillError::UnknownConversations(ids) => assert_eq!(ids, vec![42, 77]),
            other => panic!("expected UnknownConversations, got {other}"),
        }
        assert!(rows(&conn).is_empty());
    }

    #[test]
    fn insert_from_log_dry_run_writes_nothing_and_reports_the_same() {
        let conn = setup();
        let c = conv(&conn, "demo");
        record(&conn, c, "s", Some("alpha"), ms(1000));
        let before = rows(&conn);
        let input = [
            obs(c, "s", Some("alpha"), 1000),
            obs(c, "s", Some("beta"), 2000),
            obs(c, "s", Some("beta"), 2000),
        ];
        let dry = insert_from_log(&conn, &input, true).unwrap();
        assert_eq!(rows(&conn), before);
        let wet = insert_from_log(&conn, &input, false).unwrap();
        assert_eq!(dry, wet);
        assert_eq!((wet.inserted, wet.already_recorded), (1, 2));
    }

    #[test]
    fn insert_from_log_of_nothing_reports_no_times() {
        let conn = setup();
        let report = insert_from_log(&conn, &[], false).unwrap();
        assert_eq!(
            report,
            BackfillReport {
                given: 0,
                inserted: 0,
                already_recorded: 0,
                conversations_gained: 0,
                first_at_ms: None,
                last_at_ms: None,
            }
        );
    }
}
