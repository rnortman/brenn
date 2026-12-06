//! `brenn cc-profile-export` and `brenn cc-profile-backfill`: the operator's
//! two doors onto `cc_profile_events`, the record of which Claude profile each
//! conversation's CC process ran under.
//!
//! The export prints the record as account intervals, one JSON object per line,
//! so a consumer never reads brenn's tables. The backfill parses the server's
//! `CC session initialized` log lines and inserts one `log` row per line not
//! already recorded; it never updates or deletes a row.

use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use brenn_db::cc_profile_events::{self, BackfillReport, Observation, Span};
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::Connection;
use serde::Serialize;

use crate::store_open::{open_existing, open_read_only};

/// Print every span as one JSON line on stdout. True on success; false, with
/// the reason on stderr, when the store cannot be read or has no record.
pub fn run_cc_profile_export(db: &Path) -> bool {
    report(export(db, &mut io::stdout().lock()))
}

/// Parse `logs` (`-` is stdin) and insert their observations into the store,
/// printing the report on stdout. True on success; false, with the reason on
/// stderr, on any refusal, in which case nothing was written.
pub fn run_cc_profile_backfill(db: &Path, dry_run: bool, logs: &[PathBuf]) -> bool {
    report(backfill(
        db,
        dry_run,
        logs,
        &mut io::stdin().lock(),
        &mut io::stdout().lock(),
    ))
}

fn report(outcome: Result<(), String>) -> bool {
    match outcome {
        Ok(()) => true,
        Err(message) => {
            eprintln!("{message}");
            false
        }
    }
}

fn export(db: &Path, out: &mut dyn Write) -> Result<(), String> {
    let conn = open_read_only(db)?;
    require_table(&conn, db)?;
    for span in cc_profile_events::spans(&conn) {
        writeln!(out, "{}", span_line(&span)).expect("cc-profile-export: write stdout");
    }
    Ok(())
}

/// One span in the export's line format. serde writes the fields in their
/// declared order, so the output is byte-stable for a given record.
#[derive(Serialize)]
struct SpanLine<'a> {
    conversation_id: i64,
    app_slug: &'a str,
    session_id: &'a str,
    profile: Option<&'a str>,
    from: String,
    until: Option<String>,
    origin: &'static str,
}

fn span_line(span: &Span) -> String {
    serde_json::to_string(&SpanLine {
        conversation_id: span.conversation_id,
        app_slug: &span.app_slug,
        session_id: &span.cc_session_id,
        profile: span.profile.as_deref(),
        from: rfc3339_ms(span.from_ms),
        until: span.until_ms.map(rfc3339_ms),
        origin: span.origin.as_str(),
    })
    .expect("a span line serializes")
}

/// RFC 3339 UTC with millisecond precision and a `Z`.
fn rfc3339_ms(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms)
        .unwrap_or_else(|| panic!("observed_at_ms {ms} is outside chrono's range"))
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn require_table(conn: &Connection, db: &Path) -> Result<(), String> {
    match brenn_db::table_exists(conn, "cc_profile_events") {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!(
            "Error: {} has no cc_profile_events table: boot this version once first.",
            db.display(),
        )),
        Err(e) => Err(format!(
            "Error: cannot read {} as a brenn store: {e}",
            db.display()
        )),
    }
}

fn backfill(
    db: &Path,
    dry_run: bool,
    logs: &[PathBuf],
    stdin: &mut dyn BufRead,
    out: &mut dyn Write,
) -> Result<(), String> {
    let conn = open_existing(db)?;
    require_table(&conn, db)?;

    let mut parsed = ParsedLogs::default();
    for log in logs {
        if log.as_os_str() == "-" {
            parsed.read("<stdin>", &mut *stdin)?;
        } else {
            let file = File::open(log)
                .map_err(|e| format!("Error: cannot open {}: {e}", log.display()))?;
            parsed.read(&log.display().to_string(), &mut BufReader::new(file))?;
        }
    }

    let result = cc_profile_events::insert_from_log(&conn, &parsed.observations, dry_run)
        .map_err(|e| format!("Error: {e}; nothing written."))?;
    write_report(out, &parsed, &result, dry_run);
    Ok(())
}

fn write_report(out: &mut dyn Write, parsed: &ParsedLogs, r: &BackfillReport, dry_run: bool) {
    let time = |ms: Option<i64>| ms.map_or("none".to_owned(), rfc3339_ms);
    let text = format!(
        "init lines seen: {}\n\
         old-format lines skipped (no cc_profile): {}\n\
         observations given: {}\n\
         rows inserted: {}\n\
         observations already recorded: {}\n\
         conversations that gained a row: {}\n\
         first observation given: {}\n\
         last observation given: {}\n\
         {}\n",
        parsed.init_lines,
        parsed.old_format,
        r.given,
        r.inserted,
        r.already_recorded,
        r.conversations_gained,
        time(r.first_at_ms),
        time(r.last_at_ms),
        if dry_run {
            "dry run: nothing written"
        } else {
            "committed"
        },
    );
    out.write_all(text.as_bytes())
        .expect("cc-profile-backfill: write stdout");
}

/// The message and target every init line carries, the target's tail
/// included, so a line that merely quotes the message is not an init line.
const INIT_MARKER: &str = "cc_event_loop::initialized: CC session initialized ";

/// What the log files held, in the order read.
#[derive(Debug, Default)]
struct ParsedLogs {
    init_lines: usize,
    old_format: usize,
    observations: Vec<Observation>,
}

impl ParsedLogs {
    /// Parse every line of one source. A malformed init line is an error
    /// naming the source and line number.
    fn read(&mut self, name: &str, reader: &mut dyn BufRead) -> Result<(), String> {
        for (index, line) in reader.split(b'\n').enumerate() {
            let line = line.map_err(|e| format!("Error: cannot read {name}: {e}"))?;
            // A log line that is not UTF-8 is not one the server wrote for an
            // init frame; lossy decoding keeps it from stopping the read, and an
            // init line it damages fails its own parse below.
            let line = String::from_utf8_lossy(&line);
            match parse_line(&line) {
                Ok(Line::Other) => {}
                Ok(Line::OldFormat) => {
                    self.init_lines += 1;
                    self.old_format += 1;
                }
                Ok(Line::Init(observation)) => {
                    self.init_lines += 1;
                    self.observations.push(observation);
                }
                Err(reason) => {
                    return Err(format!(
                        "Error: {name}:{}: malformed init line: {reason}; nothing written.",
                        index + 1
                    ));
                }
            }
        }
        Ok(())
    }
}

/// One log line, classified.
#[derive(Debug, PartialEq, Eq)]
enum Line {
    /// Not an init line.
    Other,
    /// An init line written before the server logged the profile.
    OldFormat,
    Init(Observation),
}

fn parse_line(raw: &str) -> Result<Line, String> {
    let line = strip_ansi(raw);
    let Some(at) = line.find(INIT_MARKER) else {
        return Ok(Line::Other);
    };
    let fields = &line[at + INIT_MARKER.len()..];

    let stamp = line.split_whitespace().next().unwrap_or("");
    let at_ms = DateTime::parse_from_rfc3339(stamp)
        .map_err(|e| format!("timestamp {stamp:?} is not RFC 3339: {e}"))?
        .timestamp_millis();

    let conversation_id = field(fields, "conversation_id")
        .ok_or("no conversation_id field")?
        .parse::<i64>()
        .map_err(|e| format!("conversation_id is not an integer: {e}"))?;
    let cc_session_id = field(fields, "session_id")
        .filter(|s| !s.is_empty())
        .ok_or("no session_id field")?
        .to_owned();
    let Some(profile) = field(fields, "cc_profile") else {
        return Ok(Line::OldFormat);
    };
    let profile = parse_profile(profile)
        .ok_or_else(|| format!("cc_profile={profile} is neither None nor Some(\"<name>\")"))?;

    Ok(Line::Init(Observation {
        conversation_id,
        cc_session_id,
        profile,
        at_ms,
    }))
}

/// The value of the first whitespace-delimited `key=value` token.
fn field<'a>(fields: &'a str, key: &str) -> Option<&'a str> {
    fields
        .split_whitespace()
        .find_map(|token| token.strip_prefix(key)?.strip_prefix('='))
}

/// `None`, or `Some("<name>")` with a name that needed no escaping.
fn parse_profile(value: &str) -> Option<Option<String>> {
    if value == "None" {
        return Some(None);
    }
    let name = value.strip_prefix("Some(\"")?.strip_suffix("\")")?;
    if name.is_empty() || name.contains(['"', '\\']) {
        return None;
    }
    Some(Some(name.to_owned()))
}

/// The line with every ANSI CSI sequence (`ESC [`, parameter and intermediate
/// bytes, one final byte) removed.
fn strip_ansi(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' && chars.peek() == Some(&'[') {
            chars.next();
            for c in chars.by_ref() {
                if ('\u{40}'..='\u{7e}').contains(&c) {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    use brenn_db::cc_profile_events::Origin;

    const TARGET: &str = "brenn_server::active_bridge::cc_event_loop::initialized";

    /// An init line as the server writes it without colour.
    fn init_line(stamp: &str, conversation: i64, profile: &str, session: &str) -> String {
        format!(
            "{stamp}  INFO {TARGET}: CC session initialized conversation_id={conversation} \
             cc_profile={profile} init_elapsed_ms=812 session_id={session} model=claude-test \
             cc_cwd=/srv/demo host_cwd=/srv/demo mcp_server_count=0 mcp_servers=[]"
        )
    }

    fn ms(stamp: &str) -> i64 {
        DateTime::parse_from_rfc3339(stamp)
            .unwrap()
            .timestamp_millis()
    }

    fn observation(conversation: i64, session: &str, profile: Option<&str>, stamp: &str) -> Line {
        Line::Init(Observation {
            conversation_id: conversation,
            cc_session_id: session.to_owned(),
            profile: profile.map(Into::into),
            at_ms: ms(stamp),
        })
    }

    #[test]
    fn a_plain_init_line_is_one_observation() {
        let line = init_line("2026-12-05T21:40:48.460123Z", 7, "Some(\"alpha\")", "s-1");
        assert_eq!(
            parse_line(&line).unwrap(),
            observation(7, "s-1", Some("alpha"), "2026-12-05T21:40:48.460Z")
        );
    }

    /// Lines written under a span carry its name and fields, in colour, ahead
    /// of the target, so nothing is at a fixed column.
    #[test]
    fn an_init_line_behind_a_coloured_span_prefix_parses() {
        let line = format!(
            "\u{1b}[2m2026-12-05T21:40:48.460123Z\u{1b}[0m \u{1b}[32m INFO\u{1b}[0m \
             \u{1b}[1mrepo_sync::cycle\u{1b}[0m\u{1b}[1m{{\u{1b}[0mrepo=\"demo\"\u{1b}[1m}}\
             \u{1b}[0m\u{1b}[2m:\u{1b}[0m \u{1b}[2m{TARGET}\u{1b}[0m\u{1b}[2m:\u{1b}[0m \
             CC session initialized \u{1b}[3mconversation_id\u{1b}[0m\u{1b}[2m=\u{1b}[0m7 \
             \u{1b}[3mcc_profile\u{1b}[0m\u{1b}[2m=\u{1b}[0mSome(\"beta\") \
             \u{1b}[3msession_id\u{1b}[0m\u{1b}[2m=\u{1b}[0ms-2 \
             \u{1b}[3mmodel\u{1b}[0m\u{1b}[2m=\u{1b}[0mclaude-test"
        );
        assert_eq!(
            parse_line(&line).unwrap(),
            observation(7, "s-2", Some("beta"), "2026-12-05T21:40:48.460Z")
        );
    }

    #[test]
    fn a_none_profile_is_an_observation_without_a_profile() {
        let line = init_line("2026-12-05T21:40:48.460Z", 7, "None", "s-1");
        assert_eq!(
            parse_line(&line).unwrap(),
            observation(7, "s-1", None, "2026-12-05T21:40:48.460Z")
        );
    }

    #[test]
    fn an_init_line_without_a_profile_is_old_format() {
        let line = format!(
            "2026-09-13T10:00:00.000Z  INFO {TARGET}: CC session initialized \
             conversation_id=7 init_elapsed_ms=812 session_id=s-1 model=claude-test"
        );
        assert_eq!(parse_line(&line).unwrap(), Line::OldFormat);
        let mut parsed = ParsedLogs::default();
        parsed
            .read("old.log", &mut format!("{line}\n").as_bytes())
            .unwrap();
        assert_eq!(parsed.init_lines, 1);
        assert_eq!(parsed.old_format, 1);
        assert!(parsed.observations.is_empty());
    }

    /// Only the init handler's target counts: the message quoted anywhere
    /// else (a logged tool result, another module's line) is not an init.
    #[test]
    fn the_message_under_another_target_is_ignored() {
        for line in [
            "2026-12-05T21:40:48.460Z  INFO brenn_server::tool_log: result=\"CC session \
             initialized conversation_id=7 cc_profile=Some(\\\"alpha\\\") session_id=s-1\""
                .to_owned(),
            "2026-12-05T21:40:48.460Z  INFO brenn_server::active_bridge::bridge: CC spawn \
             complete conversation_id=7"
                .to_owned(),
            String::new(),
        ] {
            assert_eq!(parse_line(&line).unwrap(), Line::Other, "{line}");
        }
    }

    /// A field name that ends in another's is not that field.
    #[test]
    fn fields_match_whole_names() {
        let line = format!(
            "2026-12-05T21:40:48.460Z  INFO {TARGET}: CC session initialized \
             conversation_id=7 cc_profile=None cc_session_id=wrong session_id=s-1"
        );
        assert_eq!(
            parse_line(&line).unwrap(),
            observation(7, "s-1", None, "2026-12-05T21:40:48.460Z")
        );
    }

    #[test]
    fn every_malformed_init_line_aborts_with_file_and_line() {
        let good = init_line("2026-12-05T21:40:48.460Z", 7, "None", "s-1");
        let head = format!("INFO {TARGET}: CC session initialized");
        for (bad, reason) in [
            (
                format!("yesterday {head} conversation_id=7 cc_profile=None session_id=s-1"),
                "not RFC 3339",
            ),
            (
                format!("2026-12-05T21:40:48Z {head} cc_profile=None session_id=s-1"),
                "no conversation_id",
            ),
            (
                format!(
                    "2026-12-05T21:40:48Z {head} conversation_id=seven cc_profile=None \
                     session_id=s-1"
                ),
                "not an integer",
            ),
            (
                format!("2026-12-05T21:40:48Z {head} conversation_id=7 cc_profile=None"),
                "no session_id",
            ),
            (
                format!(
                    "2026-12-05T21:40:48Z {head} conversation_id=7 cc_profile=alpha \
                     session_id=s-1"
                ),
                "neither None nor Some",
            ),
            (
                format!(
                    "2026-12-05T21:40:48Z {head} conversation_id=7 cc_profile=Some(\"\") \
                     session_id=s-1"
                ),
                "neither None nor Some",
            ),
        ] {
            let text = format!("{good}\n{bad}\n{good}\n");
            let error = ParsedLogs::default()
                .read("brenn.log", &mut text.as_bytes())
                .expect_err(&bad);
            assert!(error.contains("brenn.log:2:"), "{error}");
            assert!(error.contains(reason), "{error}");
        }
    }

    // ---- end to end against a temp-file store ----

    struct Store {
        _dir: tempfile::TempDir,
        path: PathBuf,
        dir: PathBuf,
        conversations: Vec<i64>,
    }

    /// A migrated store with `n` conversations of app `demo`.
    fn store(n: usize) -> Store {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brenn.db");
        let conn = brenn_db::open_connection(&path);
        brenn_db::run_migrations(&conn);
        let user = brenn_db::auth::user::create_user(&conn, "alice", "$argon2id$fake");
        let conversations = (0..n)
            .map(|_| brenn_db::conversation::create_conversation(&conn, user, "demo", false))
            .collect();
        Store {
            dir: dir.path().to_owned(),
            _dir: dir,
            path,
            conversations,
        }
    }

    impl Store {
        fn log(&self, name: &str, lines: &[String]) -> PathBuf {
            let path = self.dir.join(name);
            std::fs::write(&path, lines.join("\n") + "\n").unwrap();
            path
        }

        fn run(&self, dry_run: bool, logs: &[PathBuf], stdin: &str) -> Result<String, String> {
            let mut out = Vec::new();
            backfill(&self.path, dry_run, logs, &mut stdin.as_bytes(), &mut out)?;
            Ok(String::from_utf8(out).unwrap())
        }

        /// (conversation, session, profile, time, origin) in storage order.
        fn rows(&self) -> Vec<(i64, String, Option<String>, i64, String)> {
            let conn = brenn_db::open_connection_read_only(&self.path).unwrap();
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

        fn export(&self) -> Result<String, String> {
            let mut out = Vec::new();
            export(&self.path, &mut out)?;
            Ok(String::from_utf8(out).unwrap())
        }
    }

    fn row(
        c: i64,
        s: &str,
        p: Option<&str>,
        stamp: &str,
    ) -> (i64, String, Option<String>, i64, String) {
        (c, s.into(), p.map(Into::into), ms(stamp), "log".into())
    }

    /// Two files and stdin, named newest first: every init line is a row, in
    /// the order read, with the old-format line counted and skipped.
    #[test]
    fn several_sources_in_any_order_become_rows_and_a_report() {
        let s = store(2);
        let (a, b) = (s.conversations[0], s.conversations[1]);
        let newer = s.log(
            "brenn.log",
            &[
                init_line("2026-12-05T10:00:00.000Z", a, "Some(\"beta\")", "s-a"),
                "2026-12-05T10:00:01.000Z  INFO brenn_server::other: unrelated".to_owned(),
                init_line("2026-12-05T11:00:00.000Z", b, "None", "s-b"),
            ],
        );
        let older = s.log(
            "brenn.log-20261129",
            &[init_line(
                "2026-11-29T10:00:00.000Z",
                a,
                "Some(\"alpha\")",
                "s-a",
            )],
        );
        let stdin = format!(
            "2026-09-13T10:00:00.000Z  INFO {TARGET}: CC session initialized \
             conversation_id={a} session_id=s-a\n{}\n",
            init_line("2026-11-22T10:00:00.000Z", a, "Some(\"alpha\")", "s-a"),
        );

        let report = s
            .run(false, &[newer, PathBuf::from("-"), older], &stdin)
            .unwrap();

        assert_eq!(
            s.rows(),
            [
                row(a, "s-a", Some("beta"), "2026-12-05T10:00:00Z"),
                row(b, "s-b", None, "2026-12-05T11:00:00Z"),
                row(a, "s-a", Some("alpha"), "2026-11-22T10:00:00Z"),
                row(a, "s-a", Some("alpha"), "2026-11-29T10:00:00Z"),
            ]
        );
        assert_eq!(
            report,
            "init lines seen: 5\n\
             old-format lines skipped (no cc_profile): 1\n\
             observations given: 4\n\
             rows inserted: 4\n\
             observations already recorded: 0\n\
             conversations that gained a row: 2\n\
             first observation given: 2026-11-22T10:00:00.000Z\n\
             last observation given: 2026-12-05T11:00:00.000Z\n\
             committed\n"
        );
    }

    #[test]
    fn a_file_named_twice_inserts_its_rows_once() {
        let s = store(1);
        let c = s.conversations[0];
        let log = s.log(
            "brenn.log",
            &[init_line(
                "2026-12-05T10:00:00.000Z",
                c,
                "Some(\"alpha\")",
                "s-1",
            )],
        );
        let report = s.run(false, &[log.clone(), log.clone()], "").unwrap();
        assert!(report.contains("rows inserted: 1\n"), "{report}");
        assert!(
            report.contains("observations already recorded: 1\n"),
            "{report}"
        );

        let again = s.run(false, &[log], "").unwrap();
        assert!(again.contains("rows inserted: 0\n"), "{again}");
        assert_eq!(
            s.rows(),
            [row(c, "s-1", Some("alpha"), "2026-12-05T10:00:00Z")]
        );
    }

    #[test]
    fn a_dry_run_reports_and_leaves_the_store_unchanged() {
        let s = store(1);
        let c = s.conversations[0];
        let log = s.log(
            "brenn.log",
            &[init_line(
                "2026-12-05T10:00:00.000Z",
                c,
                "Some(\"alpha\")",
                "s-1",
            )],
        );
        let report = s.run(true, &[log], "").unwrap();
        assert!(report.contains("rows inserted: 1\n"), "{report}");
        assert!(report.ends_with("dry run: nothing written\n"), "{report}");
        assert!(s.rows().is_empty());
    }

    #[test]
    fn a_malformed_line_in_a_later_file_writes_nothing() {
        let s = store(1);
        let c = s.conversations[0];
        let good = s.log(
            "a.log",
            &[init_line(
                "2026-12-05T10:00:00.000Z",
                c,
                "Some(\"alpha\")",
                "s-1",
            )],
        );
        let bad = s.log(
            "b.log",
            &[init_line("2026-12-05T10:00:00.000Z", c, "alpha", "s-1")],
        );
        let error = s.run(false, &[good, bad.clone()], "").unwrap_err();
        assert!(error.contains(&format!("{}:1:", bad.display())), "{error}");
        assert!(s.rows().is_empty());
    }

    #[test]
    fn logs_from_another_store_are_refused_with_nothing_written() {
        let s = store(1);
        let c = s.conversations[0];
        let log = s.log(
            "brenn.log",
            &[
                init_line("2026-12-05T10:00:00.000Z", c, "None", "s-1"),
                init_line("2026-12-05T10:00:00.000Z", 9999, "None", "s-2"),
            ],
        );
        let error = s.run(false, &[log], "").unwrap_err();
        assert!(error.contains("[9999]"), "{error}");
        assert!(s.rows().is_empty());
    }

    #[test]
    fn a_store_without_the_table_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.db");
        Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE conversations (id INTEGER PRIMARY KEY);")
            .unwrap();
        let log = dir.path().join("brenn.log");
        std::fs::write(&log, "").unwrap();

        let error = backfill(&path, false, &[log], &mut &b""[..], &mut Vec::new()).unwrap_err();
        assert!(error.contains("boot this version once first"), "{error}");
        assert!(!run_cc_profile_backfill(
            &path,
            false,
            &[dir.path().join("brenn.log")]
        ));

        let error = export(&path, &mut Vec::new()).unwrap_err();
        assert!(error.contains("boot this version once first"), "{error}");
        assert!(!run_cc_profile_export(&path));
    }

    /// A mistyped `--db` is refused, and leaves no empty store behind.
    #[test]
    fn a_missing_store_is_refused_and_not_created() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.db");
        let error = backfill(&path, false, &[], &mut &b""[..], &mut Vec::new()).unwrap_err();
        assert!(error.contains("no database at"), "{error}");
        assert!(export(&path, &mut Vec::new()).is_err());
        assert!(!run_cc_profile_export(&path));
        assert!(!path.exists());
    }

    /// A `--db` naming a file that is not sqlite, such as a log, is refused
    /// with an operator sentence rather than a panic, and the file is untouched.
    #[test]
    fn a_file_that_is_not_a_store_is_refused_and_left_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brenn.log");
        let bytes = b"not a database\n";
        std::fs::write(&path, bytes).unwrap();

        let error = backfill(&path, false, &[], &mut &b""[..], &mut Vec::new()).unwrap_err();
        assert_eq!(
            error,
            format!(
                "Error: cannot open {}: file is not a database",
                path.display()
            )
        );

        let error = export(&path, &mut Vec::new()).unwrap_err();
        assert_eq!(
            error,
            format!(
                "Error: cannot read {} as a brenn store: file is not a database",
                path.display()
            )
        );

        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    /// While the server has the store open the backfill is refused, after the
    /// busy timeout, and writes nothing.
    #[test]
    fn a_store_the_server_holds_is_refused_with_nothing_written() {
        let s = store(1);
        let c = s.conversations[0];
        let log = s.log(
            "brenn.log",
            &[init_line(
                "2026-12-05T10:00:00.000Z",
                c,
                "Some(\"alpha\")",
                "s-1",
            )],
        );
        let server = brenn_db::open_connection(&s.path);

        let error = s.run(false, &[log], "").unwrap_err();
        assert_eq!(
            error,
            format!(
                "Error: {} is open in another process, most likely the brenn server. \
                 Stop the server first; nothing written.",
                s.path.display()
            )
        );

        drop(server);
        assert!(s.rows().is_empty());
    }

    // ---- export ----

    #[test]
    fn an_empty_record_exports_nothing() {
        let s = store(1);
        assert_eq!(s.export().unwrap(), "");
        assert!(run_cc_profile_export(&s.path));
    }

    /// Exact output: a run of same-state rows is one line, a backfilled span is
    /// `log`, a span holding a live row is `live` whichever came first, and a
    /// conversation's current state has a `null` until.
    #[test]
    fn the_export_prints_one_json_line_per_span() {
        let s = store(2);
        let (a, b) = (s.conversations[0], s.conversations[1]);
        let log = s.log(
            "brenn.log",
            &[
                init_line("2026-12-05T21:40:48.460123Z", a, "Some(\"alpha\")", "s-a"),
                init_line("2026-12-05T21:50:00.000Z", a, "Some(\"alpha\")", "s-a"),
                init_line("2026-12-05T23:02:11.004Z", a, "Some(\"beta\")", "s-a"),
            ],
        );
        s.run(false, &[log], "").unwrap();
        {
            let conn = brenn_db::open_connection(&s.path);
            let at = |stamp: &str| DateTime::parse_from_rfc3339(stamp).unwrap().to_utc();
            // A live row just after the log row of the same state: one span.
            cc_profile_events::record(
                &conn,
                a,
                "s-a",
                Some("beta"),
                at("2026-12-05T23:02:11.009Z"),
            );
            cc_profile_events::record(&conn, b, "s-b", None, at("2026-12-06T08:00:00Z"));
        }

        assert_eq!(
            s.export().unwrap(),
            format!(
                "{{\"conversation_id\":{a},\"app_slug\":\"demo\",\"session_id\":\"s-a\",\
                 \"profile\":\"alpha\",\"from\":\"2026-12-05T21:40:48.460Z\",\
                 \"until\":\"2026-12-05T23:02:11.004Z\",\"origin\":\"log\"}}\n\
                 {{\"conversation_id\":{a},\"app_slug\":\"demo\",\"session_id\":\"s-a\",\
                 \"profile\":\"beta\",\"from\":\"2026-12-05T23:02:11.004Z\",\
                 \"until\":null,\"origin\":\"live\"}}\n\
                 {{\"conversation_id\":{b},\"app_slug\":\"demo\",\"session_id\":\"s-b\",\
                 \"profile\":null,\"from\":\"2026-12-06T08:00:00.000Z\",\
                 \"until\":null,\"origin\":\"live\"}}\n"
            )
        );
        for line in s.export().unwrap().lines() {
            serde_json::from_str::<serde_json::Value>(line).expect("each line is JSON");
        }
    }

    #[test]
    fn a_span_line_escapes_its_strings() {
        let line = span_line(&Span {
            conversation_id: 1,
            app_slug: "de\"mo".into(),
            cc_session_id: "s".into(),
            profile: Some("al\\pha".into()),
            from_ms: 0,
            until_ms: Some(1),
            origin: Origin::Log,
        });
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["app_slug"], "de\"mo");
        assert_eq!(value["profile"], "al\\pha");
        assert_eq!(value["from"], "1970-01-01T00:00:00.000Z");
        assert_eq!(value["until"], "1970-01-01T00:00:00.001Z");
    }
}
