//! One `mosquitto` process per test, on an ephemeral loopback port.
//!
//! Per-test brokers rather than a process singleton: each
//! `#[tokio::test(flavor = "multi_thread")]` creates its own runtime, and a
//! `tokio::sync::Mutex` cannot be shared across runtimes. Per-test brokers also
//! make each test independent with no teardown coordination, and `persistence
//! false` means no state bleeds between them.
//!
//! The broker is `//bazel/tools:mosquitto`, built from the source tarball
//! `MODULE.bazel` pins. A test target hands it over as a declared input: the
//! binary in `data`, its runfile path in [`MOSQUITTO_BIN_VAR`]. A suite that
//! uses this harness also sets its own gate so a missing broker fails the test
//! instead of skipping it.
//!
//! The broker links OpenSSL statically, and OpenSSL loads its compiled-in
//! default config, `/etc/ssl/openssl.cnf`, at start-up. That file is the host's
//! crypto policy and is not a Bazel input. Each broker therefore gets
//! `OPENSSL_CONF` pointing at an empty file in its temp directory, and runs on
//! OpenSSL's built-in defaults on every host. The client side of the TLS cases
//! is rustls, which reads no OpenSSL config.
//!
//! Readiness is read from the broker's own log, not probed on its port: a TCP
//! connect succeeds against any listener on the port, including a broker
//! another test spawned on the same ephemeral port, and cannot tell this
//! harness's broker from that one. The log is a file in this harness's temp
//! directory, so its `running` line was written by this harness's child. Every
//! template a broker is started from therefore needs `log_dest file __LOG__`
//! and a `log_type` that includes `information`.

use std::io::Read as _;
use std::net::TcpListener;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use tempfile::TempDir;

use super::certs;

/// The plain TLS-1.2+ broker configuration, anonymous, ACL-gated.
///
/// A string constant rather than a data file so a crate above this one needs no
/// runfiles plumbing to start a broker. The variants that need a different
/// listener — TLS 1.3 only, password authentication — pass their own template
/// to [`BrokerHarness::start_with`].
pub const DEFAULT_CONF_TEMPLATE: &str = "\
listener __PORT__ 127.0.0.1
protocol mqtt
cafile   __CA_PEM__
certfile __SERVER_CRT__
keyfile  __SERVER_KEY__
require_certificate false
allow_anonymous true
acl_file __ACL__
log_dest file __LOG__
log_type all
persistence false
";

/// [`DEFAULT_CONF_TEMPLATE`] with persistence on, into the broker's temp
/// directory, so a broker stopped by
/// [`BrokerHarness::stop_keeping_sessions`] and started again by
/// [`BrokerHarness::restart`] still holds every session it kept.
pub const PERSISTENT_CONF_TEMPLATE: &str = "\
listener __PORT__ 127.0.0.1
protocol mqtt
cafile   __CA_PEM__
certfile __SERVER_CRT__
keyfile  __SERVER_KEY__
require_certificate false
allow_anonymous true
acl_file __ACL__
log_dest file __LOG__
log_type all
persistence true
persistence_location __DIR__/
";

/// The ACL every template references as `__ACL__`.
///
/// The general section applies to anonymous clients only, so each authenticated
/// user of the password-authentication template needs its own section; those
/// sections are a no-op for the anonymous templates, which never log anyone in.
pub const DEFAULT_ACL: &str = "\
topic readwrite brenn/itest/#

user brenn-itest
topic readwrite brenn/itest/#

user brenn-itest-rotated
topic readwrite brenn/itest/#
";

/// The password-authentication listener: anonymous clients are rejected and
/// credentials come from `__PASSWD__`.
///
/// A constant beside the default one, for the same reason: a crate above this
/// one drives a credential change through a real broker and cannot reach a data
/// file in another package's runfiles.
pub const AUTH_CONF_TEMPLATE: &str = "\
listener __PORT__ 127.0.0.1
protocol mqtt
cafile   __CA_PEM__
certfile __SERVER_CRT__
keyfile  __SERVER_KEY__
require_certificate false
allow_anonymous false
password_file __PASSWD__
acl_file __ACL__
log_dest file __LOG__
log_type all
persistence false
";

/// The password file [`AUTH_CONF_TEMPLATE`] reads, holding the two accounts
/// [`AUTH_CREDENTIALS`] and [`ROTATED_CREDENTIALS`] name.
///
/// Two accounts because a mosquitto password file holds one entry per user, so
/// a credential *rotation* a live broker authenticates on both sides of needs a
/// second account: the username moves with the password. Checked in as the
/// `$7$` sha512-pbkdf2 hash `mosquitto_passwd` writes, so no test needs that
/// binary at runtime. A mosquitto too old to read the format fails the auth
/// control case at connect; regenerate with
/// `mosquitto_passwd -c -b <file> <user> <password>` per account.
pub const AUTH_PASSWD: &str = "\
brenn-itest:$7$101$iebdWDoklc/lomy/$D6Z40ukuECDWm6zM+OL3bbBA0PnwVcJdi4kQinefi6q87obwcb2/Hv2kfU9x6LphTSUcYVH2umdgMvV2/H0/Qw==
brenn-itest-rotated:$7$101$/VrRzaON6/KYjAhm$9X3+QV4Z4u+LT5jt71wL0B3dZy8PwZqJiXqVBQGIj2HeD5n5/Ags+9YUsTa3y8MGjWL3F1JM3dAQOVsbkr7e2Q==
";

/// The account a credentialed session starts on: username, then password.
pub const AUTH_CREDENTIALS: (&str, &str) = ("brenn-itest", "brenn-itest-password");

/// The account a credential rotation moves to.
pub const ROTATED_CREDENTIALS: (&str, &str) =
    ("brenn-itest-rotated", "brenn-itest-rotated-password");

/// The environment variable naming the broker binary.
///
/// Set by every broker-backed test target to
/// `$(rootpath //bazel/tools:mosquitto)`; nothing else resolves the binary.
pub const MOSQUITTO_BIN_VAR: &str = "BRENN_MOSQUITTO_BIN";

/// The empty OpenSSL config written into each broker's temp directory and
/// named by its `OPENSSL_CONF`, so the host's `/etc/ssl/openssl.cnf` is never
/// read.
const OPENSSL_CONF_FILE: &str = "openssl.cnf";

/// How many ephemeral ports to try before giving up.
///
/// A port is chosen by binding and dropping a listener, so another process can
/// claim it before `mosquitto` binds. Retrying is the mitigation.
const MAX_BIND_RETRIES: usize = 5;

/// Owns the `mosquitto` child process and its temp directory.
///
/// Dropped via `Drop`: kills the process and waits for it to exit.
/// `prctl(PR_SET_PDEATHSIG, SIGTERM)` on spawn ensures the broker is also
/// killed if the test runner process dies abnormally (SIGKILL, Ctrl-C, panic).
pub struct BrokerHarness {
    pub port: u16,
    child: Option<Child>,
    /// Kept alive so broker log / config files outlive the process, and so
    /// [`restart`](Self::restart) can start it again on the same config.
    tempdir: TempDir,
    /// Absolute path to the mosquitto log file for failure diagnostics.
    log_path: std::path::PathBuf,
}

impl BrokerHarness {
    /// Loopback host the broker binds to.
    pub const HOST: &'static str = "127.0.0.1";

    /// Spawn `mosquitto` with the default TLS 1.2+ configuration and wait for it
    /// to become ready.
    ///
    /// # Panics
    ///
    /// - [`MOSQUITTO_BIN_VAR`] unset, or naming something that is not a file.
    /// - `mosquitto` exits before binding for any reason but a port collision;
    ///   the message carries the log tail and the broker's stderr.
    /// - The broker has not logged `running` within 2 seconds.
    pub fn start() -> Self {
        Self::start_with(DEFAULT_CONF_TEMPLATE, &[("acl", DEFAULT_ACL.as_bytes())])
    }

    /// Spawn `mosquitto` on [`AUTH_CONF_TEMPLATE`] with [`AUTH_PASSWD`],
    /// rejecting anonymous clients.
    ///
    /// # Panics
    ///
    /// Same as [`BrokerHarness::start`].
    pub fn start_auth() -> Self {
        Self::start_with(
            AUTH_CONF_TEMPLATE,
            &[
                ("acl", DEFAULT_ACL.as_bytes()),
                ("passwd", AUTH_PASSWD.as_bytes()),
            ],
        )
    }

    /// Spawn `mosquitto` on [`PERSISTENT_CONF_TEMPLATE`]: the default broker,
    /// keeping its sessions across [`stop_keeping_sessions`](Self::stop_keeping_sessions)
    /// and [`restart`](Self::restart).
    ///
    /// # Panics
    ///
    /// Same as [`BrokerHarness::start`].
    pub fn start_persistent() -> Self {
        Self::start_with(PERSISTENT_CONF_TEMPLATE, &[("acl", DEFAULT_ACL.as_bytes())])
    }

    /// Spawn `mosquitto` on `template`, with `extras` written beside it.
    ///
    /// Each `(name, bytes)` pair is written into the broker's temp directory as
    /// `name` at mode 0600 and substituted into the template wherever
    /// `__NAME__` appears — so a template naming `acl_file __ACL__` is served by
    /// an extra called `acl`. The TLS material and `__PORT__` / `__LOG__` /
    /// `__DIR__` (the temp directory itself) are always substituted.
    ///
    /// The template must contain `log_dest file __LOG__` and a `log_type` that
    /// includes `information` (`all` does): readiness is the broker's
    /// `running` line in that log. A template without them starts a broker that
    /// never reports ready, and every start panics at the readiness timeout
    /// with the log printed.
    ///
    /// # Panics
    ///
    /// Same as [`BrokerHarness::start`], plus a template whose substitutions
    /// name a file no extra provides (mosquitto then refuses to start, which
    /// this reports with the log tail), or a template mosquitto rejects before
    /// its log is open (reported with its stderr).
    pub fn start_with(template: &str, extras: &[(&str, &[u8])]) -> Self {
        let tempdir = TempDir::new().expect("failed to create tempdir for mosquitto");
        let tmp = tempdir.path();
        let log_path = tmp.join("mosquitto.log");
        let stderr_path = tmp.join(STDERR_FILE);

        // TLS assets are generated per-run (no key material in the repo). Write
        // the shared CA + server cert/key so mosquitto's cafile/certfile/keyfile
        // resolve to real files, and the empty OpenSSL config its
        // `OPENSSL_CONF` names.
        for (name, contents) in &[
            ("ca.pem", certs::ca_pem()),
            ("server.crt", certs::server_cert_pem()),
            ("server.key", certs::server_key_pem()),
            (OPENSSL_CONF_FILE, ""),
        ] {
            std::fs::write(tmp.join(name), contents)
                .unwrap_or_else(|e| panic!("failed to write generated {name} into tempdir: {e}"));
        }

        // mosquitto warns on (and some versions reject) a world-readable
        // password file; 0600 on every extra makes the question moot.
        let mut substitutions: Vec<(String, String)> = vec![
            ("__CA_PEM__".to_string(), path_str(tmp, "ca.pem")),
            ("__SERVER_CRT__".to_string(), path_str(tmp, "server.crt")),
            ("__SERVER_KEY__".to_string(), path_str(tmp, "server.key")),
            ("__LOG__".to_string(), log_path.display().to_string()),
            ("__DIR__".to_string(), tmp.display().to_string()),
        ];
        for (name, bytes) in extras {
            let path = tmp.join(name);
            std::fs::write(&path, bytes)
                .unwrap_or_else(|e| panic!("failed to write broker asset {name}: {e}"));
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .unwrap_or_else(|e| panic!("failed to chmod broker asset {name}: {e}"));
            substitutions.push((
                format!("__{}__", name.to_ascii_uppercase()),
                path.display().to_string(),
            ));
        }

        let bin = mosquitto_bin();
        let mut last_log_tail = String::new();

        for attempt in 1..=MAX_BIND_RETRIES {
            let port = ephemeral_port();
            let mut config_str = template.replace("__PORT__", &port.to_string());
            for (marker, value) in &substitutions {
                config_str = config_str.replace(marker.as_str(), value);
            }
            std::fs::write(tmp.join(CONF_FILE), &config_str)
                .expect("failed to write mosquitto.conf");

            let mut child = spawn_mosquitto(&bin, tmp);
            eprintln!(
                "[BrokerHarness] {} spawned on port {port} (attempt {attempt})",
                bin.display()
            );

            match Self::await_ready(&mut child, port, attempt, 0, &log_path, &stderr_path) {
                Ready::Bound => {
                    eprintln!("[BrokerHarness] mosquitto ready on port {port}");
                    return Self {
                        port,
                        child: Some(child),
                        tempdir,
                        log_path,
                    };
                }
                Ready::BindCollision(tail) => last_log_tail = tail,
            }
        }

        panic!(
            "BrokerHarness: failed to start mosquitto after {MAX_BIND_RETRIES} attempts; \
             repeated ephemeral-port collisions.\n{}",
            failure_diagnostics(&last_log_tail, &log_path, &stderr_path)
        );
    }

    /// Poll the broker's log past `since` every 25ms, capped at 2s, for the line
    /// mosquitto writes once every listener is bound and listening, watching for
    /// an early exit.
    ///
    /// A bind collision is the one retryable exit: another process took the port
    /// between this harness dropping its probe listener and mosquitto binding.
    /// Every other early exit — a config error, unreadable TLS material — panics
    /// here rather than being retried into a confusing exhaustion message.
    fn await_ready(
        child: &mut Child,
        port: u16,
        attempt: usize,
        since: usize,
        log_path: &Path,
        stderr_path: &Path,
    ) -> Ready {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if read_complete_log(log_path)
                .is_some_and(|log| log_says_running(log.get(since..).unwrap_or_default()))
            {
                return Ready::Bound;
            }
            match child.try_wait() {
                Ok(Some(status)) => {
                    let tail = read_tail_4k(log_path);
                    // TODO(errhandling-restart-collision-classifier-reads-the-previous-runs-log):
                    // the tail spans every start written to this log, not only
                    // this attempt's, so an earlier attempt's collision lines
                    // classify a later exit of any kind as a collision.
                    if tail.contains("Address already in use")
                        || (tail.contains("Error:") && tail.contains("Unable to start"))
                    {
                        eprintln!(
                            "[BrokerHarness] attempt {attempt}: mosquitto exited (bind collision \
                             on port {port}); retrying with a new port. Log tail:\n{tail}"
                        );
                        return Ready::BindCollision(tail);
                    }
                    panic!(
                        "mosquitto exited with status {status} before binding port {port} \
                         (attempt {attempt}; not a bind collision)\n{}",
                        failure_diagnostics(&tail, log_path, stderr_path)
                    );
                }
                Ok(None) => {}
                Err(e) => {
                    panic!("try_wait failed for mosquitto (attempt {attempt}, port {port}): {e}")
                }
            }
            if std::time::Instant::now() > deadline {
                let tail = read_tail_4k(log_path);
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "mosquitto readiness timeout on port {port} (attempt {attempt})\n{}",
                    failure_diagnostics(&tail, log_path, stderr_path)
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }

    /// Kill the broker and wait for exit. Idempotent.
    pub fn stop(&mut self) {
        if let Some(ref mut child) = self.child {
            // kill() fails with ESRCH if the process already exited — benign.
            // wait() failure is also benign in teardown; we just need the zombie
            // reaped.
            let _ = child.kill();
            let _ = child.wait();
        }
        self.child = None;
        eprintln!("[BrokerHarness] mosquitto stopped");
    }

    /// Stop the broker with `SIGTERM` and wait for it to exit: an orderly
    /// shutdown, which closes every client's connection and, on a broker
    /// started with persistence ([`start_persistent`](Self::start_persistent)),
    /// writes its sessions to disk for [`restart`](Self::restart) to read back.
    /// [`stop`](Self::stop)'s `SIGKILL` writes nothing.
    ///
    /// # Panics
    ///
    /// The broker is not running, the signal is refused, or the broker does not
    /// exit within 5 seconds.
    pub fn stop_keeping_sessions(&mut self) {
        self.signal(libc::SIGTERM, "terminate");
        let child = self
            .child
            .as_mut()
            .expect("BrokerHarness::stop_keeping_sessions on a stopped broker");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) => {}
                Err(e) => panic!("try_wait failed for mosquitto after SIGTERM: {e}"),
            }
            assert!(
                std::time::Instant::now() < deadline,
                "mosquitto did not exit within 5s of SIGTERM\nBroker log tail:\n{}",
                self.log_tail()
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        self.child = None;
        eprintln!("[BrokerHarness] mosquitto stopped, sessions kept");
    }

    /// Freeze the broker with `SIGSTOP`: its connections stay open and it
    /// answers nothing, so a publish sent now stays in flight until
    /// [`resume`](Self::resume).
    ///
    /// # Panics
    ///
    /// The broker is not running, or the signal is refused.
    pub fn pause(&self) {
        self.signal(libc::SIGSTOP, "pause");
    }

    /// Thaw a broker [`pause`](Self::pause) froze.
    ///
    /// # Panics
    ///
    /// The broker is not running, or the signal is refused.
    pub fn resume(&self) {
        self.signal(libc::SIGCONT, "resume");
    }

    fn signal(&self, signal: libc::c_int, what: &str) {
        let child = self
            .child
            .as_ref()
            .unwrap_or_else(|| panic!("BrokerHarness::{what} on a stopped broker"));
        let pid = libc::pid_t::try_from(child.id()).expect("a pid fits pid_t");
        // SAFETY: `kill` takes no pointers; `pid` is this harness's own child,
        // not yet reaped, so it names no other process.
        let sent = unsafe { libc::kill(pid, signal) };
        assert_eq!(
            sent,
            0,
            "BrokerHarness::{what}: kill failed: {}",
            std::io::Error::last_os_error()
        );
        eprintln!("[BrokerHarness] mosquitto {what}d");
    }

    /// Start the broker again after [`stop`](Self::stop), on the port and the
    /// configuration it had, appending to the same log: a broker that went
    /// away and came back, as a client of it sees one.
    ///
    /// # Panics
    ///
    /// - The broker is running.
    /// - `mosquitto` exits before binding, a port taken in the meantime
    ///   included, or has not logged `running` within 2 seconds.
    pub fn restart(&mut self) {
        assert!(
            self.child.is_none(),
            "BrokerHarness::restart on a running broker"
        );
        let since = self.log_len();
        let bin = mosquitto_bin();
        let tmp = self.tempdir.path();
        let stderr_path = tmp.join(STDERR_FILE);
        let mut child = spawn_mosquitto(&bin, tmp);
        match Self::await_ready(
            &mut child,
            self.port,
            1,
            since,
            &self.log_path,
            &stderr_path,
        ) {
            Ready::Bound => {}
            // TODO(mqtt-broker-harness-restart-loses-port): nothing held the
            // port from the stop to here, so another socket can have been
            // given it; a collision here is most likely that race.
            Ready::BindCollision(tail) => panic!(
                "BrokerHarness::restart: port {} was taken while the broker was down\n{}",
                self.port,
                failure_diagnostics(&tail, &self.log_path, &stderr_path)
            ),
        }
        eprintln!("[BrokerHarness] mosquitto restarted on port {}", self.port);
        self.child = Some(child);
    }

    /// The tail of the broker's own log, for a test that wants it in a failure
    /// message of its own.
    pub fn log_tail(&self) -> String {
        read_tail_4k(&self.log_path)
    }

    /// The broker log up to its last complete line, read fresh.
    ///
    /// Content matching needs the whole log — the 4 KiB tail form is for
    /// failure messages and can miss lines that scrolled off. What it does not
    /// need is the fragment at the end: `mosquitto` is appending while this
    /// reads, so a snapshot can stop inside a line, and a matcher keyed on a
    /// line's ending would answer about a filter or a topic that is a
    /// truncation of the one being written. Everything past the last newline is
    /// dropped, so every matcher sees whole lines only.
    ///
    /// # Panics
    ///
    /// If the file cannot be read. The harness wrote its path into the config
    /// it started `mosquitto` on, so a missing log is a harness bug.
    pub fn log(&self) -> String {
        read_complete_log(&self.log_path).unwrap_or_else(|| {
            panic!(
                "failed to read the broker log at {}: no such file",
                self.log_path.display()
            )
        })
    }

    /// The length of the current [`log`](Self::log) snapshot, to hand a later
    /// [`wait_for_log`](Self::wait_for_log) so it reads only what the broker
    /// records after this instant.
    ///
    /// Taken before the action under test, this is what makes a broker-side
    /// observation say "the broker did this *now*" rather than "at some point
    /// since it started". The offset is line-aligned, because the snapshot ends
    /// at a newline.
    pub fn log_len(&self) -> usize {
        self.log().len()
    }

    /// Poll the broker's log from `since` until `seen` accepts what it holds,
    /// then return that window. Panics with `msg` and the log tail past
    /// `timeout_secs`.
    ///
    /// `since` is a [`log_len`](Self::log_len) taken before the action under
    /// test, or `0` for the whole log. A wait on the whole log answers "the
    /// broker recorded this at some point since it started", which a fixture
    /// that acts twice, or a case reusing one broker across two reloads, can
    /// satisfy with a line the action under test did not write.
    ///
    /// What this waits on is a fact the broker has recorded about *itself*, so
    /// it is the counterpart, on the broker's side of the wire, of a wait on
    /// what brenn's own session state says. A test asserting that the broker
    /// acted on a packet brenn sent has no other observation available when the
    /// packet's acknowledgement is not attributed in-process.
    ///
    /// Needs `log_type all` in the broker's configuration: at lower levels
    /// mosquitto records neither the packets it received nor the ones it sent.
    /// A broker started without it turns this wait into a timeout.
    ///
    /// Each tick reads the whole file and each matcher rescans it from the
    /// start, so one tick costs O(log size). Fine for a per-test broker whose
    /// log is tens of KiB; a broker left running across many cases, or one on a
    /// high-volume topic, wants a matcher fed only the bytes since the last
    /// read.
    pub async fn wait_for_log(
        &self,
        since: usize,
        timeout_secs: u64,
        msg: &str,
        seen: impl Fn(&str) -> bool,
    ) -> String {
        let seen = &seen;
        super::poll::poll_until(
            timeout_secs,
            || async move {
                let snapshot = self.log();
                let window = snapshot.get(since..).unwrap_or_default().to_string();
                seen(&window).then_some(window)
            },
            || async move { format!("{msg}\nBroker log tail:\n{}", self.log_tail()) },
        )
        .await
    }
}

/// Whether `log` records the broker receiving an UNSUBSCRIBE from `client_id`
/// for exactly `topic_filter` — [`session_client_id`](super::client::session_client_id)
/// for a brenn session.
///
/// At `log_type all` mosquitto brackets the packet it received with
/// `Received UNSUBSCRIBE from <id>` and `Sending UNSUBACK to <id>`, and lists
/// the filters between them one per line, tab-indented. A filter line is read
/// only inside a block opened by this client's id, so one session's withdrawal
/// never reads as another's: a broker with two sessions withdrawing filters is
/// what these suites run, and the id is the only thing that tells them apart.
/// A SUBSCRIBE's filter lines trail a `(QoS n)` and are outside the block
/// besides, so a subscription does not read as its own withdrawal, and
/// requiring the tab immediately before the filter keeps out a filter that is
/// a suffix or a prefix of another.
///
/// The three broker strings it names are pinned against a real broker by
/// `the_matchers_read_a_live_brokers_wording` in `brenn-mqtt`'s integration
/// suite, which is what fails when a `mosquitto` release re-spells one of them
/// rather than this answering a constant.
pub fn log_records_unsubscribe(log: &str, client_id: &str, topic_filter: &str) -> bool {
    log_block_lists(
        log,
        client_id,
        ("UNSUBSCRIBE", "UNSUBACK"),
        &format!("\t{topic_filter}"),
    )
}

/// Whether `log` records the broker receiving a SUBSCRIBE from `client_id`
/// that lists exactly `topic_filter` at `qos` —
/// [`session_client_id`](super::client::session_client_id) for a brenn session.
///
/// At `log_type all` mosquitto brackets the packet with
/// `Received SUBSCRIBE from <id>` and `Sending SUBACK to <id>`, and lists each
/// filter between them on a tab-indented line trailed by `(QoS n)` — the QoS
/// the SUBSCRIBE requested. As in [`log_records_unsubscribe`], a filter line is
/// read only inside a block opened by this client's id, and the tab before the
/// filter and the QoS after it keep out a filter that is a prefix or a suffix
/// of another.
///
/// The broker strings it names are pinned against a real broker by
/// `the_matchers_read_a_live_brokers_wording` in `brenn-mqtt`'s integration
/// suite.
pub fn log_records_subscribe_at(log: &str, client_id: &str, topic_filter: &str, qos: u8) -> bool {
    log_block_lists(
        log,
        client_id,
        ("SUBSCRIBE", "SUBACK"),
        &format!("\t{topic_filter} (QoS {qos})"),
    )
}

/// Whether `log` holds a line ending in `listed` inside a block mosquitto
/// opens with `Received <received> from <client_id>` and closes with
/// `Sending <sent> to <client_id>`.
///
/// A block opened by another client's id is skipped whole, so one session's
/// packet never reads as another's.
fn log_block_lists(
    log: &str,
    client_id: &str,
    (received, sent): (&str, &str),
    listed: &str,
) -> bool {
    let any_opening = format!("Received {received} from");
    let opening = format!("{any_opening} {client_id}");
    let closing = format!("Sending {sent} to {client_id}");
    let mut inside = false;
    for line in log.lines() {
        if line.contains(&any_opening) {
            inside = line.ends_with(&opening);
            continue;
        }
        if !inside {
            continue;
        }
        if line.ends_with(listed) {
            return true;
        }
        if line.ends_with(&closing) {
            inside = false;
        }
    }
    false
}

/// Whether `log` records the broker receiving an orderly DISCONNECT from
/// `client_id` — [`session_client_id`](super::client::session_client_id) for a
/// brenn session.
///
/// The sibling of [`log_records_unsubscribe`] for the other packet a stopping
/// supervisor sends, and the only account available of the fact: brenn drops
/// the session's state as it stops, so nothing in-process afterwards says
/// whether the DISCONNECT reached the broker. A session the broker lost instead
/// — killed, or timed out — is logged as a socket error rather than as this
/// line, so a supervisor that never drained its DISCONNECT does not read as one
/// that did.
///
/// The id is matched to the end of the line, so one client id that is a prefix
/// of another is not it. The wording is pinned against a real broker by
/// `the_disconnect_matcher_reads_a_live_brokers_wording` in `brenn-mqtt`'s
/// integration suite.
pub fn log_records_disconnect(log: &str, client_id: &str) -> bool {
    let received = format!("Received DISCONNECT from {client_id}");
    log.lines().any(|line| line.ends_with(&received))
}

/// Whether `log` records an orderly DISCONNECT from `client_id` and records it
/// *before* any session connects under that same id.
///
/// The claim a restart makes at the broker: the predecessor's DISCONNECT is
/// drained before the successor's CONNECT, because both carry one MQTT client
/// id and a broker that sees the CONNECT first performs a takeover — it kicks
/// one of the two sessions and the persistent session's queued QoS-1 messages
/// go with it. The supervisor's own reconnect loop then heals the connection,
/// so every in-process health check still passes: the order is the only place
/// the difference shows.
///
/// Read over a window opened before the restart, so the first connect line in
/// it is the successor's. Both wordings are pinned against a real broker by
/// `the_disconnect_matcher_reads_a_live_brokers_wording` in `brenn-mqtt`'s
/// integration suite.
pub fn log_records_disconnect_before_reconnect(log: &str, client_id: &str) -> bool {
    let disconnected = format!("Received DISCONNECT from {client_id}");
    let connected = format!(" as {client_id} (");
    for line in log.lines() {
        if line.contains(&connected) {
            return false;
        }
        if line.ends_with(&disconnected) {
            return true;
        }
    }
    false
}

/// Whether `log` records the broker sending `ack` to `client_id` and, after
/// it, receiving an orderly DISCONNECT from that same client.
/// `ack` is the packet that closes the exchange, `PUBACK` for QoS 1 and
/// `PUBCOMP` for QoS 2. Only the first DISCONNECT from `client_id` counts, and
/// a client id that is a strict prefix of another does not match it.
///
/// Both wordings are pinned against a real broker by the
/// `an_answer_after_the_stop_precedes_the_disconnect_*` cases in `brenn-mqtt`'s
/// integration suite.
pub fn log_records_disconnect_after(log: &str, client_id: &str, ack: &str) -> bool {
    let answered = format!("Sending {ack} to {client_id} (");
    let disconnected = format!("Received DISCONNECT from {client_id}");
    let mut answer_seen = false;
    for line in log.lines() {
        if line.contains(&answered) {
            answer_seen = true;
        } else if line.ends_with(&disconnected) {
            return answer_seen;
        }
    }
    false
}

/// Whether `log` records the broker accepting a connection from `client_id`:
/// mosquitto's `New client connected from <addr> as <id> (p5, c0, k30).`
///
/// The wording is the one [`log_records_disconnect_before_reconnect`] reads
/// as a connect, pinned with it by
/// `the_disconnect_matcher_reads_a_live_brokers_wording` in `brenn-mqtt`'s
/// integration suite.
pub fn log_records_connect(log: &str, client_id: &str) -> bool {
    let connected = format!(" as {client_id} (");
    log.lines().any(|line| line.contains(&connected))
}

/// Whether `log` records the broker answering a CONNECT from `client_id` with
/// a CONNACK whose Session Present flag is `session_present` and whose reason
/// is Success — [`session_client_id`](super::client::session_client_id) for a
/// brenn session.
///
/// At `log_type all` mosquitto writes `Sending CONNACK to <id> (<flag>, <reason>)`,
/// the flag being the CONNACK's acknowledge flags, which hold Session Present
/// alone. The id is matched up to the bracket, so one client id that is a
/// prefix of another is not it.
pub fn log_records_connack(log: &str, client_id: &str, session_present: bool) -> bool {
    let sending = format!(
        "Sending CONNACK to {client_id} ({}, 0)",
        u8::from(session_present)
    );
    log.lines().any(|line| line.ends_with(&sending))
}

/// Whether `log` records the broker sending a PUBLISH on `topic` to
/// `subscriber` — the MQTT client id of the session that should have received
/// it, [`session_client_id`](super::client::session_client_id) for a brenn one.
///
/// The inbound counterpart — `Received PUBLISH from` — is the publisher's own
/// line and does not match, so a test's publish on a topic never reads as the
/// broker having delivered it to anyone. The topic is matched with mosquitto's
/// own quotes around it, so one topic that is a prefix of another is not it, and
/// the client id is matched up to the bracket that opens the packet's fields, so
/// one client id that is a prefix of another is not it either.
pub fn log_records_publish_to_subscriber(log: &str, subscriber: &str, topic: &str) -> bool {
    let quoted = format!("'{topic}'");
    let sending = format!("Sending PUBLISH to {subscriber} (");
    log.lines()
        .any(|line| line.contains(&sending) && line.contains(&quoted))
}

/// Whether `log` records the broker receiving a PUBLISH on `topic` from
/// `publisher` — [`session_client_id`](super::client::session_client_id) for a
/// brenn session: the broker's own account of what that session sent.
///
/// The outbound counterpart, `Sending PUBLISH to`, does not match. The topic
/// and the client id are delimited as in [`log_records_publish_to_subscriber`].
pub fn log_records_publish_from(log: &str, publisher: &str, topic: &str) -> bool {
    log_publishes_from(log, publisher, topic) > 0
}

/// How many PUBLISH packets on `topic` `log` records the broker receiving from
/// `publisher`, read as [`log_records_publish_from`] reads one.
pub fn log_publishes_from(log: &str, publisher: &str, topic: &str) -> usize {
    let quoted = format!("'{topic}'");
    let received = format!("Received PUBLISH from {publisher} (");
    log.lines()
        .filter(|line| line.contains(&received) && line.contains(&quoted))
        .count()
}

/// Whether `log` holds the line mosquitto writes after every listener is bound
/// and listening: `mosquitto version <v> running`.
fn log_says_running(log: &str) -> bool {
    complete_lines(log)
        .lines()
        .any(|line| line.contains("mosquitto version ") && line.ends_with(" running"))
}

/// The broker log at `path` up to its last complete line, or `None` if the
/// broker has not created it yet.
///
/// # Panics
///
/// On any read error but the file not existing.
fn read_complete_log(path: &Path) -> Option<String> {
    match std::fs::read_to_string(path) {
        Ok(raw) => Some(complete_lines(&raw).to_string()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => panic!("failed to read the broker log at {}: {e}", path.display()),
    }
}

/// `log` up to and including its last newline — the lines `mosquitto` has
/// finished writing. Empty when nothing complete has been written yet.
fn complete_lines(log: &str) -> &str {
    match log.rfind('\n') {
        Some(last) => &log[..=last],
        None => "",
    }
}

impl Drop for BrokerHarness {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The config file a harness writes into its temp directory.
const CONF_FILE: &str = "mosquitto.conf";

/// The file a harness's `mosquitto` writes its stderr to.
const STDERR_FILE: &str = "mosquitto.stderr";

/// Spawn `bin` on the config in `tmp`, its stderr into the file there.
///
/// Everything mosquitto reports before `log_dest file` is open — a config it
/// cannot read, an unknown directive — goes to stderr and nowhere else, so it
/// is kept for the failure messages.
fn spawn_mosquitto(bin: &Path, tmp: &Path) -> Child {
    let stderr_path = tmp.join(STDERR_FILE);
    let stderr_file = std::fs::File::create(&stderr_path)
        .unwrap_or_else(|e| panic!("failed to create {}: {e}", stderr_path.display()));
    let mut cmd = Command::new(bin);
    cmd.arg("-c")
        .arg(tmp.join(CONF_FILE))
        .env("OPENSSL_CONF", tmp.join(OPENSSL_CONF_FILE))
        .stdout(Stdio::null())
        .stderr(stderr_file);

    // SAFETY: prctl is a simple syscall with no allocator interaction.
    // Linux-only, which this project is.
    unsafe {
        cmd.pre_exec(|| {
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM, 0, 0, 0);
            Ok(())
        });
    }

    cmd.spawn()
        .unwrap_or_else(|e| panic!("failed to spawn {}: {e}", bin.display()))
}

/// The outcome of one readiness poll: running, or exited on a port that was
/// taken.
enum Ready {
    Bound,
    BindCollision(String),
}

/// The broker binary [`MOSQUITTO_BIN_VAR`] names, made absolute.
///
/// Bazel hands over a path relative to the runfiles root, which is the test's
/// working directory; the absolute form is what the spawn line and every panic
/// print, so a reader can open it.
///
/// # Panics
///
/// If the variable is unset, or names something that is not a file.
fn mosquitto_bin() -> PathBuf {
    let raw = std::env::var_os(MOSQUITTO_BIN_VAR).unwrap_or_else(|| {
        panic!(
            "{MOSQUITTO_BIN_VAR} is unset: a broker test target sets it to \
             `$(rootpath //bazel/tools:mosquitto)` (//brenn-mqtt:mqtt_integration, \
             //brenn-bootstrap:brenn-bootstrap_mqtt_broker_test). Either the target lost its \
             `env` entry, or the broker gate was set by hand without it"
        )
    });
    let bin = std::path::absolute(&raw)
        .unwrap_or_else(|e| panic!("{MOSQUITTO_BIN_VAR}={raw:?} cannot be made absolute: {e}"));
    assert!(
        bin.is_file(),
        "{MOSQUITTO_BIN_VAR} names {}, which is not a file: the test target lost \
         `//bazel/tools:mosquitto` from its `data`",
        bin.display()
    );
    bin
}

/// The log tail and the broker's stderr, each under a heading naming its file.
fn failure_diagnostics(log_tail: &str, log_path: &Path, stderr_path: &Path) -> String {
    format!(
        "Log ({}):\n{log_tail}\nstderr ({}):\n{}",
        log_path.display(),
        stderr_path.display(),
        read_stderr(stderr_path)
    )
}

/// The broker's stderr, whole: it holds a line or two, written before exit.
///
/// # Panics
///
/// If the file cannot be read; the harness created it before spawning.
fn read_stderr(path: &Path) -> String {
    let bytes = std::fs::read(path)
        .unwrap_or_else(|e| panic!("failed to read mosquitto stderr {}: {e}", path.display()));
    String::from_utf8_lossy(&bytes).into_owned()
}

fn path_str(dir: &std::path::Path, name: &str) -> String {
    dir.join(name).display().to_string()
}

/// Bind an ephemeral port and drop the listener, reporting the number.
///
/// The window between the drop and mosquitto's own bind is what
/// [`MAX_BIND_RETRIES`] covers.
fn ephemeral_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("failed to bind ephemeral port");
    let port = listener.local_addr().expect("local_addr").port();
    drop(listener);
    port
}

fn read_tail_4k(path: &std::path::Path) -> String {
    let mut file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(_) => return "<log file not found>".to_string(),
    };
    let len = file.metadata().map(|m| m.len()).unwrap_or(0);
    if len > 4096 {
        use std::io::Seek;
        // seek failure means we read from the beginning — still useful, just
        // not the tail.
        let _ = file.seek(std::io::SeekFrom::End(-4096));
    }
    let mut buf = String::new();
    let _ = file.read_to_string(&mut buf); // best-effort; empty on I/O error
    buf
}

#[cfg(test)]
mod tests {
    use super::{
        complete_lines, log_publishes_from, log_records_disconnect_after,
        log_records_disconnect_before_reconnect, log_records_publish_from,
        log_records_publish_to_subscriber, log_records_subscribe_at, log_records_unsubscribe,
        log_says_running, read_complete_log,
    };

    /// A broker's start-up in mosquitto's own shape, up to the line written once
    /// its listener is bound.
    const START_UP: &str = "\
1700000000: mosquitto version 2.0.22 starting
1700000000: Config loaded from /tmp/x/mosquitto.conf.
1700000000: Opening ipv4 listen socket on port 36992.
1700000000: mosquitto version 2.0.22 running
";

    /// A start-up that lost its port to another listener.
    const COLLISION: &str = "\
1700000000: mosquitto version 2.0.22 starting
1700000000: Config loaded from /tmp/x/mosquitto.conf.
1700000000: Opening ipv4 listen socket on port 36992.
1700000000: Error: Address already in use
";

    #[test]
    fn the_running_line_is_readiness() {
        assert!(log_says_running(START_UP));
    }

    #[test]
    fn start_up_without_the_running_line_is_not_ready() {
        let before = START_UP
            .strip_suffix("1700000000: mosquitto version 2.0.22 running\n")
            .unwrap();
        assert!(!log_says_running(before));
        assert!(!log_says_running(COLLISION));
    }

    #[test]
    fn a_torn_running_line_is_not_ready() {
        let torn = START_UP.strip_suffix("ing\n").unwrap();
        assert!(torn.ends_with("mosquitto version 2.0.22 runn"));
        assert!(!log_says_running(torn));
    }

    #[test]
    fn a_log_not_yet_opened_reads_as_none() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("mosquitto.log");
        assert_eq!(read_complete_log(&path), None);
        let torn = START_UP.strip_suffix("ing\n").unwrap();
        std::fs::write(&path, torn).unwrap();
        assert_eq!(
            read_complete_log(&path),
            Some(complete_lines(torn).to_string())
        );
    }

    /// One `log_type all` transcript in mosquitto's own shape: a SUBSCRIBE for
    /// three filters, an UNSUBSCRIBE for one of them, a publish delivered on one
    /// of the remaining two, and a second session withdrawing a filter of its
    /// own.
    ///
    /// A literal rather than a captured file so the matchers can be read
    /// against a fixed shape with no broker running. What it pins is the
    /// matchers *against this shape*, which is mosquitto's wording as of the
    /// version measured — both sides of the pairing are written here, so a
    /// broker release that renames a line leaves these cases green. The case
    /// that fails on such a rename is
    /// `the_matchers_read_a_live_brokers_wording` in
    /// `tests/mqtt_integration.rs`, which puts the same two matchers on a log an
    /// actual broker wrote.
    const TRANSCRIPT: &str = "\
1700000000: New client connected from 10.0.0.1:36992 as alice (p2, c1, k60).
1700000000: Received SUBSCRIBE from alice
1700000000: \tbrenn/itest/one (QoS 1)
1700000000: alice 1 brenn/itest/one
1700000000: \tbrenn/itest/one/deep (QoS 1)
1700000000: alice 1 brenn/itest/one/deep
1700000000: \tbrenn/itest/two (QoS 1)
1700000000: alice 1 brenn/itest/two
1700000000: Sending SUBACK to alice
1700000001: Received UNSUBSCRIBE from alice
1700000001: \tbrenn/itest/one
1700000001: alice brenn/itest/one
1700000001: Sending UNSUBACK to alice
1700000002: Received PUBLISH from bob (d0, q1, r0, m1, 'brenn/itest/two', ... (4 bytes))
1700000002: Sending PUBLISH to alice (d0, q1, r0, m1, 'brenn/itest/two', ... (4 bytes))
1700000002: Sending PUBACK to bob (m1, rc0)
1700000003: Received PUBLISH from bob (d0, q1, r0, m2, 'brenn/itest/one', ... (4 bytes))
1700000004: New client connected from 10.0.0.1:36994 as carol (p2, c1, k60).
1700000004: Received SUBSCRIBE from carol
1700000004: \tbrenn/itest/other (QoS 1)
1700000004: carol 1 brenn/itest/other
1700000004: Sending SUBACK to carol
1700000005: Received UNSUBSCRIBE from carol
1700000005: \tbrenn/itest/other
1700000005: carol brenn/itest/other
1700000005: Sending UNSUBACK to carol
";

    #[test]
    fn a_subscribe_is_read_at_the_qos_it_requested() {
        assert!(log_records_subscribe_at(
            TRANSCRIPT,
            "alice",
            "brenn/itest/one",
            1
        ));
        assert!(log_records_subscribe_at(
            TRANSCRIPT,
            "alice",
            "brenn/itest/two",
            1
        ));
        assert!(
            !log_records_subscribe_at(TRANSCRIPT, "alice", "brenn/itest/one", 0),
            "another QoS is not it",
        );
        assert!(
            !log_records_subscribe_at(TRANSCRIPT, "alice", "brenn/itest/on", 1),
            "a prefix of a listed filter is not it",
        );
        assert!(
            !log_records_subscribe_at(TRANSCRIPT, "alice", "itest/one", 1),
            "nor a suffix",
        );
        assert!(
            !log_records_subscribe_at(TRANSCRIPT, "alice", "brenn/itest/other", 1),
            "another session's filter is not this session's",
        );
        assert!(log_records_subscribe_at(
            TRANSCRIPT,
            "carol",
            "brenn/itest/other",
            1
        ));
        assert!(
            !log_records_subscribe_at(TRANSCRIPT, "ali", "brenn/itest/one", 1),
            "a client id that is a prefix of the subscriber's is not it",
        );
    }

    /// The restart shape: one session under `brenn:ha` disconnects and another
    /// connects under the same id, in that order, with an unrelated session's
    /// traffic interleaved.
    const RESTART: &str = "\
1700000000: Received DISCONNECT from brenn:ha
1700000000: Client brenn:ha disconnected.
1700000001: New client connected from 10.0.0.1:36992 as brenn:ha (p2, c0, k30).
1700000001: Received SUBSCRIBE from brenn:ha
";

    #[test]
    fn a_disconnect_before_the_successors_connect_is_the_restart_order() {
        assert!(log_records_disconnect_before_reconnect(RESTART, "brenn:ha"));
    }

    #[test]
    fn a_connect_before_the_disconnect_is_not() {
        let takeover = "\
1700000000: New client connected from 10.0.0.1:36992 as brenn:ha (p2, c0, k30).
1700000000: Received DISCONNECT from brenn:ha
";
        assert!(!log_records_disconnect_before_reconnect(
            takeover, "brenn:ha"
        ));
    }

    #[test]
    fn a_window_with_neither_packet_makes_no_claim() {
        assert!(!log_records_disconnect_before_reconnect(
            TRANSCRIPT, "brenn:ha"
        ));
    }

    /// A clean stop in mosquitto's shape: a QoS 1 PUBLISH answered, then the
    /// session's DISCONNECT, with another session's acknowledgement before it.
    const ANSWERED_STOP: &str = "\
1700000000: Sending PUBACK to brenn:hall (m1, rc0)
1700000001: Received PUBLISH from brenn:ha (d0, q1, r0, m1, 'brenn/itest/t', ... (2 bytes))
1700000001: Sending PUBACK to brenn:ha (m1, rc0)
1700000001: Received DISCONNECT from brenn:ha
1700000001: Client brenn:ha disconnected.
";

    #[test]
    fn an_acknowledgement_before_the_disconnect_is_found() {
        assert!(log_records_disconnect_after(
            ANSWERED_STOP,
            "brenn:ha",
            "PUBACK"
        ));
    }

    #[test]
    fn a_disconnect_before_the_acknowledgement_is_not() {
        let unanswered = "\
1700000001: Received DISCONNECT from brenn:ha
1700000002: Sending PUBACK to brenn:ha (m1, rc0)
";
        assert!(!log_records_disconnect_after(
            unanswered, "brenn:ha", "PUBACK"
        ));
    }

    #[test]
    fn another_acknowledgement_or_another_client_is_not_the_answer() {
        assert!(!log_records_disconnect_after(
            ANSWERED_STOP,
            "brenn:ha",
            "PUBCOMP"
        ));
        // `brenn:hall`'s acknowledgement is the only one before this DISCONNECT.
        let other_only = ANSWERED_STOP.replace("Sending PUBACK to brenn:ha (", "Sending X (");
        assert!(!log_records_disconnect_after(
            &other_only,
            "brenn:ha",
            "PUBACK"
        ));
        assert!(!log_records_disconnect_after(
            ANSWERED_STOP,
            "brenn:h",
            "PUBACK"
        ));
    }

    #[test]
    fn an_unsubscribed_filter_is_found() {
        assert!(log_records_unsubscribe(
            TRANSCRIPT,
            "alice",
            "brenn/itest/one"
        ));
    }

    #[test]
    fn a_filter_only_ever_subscribed_is_not_an_unsubscribe() {
        assert!(!log_records_unsubscribe(
            TRANSCRIPT,
            "alice",
            "brenn/itest/two"
        ));
    }

    #[test]
    fn an_unsubscribe_by_another_client_is_not_this_clients() {
        // `carol` withdrew it; `alice` never held it.
        assert!(log_records_unsubscribe(
            TRANSCRIPT,
            "carol",
            "brenn/itest/other"
        ));
        assert!(!log_records_unsubscribe(
            TRANSCRIPT,
            "alice",
            "brenn/itest/other"
        ));
    }

    #[test]
    fn a_client_id_sharing_a_prefix_with_the_unsubscriber_is_not_found() {
        assert!(!log_records_unsubscribe(
            TRANSCRIPT,
            "ali",
            "brenn/itest/one"
        ));
    }

    #[test]
    fn a_filter_sharing_a_prefix_with_the_unsubscribed_one_is_not_found() {
        // Either direction: the unsubscribed filter extended, and the
        // unsubscribed filter truncated.
        assert!(!log_records_unsubscribe(
            TRANSCRIPT,
            "alice",
            "brenn/itest/one/deep"
        ));
        assert!(!log_records_unsubscribe(TRANSCRIPT, "alice", "brenn/itest"));
    }

    #[test]
    fn a_filter_that_is_a_suffix_of_the_unsubscribed_one_is_not_found() {
        assert!(!log_records_unsubscribe(TRANSCRIPT, "alice", "itest/one"));
    }

    #[test]
    fn a_topic_the_broker_sent_on_is_found() {
        assert!(log_records_publish_to_subscriber(
            TRANSCRIPT,
            "alice",
            "brenn/itest/two"
        ));
    }

    #[test]
    fn a_topic_only_received_from_a_publisher_is_not_a_send() {
        assert!(!log_records_publish_to_subscriber(
            TRANSCRIPT,
            "alice",
            "brenn/itest/one"
        ));
    }

    #[test]
    fn a_send_to_another_subscriber_is_not_a_send_to_this_one() {
        // `bob` is the publisher in the transcript: the broker sent nothing to
        // it, and the topic alone would have matched.
        assert!(!log_records_publish_to_subscriber(
            TRANSCRIPT,
            "bob",
            "brenn/itest/two"
        ));
    }

    #[test]
    fn a_client_id_sharing_a_prefix_with_the_subscriber_is_not_found() {
        assert!(!log_records_publish_to_subscriber(
            TRANSCRIPT,
            "ali",
            "brenn/itest/two"
        ));
    }

    #[test]
    fn a_topic_sharing_a_prefix_with_the_sent_one_is_not_found() {
        assert!(!log_records_publish_to_subscriber(
            TRANSCRIPT,
            "alice",
            "brenn/itest/two/deep"
        ));
        assert!(!log_records_publish_to_subscriber(
            TRANSCRIPT,
            "alice",
            "brenn/itest"
        ));
    }

    #[test]
    fn a_fragment_past_the_last_newline_is_not_a_line() {
        let torn = "1700000001: Received UNSUBSCRIBE from alice\n1700000001: \tbrenn/itest";
        assert_eq!(
            complete_lines(torn),
            "1700000001: Received UNSUBSCRIBE from alice\n"
        );
        assert_eq!(complete_lines("1700000001: Rec"), "");
        // The fragment is a truncation of the filter being written, and a
        // matcher keyed on a line's ending would answer about it.
        assert!(log_records_unsubscribe(torn, "alice", "brenn/itest"));
        assert!(!log_records_unsubscribe(
            complete_lines(torn),
            "alice",
            "brenn/itest"
        ));
    }

    #[test]
    fn a_received_publish_is_counted_for_its_publisher_and_topic() {
        assert_eq!(log_publishes_from(TRANSCRIPT, "bob", "brenn/itest/two"), 1);
        assert!(log_records_publish_from(
            TRANSCRIPT,
            "bob",
            "brenn/itest/one"
        ));
        let twice = format!(
            "{TRANSCRIPT}1700000006: Received PUBLISH from bob (d0, q1, r0, m3, \
             'brenn/itest/two', ... (4 bytes))\n"
        );
        assert_eq!(log_publishes_from(&twice, "bob", "brenn/itest/two"), 2);
    }

    #[test]
    fn a_sent_publish_or_a_prefix_is_not_a_received_one() {
        // `alice` was sent `two`; she published nothing.
        assert!(!log_records_publish_from(
            TRANSCRIPT,
            "alice",
            "brenn/itest/two"
        ));
        assert!(!log_records_publish_from(
            TRANSCRIPT,
            "bo",
            "brenn/itest/two"
        ));
        assert!(!log_records_publish_from(TRANSCRIPT, "bob", "brenn/itest"));
        assert!(!log_records_publish_from(
            TRANSCRIPT,
            "bob",
            "brenn/itest/two/deep"
        ));
    }
}
