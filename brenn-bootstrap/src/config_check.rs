//! `brenn config-check <file>`: would the server load this config file?
//!
//! Two layers. First the file goes through the same path `--config` boots from —
//! parse, resolve, derive, lower — with diagnostics rendered instead of a panic
//! ([`brenn_lib::config::check_config`]). Then the lowered configuration goes
//! through the whole messaging planner ([`resolve_messaging_offline`]), which
//! reads nothing but the configuration, so the consumer gates and the
//! per-instance surface gates — grant/binding coherence, chrome placement —
//! decide the verdict here rather than only at a service start. A placed
//! instance's ACL containment within its surface is the front end's, refused in
//! derive before either offline pass runs.
//!
//! Between the two runs the document half of webhook resolution
//! ([`brenn_lib::webhook::resolve_webhook_identities`]), which answers every
//! endpoint gate a document determines — slug charset and uniqueness, mount
//! uniqueness, ownership, signature-scheme shape, replay-protection config —
//! and whose replay store paths the messaging pass is then handed for the
//! store-aliasing check.
//!
//! Environment facts remain out of scope: the passes that stat a path, read a
//! secret, or touch the DB are excluded by name on
//! [`resolve_messaging_offline`]. A workstation must be able to check a config
//! destined for another host. What the check does read is exactly its declared
//! inputs: the root document, and the module roots its packaged imports resolve
//! against.
//!
//! Which config-carrying mounts are part of the document is a declared input
//! too, and the two forms name them differently. A `--mounts` check reads the
//! mounts document's own names, which is the host's declaration and the whole
//! answer. A `--modules` check reads the mounted roots `--mounted` names and no
//! others, so a root declaring a ceiling `principal` is refused by that form —
//! the ceiling is dead config until a mount is under it — until one is given.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::path::Path;

use brenn_lib::config::{BrennConfig, Roots, check_config, deployment_inputs};
use brenn_lib::panic_util::{CONFIG_REFUSAL, catch_quietly, panic_message};
use brenn_messaging_boot::resolve_messaging_offline;

/// The roots a config tool certifies against, from whichever of the two flag
/// families the operator used.
///
/// Precondition: `Cli::validate` has already refused both flags at once.
/// A declared mount that is not installed is an `Err`, because a check against
/// roots the host does not have is a check of nothing. Neither flag yields the
/// empty workstation list — a document with no packaged import needs no root.
///
/// The two forms differ in more than the module list: `--mounts` is the host's
/// own declaration, so the config-carrying mounts it names are part of the
/// document the check compiles and no second source of them is admitted, while
/// `--modules` has no document to read them off and takes them from
/// `--mounted NAME=PRINCIPAL=DIR` instead — one per config-carrying mount the
/// deployment's mounts document declares, in declaration order.
pub fn tool_roots(
    mounts: Option<&Path>,
    modules: &[std::path::PathBuf],
    mounted: &[String],
) -> Result<Roots, String> {
    let Some(path) = mounts else {
        let config_roots = mounted
            .iter()
            .map(|flag| brenn_lib::config::mounted_flag(flag))
            .collect::<Result<Vec<_>, String>>()?;
        return Ok(Roots::modules(modules.to_vec().into(), config_roots));
    };
    brenn_lib::config::try_load_mounts(Some(path)).map(|mounts| mounts.roots)
}

// TODO(config-check-agent-tool-grant-unchecked): no tool registry is built
// here, so an agent's `tool` grant naming no tool passes this check and is
// refused at boot by `ToolRegistry::validate_config`.
/// Check one config file, print the verdict. Returns whether it would load.
///
/// Strictly stronger than [`check_config`]: a document that compiles and lowers
/// clean can still be refused here, by a messaging gate that reads only the
/// configuration.
pub fn run_config_check(file: &Path, roots: &Roots) -> bool {
    let inputs = deployment_inputs(file, roots);
    let document = match check_config(&inputs) {
        Ok(document) => document,
        Err(report) => {
            eprintln!("{report}");
            return false;
        }
    };
    // The resolver panics on these, but this tool cannot run it: the resolver
    // stats paths and reads secrets, and a workstation must be able to check a
    // config destined for another host.
    let refusal = brenn_lib::config::pwa_push_grant_without_section(&document.config)
        .or_else(|| brenn_lib::config::missing_compaction_settings(&document.config));
    if let Some(refusal) = refusal {
        eprintln!("{}: refused:\n{refusal}", file.display());
        return false;
    }
    let replay_store_paths = match webhook_document_outcome(&document.config) {
        Ok(paths) => paths,
        Err(message) => {
            eprintln!("{}: refused:\n{message}", file.display());
            return false;
        }
    };
    match offline_messaging_outcome(&document.config, &replay_store_paths) {
        Ok(advisories) => {
            // Advice, not a verdict: the document is a config either way, and
            // this tool is the last place before a deploy where an operator
            // reads anything the passes have to say.
            for advisory in &advisories {
                eprintln!("{}: warning: {advisory}", file.display());
            }
            for note in unchecked_user_notes(&document.config) {
                eprintln!("{}: note: {note}", file.display());
            }
            // The hash names the whole tree that was checked, not just the
            // root file, so an operator can hold what they certified against
            // what a running process says it is projecting.
            println!(
                "{}: ok document_sha256={}",
                file.display(),
                document.document_sha256
            );
            true
        }
        Err(message) => {
            // Neutral framing on purpose: nothing has been started or stopped
            // here, and the refusals these passes raise are no longer only about
            // messaging resolution — a missing self-description stamp comes
            // through this arm too. The message names its own lane.
            eprintln!("{}: refused:\n{message}", file.display());
            false
        }
    }
}

/// One note per user the document names whose registration only boot can
/// check: location-channel users, then `api_key_provider` account users.
fn unchecked_user_notes(config: &BrennConfig) -> Vec<String> {
    let locations = brenn_messaging_boot::device_location_users_named_in(config)
        .into_iter()
        .map(|user| unchecked_location_user(&user));
    let accounts = brenn_lib::config::api_key_account_users(config)
        .into_iter()
        .map(|user| unchecked_key_account_user(&user));
    locations.chain(accounts).collect()
}

/// What the check says about a port bound to `user`'s location channel: the
/// channel exists once per registered user, and this tool has no users table.
fn unchecked_location_user(user: &str) -> String {
    format!(
        "a port binds {}; the channel exists only if user {user:?} is registered, \
         which boot checks and this tool cannot",
        brenn_lib::messaging::device_location_address(user),
    )
}

/// What the check says about an `api_key_provider` account bound to `user`:
/// boot refuses an account whose user is not registered, and this tool has no
/// users table.
fn unchecked_key_account_user(user: &str) -> String {
    format!(
        "an api_key_provider account names user {user:?}; boot refuses it unless the user is \
         registered, which this tool cannot check"
    )
}

/// Run the document half of webhook resolution, returning the replay store
/// paths its endpoints declare, or the refusal text if it refused.
///
/// The gates here decide the verdict on a workstation, the same way the
/// messaging planner's do: every one of them is a fact about the document. The
/// host half — reading each key's and token's `secret_file` — is what stays out,
/// so a config destined for another host still checks clean here.
///
/// The catch is the same narrow one [`offline_messaging_outcome`] makes, for the
/// same reason: the asserts are the single source of the refusal text.
///
/// # Panics
///
/// On a payload [`refusal_text`] does not read as a refusal.
fn webhook_document_outcome(config: &BrennConfig) -> Result<Vec<std::path::PathBuf>, String> {
    catch_quietly(AssertUnwindSafe(|| {
        let (identities, _app_stamps) = brenn_lib::webhook::resolve_webhook_identities(
            &config.webhook_endpoints,
            &config.apps,
            &config.wasm_consumers,
            &config.wasm,
            &config.messaging,
        );
        brenn_lib::webhook::webhook_store_paths(identities.values())
    }))
    .map_err(refusal_text)
}

/// Run the offline messaging resolution, returning its advisories, or the
/// refusal text if it refused.
///
/// The resolution asserts panic by design — the config is operator-authored and
/// the server's answer to a bad one is to die — but the check tool reports. So
/// the unwind is caught here, deliberately and narrowly: those asserts are the
/// single source of the refusal text, and re-stating them as `Result`s would
/// fork every message.
///
/// The default panic hook would print its own `thread '…' panicked at …` line
/// before the report, leaving the gate's output carrying two competing refusal
/// texts, so the catch goes through
/// [`catch_quietly`](brenn_lib::panic_util::catch_quietly), which silences this
/// thread's hook for exactly this call.
///
/// # Panics
///
/// On a payload [`refusal_text`] does not read as a refusal — a host bug rather
/// than a config verdict.
fn offline_messaging_outcome(
    config: &BrennConfig,
    replay_store_paths: &[std::path::PathBuf],
) -> Result<Vec<String>, String> {
    catch_quietly(AssertUnwindSafe(|| {
        resolve_messaging_offline(config, replay_store_paths)
            .map(|advisory| advisory.to_string())
            .into_iter()
            .collect::<Vec<String>>()
    }))
    .map_err(refusal_text)
}

/// How every refusal in the offline messaging passes starts.
///
/// A refusal and a bug both arrive here as text — `unwrap()` on `None`, an index
/// out of bounds and an integer overflow all carry a `String` payload, exactly
/// as a formatted `assert!` message does — so the payload's type cannot tell
/// them apart. The text can: every assert in those passes names the config it
/// is refusing, and it does so in one of these spellings — `config: …` for the
/// resolvers, and one per `AttachOwner` `Display` arm for the attach-policy
/// lowering, which prefixes its asserts with the principal it is lowering for.
/// A new owner arm is spelled here too, or its refusals read as host bugs. The
/// webhook resolver's own spellings are listed for the same reason.
///
/// The resolvers' spelling is [`CONFIG_REFUSAL`], shared with the validators
/// that build their messages from it, so the classifier and its producers
/// cannot drift by a retyped literal. Consumer resolution is the one pass that
/// names the block it is refusing instead — `[[wasm_consumer]] "slug": …`, some
/// forty asserts of it — and a document can reach every one of them, so that
/// spelling is listed too.
const REFUSAL_PREFIXES: [&str; 7] = [
    CONFIG_REFUSAL,
    "[[wasm_consumer]] ",
    "surface \"",
    "remote \"",
    // The document half of webhook resolution, whose asserts name the block
    // they refuse rather than opening with `config: `. Every prefix here is
    // anchored on a block name: the classifier decides whether a caught panic
    // is a verdict about the document or a host defect, and a prefix that is an
    // ordinary English opening would reclassify any assert that happens to
    // start that way.
    "[[webhook_endpoint]] ",
    "[[webhook_endpoint]]: ",
    "[[app.webhook_subscription]] ",
];

/// Whether a caught planner payload's text reads as a refusal of the document.
///
/// The classification alone, without the re-panic [`refusal_text`] wraps it in:
/// the reload driver runs the same planner over a candidate while a healthy
/// process is serving, and there the safe direction is the opposite one.
pub(crate) fn is_config_refusal(message: &str) -> bool {
    REFUSAL_PREFIXES
        .iter()
        .any(|prefix| message.starts_with(prefix))
}

/// Read a caught payload as a refusal, or re-panic because it is a bug.
///
/// Shared with the reload driver, which runs the same planner over a candidate
/// document and needs the same reading of what it says: the two callers differ
/// in what they do with a refusal, never in what counts as one.
///
/// The narrow reading is the point. Rendering any panic as a config refusal
/// would send an operator hunting through a file that is fine for a defect that
/// lives in the resolvers, with the location and backtrace — the one thing a
/// bug report needs — suppressed by the very catch that made the report
/// readable. The re-panic happens after [`catch_quietly`] has returned, so it
/// reports through the real hook.
///
/// # Panics
///
/// On a payload carrying no text, and on text that carries no refusal prefix.
/// A refusal spelled some third way lands here too, and re-panicking on it is
/// the safe direction: the operator still reads the message, with a backtrace
/// naming the assert that produced it.
pub(crate) fn refusal_text(payload: Box<dyn Any + Send>) -> String {
    let Some(message) = panic_message(&*payload) else {
        panic!(
            "the messaging planner panicked with a payload of type id {:?}, which \
             carries no message — every refusal here is an assert message, so this is a bug",
            (*payload).type_id(),
        );
    };
    assert!(
        is_config_refusal(message),
        "the messaging planner panicked with a message that is not a config \
         refusal, so this is a bug in the resolvers rather than a verdict on the file: \
         {message}",
    );
    message.to_string()
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use brenn_dsl::fixture_text::processor_header;
    use brenn_dsl::processor_needs;
    use brenn_lib::config::{DocumentInputs, RootList, shipped_module_roots};
    use brenn_lib::messaging::ComponentGrant;
    use brenn_lib::messaging::config::Depth;
    // The counterpart constant, read only here: these tests are what hold it
    // disjoint from `REFUSAL_PREFIXES`.
    use brenn_lib::panic_util::HOST_DEFECT;

    use super::*;

    /// The `--mounts` arm: the roots a config tool certifies against are the
    /// `modules/` trees the *installed* mounts offer. A bundle installer runs
    /// this before it writes anything, so a derivation that returned an empty
    /// list would certify a document against no vocabulary at all — a green
    /// check for a document that panics at boot.
    #[test]
    fn the_mounts_arm_derives_the_installed_mounts_modules_trees() {
        let dir = tempfile::tempdir().unwrap();
        let mount = dir.path().join("release");
        std::fs::create_dir_all(mount.join("modules")).unwrap();
        std::fs::create_dir_all(mount.join("components")).unwrap();
        std::fs::write(mount.join("VERSION"), "0.20.0\n").unwrap();
        let file = dir.path().join("mounts.brenn");
        std::fs::write(
            &file,
            format!("mount release {{ path = \"{}\"; }}\n", mount.display()),
        )
        .unwrap();

        let roots = tool_roots(Some(&file), &[], &[]).expect("the mount is installed");
        assert_eq!(*roots.module_roots, [mount.join("modules")]);
        assert!(roots.config_roots.is_empty());
    }

    /// A declared mount with nothing behind it is an error rather than a
    /// narrower root list: the tool cannot say which trees it offers.
    #[test]
    fn a_declared_but_missing_mount_is_an_error_naming_it() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("mounts.brenn");
        std::fs::write(
            &file,
            format!(
                "mount later {{ path = \"{}\"; }}\n",
                dir.path().join("later").display()
            ),
        )
        .unwrap();

        let report = tool_roots(Some(&file), &[], &[]).expect_err("the mount is not installed");
        assert!(report.contains("later"), "{report}");
    }

    /// Neither flag is the empty workstation list, not a mounts read of
    /// nothing: a document with no packaged import is checkable with no roots.
    #[test]
    fn neither_flag_is_the_empty_flag_sourced_list() {
        let roots = tool_roots(None, &[], &[]).expect("no flag is not a failure");
        assert!(roots.module_roots.is_empty());
        let roots = tool_roots(None, &[PathBuf::from("/srv/specs")], &[])
            .expect("the workstation form reads no environment");
        assert_eq!(*roots.module_roots, [PathBuf::from("/srv/specs")]);
        assert!(roots.config_roots.is_empty());
    }

    /// Exercises both `run_config_check` (the boolean) and `check_config` (the
    /// text), asserting the one implication that survives their layering:
    /// `run_config_check` runs the offline messaging pass on top of
    /// `check_config`, so it is strictly stronger — a `check_config` refusal is
    /// always a `run_config_check` refusal, but not the reverse.
    ///
    /// The boot-gate fixtures below therefore drive `run_config_check` directly:
    /// the text returned here is `check_config`'s alone, so a document refused
    /// only by the offline pass comes back `(false, "")` and any assertion on
    /// the gate's wording would be asserting against the empty string. Use
    /// `boot_gate_refusal` for those.
    fn check(name: &str, contents: &str) -> (bool, String) {
        let dir = tempfile::tempdir().unwrap();
        let inputs = brenn_lib::config::stage_fixture(dir.path(), name, contents);
        let ok = workstation_check(&inputs);
        let config = check_config(&inputs);
        assert!(
            config.is_ok() || !ok,
            "the report refused the document but the verdict passed it",
        );
        (ok, config.err().unwrap_or_default())
    }

    /// Every document that activates messaging owes boot the surface index, so
    /// a fixture about anything else declares it by hand. Spliced into each
    /// such fixture rather than retyped in it.
    const SURFACE_INDEX_DECL: &str = r#"
channel surface_index at "brenn:surface.index" {
    push_depth = 1;
    retain_depth = 1;
    standing_retain_depth = 1;
}
"#;

    /// A refusal's own text, rendered through. Every spelling the resolution
    /// passes use is a refusal, and both payload shapes carry text: a formatted
    /// `assert!` message arrives as a `String`, a bare literal as a
    /// `&'static str`.
    #[test]
    fn a_refusal_message_renders_through() {
        assert_eq!(
            refusal_text(Box::new("config: [[surface]] \"panel\": no".to_string())),
            "config: [[surface]] \"panel\": no",
        );
        assert_eq!(
            refusal_text(Box::new("surface \"panel\": duplicate AttachGrant")),
            "surface \"panel\": duplicate AttachGrant",
        );
        assert_eq!(
            refusal_text(Box::new(
                "remote \"pod\": publish_acl prefix matcher is empty (would match every channel)"
                    .to_string(),
            )),
            "remote \"pod\": publish_acl prefix matcher is empty (would match every channel)",
        );
        // Consumer resolution names the block it is refusing instead of
        // carrying the resolvers' marker, and a document can reach every one of
        // its forty-odd asserts — including from a block a reload converges, so
        // the reload driver reads this same classification.
        assert_eq!(
            refusal_text(Box::new(
                "[[wasm_consumer]] \"sifter\": subscription.channel \"brenn:tools/nope\" is not \
                 a known channel address"
                    .to_string(),
            )),
            "[[wasm_consumer]] \"sifter\": subscription.channel \"brenn:tools/nope\" is not a \
             known channel address",
        );
    }

    /// A runtime panic inside the resolvers — an `unwrap()` on `None`, an index
    /// out of bounds — carries a `String` payload exactly as a refusal does. It
    /// must not be rendered as one: reported as a config refusal it sends the
    /// operator hunting through a file that is fine, with no location and no
    /// backtrace, which is the one thing the bug report needs.
    #[test]
    #[should_panic(expected = "is not a config refusal")]
    fn a_runtime_panic_is_a_bug_rather_than_a_verdict() {
        let _ = refusal_text(Box::new(
            "index out of bounds: the len is 3 but the index is 3".to_string(),
        ));
    }

    /// The deliberate host-bug spelling is the one shape that must never be read
    /// as a verdict: an assert that fires only when the host is wrong reaches
    /// the operator as a bug report with its backtrace, not as a claim that
    /// their file needs fixing. `resolve_derived_bare`'s malformed-address
    /// panic runs on the offline path and spells itself this way.
    #[test]
    #[should_panic(expected = "is not a config refusal")]
    fn a_host_defect_spelling_is_a_bug_rather_than_a_verdict() {
        let _ = refusal_text(Box::new(format!(
            "{HOST_DEFECT}derived surface-description channel is not a well-formed address"
        )));
    }

    /// The same property stated once, mechanically, over the classifier's whole
    /// array: the two constants live in `brenn-lib` and the array lives here,
    /// so either can be edited without the other's tests noticing. A fourth
    /// prefix that happens to admit the host-defect spelling fails here.
    #[test]
    fn no_refusal_prefix_admits_the_host_defect_spelling() {
        assert!(
            !REFUSAL_PREFIXES
                .iter()
                .any(|prefix| HOST_DEFECT.starts_with(prefix) || prefix.starts_with(HOST_DEFECT)),
            "{HOST_DEFECT:?} must not be classified as a config refusal by {REFUSAL_PREFIXES:?}",
        );
    }

    /// The other bug shape: a payload carrying no text at all. Nothing in the
    /// resolution passes produces one.
    #[test]
    #[should_panic(expected = "carries no message")]
    fn a_textless_payload_is_a_bug() {
        let _ = refusal_text(Box::new(42u64));
    }

    /// `ok` means "this file is a config", not "this config will boot here":
    /// `validate_and_resolve` is deliberately not run, so environment facts —
    /// here a container whose home directory does not exist on this machine —
    /// do not decide the verdict. A workstation must be able to check a config
    /// destined for another host.
    #[test]
    fn a_document_boot_would_refuse_for_an_environment_fact_still_passes() {
        let (ok, report) = check(
            "main.brenn",
            r#"
container alice {
    image = "example.com/cc:latest";
    home_dir = "/nonexistent/alice";
}
"#,
        );
        assert!(ok, "{report}");
    }

    #[test]
    fn a_valid_brenn_document_passes() {
        let (ok, report) = check(
            "main.brenn",
            &[
                SURFACE_INDEX_DECL,
                r#"
channel alerts at "brenn:alice-alerts" {
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 128;
}
"#,
            ]
            .concat(),
        );
        assert!(ok, "{report}");
    }

    /// A document that parses, resolves and derives, and is refused only at
    /// lowering: `noise` is a key of the subscribe tail's union vocabulary and a
    /// field no `webhook:` subscription has.
    #[test]
    fn a_lowering_only_refusal_fails_the_check() {
        let (ok, report) = check(
            "main.brenn",
            r#"
webhook push_alice {
    mount = "/webhooks/push-alice";

    signature {
        scheme = bearer-token;
        header = "authorization";
    }

    token phone { secret_file = "/home/alice/.secrets/push-alice.token"; }
}

agent Assistant() {
    grants = [subscribe];
    subscribe "webhook:push_alice" { push_depth = 4; noise = metered; }
}

new alice: Assistant();
"#,
        );
        assert!(!ok);
        // The stage matters: the document itself is well-formed, and a check
        // that stopped at compile would report this file as fine.
        assert!(report.contains("failed to lower"), "{report}");
        assert!(report.contains("noise"), "{report}");
    }

    /// The packaged module a checked document reaches for.
    const PACKAGED_SINK: &str = concat!(
        "component Sink {\n",
        "    ",
        processor_needs!("ports"),
        "\n",
        "    in messages;\n",
        "    out events;\n",
        "}\n",
    );

    /// A document reaching for a packaged module, and the module it reaches for.
    ///
    /// The module root is a sibling directory of the document, so the two are
    /// related only by the flag: nothing about the document's own location
    /// finds it.
    fn packaged_document() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let modules = dir.path().join("modules");
        std::fs::create_dir(&modules).unwrap();
        std::fs::write(modules.join("sink.brenn"), PACKAGED_SINK).unwrap();
        let file = dir.path().join("main.brenn");
        std::fs::write(
            &file,
            [
                "use @sink::Sink;\n",
                SURFACE_INDEX_DECL,
                r#"
channel feed at "brenn:alice.feed" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}

channel replies at "brenn:alice.replies" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}

new alice_sink: Sink {
    grants = [ports];
    in messages <- feed;
    out events -> replies;
}
"#,
            ]
            .concat(),
        )
        .unwrap();
        (dir, file, modules)
    }

    /// A deployment root declaring one ceiling, beside a mounts document
    /// declaring one config-carrying mount under it — the `--mounts` form, and
    /// the layout the host itself reads.
    ///
    /// Returns the tempdir (which the caller holds), the root document and the
    /// mounts document. `fragment` is the mount's entry text, so a case can
    /// hand one that compiles and one that does not.
    fn mounted_document(fragment: &str) -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let modules = dir.path().join("mount/modules");
        std::fs::create_dir_all(&modules).unwrap();
        std::fs::write(modules.join("sink.brenn"), PACKAGED_SINK).unwrap();
        let config = dir.path().join("mount/config");
        std::fs::create_dir_all(&config).unwrap();
        std::fs::write(config.join("main.brenn"), fragment).unwrap();
        std::fs::write(dir.path().join("mount/VERSION"), "1\n").unwrap();

        let file = dir.path().join("main.brenn");
        std::fs::write(
            &file,
            [
                SURFACE_INDEX_DECL,
                r#"
principal automator {
    grants = [ports];
    acl publish [prefix "brenn:automations."];
    acl subscribe [prefix "brenn:automations."];
}
"#,
            ]
            .concat(),
        )
        .unwrap();
        let mounts = dir.path().join("mounts.brenn");
        std::fs::write(
            &mounts,
            format!(
                "mount automations under automator {{ path = \"{}\"; }}\n",
                dir.path().join("mount").display(),
            ),
        )
        .unwrap();
        (dir, file, mounts)
    }

    /// A fragment that stays inside its ceiling: one channel in the namespace
    /// the operator's `acl` lines reach, wired to a consumer of its own.
    const GOOD_FRAGMENT: &str = r#"use @sink::Sink;

channel digest at "brenn:automations.digest" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}

channel replies at "brenn:automations.replies" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}

new sifter: Sink {
    grants = [ports];
    in messages <- digest;
    out events -> replies;
}
"#;

    /// The `--mounts` form compiles the config-carrying mounts' trees as part
    /// of the document: the fragment's own channels and consumers are checked,
    /// not merely the root's.
    #[test]
    fn the_mounts_form_checks_a_config_carrying_mount_s_document() {
        let (_dir, file, mounts) = mounted_document(GOOD_FRAGMENT);
        let roots = tool_roots(Some(&mounts), &[], &[]).expect("the mount is installed");
        assert_eq!(roots.config_roots.len(), 1);
        assert!(run_config_check(&file, &roots));
    }

    /// And reports the fragment's refusals as the host would: positioned in the
    /// mount's own file, so an author reading the verdict is sent to the text
    /// they wrote rather than to the operator's.
    #[test]
    fn a_fragment_s_refusal_is_reported_against_the_mount_s_own_file() {
        let (_dir, file, mounts) = mounted_document(
            r#"channel elsewhere at "brenn:elsewhere" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}
"#,
        );
        let roots = tool_roots(Some(&mounts), &[], &[]).expect("the mount is installed");
        assert!(!run_config_check(&file, &roots));
        let report = check_config(&deployment_inputs(&file, &roots))
            .expect_err("the fragment exceeds its ceiling");
        assert!(
            report.contains("mount/config/main.brenn:1:")
                && report.contains("brenn:elsewhere")
                && report.contains("automator"),
            "{report}",
        );
    }

    /// A ceiling `principal` is live only while a mount is under it, so the
    /// `--modules` form — which has no mounts document to read one off — refuses
    /// a root that declares one. That is correct for what it read, and it is
    /// why the flag below exists.
    #[test]
    fn the_modules_form_refuses_a_root_declaring_a_ceiling() {
        let (_dir, file, _mounts) = mounted_document(GOOD_FRAGMENT);
        let roots = tool_roots(None, &[], &[]).expect("no flag is not a failure");
        assert!(!run_config_check(&file, &roots));
        let report = check_config(&deployment_inputs(&file, &roots))
            .expect_err("a ceiling nothing is under is dead config");
        assert!(report.contains("automator"), "{report}");
    }

    /// `--mounted NAME=PRINCIPAL=DIR` is what the workstation form names them
    /// with. Pointed at a stub whose entry is empty, it certifies the root
    /// against the ceilings its mounts document declares and nothing about any
    /// fragment's contents.
    #[test]
    fn a_mounted_stub_makes_the_ceiling_live() {
        let (dir, file, _mounts) = mounted_document(GOOD_FRAGMENT);
        let stub = dir.path().join("stub");
        std::fs::create_dir_all(&stub).unwrap();
        std::fs::write(stub.join("main.brenn"), "").unwrap();
        let flag = format!("automations=automator={}", stub.display());
        let roots = tool_roots(None, &[], std::slice::from_ref(&flag)).expect("the flag parses");
        assert_eq!(roots.config_roots.len(), 1);
        assert_eq!(roots.config_roots[0].dir, stub, "`DIR` is the config root");
        assert!(run_config_check(&file, &roots));
    }

    /// Pointed at the real tree instead — which is what the installers' pre-stop
    /// check does, running where the fragment lives — it checks the fragment too.
    #[test]
    fn a_mounted_flag_naming_the_real_tree_checks_the_fragment() {
        let (dir, file, _mounts) = mounted_document(
            r#"channel elsewhere at "brenn:elsewhere" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}
"#,
        );
        let flag = format!(
            "automations=automator={}",
            dir.path().join("mount/config").display()
        );
        let roots = tool_roots(None, &[], std::slice::from_ref(&flag)).expect("the flag parses");
        assert!(!run_config_check(&file, &roots));
    }

    /// A flag whose ceiling the root does not declare is refused, positioned on
    /// the flag's own rendering — the filename is the flag as typed, which is
    /// what keeps `Diagnostic::at` from panicking on a span with no file.
    #[test]
    fn a_mounted_flag_naming_an_undeclared_principal_is_refused_at_the_flag() {
        let (dir, file, _mounts) = mounted_document(GOOD_FRAGMENT);
        let stub = dir.path().join("stub");
        std::fs::create_dir_all(&stub).unwrap();
        std::fs::write(stub.join("main.brenn"), "").unwrap();
        let flag = format!("automations=nobody={}", stub.display());
        let roots = tool_roots(None, &[], std::slice::from_ref(&flag)).expect("the flag parses");
        let report = check_config(&deployment_inputs(&file, &roots))
            .expect_err("the root declares no `nobody`");
        assert!(
            report.contains(&format!("--mounted {flag}:1:")) && report.contains("nobody"),
            "{report}"
        );
    }

    /// A `DIR` holding no entry document is refused the same way, at the flag.
    #[test]
    fn a_mounted_flag_with_no_entry_document_is_refused_at_the_flag() {
        let (dir, file, _mounts) = mounted_document(GOOD_FRAGMENT);
        let empty = dir.path().join("empty");
        std::fs::create_dir_all(&empty).unwrap();
        let flag = format!("automations=automator={}", empty.display());
        let roots = tool_roots(None, &[], std::slice::from_ref(&flag)).expect("the flag parses");
        let report =
            check_config(&deployment_inputs(&file, &roots)).expect_err("there is no `main.brenn`");
        assert!(
            report.contains(&format!("--mounted {flag}:1:")) && report.contains("main.brenn"),
            "{report}"
        );
    }

    /// Key-provider accounts check clean without their users or key files: both
    /// are host facts. The note names the user boot will look for.
    #[test]
    fn a_key_provider_account_checks_clean_off_host_and_its_user_is_noted() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.brenn");
        std::fs::write(
            &file,
            r#"api_key_provider mail {
    header = "Authorization";
    api_hosts = ["https://api.example.com"];
    account alice {
        user = "alice";
        key_file = "/absent/alice";
    }
}
"#,
        )
        .unwrap();
        assert!(run_config_check(&file, &Default::default()));
        let document = check_config(&deployment_inputs(&file, &Default::default())).unwrap();
        let notes = unchecked_user_notes(&document.config);
        assert_eq!(notes, [unchecked_key_account_user("alice")]);
        assert!(
            notes[0].contains("\"alice\"") && notes[0].contains("registered"),
            "{notes:?}"
        );
    }

    /// A flag that is not three `=`-separated parts is the caller's mistake and
    /// is refused before anything is read.
    #[test]
    fn a_mounted_flag_of_the_wrong_shape_is_refused() {
        let message = tool_roots(None, &[], &["automations=automator".to_string()])
            .expect_err("two parts is not three");
        assert!(message.contains("NAME=PRINCIPAL=DIR"), "{message}");
    }

    /// The check reads no facts beyond its declared inputs, and the module root
    /// is one of them: the same document checks against whichever module tree
    /// the caller names, and is refused when it names none.
    #[test]
    fn a_document_importing_packaged_modules_checks_against_the_module_root() {
        let (_dir, file, modules) = packaged_document();
        assert!(run_config_check(
            &file,
            &Roots::modules(vec![modules].into(), Vec::new())
        ));
    }

    #[test]
    fn the_same_document_without_a_module_root_is_refused_naming_the_flag() {
        let (_dir, file, _modules) = packaged_document();
        assert!(!run_config_check(&file, &Default::default()));
        let report =
            check_config(&DocumentInputs::bare(file)).expect_err("the document must be refused");
        assert!(report.contains("pass `--modules <dir>`"), "{report}");
    }

    /// A second release's module root beside the first: the document's imports
    /// resolve in whichever holds them.
    fn second_release(dir: &Path, name: &str, module: &str) -> PathBuf {
        let root = dir.join(name);
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("bundle.brenn"), module).unwrap();
        root
    }

    const BUNDLE_MODULE: &str = r#"
component Relay {
    abi = processor;
    requires = [ports];
    in messages;
    out events;
}
"#;

    #[test]
    fn a_document_importing_from_two_roots_checks_against_both() {
        let (dir, _file, modules) = packaged_document();
        let bundle = second_release(dir.path(), "bundle", BUNDLE_MODULE);
        let file = dir.path().join("two.brenn");
        std::fs::write(
            &file,
            [
                "use @sink::Sink;\nuse @bundle::Relay;\n",
                SURFACE_INDEX_DECL,
                r#"
channel feed at "brenn:alice.feed" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}

channel replies at "brenn:alice.replies" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}

channel relayed at "brenn:alice.relayed" {
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 64;
}

new alice_sink: Sink {
    grants = [ports];
    in messages <- feed;
    out events -> replies;
}

new relay: Relay {
    grants = [ports];
    in messages <- replies;
    out events -> relayed;
}
"#,
            ]
            .concat(),
        )
        .unwrap();
        assert!(run_config_check(
            &file,
            &Roots::modules(vec![modules.clone(), bundle.clone()].into(), Vec::new()),
        ));
        // Either root alone leaves exactly the other's import unresolved.
        for (root, missing) in [(&modules, "bundle"), (&bundle, "sink")] {
            let inputs = DocumentInputs::deployment(file.clone(), vec![root.clone()]);
            assert!(!workstation_check(&inputs));
            let report = check_config(&inputs).expect_err("one import must be unresolved");
            assert!(
                report.contains(&format!("no packaged module `{missing}`")),
                "{report}"
            );
        }
    }

    /// A second root holding a byte-identical copy of the first's module: the
    /// shape of the same release installed twice.
    fn duplicate_release(dir: &Path, modules: &Path) -> PathBuf {
        let copy = dir.join("copy");
        std::fs::create_dir(&copy).unwrap();
        std::fs::copy(modules.join("sink.brenn"), copy.join("sink.brenn")).unwrap();
        copy
    }

    #[test]
    fn a_module_installed_under_two_roots_is_refused_naming_both() {
        let (dir, file, modules) = packaged_document();
        let copy = duplicate_release(dir.path(), &modules);
        let inputs = DocumentInputs::deployment(file, vec![modules.clone(), copy.clone()]);
        assert!(!workstation_check(&inputs));
        let report = check_config(&inputs).expect_err("the duplicate must be refused");
        assert!(
            report.contains("packaged module `sink` is installed under more than one"),
            "{report}"
        );
        assert!(
            report.contains(&modules.display().to_string())
                && report.contains(&copy.display().to_string()),
            "{report}"
        );
    }

    #[test]
    fn a_duplicate_the_document_never_imports_is_still_refused() {
        let (dir, _file, modules) = packaged_document();
        let copy = duplicate_release(dir.path(), &modules);
        let plain = dir.path().join("plain.brenn");
        std::fs::write(&plain, "const host = \"example.com\";\n").unwrap();
        assert!(run_config_check(
            &plain,
            &Roots::modules(vec![modules.clone()].into(), Vec::new())
        ));
        let inputs = DocumentInputs::deployment(plain, vec![modules, copy]);
        assert!(!workstation_check(&inputs));
        let report = check_config(&inputs).expect_err("the duplicate must be refused");
        assert!(
            report.contains("packaged module `sink` is installed under more than one"),
            "{report}"
        );
    }

    /// The check tool reports; only boot panics.
    #[test]
    fn an_unrecognized_extension_fails_without_panicking() {
        let (ok, report) = check("brenn.conf", "nope = 1\n");
        assert!(!ok);
        assert!(report.contains("unrecognized extension"), "{report}");
    }

    /// A document that compiles and lowers clean, and is refused by a messaging
    /// gate that reads only the configuration. Returns the gate's own text.
    ///
    /// Both layers are pinned: `check_config` accepts the document (so the
    /// refusal is genuinely the offline pass's and not the front end's), and
    /// `run_config_check` refuses it (so the pass is actually wired into the
    /// verdict).
    fn boot_gate_refusal(contents: &str) -> String {
        gate_refusal(contents, &Default::default())
    }

    /// Check a document against the shipped `config/specs` module root and
    /// return the offline pass's own refusal.
    fn shipped_module_refusal(contents: &str) -> String {
        gate_refusal(contents, &vec![repo_root().join("config/specs")].into())
    }

    /// A document whose classes are fenced into a packaged module, refused.
    ///
    /// `gate_refusal` writes the text as one file, which a fixture declaring a
    /// top-level instance cannot be: its class is in an installed package.
    fn staged_gate_refusal(contents: &str) -> String {
        let dir = tempfile::tempdir().expect("a temporary directory");
        refusal_of(&brenn_lib::config::stage_fixture(
            dir.path(),
            "main.brenn",
            contents,
        ))
    }

    /// The body of both: write `contents` to a temporary root, check it against
    /// `module_roots`, and return the offline pass's refusal text.
    fn gate_refusal(contents: &str, module_roots: &RootList) -> String {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let file = dir.path().join("main.brenn");
        std::fs::write(&file, contents).expect("the document is writable");
        refusal_of(&DocumentInputs::deployment(file, module_roots.clone()))
    }

    fn workstation_check(inputs: &DocumentInputs) -> bool {
        run_config_check(
            &inputs.root,
            &Roots::modules(inputs.module_roots.clone(), Vec::new()),
        )
    }

    /// Check `inputs`, holding both layers: the front end accepts the document
    /// (so the refusal is an offline pass's own) and the verdict refuses it
    /// (so the pass decides the verdict).
    ///
    /// The two offline passes run in the order `run_config_check` runs them, so
    /// a webhook document refusal is returned as itself rather than shadowed by
    /// whatever the messaging planner would then say about the same document.
    fn refusal_of(inputs: &DocumentInputs) -> String {
        let config = check_config(inputs)
            .unwrap_or_else(|report| panic!("the front end must accept this document: {report}"))
            .config;
        let message = match webhook_document_outcome(&config) {
            Err(message) => message,
            Ok(replay_store_paths) => offline_messaging_outcome(&config, &replay_store_paths)
                .expect_err("an offline gate must refuse this configuration"),
        };
        assert!(
            !workstation_check(inputs),
            "the offline pass refused it but the verdict passed it",
        );
        message
    }

    /// The channel, and the two classes every surface fixture below places. The
    /// widget requires exactly what its instance grants: an interface word
    /// cannot be optional, so the class states what the case gives it.
    fn preamble(widget_requires: &str) -> String {
        format!(
            r#"
channel feed at "brenn:alice.feed" {{
    push_depth = 8;
    retain_depth = 64;
    standing_retain_depth = 64;
}}

component Widget {{
    {}
    optional = [takeover];
    in messages;
    optional out takeover;
}}

component Shell {{
    {}
    in link-state;
    in surface-state;
    in toast;
}}
"#,
            processor_header(widget_requires),
            processor_header("dom, page-dom"),
        )
    }

    /// Every surface needs exactly one chrome; these fixtures are about other
    /// gates, so theirs binds only the planes a shell must bind and is granted
    /// only the page authority a chrome designation requires.
    const CHROME: &str = r#"    new shell: Shell {
        grants = [dom, page-dom];
        chrome = true;
        in link-state <- "local:brenn/link-state" { push_depth = 1; }
        in surface-state <- "local:brenn/surface-state" { push_depth = 1; }
        in toast <- "local:brenn/toast" { push_depth = 8; }
    }
"#;

    /// The `(port, address)` pairs a fixture's DSL text binds with
    /// `in <port> <- "<address>"`.
    fn bindings_in(text: &str) -> std::collections::BTreeSet<(String, String)> {
        text.lines()
            .filter_map(|line| {
                let (port, rest) = line.trim().strip_prefix("in ")?.split_once(" <- \"")?;
                let (address, _) = rest.split_once('"')?;
                Some((port.to_string(), address.to_string()))
            })
            .collect()
    }

    /// The shell fixtures here and in the reload driver spell the planes a
    /// shell must bind as DSL text, so a document reads as one; this holds the
    /// text to the `shell_must_bind` rows of `RESERVED_LOCAL_CHANNELS`, so a
    /// plane joining or leaving the set fails here by name before it fails
    /// every fixture's plan.
    #[test]
    fn the_shell_fixtures_bind_exactly_the_planes_a_shell_must_bind() {
        use crate::reload::driver::tests::{SHELL_PLANE_BINDINGS, SHELL_PLANE_PORTS};

        let expected: std::collections::BTreeSet<(String, String)> =
            brenn_surface_schema::RESERVED_LOCAL_CHANNELS
                .iter()
                .filter(|plane| plane.shell_must_bind)
                .map(|plane| {
                    let port = plane
                        .address
                        .rsplit('/')
                        .next()
                        .expect("rsplit yields at least one segment");
                    (port.to_string(), plane.address.to_string())
                })
                .collect();
        assert_eq!(bindings_in(CHROME), expected, "CHROME");
        assert_eq!(
            bindings_in(SHELL_PLANE_BINDINGS),
            expected,
            "SHELL_PLANE_BINDINGS"
        );

        let declared: std::collections::BTreeSet<String> = SHELL_PLANE_PORTS
            .lines()
            .filter_map(|line| {
                let port = line.trim().strip_prefix("optional in ")?;
                Some(port.strip_suffix(';')?.to_string())
            })
            .collect();
        let ports: std::collections::BTreeSet<String> =
            expected.into_iter().map(|(port, _)| port).collect();
        assert_eq!(declared, ports, "SHELL_PLANE_PORTS");
    }

    #[test]
    fn a_takeover_binding_without_the_instance_grant_is_refused() {
        let message = boot_gate_refusal(&format!(
            r#"{preamble}
surface panel {{
    grants = [subscribe];
    new w: Widget {{
        grants = [ports, log];
        in messages <- feed {{ push_depth = 4; }}
        out takeover -> "local:brenn/takeover";
    }}
{CHROME}}}
"#,
            preamble = preamble("ports, log")
        ));
        assert!(message.contains("takeover"), "{message}");
        assert!(
            message.contains("\"w\"") || message.contains("`w`"),
            "{message}"
        );
    }

    /// A shell whose class has no port for a plane it must bind is a verdict on
    /// the document: the refusal is reported as the planner's, naming the
    /// plane, and not re-raised as a host defect. The class declares no `toast`
    /// port, which is the shell the front end cannot catch: one that declares
    /// the port and leaves it unbound is refused there first.
    #[test]
    fn a_shell_omitting_a_plane_it_must_bind_is_refused() {
        let message = boot_gate_refusal(&format!(
            r#"{preamble}
component ThinShell {{
    {thin}
    in link-state;
    in surface-state;
}}

surface panel {{
    grants = [subscribe];
    new w: Widget {{
        grants = [log];
        in messages <- feed {{ push_depth = 4; }}
    }}
    new shell: ThinShell {{
        grants = [dom, page-dom];
        chrome = true;
        in link-state <- "local:brenn/link-state" {{ push_depth = 1; }}
        in surface-state <- "local:brenn/surface-state" {{ push_depth = 1; }}
    }}
}}
"#,
            preamble = preamble("log"),
            thin = processor_header("dom, page-dom"),
        ));
        assert!(
            message.starts_with("config: [[surface]] \"panel\": component \"shell\""),
            "{message}"
        );
        assert!(
            message.contains("does not subscribe to [\"local:brenn/toast\"]"),
            "{message}"
        );
    }

    #[test]
    fn an_instance_alert_grant_on_an_alertless_surface_is_refused() {
        let message = boot_gate_refusal(&format!(
            r#"{preamble}
surface panel {{
    grants = [subscribe];
    new w: Widget {{
        grants = [log, alert];
        in messages <- feed {{ push_depth = 4; }}
    }}
{CHROME}}}
"#,
            preamble = preamble("log, alert")
        ));
        assert!(message.contains("is granted \"alert\""), "{message}");
        assert!(
            message.contains("the surface has no `alert` grant"),
            "{message}"
        );
        assert!(message.contains("\"w\""), "{message}");
    }

    /// A `config` map with no `config` grant to read it: the dead-config
    /// direction of the grant/binding coherence gate.
    #[test]
    fn a_config_map_without_the_config_grant_is_refused() {
        let message = boot_gate_refusal(&format!(
            r#"{preamble}
surface panel {{
    grants = [subscribe];
    new w: Widget {{
        grants = [log];
        config = {{ mode = "fanout" }};
        in messages <- feed {{ push_depth = 4; }}
    }}
{CHROME}}}
"#,
            preamble = preamble("log")
        ));
        assert!(message.contains("declares a `config` map"), "{message}");
        assert!(message.contains("\"w\""), "{message}");
    }

    /// A placed instance stating wire-plane authority its surface does not hold.
    /// A front-end refusal: `check_config` runs derive, so the verdict is decided
    /// before either offline pass is handed anything.
    #[test]
    fn a_placed_instance_acl_outside_its_surface_is_refused() {
        let (ok, report) = check(
            "main.brenn",
            &format!(
                r#"{preamble}
surface panel {{
    grants = [subscribe];
    acl subscribe [prefix "brenn:alice."];
    new w: Widget {{
        grants = [log];
        acl subscribe [prefix "brenn:alice.", exact "brenn:bob.x"];
        in messages <- feed {{ push_depth = 4; }}
    }}
{CHROME}}}
"#,
                preamble = preamble("log")
            ),
        );
        assert!(!ok);
        assert!(
            report.contains(r#"`acl subscribe [exact "brenn:bob.x"]`"#),
            "{report}"
        );
        assert!(report.contains("`panel.w`"), "{report}");
    }

    /// The channel-depth asserts reach the verdict too: `build_channel_entries`
    /// runs in the offline pass, so a `[[channel]]` block whose `retain_depth`
    /// is above its own `standing_retain_depth` is refused here.
    #[test]
    fn a_retain_depth_above_standing_is_refused() {
        let message = boot_gate_refusal(
            r#"
channel feed at "brenn:alice.feed" {
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 16;
}
"#,
        );
        assert!(
            message.contains("exceeds standing_retain_depth"),
            "{message}"
        );
    }

    /// The error channel every surface is granted must be a `brenn:` address.
    /// This document configures no messaging, so the refusal is the one the
    /// planner's no-messaging arm makes — the same arm, and the same words,
    /// boot reaches. The output-coverage assert has no config-check fixture: a
    /// DSL-authored surface always covers its own outputs, and the assert is
    /// pinned in `brenn-messaging-boot`'s surface tests for the raw shapes boot
    /// handles.
    #[test]
    fn a_misschemed_surface_error_channel_is_refused() {
        let message = boot_gate_refusal(
            r#"observability {
    surface_error_channel = "ephemeral:alice.errors";
}
"#,
        );
        assert!(message.contains("surface_error_channel"), "{message}");
        assert!(
            message.contains("is not a well-formed brenn: address"),
            "{message}"
        );
    }

    /// The subset-certifier direction, for the exclusions that are whole config
    /// families rather than one block: a webhook secret, an mqtt client's
    /// password and CA, and a consumer's component artifact are all environment
    /// facts this machine does not hold, and none of them may decide the
    /// verdict. So is the directory a replay store lives in — the block resolves
    /// here and the parent is checked on the host that opens the file. What this pass still cannot answer is the tool substrate the
    /// planner is handed no inputs for, which can only make it more permissive,
    /// never stricter.
    ///
    /// The endpoint is owned by the consumer's second `in` port: ownership is a
    /// document fact answered here, so an endpoint nobody subscribes to would be
    /// refused for orphanhood rather than passing on its unreadable token file,
    /// which is not what this case is about.
    #[test]
    fn a_config_full_of_environment_coupled_blocks_still_passes() {
        let (ok, report) = check(
            "main.brenn",
            &[
                SURFACE_INDEX_DECL,
                r#"
channel feed at "brenn:alice.feed" {
    push_depth = 8;
    retain_depth = 64;
    standing_retain_depth = 64;
}

webhook push_alice {
    mount = "/webhooks/push-alice";
    signature {
        scheme = bearer-token;
        header = "authorization";
    }
    token phone { secret_file = "/nonexistent/alice/push-alice.token"; }

    replay_protection {
        component = "replay-generic";
        store_path = "/nonexistent/alice/state/push-alice-replay.db";
    }
}

mqtt_client broker {
    url = "mqtts://broker.example.com:8883";
    username = "alice";
    password_file = "/nonexistent/alice/broker.password";
    ca_file = "/nonexistent/alice/broker-ca.pem";
}

// ── packaged ──
component Sink {
    "#,
                processor_needs!(""),
                r#"
    in inbound;
    in hooked;
}
// ── packaged ──

new sink: Sink {
    slug = "sink";
    grants = [];

    in inbound <- feed { push_depth = 4; }
    in hooked <- "webhook:push_alice" { push_depth = 4; retain_depth = 8; }
}
"#,
            ]
            .concat(),
        );
        assert!(ok, "{report}");
    }

    /// An endpoint nobody subscribes to is refused offline, in rule 9's own
    /// words.
    #[test]
    fn an_orphan_endpoint_is_refused_offline() {
        let message = boot_gate_refusal(
            r#"
webhook push_alice {
    mount = "/webhooks/push-alice";

    signature {
        scheme = bearer-token;
        header = "authorization";
    }

    token phone { secret_file = "/nonexistent/alice/push-alice.token"; }
}
"#,
        );
        assert_eq!(
            message,
            "[[webhook_endpoint]] \"push_alice\": no app has a \
             [[app.webhook_subscription]] and no [[wasm_consumer]] has a \
             webhook:push_alice subscription referencing this endpoint; orphan \
             endpoints are not permitted",
        );
    }

    /// The other half of rule 9: an endpoint two agents both subscribe to has
    /// no single owner, and the refusal names both claimants.
    #[test]
    fn a_two_owner_endpoint_is_refused_offline() {
        let message = boot_gate_refusal(
            r#"
webhook push_alice {
    mount = "/webhooks/push-alice";

    signature {
        scheme = bearer-token;
        header = "authorization";
    }

    token phone { secret_file = "/nonexistent/alice/push-alice.token"; }
}

agent Assistant(user: String) {
    singleton = true;
    allowed_users = [user];
    grants = [subscribe];
    subscribe "webhook:push_alice" { push_depth = 4; retain_depth = 8; }
}

new alice: Assistant(user = "alice");
new bob: Assistant(user = "bob");
"#,
        );
        assert_eq!(
            message,
            "[[webhook_endpoint]] \"push_alice\": subscribed to by both app \"alice\" \
             and app \"bob\"; each endpoint must have exactly one owning app",
        );
    }

    /// Cross-subsystem store aliasing is caught offline: an endpoint's replay
    /// store and a consumer's store on one file is refused here rather than at
    /// the process-global one-holder guard.
    #[test]
    fn a_replay_store_aliasing_a_consumer_store_is_refused_offline() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let store = dir.path().join("shared.sqlite");
        let message = staged_gate_refusal(&format!(
            r#"
webhook push_alice {{
    mount = "/webhooks/push-alice";

    signature {{
        scheme = bearer-token;
        header = "authorization";
    }}

    token phone {{ secret_file = "/nonexistent/alice/push-alice.token"; }}

    replay_protection {{
        component = "replay-generic";
        store_path = "{store}";
    }}
}}

// ── packaged ──
component Sink {{
    {needs}
    in hooked;
}}
// ── packaged ──

new sink: Sink {{
    slug = "sink";
    grants = [store];
    store_path = "{store}";

    in hooked <- "webhook:push_alice" {{ push_depth = 4; retain_depth = 8; }}
}}
"#,
            store = store.display(),
            needs = processor_needs!("store"),
        ));
        assert!(message.contains("is shared between"), "{message}");
        assert!(message.contains("shared.sqlite"), "{message}");
    }

    /// A `[[remote]]` names a token file this machine does not have, and the
    /// check still passes: the token load is the one `[[remote]]` step the
    /// offline pass excludes, because it reads the deployment host's disk. A
    /// workstation checking a config destined for another host must not fail on
    /// the other host's secrets.
    #[test]
    fn a_remotes_unreadable_token_file_does_not_decide_the_verdict() {
        let (ok, report) = check(
            "main.brenn",
            &[
                SURFACE_INDEX_DECL,
                r#"
channel out at "brenn:alice.out" {
    push_depth = 8;
    retain_depth = 64;
    standing_retain_depth = 64;
}

remote pod {
    token_file = "/nonexistent/alice/remote-pod.token";
    grants = [publish];
    acl publish [prefix "brenn:alice."];
}
"#,
            ]
            .concat(),
        );
        assert!(ok, "{report}");
    }

    /// Every `[[remote]]` gate above the token load does decide the verdict:
    /// a remote admitted to no session at all is dead config, and the refusal
    /// reaches an operator before the deploy rather than from the service dying
    /// after it.
    #[test]
    fn a_remotes_dead_session_ceiling_is_refused() {
        let message = boot_gate_refusal(
            r#"
channel out at "brenn:alice.out" {
    push_depth = 8;
    retain_depth = 64;
    standing_retain_depth = 64;
}

remote pod {
    token_file = "/nonexistent/alice/remote-pod.token";
    max_sessions = 0;
    grants = [publish];
    acl publish [prefix "brenn:alice."];
}
"#,
        );
        assert!(message.contains("max_sessions must be >= 1"), "{message}");
        assert!(message.contains("\"pod\""), "{message}");
    }

    /// The parity document: every family whose resolution used to read the host,
    /// declared at once and bound the way a deployment binds it.
    ///
    /// `endpoints` decides which endpoint the `webhook:`-bound consumer names and
    /// which endpoint the tuning block tunes, so one text serves the positive
    /// case and the two undeclared-endpoint refusals.
    fn parity_document(consumer_endpoint: &str, tuned_endpoint: &str) -> String {
        format!(
            r#"{SURFACE_INDEX_DECL}
channel digests at "brenn:alice.digests" {{
    push_depth = 8;
    retain_depth = 64;
    standing_retain_depth = 64;
}}

// The endpoint's secret, the broker's password and CA, and the remote's bearer
// token are all files this machine does not have.
webhook push_alice {{
    mount = "/webhooks/push-alice";
    signature {{
        scheme = bearer-token;
        header = "authorization";
    }}
    token phone {{ secret_file = "/nonexistent/alice/push-alice.token"; }}
}}

mqtt_client broker {{
    url = "mqtts://broker.example.com:8883";
    username = "alice";
    password_file = "/nonexistent/alice/broker.password";
    ca_file = "/nonexistent/alice/broker-ca.pem";
}}

remote pod {{
    token_file = "/nonexistent/alice/remote-pod.token";
    grants = [publish];
    acl publish [prefix "brenn:alice."];
}}

// A tuning block over a system-minted channel: it declares nothing, so the
// entry it sizes is one the derivation mints from the endpoint.
channel at "webhook:{tuned_endpoint}" {{
    push_depth = 4;
    retain_depth = 16;
    standing_retain_depth = 16;
}}

// ── packaged ──
component Hooked {{
    {ports}
    in inbound;
    out digest;
}}

component Brokered {{
    {stores}
    in inbound;
    out digest;
}}
// ── packaged ──

new hooked: Hooked {{
    grants = [ports];
    in inbound <- "webhook:{consumer_endpoint}" {{ push_depth = 4; }}
    out digest -> digests;
}}

// The store lands under a directory this machine does not have: where a
// consumer's KV store lives is the deployment host's fact.
new brokered: Brokered {{
    grants = [ports, store];
    store_path = "/nonexistent/alice/state/brokered.db";
    in inbound <- "mqtt:broker:alice/state" {{ push_depth = 4; }}
    out digest -> digests;
}}

// A second `mqtt:` address, minted by an app rather than by a consumer.
agent Assistant() {{
    grants = [subscribe];
    subscribe "mqtt:broker:alice/other" {{ push_depth = 4; retain_depth = 8; }}
}}

new alice: Assistant();
"#,
            ports = processor_needs!("ports"),
            stores = processor_header("ports, store"),
        )
    }

    /// The whole environment-coupled document certifies on a machine holding
    /// none of what it names. This is the workstation and the annex gate: the
    /// planner reads the document and the document alone, so every file above —
    /// the endpoint secret, the broker password and CA, the remote token, the
    /// store's parent directory — is boot's to read and none of them decides
    /// the verdict.
    #[test]
    fn the_whole_environment_coupled_document_still_certifies() {
        let (ok, report) = check("main.brenn", &parity_document("push_alice", "push_alice"));
        assert!(ok, "{report}");
    }

    /// The other direction of the same population, and which layer answers it:
    /// a binding to an endpoint the document does not declare is a name the
    /// compiler cannot resolve, so the front end refuses it before the planner
    /// is handed anything. The planner's own refusal for the same shape — a
    /// port on an address the channel population lacks — is pinned in
    /// `brenn-messaging-boot`'s plan tests, over a raw configuration the
    /// compiler cannot express.
    #[test]
    fn a_consumer_bound_to_an_undeclared_endpoint_is_refused() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let inputs = brenn_lib::config::stage_fixture(
            dir.path(),
            "main.brenn",
            &parity_document("push_bob", "push_alice"),
        );
        assert!(!workstation_check(&inputs));
        let report = check_config(&inputs).expect_err("the binding must be refused");
        assert!(report.contains("push_bob"), "{report}");
    }

    /// A tuning block naming one is the planner's to refuse, and it does:
    /// the exact-tuning cross-check reads the raw endpoint blocks, which this
    /// pass holds, so a typo in a depth-sizing block is caught on a workstation
    /// rather than at the next service start.
    #[test]
    fn a_tuning_block_over_an_undeclared_endpoint_is_refused() {
        let message = staged_gate_refusal(&parity_document("push_alice", "push_bob"));
        assert!(message.contains("webhook:push_bob"), "{message}");
        assert!(
            message.contains("tunes a channel this config never mints"),
            "{message}"
        );
    }

    /// The planner's no-messaging arm, reached by a document that routes surface
    /// error reports onto a bus it never configures. The refusal is boot's, and
    /// it has to be made before the early return or a config check would
    /// certify a document whose error lane goes nowhere.
    #[test]
    fn an_error_channel_with_no_messaging_at_all_is_refused() {
        let message = boot_gate_refusal(
            r#"observability {
    surface_error_channel = "brenn:alice.errors";
}
"#,
        );
        assert!(message.contains("surface_error_channel"), "{message}");
        assert!(message.contains("no messaging is configured"), "{message}");
    }

    /// A `pwa_push` grant with no `[pwa_push]` section is refused here, not
    /// only at service start: the operator gets the answer before the deploy
    /// rather than as a boot panic.
    #[test]
    fn a_push_grant_with_no_push_section_is_refused() {
        let granted = format!(
            r#"{SURFACE_INDEX_DECL}
agent Assistant() {{
    grants = [pwa_push];
}}

new alice: Assistant();
"#
        );
        let (ok, report) = check("main.brenn", &granted);
        assert!(!ok, "the verdict must refuse it");
        // The front end accepts it, so the refusal is this pairing's and not
        // the compiler's.
        assert!(report.is_empty(), "{report}");
        let config = check_config(&brenn_lib::config::stage_fixture(
            tempfile::tempdir().expect("a temporary directory").path(),
            "main.brenn",
            &granted,
        ))
        .expect("the document compiles")
        .config;
        let refusal = brenn_lib::config::pwa_push_grant_without_section(&config)
            .expect("the pairing is what refuses this document");
        assert!(refusal.contains("\"alice\""), "{refusal}");
        assert!(refusal.contains("[pwa_push]"), "{refusal}");
    }

    /// The same document with the section declared passes, so the refusal above
    /// is about the missing section and not about the grant. The keypair file
    /// the section names is the deployment host's, and this tool reads no
    /// environment, so a path that does not exist here is no obstacle.
    #[test]
    fn the_declared_section_is_the_whole_of_what_a_push_grant_owes() {
        let (ok, report) = check(
            "main.brenn",
            &format!(
                r#"{SURFACE_INDEX_DECL}
pwa_push {{
    subject = "mailto:alice@example.com";
    keypair_file = "/nonexistent/alice/state/vapid.json";
}}

agent Assistant() {{
    grants = [pwa_push];
}}

new alice: Assistant();
"#
            ),
        );
        assert!(ok, "{report}");
    }

    #[test]
    fn a_singleton_or_a_handoff_without_a_compaction_threshold_is_refused() {
        for agent in [
            "singleton = true;",
            "singleton = true; context_handoff {}",
            "context_handoff {}",
        ] {
            for threshold in ["", "compact_soft_pct = 75;"] {
                let document = format!(
                    r#"{SURFACE_INDEX_DECL}
agent Assistant() {{
    {threshold}
    {agent}
}}

new alice: Assistant();
"#
                );
                // The front end accepts it either way.
                let (ok, report) = check("main.brenn", &document);
                assert!(report.is_empty(), "{report}");
                assert_eq!(ok, !threshold.is_empty(), "{threshold:?} {agent:?}");
            }
        }
    }

    /// The shipped configs pass the strengthened check. Without the offline
    /// messaging pass, a config that lowers clean but panics the service at boot
    /// is reported `ok`.
    fn shipped_config(filename: &str) {
        let root = repo_root();
        let roots = shipped_module_roots(&root, filename);
        assert!(
            run_config_check(
                &root.join(filename),
                &Roots::modules(roots.clone().into(), Vec::new())
            ),
            "{filename} must pass config-check"
        );
        // The outcome, not the mechanism: a shipped root that stamps the
        // description module bare must also come back with nothing to advise, so
        // an error-lane retention default that stopped clearing the surface send
        // burst — from either side — is a red test here rather than a warning on
        // every dev boot.
        let config = check_config(&DocumentInputs::deployment(root.join(filename), roots))
            .unwrap_or_else(|report| panic!("{filename} must compile: {report}"))
            .config;
        let advisories = offline_messaging_outcome(&config, &[])
            .unwrap_or_else(|message| panic!("{filename} must pass the offline pass: {message}"));
        assert!(
            advisories.is_empty(),
            "{filename} must have nothing to advise: {advisories:?}",
        );
    }

    #[test]
    fn brenn_dev_brenn_passes_the_strengthened_check() {
        shipped_config("brenn.dev.brenn");
    }

    #[test]
    fn brenn_e2e_brenn_passes_the_strengthened_check() {
        shipped_config("brenn.e2e.brenn");
    }

    /// Each component's `spec_sha256` must match `<kind>.brenn` in the one
    /// module root of the file that packages it.
    ///
    /// No automated suite boots the real asset tree, so a spec that drifted
    /// would pass every gate and refuse to start on the deploy host. This
    /// checks the hermetic half: config against specification sources, no
    /// built artifacts.
    fn shipped_config_binds_to_its_packaged_specs(filename: &str) {
        let root = repo_root();
        let roots = shipped_module_roots(&root, filename);
        let inputs = DocumentInputs::deployment(root.join(filename), roots.clone());
        let config = match check_config(&inputs) {
            Ok(document) => document.config,
            Err(report) => panic!("{filename} must compile: {report}"),
        };
        let mut checked = 0;
        for surface in &config.surfaces {
            for component in &surface.components {
                let holders: Vec<PathBuf> = roots
                    .iter()
                    .map(|r| r.join(format!("{}.brenn", component.kind)))
                    .filter(|spec| spec.exists())
                    .collect();
                assert_eq!(
                    holders.len(),
                    1,
                    "{filename} mounts kind {} but {} of its module roots {roots:?} hold \
                     {}.brenn; exactly one module root packages a kind",
                    component.kind,
                    holders.len(),
                    component.kind,
                );
                let spec = &holders[0];
                let bytes = std::fs::read(spec).unwrap_or_else(|e| {
                    panic!(
                        "{filename} mounts kind {} but {} is unreadable: {e}",
                        component.kind,
                        spec.display(),
                    )
                });
                assert_eq!(
                    component.spec_sha256,
                    brenn_lib::util::sha256_hex(&bytes),
                    "{filename} declares kind {} in a file other than {}, the module root that \
                     packages it; the build packages that file and boot binds this hash to it",
                    component.kind,
                    spec.display(),
                );
                checked += 1;
            }
        }
        assert!(checked > 0, "{filename} mounts no surface components");
    }

    #[test]
    fn brenn_dev_brenn_binds_to_its_packaged_specs() {
        shipped_config_binds_to_its_packaged_specs("brenn.dev.brenn");
    }

    #[test]
    fn brenn_e2e_brenn_binds_to_its_packaged_specs() {
        shipped_config_binds_to_its_packaged_specs("brenn.e2e.brenn");
    }

    /// Every reserved control plane a chrome instance binds, and at which depth.
    ///
    /// Read against [`RESERVED_LOCAL_CHANNELS`] rather than instead of it: the
    /// set comparison below is what notices a plane the kernel adds, and this
    /// table is what notices a direction or a depth that moved.
    const CHROME_INBOUND_PLANES: &[(&str, &str, u64)] = &[
        (brenn_surface_schema::LOCAL_THEME_CHANNEL, "theme", 1),
        (brenn_surface_schema::LOCAL_TAKEOVER_CHANNEL, "takeover", 8),
        (
            brenn_surface_schema::LOCAL_LINK_STATE_CHANNEL,
            "link-state",
            1,
        ),
        (
            brenn_surface_schema::LOCAL_SURFACE_STATE_CHANNEL,
            "surface-state",
            1,
        ),
        (brenn_surface_schema::LOCAL_TOAST_CHANNEL, "toast", 8),
    ];

    /// The reserved planes `Chrome` does not read. The viewport plane is for a
    /// shell that chooses its arrangement in code; `Chrome`'s arrangement is
    /// chosen by its layout document.
    const CHROME_UNREAD_PLANES: &[&str] = &[brenn_surface_schema::LOCAL_VIEWPORT_CHANNEL];

    /// The reserved addresses among `reserved` a chrome instance must bind,
    /// sorted: every one not in [`CHROME_UNREAD_PLANES`], so a plane in neither
    /// list is expected of chrome until someone decides which list it joins.
    fn planes_chrome_binds<'a>(reserved: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
        let mut planes: Vec<&str> = reserved
            .into_iter()
            .filter(|address| !CHROME_UNREAD_PLANES.contains(address))
            .collect();
        planes.sort_unstable();
        planes
    }

    #[test]
    fn a_reserved_plane_in_neither_chrome_list_is_expected_of_chrome() {
        let table = brenn_surface_schema::RESERVED_LOCAL_CHANNELS
            .iter()
            .map(|plane| plane.address);
        let expected = planes_chrome_binds(table.clone());
        for unread in CHROME_UNREAD_PLANES {
            assert!(
                brenn_surface_schema::reserved_local_channel(unread).is_some(),
                "{unread} is not a reserved plane"
            );
            assert!(!expected.contains(unread));
        }
        let with_new = planes_chrome_binds(table.chain(["local:brenn/nonesuch"]));
        assert!(with_new.contains(&"local:brenn/nonesuch"));
    }

    /// The capability words a chrome instance holds, in `ComponentGrant`'s own
    /// order.
    const CHROME_GRANTS: &[ComponentGrant] = &[
        ComponentGrant::Ports,
        ComponentGrant::Log,
        ComponentGrant::Takeover,
        ComponentGrant::Dom,
        ComponentGrant::PageDom,
    ];

    /// Every shipped page's chrome is wired whole, and holds exactly the words
    /// the wiring needs.
    ///
    /// The in-tree chromes are one `StandardChrome` body, so one edit
    /// reaches every page here and every downstream root that stamps it. The
    /// planner refuses a shell that omits a plane it must bind, but the theme
    /// plane and the takeover pair are a shell's to leave out, so deleting one
    /// of those bindings from the assembly boots, renders, and goes quiet. The
    /// grants half is the same
    /// argument about authority: widening the set the assembly reaches is
    /// mechanical across the stamps, so the widening must cost a deliberate
    /// edit here rather than passing green.
    fn shipped_config_chrome_is_wired_whole(filename: &str) {
        let root = repo_root();
        let inputs =
            DocumentInputs::deployment(root.join(filename), shipped_module_roots(&root, filename));
        let config = check_config(&inputs)
            .unwrap_or_else(|report| panic!("{filename} must compile: {report}"))
            .config;
        assert!(
            !config.surfaces.is_empty(),
            "{filename} declares no surface; this test is reading the wrong document"
        );
        for surface in &config.surfaces {
            let slug = &surface.slug;
            let chromes: Vec<_> = surface.components.iter().filter(|c| c.chrome).collect();
            assert_eq!(
                chromes.len(),
                1,
                "{filename}: surface {slug} holds {} chrome components",
                chromes.len(),
            );
            let chrome = chromes[0];
            let instance = chrome.instance.as_deref().unwrap_or(&chrome.kind);

            let mut grants = chrome.grants.clone();
            grants.sort();
            grants.dedup();
            assert_eq!(
                grants, CHROME_GRANTS,
                "{filename}: surface {slug}'s chrome {instance} holds a different grant set; \
                 a chrome's authority is the widest on a page and moves only on purpose",
            );

            // Every reserved plane `Chrome` reads, in either direction, against
            // the contract's own list less the ones it does not read — so a
            // plane the kernel adds goes red here instead of going quiet on
            // every page.
            let mut bound: Vec<&str> = surface
                .subscriptions
                .iter()
                .filter(|s| s.instance == instance)
                .filter_map(|s| s.channel.as_deref())
                .chain(
                    surface
                        .outputs
                        .iter()
                        .filter(|o| o.instance == instance)
                        .filter_map(|o| o.channel.as_deref()),
                )
                .filter(|address| brenn_surface_schema::is_reserved_local_namespace(address))
                .collect();
            bound.sort_unstable();
            bound.dedup();
            let expected = planes_chrome_binds(
                brenn_surface_schema::RESERVED_LOCAL_CHANNELS
                    .iter()
                    .map(|plane| plane.address),
            );
            assert_eq!(
                bound, expected,
                "{filename}: surface {slug}'s chrome {instance} does not bind every reserved \
                 control plane it reads; the planner refuses only the three a shell must bind, \
                 so any other omitted one boots and goes quiet",
            );

            for (address, port, push) in CHROME_INBOUND_PLANES {
                let sub = surface
                    .subscriptions
                    .iter()
                    .find(|s| s.instance == instance && s.port == *port)
                    .unwrap_or_else(|| {
                        panic!("{filename}: surface {slug}'s chrome binds no `in {port}`")
                    });
                assert_eq!(
                    sub.channel.as_deref(),
                    Some(*address),
                    "{filename}: surface {slug}'s chrome binds `in {port}` elsewhere",
                );
                assert_eq!(
                    sub.push_depth,
                    Some(Depth::Bounded(*push)),
                    "{filename}: surface {slug}'s chrome binds `in {port}` at another depth",
                );
            }
            let overlay = surface
                .outputs
                .iter()
                .find(|o| o.instance == instance && o.port == "overlay-state")
                .unwrap_or_else(|| {
                    panic!("{filename}: surface {slug}'s chrome binds no `out overlay-state`")
                });
            assert_eq!(
                overlay.channel.as_deref(),
                Some(brenn_surface_schema::LOCAL_OVERLAY_STATE_CHANNEL),
                "{filename}: surface {slug}'s chrome reports overlay holdership elsewhere",
            );

            // The layout channel is the caller's, so its address is not pinned
            // — but its realm is. A `local:` address on a surface binding names
            // a page ring the kernel mints from the binding; a `local:` channel
            // declaration names a server ring nothing on the page can reach, so
            // a handle joining the two renders the default layout forever and
            // refuses nothing (`TODO(surface-local-binding-joins-two-realms)`).
            let layout = surface
                .subscriptions
                .iter()
                .find(|s| s.instance == instance && s.port == "layout")
                .unwrap_or_else(|| {
                    panic!("{filename}: surface {slug}'s chrome binds no `in layout`")
                });
            let address = layout.channel.as_deref().unwrap_or_else(|| {
                panic!(
                    "{filename}: surface {slug}'s layout binding is a free port; the stamp \
                     supplies the channel"
                )
            });
            assert!(
                !address.starts_with("local:"),
                "{filename}: surface {slug}'s chrome takes its layout from {address}, a page \
                 ring nothing off the page can publish onto",
            );
            assert_eq!(
                layout.push_depth,
                Some(Depth::Bounded(1)),
                "{filename}: surface {slug}'s chrome binds `in layout` at another depth",
            );

            for (port, push, retain) in [("toast-tick", 1, 2), ("state", 0, 1)] {
                let io = surface
                    .io_ports
                    .iter()
                    .find(|p| p.instance == instance && p.port == port)
                    .unwrap_or_else(|| {
                        panic!("{filename}: surface {slug}'s chrome declares no `io {port}`")
                    });
                assert_eq!(
                    io.channel, None,
                    "{filename}: surface {slug}'s chrome's `io {port}` names a channel; it is \
                     the instance's own",
                );
                assert_eq!(
                    (io.push_depth, io.retain_depth),
                    (Some(Depth::Bounded(push)), Some(Depth::Bounded(retain))),
                    "{filename}: surface {slug}'s chrome declares `io {port}` at other depths",
                );
            }
        }
    }

    #[test]
    fn brenn_dev_brenn_chrome_is_wired_whole() {
        shipped_config_chrome_is_wired_whole("brenn.dev.brenn");
    }

    #[test]
    fn brenn_e2e_brenn_chrome_is_wired_whole() {
        shipped_config_chrome_is_wired_whole("brenn.e2e.brenn");
    }

    /// The e2e retire block excises a compilable document.
    ///
    /// `e2e/tests/surface-reload.spec.ts` deletes the marked region of
    /// `brenn.e2e.brenn` and reloads the server, and that spec is hand-run
    /// (`TODO(e2e-in-ci)`). The region holds three coupled declarations —
    /// the surface, the `StandardChrome` stamp that supplies its chrome, and
    /// the layout channel that stamp takes as an argument — so an edit that
    /// leaves one of them outside the markers strands a stamp placing on a
    /// surface the document no longer declares. This performs the same excision
    /// and compiles the result.
    #[test]
    fn the_e2e_retire_block_excises_a_document_that_still_compiles() {
        let root = repo_root();
        let path = root.join("brenn.e2e.brenn");
        let doc = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("{} must be readable: {error}", path.display()));
        // The excision `retireFeeder` performs, transcribed: from the head of
        // the doc comment introducing the begin marker to just past the end
        // marker.
        let begin = doc
            .find("// e2e:retire-block:begin")
            .expect("brenn.e2e.brenn carries a retire-block begin marker");
        let end_marker = "// e2e:retire-block:end\n";
        let end = doc
            .find(end_marker)
            .expect("brenn.e2e.brenn carries a retire-block end marker");
        let head = doc[..begin]
            .rfind("\n\n")
            .expect("the marked region is preceded by a blank line");
        let retired = format!("{}{}", &doc[..head + 1], &doc[end + end_marker.len()..]);
        // The description stamp and the uuid pins for the feeder's slug live
        // outside the markers on purpose and survive the excision; the three
        // declarations the spec retires do not.
        for retired_text in [
            "surface bar-feeder",
            "bar_feeder_chrome",
            "channel bar_feeder_layout",
        ] {
            assert!(
                !retired.contains(retired_text),
                "the excision left `{retired_text}` behind; the markers no longer bracket the \
                 surface, its chrome stamp and the layout channel that stamp takes"
            );
        }

        // `use config::bar::*;` resolves against the document's own directory,
        // so the excised copy needs that tree beside it.
        let dir = tempfile::tempdir().expect("a temporary directory");
        let config_tree = std::fs::canonicalize(root.join("config"))
            .expect("the config tree resolves; a relative link target would not");
        std::os::unix::fs::symlink(config_tree, dir.path().join("config"))
            .expect("the config tree is linkable");
        let file = dir.path().join("brenn.e2e.brenn");
        std::fs::write(&file, &retired).expect("the excised document is writable");
        assert!(
            run_config_check(
                &file,
                &Roots::modules(
                    shipped_module_roots(&repo_root(), "brenn.e2e.brenn").into(),
                    Vec::new()
                )
            ),
            "brenn.e2e.brenn with its retire block excised must still compile; the surface \
             reload spec deletes exactly this text against a live server"
        );
    }

    fn repo_root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
    }

    fn compiled_against_shipped_modules(contents: &str) -> BrennConfig {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let root = dir.path().join("stamped.brenn");
        std::fs::write(&root, contents).expect("the document is writable");
        let inputs = DocumentInputs::deployment(root, vec![repo_root().join("config/specs")]);
        match check_config(&inputs) {
            Ok(document) => document.config,
            Err(report) => panic!("the document must compile: {report}"),
        }
    }

    fn depths(
        config: &BrennConfig,
        address: &str,
    ) -> (Option<Depth>, Option<Depth>, Option<Depth>) {
        let channel = config
            .channels
            .iter()
            .find(|c| c.address.as_deref() == Some(address))
            .unwrap_or_else(|| {
                let declared: Vec<&str> = config
                    .channels
                    .iter()
                    .filter_map(|c| c.address.as_deref())
                    .collect();
                panic!("no channel at {address}; the document declares {declared:?}")
            });
        (
            channel.push_depth,
            channel.retain_depth,
            channel.standing_retain_depth,
        )
    }

    /// Every stamp of `surface-description` in either repository is bare, so
    /// every gate over one compiles the defaults — which are the literals the
    /// parameters replaced. A parameter bound to the wrong attr, or to the wrong
    /// channel of the pair, changes nothing any of those gates observes, and its
    /// first reader is prod's stamp, where the symptom is a silently mis-sized
    /// retention window rather than a refusal. So the module is stamped here with
    /// a distinct number per position: a transposition cannot pass.
    #[test]
    fn the_shipped_description_module_binds_each_depth_parameter_to_its_own_position() {
        let config = compiled_against_shipped_modules(
            "use @surface-description::*;\n\
             \n\
             new commons: SurfaceCommons(errors_retain = 7, errors_standing = 9);\n\
             new desc: SurfaceDescription(slug = \"s\", geometry_retain = 11, status_retain = 240);\n",
        );
        assert_eq!(
            depths(&config, "brenn:surface-errors"),
            (
                Some(Depth::Bounded(1)),
                Some(Depth::Bounded(7)),
                Some(Depth::Bounded(9)),
            ),
        );
        assert_eq!(
            depths(&config, "brenn:surface.surface.s.geometry"),
            (
                Some(Depth::Bounded(1)),
                Some(Depth::Bounded(11)),
                Some(Depth::Bounded(11)),
            ),
        );
        assert_eq!(
            depths(&config, "brenn:surface.surface.s.status"),
            (
                Some(Depth::Bounded(1)),
                Some(Depth::Bounded(240)),
                Some(Depth::Bounded(240)),
            ),
        );
    }

    /// The front end's own detector for a forgotten `SurfaceCommons` stamp, in a
    /// deployment that pins its durable uuids: a pin whose address no channel
    /// declares is refused, and the two commons addresses are pinned here. This
    /// refuses before the offline pass runs, which is why the report names both
    /// addresses rather than the one `validate_surface_description_set` derives.
    #[test]
    fn removing_the_surface_commons_stamp_from_a_shipped_root_is_refused() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        std::fs::create_dir(dir.path().join("config")).expect("the tree is writable");
        std::fs::copy(
            repo_root().join("config/bar.brenn"),
            dir.path().join("config/bar.brenn"),
        )
        .expect("the imported module is readable");

        let stamp = "new surface_commons: SurfaceCommons;";
        let shipped =
            std::fs::read_to_string(repo_root().join("brenn.dev.brenn")).expect("a shipped root");
        assert!(
            shipped.contains(stamp),
            "brenn.dev.brenn no longer stamps SurfaceCommons; this case removes that line",
        );
        let root = dir.path().join("brenn.dev.brenn");
        std::fs::write(&root, shipped.replace(stamp, "")).expect("the document is writable");

        let inputs = DocumentInputs::deployment(root, vec![repo_root().join("config/specs")]);
        let report = check_config(&inputs).expect_err("the pins name channels nothing declares");
        assert!(
            report.contains("brenn:surface-errors") && report.contains("brenn:surface.index"),
            "the refusal must name both commons addresses: {report}",
        );
    }

    /// The other half: the defaults the four in-repository documents take by
    /// stamping the module bare.
    #[test]
    fn a_bare_stamp_of_the_description_module_takes_the_shipped_defaults() {
        let config = compiled_against_shipped_modules(
            "use @surface-description::*;\n\
             \n\
             new commons: SurfaceCommons;\n\
             new desc: SurfaceDescription(slug = \"s\");\n",
        );
        assert_eq!(
            depths(&config, "brenn:surface-errors"),
            (
                Some(Depth::Bounded(1)),
                Some(Depth::Bounded(100)),
                Some(Depth::Bounded(1024)),
            ),
        );
        let (_, _, standing) = depths(&config, "brenn:surface-errors");
        let burst = u64::from(brenn_messaging::publish::SURFACE_SEND_BURST);
        assert!(
            matches!(standing, Some(Depth::Bounded(n)) if n > burst),
            "the shipped standing default must clear the send burst it is sized \
             against, or a bare stamp warns at every boot: {standing:?} vs {burst}",
        );
        assert_eq!(
            depths(&config, "brenn:surface.surface.s.geometry"),
            (
                Some(Depth::Bounded(1)),
                Some(Depth::Bounded(1)),
                Some(Depth::Bounded(1)),
            ),
        );
        assert_eq!(
            depths(&config, "brenn:surface.surface.s.status"),
            (
                Some(Depth::Bounded(1)),
                Some(Depth::Bounded(1)),
                Some(Depth::Bounded(1)),
            ),
        );
    }

    /// A root declaring one surface — two kinds, `widget` and `shell` — against
    /// the shipped description module. `preface` carries the case's top-level
    /// blocks and `stamps` the self-description stamps it chooses to write; what
    /// each case leaves out is the point.
    fn described_root(preface: &str, stamps: &str) -> String {
        format!(
            r#"use @surface-description::*;

surface_description {{
    prefix = "surface";
    status_interval_secs = 60;
}}
{preface}
{stamps}
{preamble}
surface panel {{
    grants = [subscribe];
    new w: Widget {{
        grants = [log];
        in messages <- feed {{ push_depth = 4; }}
    }}
{CHROME}}}
"#,
            preamble = preamble("log"),
        )
    }

    /// Both stamps of the surface's two kinds, which every case below wants.
    const KIND_STAMPS: &str = "new widget_desc: KindDescription(kind = \"widget\");\n\
                               new shell_desc: KindDescription(kind = \"shell\");";

    /// The accepting direction of the four refusal cases below: `described_root`
    /// with every stamp written is accepted. Without it a defect in the shared
    /// helper — a kind declared but never placed, a grant that stopped matching,
    /// a stamp name resolving to nothing — would leave all four refusing for a
    /// reason other than the one each is about, with every assertion still
    /// passing.
    #[test]
    fn a_fully_stamped_described_root_is_accepted() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let file = dir.path().join("main.brenn");
        std::fs::write(
            &file,
            described_root(
                "",
                &format!(
                    "new commons: SurfaceCommons;\n\
                     new panel_desc: SurfaceDescription(slug = \"panel\");\n{KIND_STAMPS}"
                ),
            ),
        )
        .expect("the document is writable");
        assert!(
            run_config_check(
                &file,
                &Roots::modules(vec![repo_root().join("config/specs")].into(), Vec::new())
            ),
            "the stamps each case below omits are the whole of what it owes",
        );
    }

    /// The order the two validators run in is boot's, and a caught unwind is one
    /// message: a document missing the error lane's channel *and* the whole
    /// description set is refused for the error lane, as it is at boot.
    #[test]
    fn the_error_lane_refusal_comes_before_the_description_set() {
        let message = shipped_module_refusal(&described_root(
            r#"
observability {
    surface_error_channel = "brenn:surface-errors";
}
"#,
            &format!("new panel_desc: SurfaceDescription(slug = \"panel\");\n{KIND_STAMPS}"),
        ));
        assert!(message.contains("brenn:surface-errors"), "{message}");
        assert!(!message.contains("brenn:surface.index"), "{message}");
    }

    /// A deployment that pins no uuids and forgets the commons stamp: refused by
    /// the set validator, offline, naming the index it never declared.
    #[test]
    fn a_missing_commons_stamp_is_refused_naming_the_index() {
        let message = shipped_module_refusal(&described_root(
            "",
            &format!("new panel_desc: SurfaceDescription(slug = \"panel\");\n{KIND_STAMPS}"),
        ));
        assert!(message.contains("brenn:surface.index"), "{message}");
        assert!(!message.contains("surface.surface.panel"), "{message}");
    }

    /// A declared surface with no `SurfaceDescription` stamp: the refusal names
    /// all four of that slug's addresses at once, which is what an operator who
    /// forgot one stamp needs.
    #[test]
    fn a_missing_surface_description_stamp_is_refused_naming_the_slugs_channels() {
        let message = shipped_module_refusal(&described_root(
            "",
            &format!("new commons: SurfaceCommons;\n{KIND_STAMPS}"),
        ));
        for address in [
            "brenn:surface.surface.panel.help",
            "brenn:surface.surface.panel.geometry",
            "brenn:surface.surface.panel.status",
            "ephemeral:surface.surface.panel.bindings",
        ] {
            assert!(
                message.contains(address),
                "{address} missing from {message}"
            );
        }
    }

    /// A surface's config channel declared `non_text` is refused offline: the
    /// four per-surface channels are declared by hand, as the stamp would,
    /// with the declaration on the bindings channel.
    #[test]
    fn a_non_text_surface_config_channel_is_refused() {
        let message = shipped_module_refusal(&described_root(
            r#"
channel panel_help at "brenn:surface.surface.panel.help" {
    push_depth = 1;
    retain_depth = 1;
    standing_retain_depth = 1;
}
channel panel_geometry at "brenn:surface.surface.panel.geometry" {
    push_depth = 1;
    retain_depth = 1;
    standing_retain_depth = 1;
}
channel panel_status at "brenn:surface.surface.panel.status" {
    push_depth = 1;
    retain_depth = 1;
    standing_retain_depth = 1;
}
channel panel_bindings at "ephemeral:surface.surface.panel.bindings" {
    push_depth = 1;
    retain_depth = 1;
    non_text = true;
}
"#,
            &format!("new commons: SurfaceCommons;\n{KIND_STAMPS}"),
        ));
        assert!(
            message.contains(
                "surface config channel \"ephemeral:surface.surface.panel.bindings\" is \
                 declared `non_text` — a page reads its bindings document as text, so the \
                 declaration would admit only bodies no page can apply. Remove `non_text` from \
                 its declaration."
            ),
            "{message}"
        );
    }

    /// A page-local channel a surface binding declares `non_text` passes the
    /// offline check: the fully stamped root with a second input on a
    /// `local:` address stating it.
    #[test]
    fn a_page_local_non_text_binding_is_accepted() {
        let document = described_root(
            "",
            &format!(
                "new commons: SurfaceCommons;\n\
                 new panel_desc: SurfaceDescription(slug = \"panel\");\n{KIND_STAMPS}"
            ),
        )
        .replacen(
            "    in messages;\n",
            "    in messages;\n    in frames;\n",
            1,
        )
        .replacen(
            "        in messages <- feed { push_depth = 4; }\n",
            "        in messages <- feed { push_depth = 4; }\n        \
             in frames <- \"local:panel.frames\" { push_depth = 1; non_text = true; }\n",
            1,
        );
        assert!(document.contains("non_text = true"), "{document}");
        let dir = tempfile::tempdir().expect("a temporary directory");
        let file = dir.path().join("main.brenn");
        std::fs::write(&file, document).expect("the document is writable");
        assert!(run_config_check(
            &file,
            &Roots::modules(vec![repo_root().join("config/specs")].into(), Vec::new())
        ));
    }

    /// A described document the offline check accepts, against the shipped
    /// module root.
    fn described_gate_accepts(contents: &str) {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let file = dir.path().join("main.brenn");
        std::fs::write(&file, contents).expect("the document is writable");
        let roots: RootList = vec![repo_root().join("config/specs")].into();
        let config = check_config(&DocumentInputs::deployment(file.clone(), roots.clone()))
            .unwrap_or_else(|report| panic!("the front end must accept this document: {report}"))
            .config;
        if let Err(message) = offline_messaging_outcome(&config, &[]) {
            panic!("the planner refused the document: {message}");
        }
        assert!(run_config_check(&file, &Roots::modules(roots, Vec::new())));
    }

    /// A surface port stating `non_text` on a link to another surface is
    /// accepted offline: the statement is the link channel's declaration, by
    /// the fold.
    #[test]
    fn a_surface_port_stating_non_text_on_a_spanning_link_is_accepted() {
        described_gate_accepts(&format!(
            r#"use @surface-description::*;

surface_description {{
    prefix = "surface";
    status_interval_secs = 60;
}}
new commons: SurfaceCommons;
new left_desc: SurfaceDescription(slug = "left");
new right_desc: SurfaceDescription(slug = "right");
new talker_desc: KindDescription(kind = "talker");
new listener_desc: KindDescription(kind = "listener");
new shell_desc: KindDescription(kind = "shell");
{preamble}
component Talker {{
    {talker}
    out said;
}}

component Listener {{
    {listener}
    in heard;
}}

link relay;

surface left {{
    grants = [];
    new t: Talker {{
        grants = [ports];
        out said -> relay {{ non_text = true; }}
    }}
{CHROME}}}

surface right {{
    grants = [];
    new l: Listener {{
        grants = [];
        in heard <- relay {{ push_depth = 1; retain_depth = 1; }}
    }}
{CHROME}}}
"#,
            preamble = preamble("log"),
            talker = processor_header("ports"),
            listener = processor_header(""),
        ));
    }

    /// A surface bound to a `non_text` channel is accepted by the planner,
    /// offline.
    #[test]
    fn a_surface_bound_to_a_non_text_channel_is_accepted() {
        let document = described_root(
            r#"
channel frames at "brenn:alice.frames" {
    push_depth = 8;
    retain_depth = 64;
    standing_retain_depth = 64;
    non_text = true;
}
"#,
            &format!(
                "new commons: SurfaceCommons;\n\
                 new panel_desc: SurfaceDescription(slug = \"panel\");\n{KIND_STAMPS}"
            ),
        )
        .replacen(
            "        in messages <- feed { push_depth = 4; }\n",
            "        in messages <- frames { push_depth = 4; }\n",
            1,
        );
        assert!(document.contains("<- frames"), "{document}");
        described_gate_accepts(&document);
    }

    /// A surface port stating `non_text` on a channel declared text-only is
    /// refused by the planner, offline.
    #[test]
    fn a_surface_port_stating_non_text_on_a_text_only_channel_is_refused() {
        let message = boot_gate_refusal(&format!(
            r#"{preamble}
surface panel {{
    grants = [subscribe];
    new w: Widget {{
        grants = [log];
        in messages <- feed {{ push_depth = 4; non_text = true; }}
    }}
{CHROME}}}
"#,
            preamble = preamble("log")
        ));
        assert!(
            message.contains(
                "port \"messages\" states `non_text`, but its channel \"brenn:alice.feed\" is \
                 declared text-only — declare the channel `non_text`, or drop `non_text` from \
                 the port"
            ),
            "{message}"
        );
    }

    /// The per-kind half: a placed kind with no `KindDescription` stamp is
    /// refused naming its help and schema documents.
    #[test]
    fn a_missing_kind_description_stamp_is_refused_naming_the_kinds_channels() {
        let message = shipped_module_refusal(&described_root(
            "",
            "new commons: SurfaceCommons;\n\
             new panel_desc: SurfaceDescription(slug = \"panel\");\n\
             new shell_desc: KindDescription(kind = \"shell\");",
        ));
        assert!(
            message.contains("brenn:surface.kind.widget.help"),
            "{message}"
        );
        assert!(
            message.contains("brenn:surface.kind.widget.schema"),
            "{message}"
        );
        assert!(!message.contains("brenn:surface.kind.shell."), "{message}");
    }

    /// The `None` arm: a document that activates no messaging is handed no
    /// directory, so the set validator has nothing to require. Without this the
    /// offline pass would refuse a const-only document for lacking an index
    /// boot never asks it for.
    #[test]
    fn a_document_with_no_messaging_owes_no_description_channels() {
        let (ok, report) = check("main.brenn", "const host = \"example.com\";\n");
        assert!(ok, "{report}");
    }

    /// A single `[[channel]]` activates messaging, so boot builds a directory
    /// and requires `brenn:surface.index` — surface or no surface. This pass
    /// refuses that document before the installer stops the service.
    #[test]
    fn a_channel_only_document_owes_the_surface_index() {
        let message = boot_gate_refusal(
            r#"
channel alerts at "brenn:alice-alerts" {
    push_depth = 8;
    retain_depth = 128;
    standing_retain_depth = 128;
}
"#,
        );
        assert!(message.contains("brenn:surface.index"), "{message}");
    }

    /// The advisory path. The error lane's eviction frontier sits at the surface
    /// send burst, which is advice and not a refusal — so the document passes,
    /// and the advice comes back to be printed. Nothing on this path has a
    /// `tracing` subscriber, so a warning logged inside the validator would be
    /// dropped and the operator running the gate before a deploy would read
    /// nothing.
    #[test]
    fn an_eviction_frontier_at_the_send_burst_is_advice_the_check_carries_back() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let file = dir.path().join("main.brenn");
        std::fs::write(
            &file,
            [
                SURFACE_INDEX_DECL,
                r#"
observability {
    surface_error_channel = "brenn:surface-errors";
}

channel surface_errors at "brenn:surface-errors" {
    push_depth = 8;
    retain_depth = 64;
    standing_retain_depth = 256;
}
"#,
            ]
            .concat(),
        )
        .expect("the document is writable");
        let config = check_config(&DocumentInputs::bare(&file))
            .unwrap_or_else(|report| panic!("the front end must accept this document: {report}"))
            .config;
        let advisories = offline_messaging_outcome(&config, &[]).expect("the document must pass");
        assert_eq!(advisories.len(), 1, "{advisories:?}");
        assert!(
            advisories[0].contains("eviction frontier"),
            "{}",
            advisories[0],
        );
        assert!(
            run_config_check(&file, &Default::default()),
            "advice is not a refusal"
        );
    }

    /// The error-lane validator's `[messaging]` refusal, which rides along
    /// offline because the function is one unit: a `max_body_bytes` under the
    /// worst-case report body is a refusal here rather than a re-panicked host
    /// bug, which is what the `config: ` spelling buys.
    #[test]
    fn a_max_body_bytes_below_the_error_report_floor_is_a_refusal() {
        let message = shipped_module_refusal(
            r#"use @surface-description::*;

observability {
    surface_error_channel = "brenn:surface-errors";
}

messaging {
    max_body_bytes = 1024;
}

new commons: SurfaceCommons;
"#,
        );
        assert!(message.starts_with("config: [messaging]"), "{message}");
        assert!(
            message.contains("worst-case surface error report body"),
            "{message}"
        );
    }

    // ── the tool-result inbox port ───────────────────────────────────────────

    /// A `tools`-requiring instance document with the given `bindings`.
    fn inbox_doc(bindings: &str) -> String {
        format!(
            r#"{SURFACE_INDEX_DECL}
channel pushes at "brenn:pushes" {{
    push_depth = 8;
    retain_depth = 8;
    standing_retain_depth = 8;
}}
channel outcomes at "brenn:outcomes" {{
    push_depth = 8;
    retain_depth = 8;
    standing_retain_depth = 8;
}}
// ── packaged ──
component Sync {{
    {header}
    in push-events;
    in tool-results;
    out outcomes;
}}
// ── packaged ──
new alice_sync: Sync {{
    grants = [ports, tools];
    tool git-repo-pull {{}}
{bindings}}}
"#,
            header = processor_header("ports, tools"),
        )
    }

    #[test]
    fn a_document_leaving_the_tool_result_inbox_unbound_passes_the_gate() {
        let (ok, report) = check(
            "main.brenn",
            &inbox_doc("    in push-events <- pushes;\n    out outcomes -> outcomes;\n"),
        );
        assert!(ok, "{report}");
        assert_eq!(report, "");
    }

    #[test]
    fn a_document_binding_the_tool_result_inbox_fails_the_gate_at_the_dsl_stage() {
        let (ok, report) = check(
            "main.brenn",
            &inbox_doc(concat!(
                "    in push-events <- pushes;\n",
                "    out outcomes -> outcomes;\n",
                "    in tool-results <- \"brenn:tool-results/alice_sync\" { push_depth = 4; }\n",
            )),
        );
        assert!(!ok);
        assert!(
            report.contains("port `tool-results` is the async tool-result inbox"),
            "{report}"
        );
        assert!(
            report.contains("channel at \"brenn:tool-results/<slug>\""),
            "{report}"
        );
    }

    /// The gate plans with no tool registry and so never reaches the fold-in,
    /// but a `fatal` inbox tuning block is still refused here: the only
    /// subscription the substrate puts on a result inbox is a backend one, and
    /// the address says which family the block tunes. Without this the document
    /// passed `check.sh` and panicked the service at its next boot.
    #[test]
    fn a_fatal_inbox_tuning_block_fails_the_gate_with_no_registry() {
        let message = staged_gate_refusal(&format!(
            "{}{}",
            inbox_doc("    in push-events <- pushes;\n    out outcomes -> outcomes;\n"),
            r#"
channel at "brenn:tool-results/alice_sync" {
    push_depth = 1;
    retain_depth = 4;
    standing_retain_depth = 4;
    noise = fatal;
}
"#,
        ));
        assert!(message.contains("tunes a tool-result inbox"), "{message}");
        assert!(message.contains("noise = fatal"), "{message}");
    }

    /// The config gate plans with no tool registry, so it cannot exercise
    /// the fold-in. This test compiles the same document through
    /// `plan_messaging` with a real registry to verify the fold-in produces
    /// the inbox channel, wires the subscription, and grants access.
    #[test]
    fn a_lowered_tool_grant_reaches_the_planner_fold_in() {
        let config = compiled_against_shipped_modules(&format!(
            r#"use @git-sync-consumer::*;
{SURFACE_INDEX_DECL}
channel git_repo_sync at "brenn:git-repo-sync" {{
    push_depth = 100;
    retain_depth = 20;
    standing_retain_depth = 100;
}}
channel git_repo_sync_outcomes at "brenn:git-repo-sync-outcomes" {{
    push_depth = 100;
    retain_depth = 100;
    standing_retain_depth = 100;
}}
channel at "brenn:tool-results/git-sync-consumer" {{
    push_depth = 1;
    retain_depth = 4;
    standing_retain_depth = 4;
    noise = alarm;
}}

new git-sync-consumer: GitSyncConsumer {{
    grants = [ports, log, store, alert, config, tools];
    store_path = "/var/lib/brenn/git-sync-consumer.db";
    in push-events <- git_repo_sync;
    out outcomes -> git_repo_sync_outcomes;
    tool git-repo-pull {{
        allow {{ repo = "notes"; }}
    }}
    config = {{
        repo_slugs = "notes",
        remote_notes = "https://example.com/alice/notes.git"
    }};
}}
"#
        ));

        let registry = brenn_tool_registry::testutil::git_repo_pull_only();
        let plan = brenn_messaging_boot::plan_messaging(&brenn_messaging_boot::PlanInputs {
            config: &config,
            apps: None,
            mqtt_clients: &brenn_lib::mqtt::config::resolve_client_identities(&config.mqtt_clients),
            tool_registry: Some(&registry),
            replay_store_paths: &[],
            device_location_users: &[],
        })
        .expect("a consumer-declaring document configures messaging");

        let inbox = format!(
            "brenn:{}",
            brenn_tool_registry::bus_wiring::result_inbox_name("git-sync-consumer"),
        );
        assert!(
            plan.directory.resolve(&inbox).is_some(),
            "the planner must mint the instance's inbox channel",
        );

        let consumer = &plan.wasm_consumers[0];
        assert_eq!(consumer.slug, "git-sync-consumer");
        let folded = consumer
            .inputs
            .iter()
            .find(|input| input.port == brenn_envelope::addressing::TOOL_RESULT_INPUT_PORT)
            .unwrap_or_else(|| {
                panic!(
                    "the folded-in input port must be present: {:?}",
                    consumer.inputs.iter().map(|i| &i.port).collect::<Vec<_>>(),
                )
            });
        assert_eq!(folded.sub.channel_address, inbox);
        // The whole path the tuning block travels: document → lowering → tuning
        // table → fold-in. Each is the block's, not the family default. The
        // block's two depths are written apart, so a subscription rung reading
        // the channel's `push_depth` instead of its `retain_depth` fails here
        // rather than coinciding.
        assert_eq!(
            folded.sub.noise,
            brenn_lib::messaging::config::NoiseLevel::Alarm
        );
        assert_eq!(
            folded.sub.push_depth,
            brenn_lib::messaging::config::Depth::Bounded(4),
        );
        assert_eq!(
            folded.sub.retain_depth,
            brenn_lib::messaging::config::Depth::Bounded(4),
        );
        assert!(
            consumer.policy.allows_channel_access(&inbox),
            "the derived subscribe grant must admit delivery on the inbox",
        );
        assert!(
            !consumer
                .policy
                .allows_channel_access("brenn:tool-results/other"),
            "the grant is scoped to this instance's own inbox, not to the namespace",
        );
        assert_eq!(
            plan.tool_caller_grants["wasm:git-sync-consumer"]
                .tools
                .keys()
                .collect::<Vec<_>>(),
            vec!["git-repo-pull"],
        );
    }

    // ── provided tools ───────────────────────────────────────────────────────

    /// A providing class requiring `requires`, its `provide` statements
    /// `provides`, and one instance of it granted `grants`.
    fn provider_doc(requires: &str, provides: &str, grants: &str) -> String {
        format!(
            r#"{SURFACE_INDEX_DECL}
// ── packaged ──
component Search {{
    {header}
    in tool-requests;
{provides}}}
// ── packaged ──
new search: Search {{
    grants = [{grants}];
}}
"#,
            header = processor_header(requires),
        )
    }

    /// One `provide` statement with the given `mcp_name`, schema and
    /// concurrency.
    fn provide(tool: &str, mcp_name: &str, schema: &str, max_concurrency: u32) -> String {
        format!(
            "    provide {tool} {{\n        mcp_name = \"{mcp_name}\";\n        \
             description = \"Search.\";\n        input_schema = \"\"\"{schema}\"\"\";\n        \
             max_concurrency = {max_concurrency};\n    }}\n"
        )
    }

    const OBJECT_SCHEMA: &str = r#"{ "type": "object" }"#;

    #[test]
    fn a_document_declaring_a_provider_passes_the_gate() {
        let (ok, report) = check(
            "main.brenn",
            &provider_doc(
                "provides",
                &provide("doc-search", "DocSearch", OBJECT_SCHEMA, 4),
                "provides",
            ),
        );
        assert!(ok, "{report}");
        assert_eq!(report, "");
    }

    /// Each class rule `config-check` sees, rendered through: the word with
    /// the statement, the concurrency ceiling, the schema's shape and the core
    /// virtual tool names.
    #[test]
    fn the_gate_refuses_what_the_provider_rules_refuse() {
        let cases = [
            (
                provider_doc(
                    "",
                    &provide("doc-search", "DocSearch", OBJECT_SCHEMA, 1),
                    "",
                ),
                "declares `provide doc-search` and does not require `provides`",
            ),
            (
                provider_doc(
                    "provides",
                    &(provide("doc-search", "DocSearch", OBJECT_SCHEMA, 1000)
                        + &provide("doc-read", "DocRead", OBJECT_SCHEMA, 1)),
                    "provides",
                ),
                "declares Σ max_concurrency = 1001 across its provide statements",
            ),
            (
                provider_doc(
                    "provides",
                    &provide(
                        "doc-search",
                        "DocSearch",
                        r#"{ "type": "object", "properties": { "q": {} }, "required": ["r"] }"#,
                        1,
                    ),
                    "provides",
                ),
                "`required` names \"r\", which is not a key of `properties`",
            ),
            (
                provider_doc(
                    "provides",
                    &provide("doc-search", "GitRepoStatus", OBJECT_SCHEMA, 1),
                    "provides",
                ),
                "`GitRepoStatus` is the name of a core virtual tool every agent may be offered",
            ),
        ];
        for (document, refusal) in cases {
            let (ok, report) = check("main.brenn", &document);
            assert!(!ok, "{refusal}");
            assert!(report.contains(refusal), "{report}");
        }
    }
}
