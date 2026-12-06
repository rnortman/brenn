use std::path::PathBuf;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser, Subcommand};

#[derive(Parser)]
#[command(name = "brenn", about = "Brenn application server")]
pub struct Cli {
    /// Path to the configuration file.
    #[arg(long)]
    pub config: Option<PathBuf>,

    /// Path to the mounts document: the `.brenn` file declaring which
    /// installed trees the host may read. Every root a server uses — the
    /// packaged modules `use @<name>::…` resolves against, the component
    /// packages a consumer loads from, the surface asset trees a page is
    /// served out of — is derived from it, so this is the whole of the
    /// server's environment-fact surface. Absent means zero mounts: a dev
    /// server with no components, no surfaces and no packaged vocabulary.
    ///
    /// Global so that the `mounts` subcommand, which an installer runs to read
    /// the operator's declaration, spells it after the subcommand the way the
    /// unit spells it before `serve`.
    #[arg(long, value_name = "FILE", global = true)]
    pub mounts: Option<PathBuf>,

    /// Directory holding the packaged component modules `use @<name>::…`
    /// imports resolve against. A **check-only** flag: it is the workstation
    /// form, for certifying a document against a source checkout that holds no
    /// mounts. A server derives its module roots from `--mounts` and refuses
    /// this flag.
    /// Repeatable; a module must be under exactly one of them.
    #[arg(long, value_name = "DIR")]
    pub modules: Vec<PathBuf>,

    /// One config-carrying mount the deployment's mounts document declares:
    /// its name, the principal its config runs under, and the directory
    /// holding its `main.brenn`. The `--modules` family's companion, for the
    /// same reason and with the same rules — off-host there is no mounts
    /// document to read a ceiling's claimant off, and a root that declares a
    /// ceiling `principal` nothing is under is refused as dead config.
    ///
    /// `DIR` is the config root itself, as `--modules DIR` is a module root.
    /// Point it at an empty stub to certify the root against the ceilings its
    /// mounts document names and nothing about any fragment, or at the real
    /// tree where the fragment lives.
    ///
    /// Repeatable, in the mounts document's declaration order.
    #[arg(long, value_name = "NAME=PRINCIPAL=DIR")]
    pub mounted: Vec<String>,

    #[command(subcommand)]
    pub command: Option<Commands>,
}

#[derive(Subcommand)]
pub enum Commands {
    /// Start the web server (default if no subcommand given).
    Serve,
    /// Generate an invite code and print it to stdout.
    Invite,
    /// List what the mounts document declares and what each declaration looks
    /// like on disk: one line per mount, `name<TAB>declared path<TAB>status`.
    /// Exits 0 whenever the document itself is a valid mounts document, even
    /// when a declared mount is not installed yet — an installer needs to read
    /// the declaration of the mount it is about to create.
    Mounts,
    /// Print the retained body of `brenn:config.status` — the outcome of this
    /// host's last boot or reload — as JSON on stdout. Exits 0 with a body, 2
    /// when the status channel holds none, 1 when the database cannot be read.
    /// Read-only: it runs while the server holds the store.
    ConfigStatus {
        /// The sqlite store the server was started against.
        #[arg(long, value_name = "PATH")]
        db: PathBuf,
    },
    /// Compare two `.brenn` config documents as configurations, not as
    /// documents. Exits 0 when they are the same config, 1 with a unified diff
    /// when they are not.
    ConfigDiff { a: PathBuf, b: PathBuf },
    /// Validate a `.brenn` config document the way the server loads it: parsed,
    /// resolved, derived and lowered. Exits 0 when the file would load, 1 with
    /// the diagnostics when it would not.
    /// Environment facts are not checked — container home directories, the
    /// integration registry and the runtime dir are the boot's business — so
    /// `ok` means the file is a config, not that it will boot on every host.
    ConfigCheck { file: PathBuf },
    /// Print which Claude profile each conversation's CC process ran under, as
    /// JSON Lines on stdout: one object per span of one session and profile.
    /// Exits 0 (an empty record prints nothing), 1 when the store cannot be
    /// read or has no profile record. Read-only: it runs while the server holds
    /// the store.
    CcProfileExport {
        /// The sqlite store the server was started against.
        #[arg(long, value_name = "PATH")]
        db: PathBuf,
    },
    /// Add the profile observations recorded in `brenn.log` files to the
    /// store's profile record. Only inserts; a line already recorded is
    /// skipped, so any set of files is safe to name, and naming one again
    /// inserts nothing. Runs only with the server stopped: it holds the store
    /// exclusively and is refused while any other process has it open. Exits
    /// 0 on success, 1 on a store that cannot be opened or has no profile
    /// record, a malformed init line, or logs naming conversations the store
    /// does not have.
    // TODO(cc-profile-backfill-retire): remove this subcommand, its log
    // parser, `insert_from_log` and `open_connection_existing` once the
    // production store has been backfilled.
    CcProfileBackfill {
        /// The sqlite store the server was started against.
        #[arg(long, value_name = "PATH")]
        db: PathBuf,
        /// Report what would be inserted, and write nothing.
        #[arg(long)]
        dry_run: bool,
        /// Plain-text `brenn.log` files, in any order; `-` reads stdin.
        #[arg(value_name = "LOG", required = true)]
        logs: Vec<PathBuf>,
    },
}

impl Commands {
    /// The subcommand as the operator spelled it, for a refusal to quote.
    fn name(&self) -> &'static str {
        match self {
            Self::Serve => "serve",
            Self::Invite => "invite",
            Self::Mounts => "mounts",
            Self::ConfigStatus { .. } => "config-status",
            Self::ConfigDiff { .. } => "config-diff",
            Self::ConfigCheck { .. } => "config-check",
            Self::CcProfileExport { .. } => "cc-profile-export",
            Self::CcProfileBackfill { .. } => "cc-profile-backfill",
        }
    }

    /// Whether this subcommand reads module roots off a workstation checkout
    /// rather than off an install. Only the two config tools do; everything
    /// else is a host operation whose roots are the mounts'.
    fn takes_modules(&self) -> bool {
        matches!(self, Self::ConfigDiff { .. } | Self::ConfigCheck { .. })
    }
}

impl Cli {
    /// The rules clap cannot state.
    ///
    /// Two flag families name module roots and exactly one of them applies to
    /// any invocation: `--mounts` is what a host is installed as, `--modules`
    /// is what a workstation checks against. Clap's `conflicts_with` names
    /// arguments and not subcommands, and `args_conflicts_with_subcommands`
    /// would take `--config` down with it, so the rule is a post-parse check
    /// that produces the same clap-formatted error and the same exit code an
    /// argument conflict does.
    pub fn validate(&self) -> Result<(), clap::Error> {
        let command = self.command.as_ref().unwrap_or(&Commands::Serve);
        if !self.mounted.is_empty() && !command.takes_modules() {
            return Err(Self::conflict(format!(
                "`{}` does not take --mounted: a host's config-carrying mounts come from \
                 --mounts, which names them and their ceilings together. --mounted is the \
                 workstation form, and only `config-check` and `config-diff` take it",
                command.name(),
            )));
        }
        if !self.mounted.is_empty() && self.mounts.is_some() {
            return Err(Self::conflict(
                "--mounts and --mounted both name config-carrying mounts: pass --mounts to \
                 check against the host's own declaration, or --mounted to name them by \
                 hand, never both"
                    .to_string(),
            ));
        }
        if !self.modules.is_empty() && !command.takes_modules() {
            return Err(Self::conflict(format!(
                "`{}` does not take --modules: a host's module roots come from --mounts, \
                 so that a bundle installed after boot is one reload away rather than one \
                 unit edit and one restart. --modules is the workstation form, and only \
                 `config-check` and `config-diff` take it",
                command.name(),
            )));
        }
        if !self.modules.is_empty() && self.mounts.is_some() {
            return Err(Self::conflict(
                "--mounts and --modules both name module roots: pass --mounts to check \
                 against an installed tree, or --modules to check against a source \
                 checkout, never both"
                    .to_string(),
            ));
        }
        if matches!(command, Commands::Mounts) && self.mounts.is_none() {
            return Err(Self::command_error(
                ErrorKind::MissingRequiredArgument,
                "`mounts` reads the mounts document, so it needs --mounts <FILE>".to_string(),
            ));
        }
        Ok(())
    }

    fn conflict(message: String) -> clap::Error {
        Self::command_error(ErrorKind::ArgumentConflict, message)
    }

    fn command_error(kind: ErrorKind, message: String) -> clap::Error {
        Self::command().error(kind, message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `--modules` is declared on the root parser and is not `global`, so it
    /// parses before the subcommand and nowhere else. The operator-facing
    /// invocation that certifies a config on the host before a bounce is
    /// spelled that way, so which orderings parse is a contract and not a
    /// convenience: making the flag global, or moving it onto the subcommands,
    /// breaks the last gate before a restart while every build stays green.
    #[test]
    fn the_module_root_is_named_before_the_subcommand_and_not_after_it() {
        let cli = Cli::try_parse_from(["brenn", "--modules", "/srv/modules", "config-check", "x"])
            .expect("the flag precedes the subcommand");
        assert_eq!(cli.modules, [PathBuf::from("/srv/modules")]);
        cli.validate()
            .expect("config-check takes the workstation form");
        let Some(Commands::ConfigCheck { file }) = cli.command else {
            panic!("the subcommand still parses");
        };
        assert_eq!(file, PathBuf::from("x"));

        assert!(
            Cli::try_parse_from(["brenn", "config-check", "--modules", "/srv/modules", "x"])
                .is_err(),
            "a subcommand of its own does not take the flag"
        );
    }

    /// `--mounted` belongs to the `--modules` family in every rule: same
    /// subcommands, same conflict with `--mounts`, same side of the subcommand.
    /// The workstation gate and both installers spell it beside `--modules`, so
    /// which orderings parse is a contract there too.
    #[test]
    fn the_mounted_root_follows_every_rule_the_module_root_does() {
        let cli = Cli::try_parse_from([
            "brenn",
            "--modules",
            "/srv/modules",
            "--mounted",
            "automations=automator=/srv/stub",
            "config-check",
            "x",
        ])
        .expect("the flag precedes the subcommand");
        assert_eq!(cli.mounted, ["automations=automator=/srv/stub"]);
        cli.validate().expect("config-check takes both flags");

        assert!(
            Cli::try_parse_from([
                "brenn",
                "config-check",
                "--mounted",
                "automations=automator=/srv/stub",
                "x"
            ])
            .is_err(),
            "a subcommand of its own does not take the flag"
        );
    }

    /// The host's own declaration names every config-carrying mount and their
    /// ceilings together; a second source beside it is two answers.
    #[test]
    fn the_mounted_root_and_the_mounts_document_are_refused_together() {
        let cli = Cli::try_parse_from([
            "brenn",
            "--mounts",
            "/etc/mounts.brenn",
            "--mounted",
            "automations=automator=/srv/stub",
            "config-check",
            "x",
        ])
        .expect("both flags parse");
        let error = cli.validate().expect_err("only one of them names mounts");
        assert_eq!(error.kind(), ErrorKind::ArgumentConflict);
    }

    /// And a host operation takes neither: `serve` derives its mounts from
    /// `--mounts`, which is the whole of its environment-fact surface.
    #[test]
    fn serve_does_not_take_a_mounted_root() {
        let cli = Cli::try_parse_from([
            "brenn",
            "--mounted",
            "automations=automator=/srv/stub",
            "serve",
        ])
        .expect("the flag parses");
        let error = cli.validate().expect_err("serve takes no workstation flag");
        assert_eq!(error.kind(), ErrorKind::ArgumentConflict);
    }

    /// The unit spells `--mounts` before `serve`; the installer spells it after
    /// `mounts`. Both are contracts, which is what the flag is global for.
    #[test]
    fn the_mounts_file_parses_on_either_side_of_the_subcommand() {
        let before = Cli::try_parse_from(["brenn", "--mounts", "/etc/mounts.brenn", "serve"])
            .expect("the unit's form parses");
        assert_eq!(before.mounts, Some(PathBuf::from("/etc/mounts.brenn")));
        before.validate().expect("serve takes the mounts file");

        let after = Cli::try_parse_from(["brenn", "mounts", "--mounts", "/etc/mounts.brenn"])
            .expect("the installer's form parses");
        assert_eq!(after.mounts, Some(PathBuf::from("/etc/mounts.brenn")));
        after.validate().expect("mounts takes the mounts file");
    }

    /// The retired flags are parse errors, not silently-ignored words: a unit
    /// carrying them must fail the installer's pre-stop argv check rather than
    /// boot a server serving nothing.
    #[test]
    fn serve_no_longer_takes_the_components_and_surface_roots() {
        assert!(
            Cli::try_parse_from(["brenn", "serve", "--components", "/srv/components"]).is_err(),
            "the components root comes from a mount"
        );
        assert!(
            Cli::try_parse_from(["brenn", "serve", "--surface", "/srv/surface"]).is_err(),
            "the surface root comes from a mount"
        );
    }

    /// A server's module roots are the mounts'. The refusal is clap-shaped so
    /// the exit code and the rendering match every other bad command line.
    #[test]
    fn a_server_refuses_the_workstation_module_flag() {
        for argv in [
            vec!["brenn", "--modules", "/srv/modules", "serve"],
            vec!["brenn", "--modules", "/srv/modules", "invite"],
            vec![
                "brenn",
                "--modules",
                "/srv/modules",
                "--mounts",
                "/etc/mounts.brenn",
                "mounts",
            ],
            // No subcommand at all is `serve`.
            vec!["brenn", "--modules", "/srv/modules"],
        ] {
            let cli = Cli::try_parse_from(&argv).expect("it parses; it does not validate");
            let error = cli
                .validate()
                .expect_err(&format!("{argv:?} names module roots a host derives"));
            assert_eq!(error.kind(), ErrorKind::ArgumentConflict);
        }
    }

    /// Either form of module root, never both: a check run against two module
    /// universes is not a real operation.
    #[test]
    fn the_two_module_root_forms_are_exclusive_on_the_config_tools() {
        let cli = Cli::try_parse_from([
            "brenn",
            "--mounts",
            "/etc/mounts.brenn",
            "--modules",
            "/srv/modules",
            "config-check",
            "x",
        ])
        .expect("it parses");
        let error = cli.validate().expect_err("two universes");
        assert_eq!(error.kind(), ErrorKind::ArgumentConflict);

        Cli::try_parse_from([
            "brenn",
            "--mounts",
            "/etc/mounts.brenn",
            "config-check",
            "x",
        ])
        .expect("it parses")
        .validate()
        .expect("the installed form checks");
        Cli::try_parse_from([
            "brenn",
            "--modules",
            "/srv/modules",
            "config-diff",
            "a",
            "b",
        ])
        .expect("it parses")
        .validate()
        .expect("the workstation form checks");
        Cli::try_parse_from(["brenn", "config-check", "x"])
            .expect("it parses")
            .validate()
            .expect("no module root at all is a document that imports nothing");
    }

    /// `mounts` with nothing to read is an operator error, not an empty
    /// listing: the empty listing is what "no mount is declared" looks like,
    /// and a forgotten flag must not be mistaken for it.
    #[test]
    fn the_mounts_listing_needs_a_mounts_file() {
        let error = Cli::try_parse_from(["brenn", "mounts"])
            .expect("it parses")
            .validate()
            .expect_err("there is nothing to list");
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
    }

    /// One flag per installed release, in the order written. Parsing keeps the
    /// order because the refusals that list the roots quote it.
    #[test]
    fn the_module_root_flag_repeats_once_per_checked_tree() {
        let cli = Cli::try_parse_from([
            "brenn",
            "--modules",
            "/srv/brenn/modules",
            "--modules",
            "/srv/bundle/modules",
            "config-check",
            "x",
        ])
        .expect("every flag repeats");
        assert_eq!(
            cli.modules,
            [
                PathBuf::from("/srv/brenn/modules"),
                PathBuf::from("/srv/bundle/modules")
            ]
        );

        let cli = Cli::try_parse_from(["brenn", "serve"]).expect("no flag is required");
        assert!(cli.modules.is_empty());
        assert!(cli.mounts.is_none());
        cli.validate().expect("a dev server declares no mount");
    }

    #[test]
    fn the_profile_export_parses_with_its_store() {
        let cli = Cli::try_parse_from(["brenn", "cc-profile-export", "--db", "/srv/brenn.db"])
            .expect("it parses");
        cli.validate()
            .expect("a host operation without workstation flags");
        let Some(Commands::CcProfileExport { db }) = cli.command else {
            panic!("the export subcommand");
        };
        assert_eq!(db, PathBuf::from("/srv/brenn.db"));
        assert!(
            Cli::try_parse_from(["brenn", "cc-profile-export"]).is_err(),
            "--db is required"
        );
    }

    /// `-` is stdin, the form a `zcat … |` pipeline spells, and is kept in its
    /// place among the files.
    #[test]
    fn the_profile_backfill_parses_its_store_flag_and_logs() {
        let cli = Cli::try_parse_from([
            "brenn",
            "cc-profile-backfill",
            "--db",
            "/srv/brenn.db",
            "--dry-run",
            "-",
            "/var/log/brenn.log",
        ])
        .expect("it parses");
        cli.validate()
            .expect("a host operation without workstation flags");
        let Some(Commands::CcProfileBackfill { db, dry_run, logs }) = cli.command else {
            panic!("the backfill subcommand");
        };
        assert_eq!(db, PathBuf::from("/srv/brenn.db"));
        assert!(dry_run);
        assert_eq!(
            logs,
            [PathBuf::from("-"), PathBuf::from("/var/log/brenn.log")]
        );

        let Some(Commands::CcProfileBackfill { dry_run, .. }) =
            Cli::try_parse_from(["brenn", "cc-profile-backfill", "--db", "x", "a.log"])
                .expect("it parses")
                .command
        else {
            panic!("the backfill subcommand");
        };
        assert!(!dry_run, "a run commits unless asked not to");
    }

    #[test]
    fn the_profile_backfill_needs_at_least_one_log() {
        let error = Cli::try_parse_from(["brenn", "cc-profile-backfill", "--db", "x"])
            .err()
            .expect("no log file is a parse error");
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
    }

    /// Both read a store, never module roots.
    #[test]
    fn the_profile_tools_refuse_the_workstation_flags() {
        for subcommand in [
            vec!["cc-profile-export", "--db", "x"],
            vec!["cc-profile-backfill", "--db", "x", "a.log"],
        ] {
            for flag in [
                ["--modules", "/srv/modules"],
                ["--mounted", "a=b=/srv/stub"],
            ] {
                let argv: Vec<&str> = ["brenn"]
                    .into_iter()
                    .chain(flag)
                    .chain(subcommand.iter().copied())
                    .collect();
                let error = Cli::try_parse_from(&argv)
                    .expect("it parses; it does not validate")
                    .validate()
                    .expect_err(&format!("{argv:?} names roots a store tool never reads"));
                assert_eq!(error.kind(), ErrorKind::ArgumentConflict);
            }
        }
    }
}
