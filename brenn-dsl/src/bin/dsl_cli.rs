//! Grammar-development ergonomics: read a document and say what came out.
//!
//! Three subcommands. `parse` reads one file through the front end: a document
//! it accepts can still name things that do not exist. `check` compiles a tree
//! from its root and reports everything the compiler can validate today.
//! `scaffold` reads one component specification and writes the Rust module its
//! guest crate compiles against.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use brenn_dsl::diag::render_all;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "brenn-dsl", about = "Brenn configuration language tools")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Parse and deserialize one file.
    Parse {
        /// The `.brenn` file to read.
        file: PathBuf,
        /// Print the deserialized model.
        #[arg(long)]
        dump: bool,
    },
    /// Compile a document from its root file: parse, resolve, derive, report.
    Check {
        /// The root `.brenn` file. Its directory is where `use` resolves from.
        root: PathBuf,
        /// The directory `use @<name>::…` imports resolve against.
        #[arg(long, value_name = "DIR")]
        modules: Option<PathBuf>,
        /// Print the derived configuration.
        #[arg(long)]
        dump: bool,
    },
    /// Generate the guest module for one component specification.
    Scaffold {
        /// The `.brenn` specification to generate from.
        spec: PathBuf,
        /// Which component class to take, where the module declares more than
        /// one.
        #[arg(long, value_name = "NAME")]
        class: Option<String>,
        /// Where to write the generated Rust source.
        #[arg(short = 'o', long = "out", value_name = "FILE")]
        out: PathBuf,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Command::Parse { file, dump } => match brenn_dsl::parse_file(&file) {
            Ok(model) => {
                if dump {
                    println!("{model:#?}");
                } else {
                    println!("{}: ok", file.display());
                }
                ExitCode::SUCCESS
            }
            Err(diagnostic) => {
                eprintln!("{}", diagnostic.render());
                ExitCode::FAILURE
            }
        },
        Command::Check {
            root,
            modules,
            dump,
        } => match brenn_dsl::compile(&root, modules.as_deref()) {
            Ok(config) => {
                if dump {
                    println!("{config:#?}");
                } else {
                    println!("{}: ok", root.display());
                }
                ExitCode::SUCCESS
            }
            Err(errors) => {
                eprintln!("{}", render_all(&errors));
                ExitCode::FAILURE
            }
        },
        Command::Scaffold { spec, class, out } => scaffold(&spec, class.as_deref(), &out),
    }
}

/// Generate one guest module, or report why the specification cannot produce
/// one.
///
/// The basename is what the generated header names, so the module says which
/// document it came from without carrying a build-tree path that means nothing
/// to a reader.
fn scaffold(spec: &Path, class: Option<&str>, out: &Path) -> ExitCode {
    let filename = spec.display().to_string();
    let basename = spec
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| filename.clone());
    let generated = brenn_dsl::parse_file(spec)
        .and_then(|file| brenn_dsl::scaffold::generate(&file, class, &basename, &filename));
    match generated {
        Ok(source) => {
            // Nothing downstream can tell a truncated module from a short one,
            // so a write that does not land is a failure here rather than a
            // compile error somewhere else.
            match std::fs::write(out, source) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("{}: {error}", out.display());
                    ExitCode::FAILURE
                }
            }
        }
        Err(diagnostic) => {
            eprintln!("{}", diagnostic.render());
            ExitCode::FAILURE
        }
    }
}
