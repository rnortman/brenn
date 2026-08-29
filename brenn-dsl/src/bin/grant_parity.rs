//! Hold one component specification's `requires` list equal to what its built
//! artifact imports.
//!
//! The import list arrives as a file of names, one per line, because scraping
//! it is the build's job and the build already does it once for every artifact
//! it packages. Reimplementing that scrape here would be a second reader of
//! `wasm-tools` output to keep in step with the first, and the one that fell
//! behind would find nothing to compare — which for a set-equality check reads
//! as a specification requiring everything it should not.
//!
//! Exit status is the whole interface: zero when the two agree, non-zero with a
//! rendered diagnostic when they do not.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "grant-parity",
    about = "Check a component specification's requires list against its artifact's imports"
)]
struct Cli {
    /// The `.brenn` specification the component's package carries.
    #[arg(long, value_name = "FILE")]
    spec: PathBuf,
    /// A file of the artifact's imported interface names, one per line.
    #[arg(long, value_name = "FILE")]
    imports: PathBuf,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let text = match std::fs::read_to_string(&cli.imports) {
        Ok(text) => text,
        Err(error) => {
            eprintln!("{}: {error}", cli.imports.display());
            return ExitCode::FAILURE;
        }
    };
    let imports: Vec<String> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    // An empty list is refused rather than compared. Every component imports
    // the types interface at minimum, so nothing legitimately scrapes to
    // nothing; an empty file means the scrape found no imports it could read,
    // and comparing against it would report every requirement as unimported
    // drift and every clean component as broken.
    if imports.is_empty() {
        eprintln!(
            "{}: no imports listed. Every component imports at least the types interface, \
             so an empty list is a scrape that read nothing rather than an artifact that \
             imports nothing.",
            cli.imports.display()
        );
        return ExitCode::FAILURE;
    }
    match brenn_dsl::grant_parity::check_file(&cli.spec, &imports) {
        Ok(()) => ExitCode::SUCCESS,
        Err(diagnostic) => {
            eprintln!("{}", diagnostic.render());
            ExitCode::FAILURE
        }
    }
}
