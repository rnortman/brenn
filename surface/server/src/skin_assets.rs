//! Boot validation for skin packages.
//!
//! A skin ships as `<surface root>/skin/<name>/`: the entry sheet `<name>.css`
//! the page links, the authored sheet `<name>.src.css` it imports, the files
//! that sheet names by relative URL, and a `manifest.json` record listing every
//! other file and one digest over them all.
//!
//! The record half is what every offered skin is held to, whether or not a
//! surface wears it; the byte half re-hashes the files and runs for a skin some
//! surface wears. The trust argument is the kind record's
//! (`processor_assets.rs`): the record is operator-deployed build output, and
//! the digest binds it to the bytes beside it.

use std::path::{Path, PathBuf};

use crate::AssetContext;
use crate::processor_assets::{UnservedRecord, declared_version};

/// The one skin record version this server reads.
pub const SKIN_RECORD_VERSION: u32 = 1;

/// The record's file name inside a skin's directory.
const RECORD_FILE: &str = "manifest.json";

/// The record written beside a staged skin.
///
/// `deny_unknown_fields` for the kind record's reason: a key this server does
/// not know means a build whose semantics it cannot vouch for.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkinManifest {
    /// Record schema version, [`SKIN_RECORD_VERSION`].
    pub v: u32,
    /// The skin's name. Must match the directory it was found in.
    pub skin: String,
    /// The entry sheet the page links, `<name>.css`.
    pub stylesheet: String,
    /// Every file in the directory but the record, relative to it.
    pub files: Vec<String>,
    /// SHA-256 of the `sha256sum` listing of `files`, in their recorded order.
    pub content_sha256: String,
}

/// Directory holding one skin's package.
pub fn skin_dir(surface_root: &Path, name: &str) -> PathBuf {
    surface_root
        .join(brenn_surface_contract::SKIN_DIR)
        .join(name)
}

/// The entry sheet a skin's record must name: `<name>.css`.
pub fn entry_sheet(name: &str) -> String {
    format!("{name}.css")
}

/// The authored sheet the entry sheet imports: `<name>.src.css`.
fn authored_sheet(name: &str) -> String {
    format!("{name}.src.css")
}

/// Read and check one skin's record, handing back a record of a version this
/// server does not read instead of panicking on it.
///
/// `Err` is a record whose `v` is not [`SKIN_RECORD_VERSION`]; the caller
/// decides whether that is a broken install (brenn's own tree) or a withheld
/// skin (any other mount).
///
/// # Panics
///
/// On a missing or unreadable record, a `v` that does not parse, and — once the
/// version matches — a record that does not parse, a `skin` that is not the
/// directory, a name outside the kind grammar, a `stylesheet` that is not
/// `<name>.css`, a `files` that omits either sheet or holds an absolute path or
/// a `..` segment, and a listed file that is missing.
pub fn read_skin_record_or_version_in(
    cx: AssetContext,
    surface_root: &Path,
    name: &str,
) -> Result<SkinManifest, UnservedRecord> {
    let AssetContext { when, verdict } = cx;
    let dir = skin_dir(surface_root, name);
    let record_path = dir.join(RECORD_FILE);

    let raw = std::fs::read_to_string(&record_path).unwrap_or_else(|err| {
        panic!(
            "{when}: skin {name:?} has no readable record at {} ({err}) — the skin package is \
             not built or not deployed whole. Rebuild it with `surface_skin` and redeploy the \
             surface tree.{verdict}",
            record_path.display(),
        )
    });
    let declared = declared_version(&raw).unwrap_or_else(|err| {
        panic!(
            "{when}: skin {name:?} record at {} declares no readable schema version ({err}) — \
             every record carries an integer `v`. Rebuild the skin with a matching \
             toolchain.{verdict}",
            record_path.display(),
        )
    });
    if declared != SKIN_RECORD_VERSION {
        return Err(UnservedRecord {
            record_v: declared,
            reason: version_mismatch_reason(name, declared),
        });
    }

    let manifest: SkinManifest = serde_json::from_str(&raw).unwrap_or_else(|err| {
        panic!(
            "{when}: skin {name:?} record at {} does not parse ({err}) — the build wrote a record \
             this server does not understand. Rebuild the skin with a matching \
             toolchain.{verdict}",
            record_path.display(),
        )
    });

    let malformed = |what: String| -> ! {
        panic!(
            "{when}: skin package at {} has a record no build writes: {what}. Rebuild the skin \
             with `surface_skin` and redeploy the whole surface tree.{verdict}",
            dir.display(),
        )
    };
    if manifest.skin != name {
        malformed(format!(
            "it names skin {:?}, but its directory is {name:?}",
            manifest.skin
        ));
    }
    if !brenn_surface_contract::is_valid_kind(name) {
        malformed(format!(
            "the name {name:?} is outside `^[a-z0-9][a-z0-9-]*$` with no `--` run"
        ));
    }
    let entry = entry_sheet(name);
    if manifest.stylesheet != entry {
        malformed(format!(
            "its stylesheet is {:?}, not {entry:?}",
            manifest.stylesheet
        ));
    }
    for required in [entry, authored_sheet(name)] {
        if !manifest.files.contains(&required) {
            malformed(format!("its files do not list {required:?}"));
        }
    }
    for file in &manifest.files {
        if file.is_empty()
            || Path::new(file).is_absolute()
            || file.split('/').any(|segment| segment == "..")
        {
            malformed(format!(
                "its files list {file:?}, which is not inside the directory"
            ));
        }
        let path = dir.join(file);
        assert!(
            path.is_file(),
            "{when}: skin {name:?} record lists {file:?}, which is missing at {} — the skin \
             package is incomplete. Redeploy the whole surface tree.{verdict}",
            path.display(),
        );
    }
    Ok(manifest)
}

/// Why a skin record of a version this server does not read is refused or
/// withheld, naming the version found, the version read and the remedy for the
/// direction of the skew.
pub fn version_mismatch_reason(name: &str, found: u32) -> String {
    let remedy = if found > SKIN_RECORD_VERSION {
        "the skin was built by a newer brenn than this server. Upgrade brenn, or rebuild the skin \
         against this one and redeploy."
    } else {
        "no brenn writes that version. Rebuild the skin against this brenn and redeploy."
    };
    format!(
        "skin {name:?} record declares v = {found}, but this server reads v = \
         {SKIN_RECORD_VERSION} — {remedy}"
    )
}

/// The digest a skin's record states, recomputed from the files it lists: the
/// SHA-256 of one `<hex>  <path>` line per file, in the recorded order, which
/// is the listing `sha256sum` prints for them.
///
/// # Panics
///
/// On a listed file that cannot be read.
pub fn skin_content_sha256(cx: AssetContext, dir: &Path, files: &[String]) -> String {
    let AssetContext { when, verdict } = cx;
    let mut listing = String::new();
    for file in files {
        let path = dir.join(file);
        let bytes = std::fs::read(&path).unwrap_or_else(|err| {
            panic!(
                "{when}: skin file {} is unreadable ({err}) — the skin package cannot be bound \
                 to its record.{verdict}",
                path.display(),
            )
        });
        listing.push_str(&brenn_lib::util::sha256_hex(&bytes));
        listing.push_str("  ");
        listing.push_str(file);
        listing.push('\n');
    }
    brenn_lib::util::sha256_hex(listing.as_bytes())
}

/// The byte half: the files beside the record hash to the digest it states.
///
/// Run for a skin some surface wears; an offered skin nothing wears is held to
/// its record alone.
///
/// # Panics
///
/// On an unreadable listed file or a digest that disagrees with the record.
pub fn verify_skin_bytes_in(
    cx: AssetContext,
    surface_root: &Path,
    name: &str,
    manifest: &SkinManifest,
) {
    let AssetContext { when, verdict } = cx;
    let dir = skin_dir(surface_root, name);
    let actual = skin_content_sha256(cx, &dir, &manifest.files);
    assert!(
        actual == manifest.content_sha256,
        "{when}: skin {name:?} does not match its record: its files hash to {actual}, but the \
         record at {} was written from {} — the package was assembled from mismatched parts or a \
         file was edited in place. Rebuild the skin and redeploy the whole surface \
         tree.{verdict}",
        dir.join(RECORD_FILE).display(),
        manifest.content_sha256,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures::write_skin;

    const BOOT: AssetContext = AssetContext::BOOT;

    fn rewrite_record(root: &Path, name: &str, edit: impl FnOnce(&mut serde_json::Value)) {
        let path = skin_dir(root, name).join(RECORD_FILE);
        let mut record: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        edit(&mut record);
        std::fs::write(&path, serde_json::to_string(&record).unwrap()).unwrap();
    }

    fn read(root: &Path, name: &str) -> SkinManifest {
        read_skin_record_or_version_in(BOOT, root, name).expect("a v1 record is served")
    }

    #[test]
    fn a_version_one_record_parses_and_its_digest_holds() {
        let dir = tempfile::tempdir().unwrap();
        write_skin(dir.path(), "plain");
        let manifest = read(dir.path(), "plain");
        assert_eq!(manifest.skin, "plain");
        assert_eq!(manifest.stylesheet, "plain.css");
        assert_eq!(
            manifest.files,
            ["fonts/face.woff2", "plain.css", "plain.src.css"]
        );
        verify_skin_bytes_in(BOOT, dir.path(), "plain", &manifest);
    }

    /// The digest is the one `stage_skin_digest` computes: `sha256sum` over the
    /// files, then over its listing.
    #[test]
    fn the_digest_is_the_hash_of_the_sha256sum_listing() {
        let dir = tempfile::tempdir().unwrap();
        let skin = dir.path().join("s");
        std::fs::create_dir_all(skin.join("a")).unwrap();
        std::fs::write(skin.join("a/b.txt"), b"x").unwrap();
        std::fs::write(skin.join("c.css"), b"").unwrap();
        let listing = format!(
            "{}  a/b.txt\n{}  c.css\n",
            brenn_lib::util::sha256_hex(b"x"),
            brenn_lib::util::sha256_hex(b""),
        );
        assert_eq!(
            skin_content_sha256(BOOT, &skin, &["a/b.txt".into(), "c.css".into()]),
            brenn_lib::util::sha256_hex(listing.as_bytes()),
        );
    }

    #[test]
    fn versions_zero_and_two_are_unserved_before_the_shape_is_read() {
        for v in [0, 2] {
            let dir = tempfile::tempdir().unwrap();
            write_skin(dir.path(), "plain");
            // A field no v1 record carries: were the shape parsed first, this
            // would panic on the unknown key instead of answering the version.
            rewrite_record(dir.path(), "plain", |record| {
                record["v"] = v.into();
                record["future"] = true.into();
            });
            let unserved = read_skin_record_or_version_in(BOOT, dir.path(), "plain")
                .expect_err("an unread version is not served");
            assert_eq!(unserved.record_v, v);
            assert!(
                unserved.reason.contains(&format!("v = {v}")),
                "{}",
                unserved.reason
            );
        }
    }

    fn refused(edit: impl FnOnce(&Path), expected: &str) {
        let dir = tempfile::tempdir().unwrap();
        write_skin(dir.path(), "plain");
        edit(dir.path());
        let message = std::panic::catch_unwind(|| read(dir.path(), "plain"))
            .map(|_| ())
            .expect_err("the record is refused");
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(message.contains(expected), "{message}");
    }

    #[test]
    fn a_missing_record_panics() {
        refused(
            |root| std::fs::remove_file(skin_dir(root, "plain").join(RECORD_FILE)).unwrap(),
            "has no readable record",
        );
    }

    #[test]
    fn an_unknown_field_panics() {
        refused(
            |root| rewrite_record(root, "plain", |r| r["extra"] = 1.into()),
            "does not parse",
        );
    }

    #[test]
    fn a_skin_that_is_not_the_directory_panics() {
        refused(
            |root| rewrite_record(root, "plain", |r| r["skin"] = "other".into()),
            "it names skin \"other\", but its directory is \"plain\"",
        );
    }

    #[test]
    fn a_name_outside_the_grammar_panics() {
        let dir = tempfile::tempdir().unwrap();
        write_skin(dir.path(), "plain");
        std::fs::rename(skin_dir(dir.path(), "plain"), skin_dir(dir.path(), "Plain")).unwrap();
        rewrite_record(dir.path(), "Plain", |r| {
            r["skin"] = "Plain".into();
            r["stylesheet"] = "Plain.css".into();
        });
        let message = std::panic::catch_unwind(|| read(dir.path(), "Plain"))
            .map(|_| ())
            .expect_err("refused");
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(message.contains("outside"), "{message}");
    }

    #[test]
    fn a_stylesheet_that_is_not_the_entry_sheet_panics() {
        refused(
            |root| rewrite_record(root, "plain", |r| r["stylesheet"] = "plain.src.css".into()),
            "its stylesheet is \"plain.src.css\", not \"plain.css\"",
        );
    }

    #[test]
    fn files_omitting_either_sheet_panic() {
        for sheet in ["plain.css", "plain.src.css"] {
            refused(
                |root| {
                    rewrite_record(root, "plain", |r| {
                        let files = r["files"].as_array_mut().unwrap();
                        files.retain(|file| file != sheet);
                    })
                },
                &format!("its files do not list {sheet:?}"),
            );
        }
    }

    #[test]
    fn a_file_escaping_the_directory_panics() {
        for escape in ["../plain.css", "/etc/passwd", "fonts/../../x"] {
            refused(
                |root| {
                    rewrite_record(root, "plain", |r| {
                        r["files"].as_array_mut().unwrap().push(escape.into());
                    })
                },
                "which is not inside the directory",
            );
        }
    }

    #[test]
    fn a_listed_file_missing_panics() {
        refused(
            |root| std::fs::remove_file(skin_dir(root, "plain").join("fonts/face.woff2")).unwrap(),
            "which is missing at",
        );
    }

    #[test]
    #[should_panic(expected = "does not match its record")]
    fn a_digest_mismatch_panics_in_the_byte_half() {
        let dir = tempfile::tempdir().unwrap();
        write_skin(dir.path(), "plain");
        let manifest = read(dir.path(), "plain");
        std::fs::write(
            skin_dir(dir.path(), "plain").join("fonts/face.woff2"),
            b"another face",
        )
        .unwrap();
        verify_skin_bytes_in(BOOT, dir.path(), "plain", &manifest);
    }
}
