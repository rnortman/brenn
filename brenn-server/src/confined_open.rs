//! Opening and replacing files in a directory tree the agent can write to,
//! without being led out of it by a symlink the agent planted.

use std::ffi::{CStr, CString};
use std::fmt;
use std::fs::{File, OpenOptions, Permissions, TryLockError};
use std::io::{self, Read, Write};
use std::mem::size_of;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Component, Path};
use std::time::{Duration, Instant};

/// Why a file was not read. Displays as a clause about the file.
#[derive(Debug)]
pub(crate) enum ReadRefusal {
    /// The file, or a directory on the way to it, does not exist.
    Missing,
    Symlink,
    NotRegular,
    HardLinked,
    /// The file has more than this many bytes.
    TooLarge(u64),
    /// The kernel has no `openat2`, or it is blocked.
    Unsupported,
    Io(io::Error),
}

impl fmt::Display for ReadRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("it does not exist"),
            Self::Symlink => f.write_str("it is a symlink, or is reached through one"),
            Self::NotRegular => f.write_str("it is not a regular file"),
            Self::HardLinked => f.write_str("it has more than one hard link"),
            Self::TooLarge(limit) => write!(f, "it is larger than {limit} bytes"),
            Self::Unsupported => f.write_str("the host does not support openat2"),
            Self::Io(error) => write!(f, "it cannot be read: {error}"),
        }
    }
}

/// Reads the file `relative` beneath `root`, which is trusted, unlike what is
/// in it. Only a regular file with one hard link and at most `limit` bytes is
/// read, and only if no component of `relative` is a symlink.
pub(crate) fn read_beneath(
    root: &Path,
    relative: &Path,
    limit: u64,
) -> Result<Vec<u8>, ReadRefusal> {
    let root = open_root(root).map_err(ReadRefusal::Io)?;
    let relative = c_string(relative)?;
    read_regular(&open_beneath(&root, &relative, libc::O_RDONLY)?, limit)
}

fn open_root(root: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY)
        .open(root)
}

fn c_string(path: impl AsRef<Path>) -> Result<CString, ReadRefusal> {
    CString::new(path.as_ref().as_os_str().as_bytes())
        .map_err(|error| ReadRefusal::Io(error.into()))
}

/// Opens `relative`, which exists, beneath `dir` and through no symlink.
fn open_beneath(dir: &File, relative: &CStr, flags: libc::c_int) -> Result<File, ReadRefusal> {
    let opened = openat2_beneath_no_symlinks(
        dir.as_raw_fd(),
        relative,
        // Without O_NONBLOCK, opening a FIFO would wait for its other end.
        (flags | libc::O_NONBLOCK | libc::O_CLOEXEC) as u32,
        0,
        RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS,
    );
    match opened {
        Ok(fd) => Ok(File::from(fd)),
        Err(Openat2Error::Unsupported) => Err(ReadRefusal::Unsupported),
        Err(Openat2Error::Io(error)) => Err(match error.raw_os_error() {
            Some(libc::ENOENT) => ReadRefusal::Missing,
            Some(libc::ELOOP) => ReadRefusal::Symlink,
            // A directory or a socket.
            Some(libc::EISDIR | libc::ENXIO) => ReadRefusal::NotRegular,
            _ => ReadRefusal::Io(error),
        }),
    }
}

fn read_regular(file: &File, limit: u64) -> Result<Vec<u8>, ReadRefusal> {
    let metadata = file.metadata().map_err(ReadRefusal::Io)?;
    if !metadata.is_file() {
        return Err(ReadRefusal::NotRegular);
    }
    if metadata.nlink() != 1 {
        return Err(ReadRefusal::HardLinked);
    }
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(ReadRefusal::Io)?;
    if bytes.len() as u64 > limit {
        return Err(ReadRefusal::TooLarge(limit));
    }
    Ok(bytes)
}

/// Start of the name of the temporary file that an edit writes beside the file.
/// One that stays behind is from an interrupted edit.
const TEMPORARY_PREFIX: &str = ".brenn-facts-";

const LOCK_RETRY: Duration = Duration::from_millis(20);

/// What [`edit_beneath`] allows, and the modes it creates with, less the umask.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EditLimits {
    /// Most bytes the file may have, before the edit and after it.
    pub(crate) bytes: u64,
    /// Longest wait for another program's lock on the file's directory.
    pub(crate) lock_wait: Duration,
    pub(crate) new_file_mode: u32,
    pub(crate) new_dir_mode: u32,
}

/// Why [`edit_beneath`] left the file as it was.
#[derive(Debug)]
pub(crate) enum EditRefusal<E> {
    /// The file, or its directory, cannot be used.
    File(ReadRefusal),
    /// Another program held the lock for this long.
    Locked(Duration),
    /// The edited file would have more than this many bytes.
    ResultTooLarge(u64),
    /// Something other than the file's content or kind is in the way.
    Write {
        /// What was being done.
        action: &'static str,
        source: io::Error,
    },
    Edit(E),
}

impl<E> From<ReadRefusal> for EditRefusal<E> {
    fn from(refusal: ReadRefusal) -> Self {
        Self::File(refusal)
    }
}

/// Replaces the file `relative` beneath `root`, which is trusted, unlike what is
/// in it, by what `edit` makes of its bytes, or of `None` if it is missing.
/// Returns the second part of what `edit` returned.
///
/// Refuses the same files as [`read_beneath`], and one that is write-protected.
/// Missing directories beneath `root` are created, and stay if `edit` then
/// refuses. An access control list and a differing group of the old file are not
/// carried over.
///
/// Holds an exclusive lock on the file's directory from before the read until
/// after the write. It must be the lock that `graf facts apply` takes, so that the
/// two wait for each other.
pub(crate) fn edit_beneath<T, E>(
    root: &Path,
    relative: &Path,
    limits: EditLimits,
    edit: impl FnOnce(Option<&[u8]>) -> Result<(Vec<u8>, T), E>,
) -> Result<T, EditRefusal<E>> {
    let name = relative
        .file_name()
        .expect("BUG: a file to edit has no name");
    let name = c_string(name)?;
    let mut dir = open_root(root).map_err(ReadRefusal::Io)?;
    for component in relative
        .parent()
        .expect("a path with a file name has a parent")
        .components()
    {
        let Component::Normal(component) = component else {
            panic!("BUG: {relative:?} is not a plain relative path");
        };
        dir = open_or_create_dir(&dir, &c_string(component)?, limits.new_dir_mode)?;
    }
    lock_dir(&dir, limits.lock_wait)?;

    // The rename needs write access to the directory only, so a write-protected
    // file is refused by opening it for writing.
    let old = match open_beneath(&dir, &name, libc::O_RDWR) {
        Ok(file) => Some((read_regular(&file, limits.bytes)?, file)),
        Err(ReadRefusal::Missing) => None,
        Err(ReadRefusal::Io(source)) => {
            return Err(EditRefusal::Write {
                action: "open the file for writing",
                source,
            });
        }
        Err(refusal) => return Err(refusal.into()),
    };
    let (new, extra) =
        edit(old.as_ref().map(|(bytes, _)| bytes.as_slice())).map_err(EditRefusal::Edit)?;
    if new.len() as u64 > limits.bytes {
        return Err(EditRefusal::ResultTooLarge(limits.bytes));
    }
    let original = old.as_ref().map(|(_, file)| file);
    replace_file(&dir, &name, original, limits.new_file_mode, &new)
        .map_err(|(action, source)| EditRefusal::Write { action, source })?;
    Ok(extra)
}

fn open_or_create_dir<E>(parent: &File, name: &CStr, mode: u32) -> Result<File, EditRefusal<E>> {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY;
    match open_beneath(parent, name, flags) {
        Err(ReadRefusal::Missing) => {}
        opened => return Ok(opened?),
    }
    // SAFETY: `parent` is an open directory and `name` a NUL-terminated string.
    if unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), mode) } != 0 {
        let error = io::Error::last_os_error();
        // Another edit can have created it meanwhile.
        if error.kind() != io::ErrorKind::AlreadyExists {
            return Err(EditRefusal::Write {
                action: "create the file's directory",
                source: error,
            });
        }
    }
    Ok(open_beneath(parent, name, flags)?)
}

/// Locks `dir` until it is closed. The wait has an end, because an agent can hold
/// the lock for ever.
fn lock_dir<E>(dir: &File, wait: Duration) -> Result<(), EditRefusal<E>> {
    let start = Instant::now();
    loop {
        match dir.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) if start.elapsed() >= wait => {
                return Err(EditRefusal::Locked(wait));
            }
            Err(TryLockError::WouldBlock) => std::thread::sleep(LOCK_RETRY),
            Err(TryLockError::Error(source)) => {
                return Err(EditRefusal::Write {
                    action: "lock the file's directory",
                    source,
                });
            }
        }
    }
}

/// Replaces `name` in `dir` atomically by a new file with `bytes`, which has the
/// permissions of `original`, or `new_mode` less the umask without one. On a
/// failure, says what was being done.
fn replace_file(
    dir: &File,
    name: &CStr,
    original: Option<&File>,
    new_mode: u32,
    bytes: &[u8],
) -> Result<(), (&'static str, io::Error)> {
    let cannot = |action: &'static str| move |error: io::Error| (action, error);
    // Until it has the old permissions, only Brenn's user can read the copy.
    let mode = if original.is_some() { 0o600 } else { new_mode };
    let mut temporary =
        Temporary::create(dir, mode).map_err(cannot("create a temporary file beside the file"))?;
    temporary
        .file
        .write_all(bytes)
        .map_err(cannot("write a temporary file beside the file"))?;
    if let Some(original) = original {
        original
            .metadata()
            .and_then(|old| {
                // Without the set-user-ID bit, which would now be for Brenn's user.
                let mode = old.permissions().mode() & 0o777;
                temporary.file.set_permissions(Permissions::from_mode(mode))
            })
            .map_err(cannot("keep the file's permissions"))?;
    }
    temporary
        .file
        .sync_all()
        .map_err(cannot("write a temporary file beside the file"))?;
    temporary
        .rename_to(name)
        .map_err(cannot("replace the file"))
}

/// A new file in `dir`, removed when dropped unless it was renamed.
struct Temporary<'a> {
    dir: &'a File,
    name: CString,
    file: File,
    renamed: bool,
}

impl<'a> Temporary<'a> {
    fn create(dir: &'a File, mode: u32) -> io::Result<Self> {
        let name = format!("{TEMPORARY_PREFIX}{}", uuid::Uuid::new_v4().simple());
        let name = CString::new(name).expect("the name has no NUL");
        let flags =
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        // SAFETY: `dir` is an open directory and `name` a NUL-terminated string.
        let fd = unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags, mode) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` was just opened, and nothing else owns it.
        let file = unsafe { File::from_raw_fd(fd) };
        Ok(Self {
            dir,
            name,
            file,
            renamed: false,
        })
    }

    fn rename_to(mut self, name: &CStr) -> io::Result<()> {
        let dir = self.dir.as_raw_fd();
        // SAFETY: `dir` is an open directory; both names are NUL-terminated.
        if unsafe { libc::renameat(dir, self.name.as_ptr(), dir, name.as_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        self.renamed = true;
        Ok(())
    }
}

impl Drop for Temporary<'_> {
    fn drop(&mut self) {
        if self.renamed {
            return;
        }
        // SAFETY: `dir` is an open directory and `name` a NUL-terminated string.
        if unsafe { libc::unlinkat(self.dir.as_raw_fd(), self.name.as_ptr(), 0) } != 0 {
            let error = io::Error::last_os_error();
            tracing::warn!(name = ?self.name, %error, "a temporary file stays behind");
        }
    }
}

#[repr(C)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}

pub(crate) const RESOLVE_NO_SYMLINKS: u64 = 0x04;
pub(crate) const RESOLVE_BENEATH: u64 = 0x08;

/// Errors from `openat2_beneath_no_symlinks`.
pub(crate) enum Openat2Error {
    /// `ENOSYS` — kernel or seccomp doesn't support `openat2`.
    Unsupported,
    /// Caller-correctable I/O error.
    Io(std::io::Error),
}

/// Call `openat2(2)` with the given `RESOLVE_*` flags.
///
/// * `dirfd` — directory that `relative` is resolved against, or `AT_FDCWD`.
/// * `relative` — confined to `dirfd` only if `resolve` has `RESOLVE_BENEATH`.
/// * `flags` — `O_*` flags, as `u32` so that widening cannot sign-extend them.
/// * `mode` — file creation mode (e.g. `0o600`).
///
/// # Panics
///
/// Panics on `EFAULT` or `EINVAL` because those indicate a Brenn bug (we
/// constructed the struct; the kernel should never fault or reject it).
pub(crate) fn openat2_beneath_no_symlinks(
    dirfd: RawFd,
    relative: &CStr,
    flags: u32,
    mode: u32,
    resolve: u64,
) -> Result<OwnedFd, Openat2Error> {
    let how = OpenHow {
        flags: flags as u64,
        mode: mode as u64,
        resolve,
    };
    // SAFETY: `how` is a valid `OpenHow` with `repr(C)`; `relative.as_ptr()`
    // is a valid NUL-terminated C string; `dirfd` is a live fd owned by the
    // caller. The syscall number is the correct x86-64 value (437) exposed
    // by libc as `SYS_openat2`.
    let ret = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            dirfd as libc::c_long,
            relative.as_ptr(),
            &how as *const OpenHow,
            size_of::<OpenHow>(),
        )
    };
    if ret >= 0 {
        // SAFETY: `ret` is a non-negative file descriptor returned by the
        // kernel; we own it exclusively from this point.
        let fd = unsafe { OwnedFd::from_raw_fd(ret as libc::c_int) };
        return Ok(fd);
    }
    let errno = std::io::Error::last_os_error();
    match errno.raw_os_error() {
        Some(libc::ENOSYS) => Err(Openat2Error::Unsupported),
        Some(libc::EFAULT) | Some(libc::EINVAL) => {
            panic!("openat2: BUG — kernel rejected our open_how struct: {errno}");
        }
        _ => Err(Openat2Error::Io(errno)),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;
    use crate::test_support::{mode, names};

    fn read(root: &Path, relative: &str) -> Result<Vec<u8>, ReadRefusal> {
        read_beneath(root, Path::new(relative), 8)
    }

    #[test]
    fn a_regular_file_is_read_up_to_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/a"), "12345678").unwrap();
        std::fs::write(dir.path().join("b"), "123456789").unwrap();
        assert_eq!(read(dir.path(), "sub/a").unwrap(), b"12345678");
        assert!(matches!(
            read(dir.path(), "b"),
            Err(ReadRefusal::TooLarge(8))
        ));
        assert!(matches!(read(dir.path(), "c"), Err(ReadRefusal::Missing)));
        assert!(matches!(
            read(dir.path(), "none/c"),
            Err(ReadRefusal::Missing)
        ));
    }

    #[test]
    fn a_symlink_is_refused_at_every_component() {
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("a"), "secret").unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), "own").unwrap();
        symlink(outside.path().join("a"), dir.path().join("last")).unwrap();
        symlink(outside.path(), dir.path().join("earlier")).unwrap();
        symlink("a", dir.path().join("inside")).unwrap();
        for relative in ["last", "earlier/a", "inside"] {
            assert!(
                matches!(read(dir.path(), relative), Err(ReadRefusal::Symlink)),
                "{relative}"
            );
        }
    }

    #[test]
    fn a_path_out_of_the_root_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("root")).unwrap();
        std::fs::write(dir.path().join("a"), "secret").unwrap();
        assert!(matches!(
            read(&dir.path().join("root"), "../a"),
            Err(ReadRefusal::Io(_))
        ));
    }

    #[test]
    fn only_a_regular_file_with_one_link_is_read() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), "x").unwrap();
        std::fs::hard_link(dir.path().join("a"), dir.path().join("b")).unwrap();
        assert!(matches!(
            read(dir.path(), "b"),
            Err(ReadRefusal::HardLinked)
        ));

        std::fs::create_dir(dir.path().join("dir")).unwrap();
        let fifo = CString::new(dir.path().join("fifo").as_os_str().as_bytes()).unwrap();
        // SAFETY: `fifo` is a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        for relative in ["dir", "fifo"] {
            assert!(
                matches!(read(dir.path(), relative), Err(ReadRefusal::NotRegular)),
                "{relative}"
            );
        }
    }

    const LIMITS: EditLimits = EditLimits {
        bytes: 8,
        lock_wait: Duration::from_millis(60),
        new_file_mode: 0o600,
        new_dir_mode: 0o700,
    };

    /// Replaces the file by `new` and returns what it held.
    fn write(
        root: &Path,
        relative: &str,
        new: &str,
    ) -> Result<Option<Vec<u8>>, EditRefusal<&'static str>> {
        edit_beneath(root, Path::new(relative), LIMITS, |old| {
            Ok((new.into(), old.map(<[u8]>::to_vec)))
        })
    }

    #[test]
    fn an_edit_creates_the_file_and_its_directories_with_the_modes_asked_for() {
        // Modes that no common umask cuts.
        for (new_file_mode, new_dir_mode) in [(0o600, 0o700), (0o400, 0o700)] {
            let dir = tempfile::tempdir().unwrap();
            let limits = EditLimits {
                new_file_mode,
                new_dir_mode,
                ..LIMITS
            };
            edit_beneath(dir.path(), Path::new("a/b/c"), limits, |old| {
                assert_eq!(old, None);
                Ok::<_, ()>((b"new".to_vec(), ()))
            })
            .unwrap();
            assert_eq!(std::fs::read(dir.path().join("a/b/c")).unwrap(), b"new");
            assert_eq!(mode(&dir.path().join("a")), new_dir_mode);
            assert_eq!(mode(&dir.path().join("a/b")), new_dir_mode);
            assert_eq!(mode(&dir.path().join("a/b/c")), new_file_mode);
            assert_eq!(names(&dir.path().join("a/b")), ["c"]);
        }
    }

    #[test]
    fn an_edit_keeps_the_mode_of_the_file_but_no_set_id_bit() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a");
        std::fs::write(&file, "old").unwrap();
        for (before, after) in [(0o640, 0o640), (0o666, 0o666), (0o4755, 0o755)] {
            std::fs::set_permissions(&file, Permissions::from_mode(before)).unwrap();
            assert_eq!(write(dir.path(), "a", "old").unwrap().unwrap(), b"old");
            assert_eq!(mode(&file), after);
        }
        assert_eq!(names(dir.path()), ["a"]);
    }

    #[test]
    fn an_edit_through_a_symlink_is_refused_at_every_component() {
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("a"), "secret").unwrap();
        let dir = tempfile::tempdir().unwrap();
        symlink(outside.path().join("a"), dir.path().join("last")).unwrap();
        symlink(outside.path().join("none"), dir.path().join("dangling")).unwrap();
        symlink(outside.path(), dir.path().join("earlier")).unwrap();
        for relative in ["last", "dangling", "earlier/a", "earlier/new/a"] {
            assert!(
                matches!(
                    write(dir.path(), relative, "new"),
                    Err(EditRefusal::File(ReadRefusal::Symlink))
                ),
                "{relative}"
            );
        }
        assert_eq!(names(outside.path()), ["a"]);
        assert_eq!(std::fs::read(outside.path().join("a")).unwrap(), b"secret");
    }

    #[test]
    fn only_a_regular_file_with_one_link_is_edited() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), "x").unwrap();
        std::fs::hard_link(dir.path().join("a"), dir.path().join("b")).unwrap();
        assert!(matches!(
            write(dir.path(), "b", "new"),
            Err(EditRefusal::File(ReadRefusal::HardLinked))
        ));
        std::fs::create_dir(dir.path().join("dir")).unwrap();
        let fifo = CString::new(dir.path().join("fifo").as_os_str().as_bytes()).unwrap();
        // SAFETY: `fifo` is a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        for relative in ["dir", "fifo"] {
            assert!(
                matches!(
                    write(dir.path(), relative, "new"),
                    Err(EditRefusal::File(ReadRefusal::NotRegular))
                ),
                "{relative}"
            );
        }
        assert_eq!(names(dir.path()), ["a", "b", "dir", "fifo"]);
        assert_eq!(std::fs::read(dir.path().join("a")).unwrap(), b"x");
    }

    /// Fails for root, who may write anywhere.
    #[test]
    fn a_write_protected_file_is_not_edited() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a");
        std::fs::write(&file, "old").unwrap();
        std::fs::set_permissions(&file, Permissions::from_mode(0o444)).unwrap();
        assert!(matches!(
            write(dir.path(), "a", "new"),
            Err(EditRefusal::Write {
                action: "open the file for writing",
                ..
            })
        ));
        assert_eq!(std::fs::read(&file).unwrap(), b"old");
    }

    #[test]
    fn a_file_over_the_limit_is_neither_edited_nor_written() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("large"), "123456789").unwrap();
        assert!(matches!(
            write(dir.path(), "large", "new"),
            Err(EditRefusal::File(ReadRefusal::TooLarge(8)))
        ));
        assert!(matches!(
            write(dir.path(), "new", "123456789"),
            Err(EditRefusal::ResultTooLarge(8))
        ));
        write(dir.path(), "new", "12345678").unwrap();
        assert_eq!(names(dir.path()), ["large", "new"]);
    }

    #[test]
    fn a_refused_or_failed_edit_leaves_no_file_behind() {
        let dir = tempfile::tempdir().unwrap();
        let refused = edit_beneath(dir.path(), Path::new("a"), LIMITS, |_| {
            Err::<(Vec<u8>, ()), _>("no")
        });
        assert!(matches!(refused, Err(EditRefusal::Edit("no"))));
        assert!(names(dir.path()).is_empty());

        // A directory appears where the file is to go, so the rename fails.
        let failed = edit_beneath(dir.path(), Path::new("a"), LIMITS, |_| {
            std::fs::create_dir(dir.path().join("a")).unwrap();
            Ok::<_, ()>((b"new".to_vec(), ()))
        });
        assert!(
            matches!(
                failed,
                Err(EditRefusal::Write {
                    action: "replace the file",
                    ..
                })
            ),
            "{failed:?}"
        );
        assert_eq!(names(dir.path()), ["a"]);
    }

    #[test]
    fn an_edit_waits_for_a_lock_and_gives_up_after_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let lock = File::open(dir.path()).unwrap();
        lock.lock().unwrap();
        assert!(matches!(
            write(dir.path(), "a", "new"),
            Err(EditRefusal::Locked(_))
        ));
        assert!(names(dir.path()).is_empty());

        let patient = EditLimits {
            lock_wait: Duration::from_secs(60),
            ..LIMITS
        };
        std::thread::scope(|scope| {
            let edit = scope.spawn(|| {
                edit_beneath(dir.path(), Path::new("a"), patient, |_| {
                    Ok::<_, ()>((b"new".to_vec(), ()))
                })
            });
            std::thread::sleep(3 * LOCK_RETRY);
            assert!(!edit.is_finished());
            assert!(names(dir.path()).is_empty());
            drop(lock);
            edit.join().unwrap().unwrap();
        });
        assert_eq!(names(dir.path()), ["a"]);
    }

    #[test]
    fn graf_waits_for_an_edit_and_neither_change_is_lost() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.facts");
        std::fs::write(&file, graf_facts::Facts::default().render()).unwrap();
        let today = "2026-12-01".parse().unwrap();
        let limits = EditLimits {
            bytes: 1024,
            ..LIMITS
        };
        std::thread::scope(|scope| {
            let graf = edit_beneath(dir.path(), Path::new("a.facts"), limits, |old| {
                let graf =
                    scope.spawn(|| graf_facts::file::apply(&file, None, "+ From graf", today));
                std::thread::sleep(Duration::from_millis(500));
                assert!(!graf.is_finished(), "graf does not wait");
                let old = std::str::from_utf8(old.unwrap()).unwrap();
                let list = graf_facts::Facts::parse(old).unwrap();
                let (list, _) = list.apply("+ From Brenn", today).unwrap();
                Ok::<_, ()>((list.render().into_bytes(), graf))
            })
            .unwrap();
            graf.join().unwrap().unwrap();
        });
        let list = std::fs::read_to_string(&file).unwrap();
        assert!(
            list.contains("From Brenn") && list.contains("From graf"),
            "{list}"
        );
    }

    #[test]
    fn a_directory_swapped_during_an_edit_does_not_lead_out_of_the_root() {
        let outside = tempfile::tempdir().unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        edit_beneath(dir.path(), Path::new("sub/a"), LIMITS, |_| {
            std::fs::rename(dir.path().join("sub"), dir.path().join("moved")).unwrap();
            symlink(outside.path(), dir.path().join("sub")).unwrap();
            Ok::<_, ()>((b"new".to_vec(), ()))
        })
        .unwrap();
        assert!(names(outside.path()).is_empty());
        assert_eq!(names(&dir.path().join("moved")), ["a"]);
    }
}
