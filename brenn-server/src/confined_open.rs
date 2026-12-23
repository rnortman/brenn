//! Opening files in a directory tree the agent can write to, without being led
//! out of it by a symlink the agent planted.

use std::ffi::{CStr, CString};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::mem::size_of;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::Path;

/// Why [`read_beneath`] read nothing. Displays as a clause about the file.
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
    let root = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY)
        .open(root)
        .map_err(ReadRefusal::Io)?;
    let relative = CString::new(relative.as_os_str().as_bytes())
        .map_err(|error| ReadRefusal::Io(error.into()))?;
    let opened = openat2_beneath_no_symlinks(
        root.as_raw_fd(),
        &relative,
        // Without O_NONBLOCK, opening a FIFO would wait for a writer.
        (libc::O_RDONLY | libc::O_NONBLOCK | libc::O_CLOEXEC) as u32,
        0,
        RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS,
    );
    let file = match opened {
        Ok(fd) => File::from(fd),
        Err(Openat2Error::Unsupported) => return Err(ReadRefusal::Unsupported),
        Err(Openat2Error::Io(error)) => {
            return Err(match error.raw_os_error() {
                Some(libc::ENOENT) => ReadRefusal::Missing,
                Some(libc::ELOOP) => ReadRefusal::Symlink,
                _ => ReadRefusal::Io(error),
            });
        }
    };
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
}
