//! Typed storage and instance errors shared across configuration, metadata, device, engine, and FUSE layers.

use std::error::Error;
use std::fmt;
use std::io;

/// Typed errors that callers (FUSE, CLI, tests) inspect programmatically without
/// matching formatted message strings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageError {
    // Filesystem operations
    NotFound,
    AlreadyExists,
    InvalidName,
    NameTooLong,
    InvalidArgument,
    OperationNotPermitted,
    TooManyLinks,
    NotDirectory,
    IsDirectory,
    DirectoryNotEmpty,
    FileTooLarge,
    PermissionDenied,
    NoSpace,
    ReadOnlyFs,
    IoError,
    // Configuration, instance binding, format, and locking
    InvalidPath,
    MissingPath,
    EmptyDirectory,
    MissingMetadataFile,
    LegacyUnversioned,
    UnsupportedVersion,
    CorruptMetadata,
    IdentityMismatch,
    ZoneTailMismatch,
    Busy,
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => write!(f, "file or inode not found"),
            Self::AlreadyExists => write!(f, "entry already exists"),
            Self::InvalidName => write!(f, "invalid directory entry name"),
            Self::NameTooLong => write!(f, "directory entry name too long"),
            Self::InvalidArgument => write!(f, "invalid filesystem operation argument"),
            Self::OperationNotPermitted => write!(f, "operation not permitted"),
            Self::TooManyLinks => write!(f, "too many links"),
            Self::NotDirectory => write!(f, "not a directory"),
            Self::IsDirectory => write!(f, "is a directory"),
            Self::DirectoryNotEmpty => write!(f, "directory not empty"),
            Self::FileTooLarge => write!(f, "offset or length exceeds file offset space"),
            Self::PermissionDenied => write!(f, "permission denied"),
            Self::NoSpace => write!(f, "no space left on storage medium (ENOSPC)"),
            Self::ReadOnlyFs => write!(f, "read-only storage medium (EROFS)"),
            Self::IoError => write!(f, "storage I/O error"),
            Self::InvalidPath => write!(f, "invalid or empty path"),
            Self::MissingPath => write!(f, "path missing or dangling symlink"),
            Self::EmptyDirectory => write!(f, "directory exists but is empty"),
            Self::MissingMetadataFile => write!(f, "required metadata or device file is missing"),
            Self::LegacyUnversioned => {
                write!(f, "legacy unversioned prototype format detected")
            }
            Self::UnsupportedVersion => write!(f, "unsupported format version"),
            Self::CorruptMetadata => write!(f, "corrupt metadata or incomplete initialization"),
            Self::IdentityMismatch => {
                write!(f, "device and metadata identity or geometry mismatch")
            }
            Self::ZoneTailMismatch => {
                write!(f, "zone physical tail shorter than committed extents")
            }
            Self::Busy => write!(f, "device or metadata instance is already in use (EBUSY)"),
        }
    }
}

impl Error for StorageError {}

pub(crate) fn classify_io_error(io_err: &io::Error) -> StorageError {
    #[cfg(target_os = "linux")]
    match io_err.raw_os_error() {
        Some(libc::ENOSPC) => return StorageError::NoSpace,
        Some(libc::EROFS) => return StorageError::ReadOnlyFs,
        Some(libc::EACCES | libc::EPERM) => return StorageError::PermissionDenied,
        _ => {}
    }
    match io_err.kind() {
        io::ErrorKind::StorageFull => StorageError::NoSpace,
        io::ErrorKind::ReadOnlyFilesystem => StorageError::ReadOnlyFs,
        io::ErrorKind::PermissionDenied => StorageError::PermissionDenied,
        _ => StorageError::IoError,
    }
}

pub(crate) fn storage_io_error(err: io::Error) -> anyhow::Error {
    err_with_kind(classify_io_error(&err), err)
}

/// File::drop discards close errors. Consume the handle exactly once; even EINTR on
/// Linux must not lead to retrying close on a descriptor that may have been reused.
#[cfg(any(target_os = "linux", windows))]
pub(crate) fn close_file(file: std::fs::File) -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    let failed = {
        use std::os::fd::IntoRawFd;
        // SAFETY: ownership was transferred out of File, with no subsequent Drop.
        unsafe { libc::close(file.into_raw_fd()) != 0 }
    };
    #[cfg(windows)]
    let failed = {
        use std::os::windows::io::{IntoRawHandle, RawHandle};
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CloseHandle(handle: RawHandle) -> i32;
        }
        // SAFETY: File owns a live file handle, transferred to CloseHandle exactly once.
        unsafe { CloseHandle(file.into_raw_handle()) == 0 }
    };
    if failed {
        Err(storage_io_error(io::Error::last_os_error()))
    } else {
        Ok(())
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
pub(crate) fn close_file(_: std::fs::File) -> anyhow::Result<()> {
    Err(err_with_kind(
        StorageError::IoError,
        "当前平台不支持可验证关闭",
    ))
}

/// Cleanup must attempt every owned resource. Keep earlier diagnostics even if a later
/// sync/close also fails (and retain the original typed cause).
pub(crate) fn collect_error(result: &mut anyhow::Result<()>, next: anyhow::Result<()>) {
    if let Err(next) = next {
        *result = Err(match std::mem::replace(result, Ok(())) {
            Ok(()) => next,
            Err(first) => first.context(format!("另有收尾错误：{next:#}")),
        });
    }
}

/// Extracts the innermost `StorageError` from an `anyhow::Error` chain, if present.
pub fn storage_error(error: &anyhow::Error) -> Option<StorageError> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<StorageError>().copied())
}

/// Constructs an `anyhow::Error` carrying a typed `StorageError` and a human-readable context message.
pub fn err_with_kind(kind: StorageError, message: impl fmt::Display) -> anyhow::Error {
    anyhow::Error::new(kind).context(message.to_string())
}
