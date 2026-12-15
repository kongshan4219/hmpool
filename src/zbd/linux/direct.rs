//! Bounded bounce buffer for O_DIRECT; offsets, lengths *and addresses* are aligned.
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

use anyhow::{Context, Result, ensure};

use crate::error::{StorageError, err_with_kind, storage_io_error};
use crate::zbd::ALIGN;

const CHUNK: usize = 64 * 1024;
#[repr(align(4096))]
struct Buffer([u8; CHUNK]);
const _: () = assert!(align_of::<Buffer>() as u64 == ALIGN && CHUNK.is_multiple_of(ALIGN as usize));

/// The caller has already checked the actual writable capacity. Linux zone-open and
/// zone-active resource failures are not 'disk full'. Do not retry a failed append:
/// an uncertain prefix may have advanced the WP.
pub(super) fn operation_error(e: io::Error) -> anyhow::Error {
    match e.raw_os_error() {
        Some(libc::ETOOMANYREFS | libc::EOVERFLOW | libc::EBUSY | libc::EAGAIN) => err_with_kind(
            StorageError::Busy,
            format!("zoned operation blocked (open/active zone resources): {e}"),
        ),
        Some(libc::ENOSPC) => err_with_kind(
            StorageError::IoError,
            format!(
                "unexpected device ENOSPC within a verified zone range (not allocator exhaustion): {e}"
            ),
        ),
        _ => storage_io_error(e),
    }
}

fn read_blocks(file: &File, offset: u64, out: &mut [u8]) -> Result<()> {
    // read_exact_at could retry a non-aligned short read with an invalid address.
    loop {
        match file.read_at(out, offset) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Ok(n) if n == out.len() => return Ok(()),
            Ok(n) => {
                return Err(err_with_kind(
                    StorageError::IoError,
                    format!("short direct read at byte {offset}: {n}/{}", out.len()),
                ));
            }
            Err(e) => {
                return Err(storage_io_error(e))
                    .with_context(|| format!("direct read at byte {offset}"));
            }
        }
    }
}

pub(super) fn check_zero(file: &File, len: u64) -> Result<()> {
    check_zero_with_progress(file, len, |_| {})
}

pub(super) fn check_zero_with_progress(
    file: &File,
    len: u64,
    mut report: impl FnMut(u64),
) -> Result<()> {
    let mut buf = Buffer([0; CHUNK]);
    let mut offset = 0;
    while offset < len {
        let n = (len - offset).min(CHUNK as u64) as usize;
        read_blocks(file, offset, &mut buf.0[..n])?;
        if let Some(i) = buf.0[..n].iter().position(|&b| b != 0) {
            return Err(err_with_kind(
                StorageError::AlreadyExists,
                format!(
                    "refusing format: identity Zone 0 contains nonzero data at byte {}",
                    offset + i as u64
                ),
            ));
        }
        offset += n as u64;
        report(offset);
    }
    Ok(())
}

/// The checked range ends at or before a logical-block-aligned WP. Rounding out
/// to logical blocks (not Format v1 records) keeps even the last pread within it.
pub(super) fn read_bytes(
    file: &File,
    mut offset: u64,
    mut out: &mut [u8],
    logical_block_size: u64,
) -> Result<()> {
    let mut buf = Buffer([0; CHUNK]);
    while !out.is_empty() {
        let skip = (offset % logical_block_size) as usize;
        let n = out.len().min(CHUNK - skip);
        let size = (skip + n).next_multiple_of(logical_block_size as usize);
        read_blocks(file, offset - skip as u64, &mut buf.0[..size])?;
        out[..n].copy_from_slice(&buf.0[skip..skip + n]);
        out = &mut out[n..];
        offset += n as u64;
    }
    Ok(())
}

/// Padded write only. Caller must sync and check the hardware WP before publishing.
pub(super) fn write_record(file: &File, mut offset: u64, data: &[u8]) -> Result<()> {
    let mut buf = Buffer([0; CHUNK]);
    for chunk in data.chunks(CHUNK) {
        let n = chunk.len().next_multiple_of(ALIGN as usize);
        buf.0[..chunk.len()].copy_from_slice(chunk);
        buf.0[chunk.len()..n].fill(0);
        let actual = file
            .write_at(&buf.0[..n], offset)
            .map_err(operation_error)
            .with_context(|| format!("direct write at byte {offset}"))?;
        ensure!(
            actual == n,
            "short direct write at byte {offset}: {actual}/{n}; must re-report WP"
        );
        offset += n as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::storage_error;

    #[test]
    fn zone_resource_errors_are_not_allocator_exhaustion() {
        for errno in [
            libc::ETOOMANYREFS,
            libc::EOVERFLOW,
            libc::EAGAIN,
            libc::ENOSPC,
        ] {
            assert_ne!(
                storage_error(&operation_error(io::Error::from_raw_os_error(errno))),
                Some(StorageError::NoSpace)
            );
        }
    }

    #[test]
    fn zero_check_only_reports_verified_chunks() -> Result<()> {
        let file = tempfile::tempfile()?;
        let len = CHUNK as u64 + ALIGN;
        file.set_len(len)?;
        let mut verified = Vec::new();
        check_zero_with_progress(&file, len, |n| verified.push(n))?;
        assert_eq!(verified, [CHUNK as u64, len]);
        file.write_all_at(&[1], len - 1)?;
        verified.clear();
        assert!(check_zero_with_progress(&file, len, |n| verified.push(n)).is_err());
        assert_eq!(verified, [CHUNK as u64]);
        Ok(())
    }

    #[test]
    fn direct_read_does_not_round_past_a_sector_tail() -> Result<()> {
        // EOF at the reported WP makes an over-wide pread observably short, even
        // on systems that normally permit reading unwritten sectors of a zone.
        let file = tempfile::tempfile()?;
        let wp = CHUNK as u64 + 512;
        file.write_all_at(&[0xa5; 3], wp - 3)?;
        let mut actual = vec![0xff; (wp - 1) as usize];
        read_bytes(&file, 1, &mut actual, 512)?;
        assert_eq!(&actual[actual.len() - 3..], &[0xa5; 3]);
        Ok(())
    }

    #[test]
    fn pads_only_the_last_block_and_supports_unaligned_cross_chunk_reads() -> Result<()> {
        use std::os::unix::fs::OpenOptionsExt;
        let tmp = tempfile::NamedTempFile::new()?;
        let file = File::options()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(tmp.path())?;
        let data: Vec<_> = (0..(CHUNK * 2 + 17)).map(|i| (i % 251) as u8).collect();
        write_record(&file, ALIGN, &data)?;
        // An independent buffered read also detects matching offset bugs in both helpers.
        let mut image = vec![0; ALIGN as usize];
        image.extend_from_slice(&data);
        image.resize(image.len().next_multiple_of(ALIGN as usize), 0);
        assert_eq!(std::fs::read(tmp.path())?, image);
        let mut actual = vec![0xff; data.len() + 11];
        read_bytes(&file, ALIGN + 3, &mut actual, ALIGN)?;
        assert_eq!(&actual[..data.len() - 3], &data[3..]);
        assert!(actual[data.len() - 3..].iter().all(|&b| b == 0));
        Ok(())
    }
}
