//! Format v1 on Linux zoned block devices. All media I/O, including claims,
//! reports and management ioctls, uses the original open file description.
use std::fs::{self, File, OpenOptions, TryLockError};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::Path;

use anyhow::{Context, Result, ensure};

use super::{
    IDENTITY_HEADER_LEN, OnDiskIdentity, WriteHeads, ZoneDevice, ZoneGeometry, ZoneInfo,
    padded_record_len,
};
use crate::error::{StorageError, close_file, err_with_kind, storage_io_error};

mod device;
pub use device::LinuxZbd;
#[cfg(test)]
use device::active_at_start;
mod direct;
#[cfg(test)]
mod fixture;
mod layout;
mod reset;
#[cfg(test)]
mod tests;
mod uapi;
use direct::{operation_error, read_bytes, write_record};
use layout::{CONVENTIONAL, EMPTY, FULL, Layout, SECTOR, tail};
pub use reset::WholeDiskReset;
use uapi::{ZoneOp, manage, report_all, report_one};

pub(super) fn report(path: &Path) -> Result<Vec<ZoneInfo>> {
    let file = File::open(path).with_context(|| format!("open {} read-only", path.display()))?;
    report_all(&file).with_context(|| format!("BLKREPORTZONE on {}", path.display()))
}

fn claim(path: &Path, writable: bool) -> Result<File> {
    let expected = fs::metadata(path).with_context(|| format!("stat {}", path.display()))?;
    ensure!(
        expected.file_type().is_block_device(),
        "{} is not a block device",
        path.display()
    );
    let file = OpenOptions::new()
        .read(true)
        .write(writable)
        .custom_flags(libc::O_DIRECT | libc::O_EXCL | libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::EBUSY) {
                err_with_kind(StorageError::Busy, e)
            } else {
                storage_io_error(e)
            }
        })
        .with_context(|| format!("claim {} with O_EXCL", path.display()))?;
    let actual = file.metadata()?;
    ensure!(
        actual.file_type().is_block_device() && actual.rdev() == expected.rdev(),
        "block device changed while opening {}",
        path.display()
    );
    let lock = if writable {
        file.try_lock()
    } else {
        file.try_lock_shared()
    };
    lock.map_err(|e| match e {
        TryLockError::WouldBlock => err_with_kind(StorageError::Busy, "device flock already held"),
        TryLockError::Error(e) => storage_io_error(e),
    })
    .with_context(|| format!("flock {}", path.display()))?;
    Ok(file)
}

// Both limits are prerequisites to Format v1. Probe them on the claimed device
// before initializing either medium or starting writable recovery.
fn queue_limits(queue: &Path) -> Result<(u32, u32)> {
    let attribute = |name: &str| {
        let path = queue.join(name);
        fs::read_to_string(&path)
            .with_context(|| format!("read {} for claimed device", path.display()))?
            .trim()
            .parse()
            .with_context(|| format!("invalid {name}"))
    };
    Ok((
        attribute("zone_write_granularity")?,
        attribute("max_active_zones")?,
    ))
}

fn device_number(file: &File) -> Result<String> {
    let dev = file.metadata()?.rdev();
    Ok(format!("{}:{}", libc::major(dev), libc::minor(dev)))
}

fn layout(file: &File) -> Result<(Layout, u32)> {
    let zones = report_all(file)?;
    let logical = uapi::logical_block_size(file)?;
    let queue = format!("/sys/dev/block/{}/queue", device_number(file)?);
    let (granularity, max_active) = queue_limits(Path::new(&queue))?;
    Ok((Layout::new(zones, logical, granularity)?, max_active))
}

/// Exclusive, pinned blank-device claim. Dropping it before `format` writes nothing.
#[derive(Debug)]
pub struct LinuxFormat {
    file: File,
    layout: Layout,
}

impl LinuxFormat {
    pub fn geometry(&self) -> ZoneGeometry {
        self.layout.geometry
    }

    /// Only this explicit step may write the identity. Never resets an existing zone.
    pub fn format(self, identity: OnDiskIdentity) -> Result<LinuxZbd> {
        ensure!(
            identity.geometry == self.geometry(),
            "identity geometry does not match claimed block device"
        );
        let header = identity.encode()?;
        // Reject malformed caller-constructed identities before touching the medium.
        ensure!(
            OnDiskIdentity::decode(&header)? == identity
                && !identity.device_id.trim().is_empty()
                && !identity.device_id.contains('\0'),
            "invalid Format v1 identity"
        );
        let (current, _) = layout(&self.file)?;
        ensure!(
            self.geometry() == current.geometry,
            "device geometry changed before format"
        );
        for (i, (&old, &new)) in self.layout.zones.iter().zip(&current.zones).enumerate() {
            device::same_extent(i, old, new)?;
        }
        current.blank(&self.file)?;
        write_record(&self.file, 0, &header).context("write identity Zone 0")?;
        sync(&self.file)?;
        if current.zones[0].zone_type != CONVENTIONAL {
            manage(&self.file, current.zones[0], ZoneOp::Finish)?;
            sync(&self.file)?;
        }
        let dev = LinuxZbd::from_claim(self.file, true)?;
        ensure!(dev.identity == identity, "identity readback mismatch");
        Ok(dev)
    }
}

impl LinuxZbd {
    /// Exclusively inspect a whole disk read-only. Never open a format handle.
    pub fn inspect_install(path: &Path, expected_dev: &str) -> Result<super::InstallRegion> {
        let (file, logical) = Self::inspect_source(path, expected_dev)?;
        super::install::plan(&report_all(&file)?, |offset, header| {
            read_bytes(&file, offset, header, u64::from(logical))
        })
    }

    pub fn inspect_existing(
        path: &Path,
        expected_dev: &str,
    ) -> Result<(super::InstallRegion, OnDiskIdentity)> {
        let (file, logical) = Self::inspect_source(path, expected_dev)?;
        super::install::existing(&report_all(&file)?, |offset, header| {
            read_bytes(&file, offset, header, u64::from(logical))
        })
    }

    fn inspect_source(path: &Path, expected_dev: &str) -> Result<(File, u32)> {
        Self::claim_source(path, expected_dev, false)
    }

    fn claim_source(path: &Path, expected_dev: &str, writable: bool) -> Result<(File, u32)> {
        let file = claim(path, writable)?;
        let dev = device_number(&file)?;
        ensure!(dev == expected_dev, "设备号已变化，请重新选盘");
        let queue = Path::new("/sys/dev/block").join(dev).join("queue");
        ensure!(
            fs::read_to_string(queue.join("zoned"))?.trim() == "host-managed",
            "只支持 host-managed 设备"
        );
        let (granularity, _) = queue_limits(&queue)?;
        let logical = uapi::logical_block_size(&file)?;
        Layout::check_io_sizes(logical, granularity)?;
        Ok((file, logical))
    }

    pub fn prepare_format(path: &Path) -> Result<LinuxFormat> {
        let file = claim(path, true)?;
        let (layout, _) = layout(&file)?;
        layout.blank(&file)?;
        Ok(LinuxFormat { file, layout })
    }

    pub fn open(path: &Path) -> Result<Self> {
        Self::from_claim(claim(path, true)?, true)
    }
    pub fn open_readonly(path: &Path) -> Result<Self> {
        Self::from_claim(claim(path, false)?, false)
    }
    pub fn try_clone_lock(&self) -> Result<File> {
        self.file
            .try_clone()
            .context("duplicate claimed block device fd")
    }
}

fn sync(file: &File) -> Result<()> {
    file.sync_all()
        .map_err(operation_error)
        .context("fsync block device")
}

#[cfg(test)]
mod queue_tests {
    use super::*;

    #[test]
    fn queue_probe_requires_a_valid_active_limit() -> Result<()> {
        let queue = tempfile::tempdir()?;
        fs::write(queue.path().join("zone_write_granularity"), "4096\n")?;
        let max = queue.path().join("max_active_zones");
        assert!(queue_limits(queue.path()).is_err());
        for invalid in ["", "-1", "unknown", "4294967296"] {
            fs::write(&max, invalid)?;
            assert!(queue_limits(queue.path()).is_err());
        }
        for limit in [0, 1, 8] {
            fs::write(&max, format!("{limit}\n"))?;
            assert_eq!(queue_limits(queue.path())?, (4096, limit));
        }
        Ok(())
    }
}
