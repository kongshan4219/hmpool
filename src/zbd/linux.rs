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

mod direct;
mod layout;
#[cfg(test)]
mod tests;
mod uapi;
mod window;
use direct::{operation_error, read_bytes, write_record};
use layout::{CONVENTIONAL, EMPTY, FULL, Layout, SECTOR, tail};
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

fn layout(file: &File) -> Result<(Layout, u32)> {
    let zones = report_all(file)?;
    let logical = uapi::logical_block_size(file)?;
    let dev = file.metadata()?.rdev();
    let queue = format!(
        "/sys/dev/block/{}:{}/queue",
        libc::major(dev),
        libc::minor(dev)
    );
    let (granularity, max_active) = queue_limits(Path::new(&queue))?;
    Ok((Layout::new(zones, logical, granularity)?, max_active))
}

fn same_extent(i: usize, original: ZoneInfo, current: ZoneInfo) -> Result<()> {
    ensure!(
        (
            original.start_sector,
            original.len_sectors,
            original.capacity_sectors,
            original.zone_type
        ) == (
            current.start_sector,
            current.len_sectors,
            current.capacity_sectors,
            current.zone_type
        ),
        "Zone {i} geometry changed: {original:?} -> {current:?}"
    );
    Ok(())
}

/// For a validated sequential data zone, OPEN (implicit/explicit) and CLOSED
/// can hold an active slot even before the first sector has been written.
fn active_at_start(z: ZoneInfo) -> bool {
    matches!(z.condition, 2..=4) && z.wp_sector == z.start_sector
}

fn sealed(z: ZoneInfo) -> Result<()> {
    if z.zone_type != CONVENTIONAL && z.condition != FULL {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            format!("sequential identity Zone 0 was not sealed with FINISH: {z:?}"),
        ));
    }
    Ok(())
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
            same_extent(i, old, new)?;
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

/// Pinned block device. No constructor modifies the medium; use `LinuxFormat::format`
/// for initialization. O_EXCL means even offline inspectors serialize on a block device.
#[derive(Debug)]
pub struct LinuxZbd {
    file: File,
    writable: bool,
    identity: OnDiskIdentity,
    layout: Layout,
    heads: WriteHeads,
    max_active: u32,
    window: window::ReadWindow,
}

impl LinuxZbd {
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

    fn from_claim(file: File, writable: bool) -> Result<Self> {
        let (layout, max_active) = layout(&file)?;
        let mut header = [0; IDENTITY_HEADER_LEN];
        read_bytes(&file, 0, &mut header, layout.logical_block_size)?;
        let identity = OnDiskIdentity::decode(&header)?;
        if identity.geometry != layout.geometry {
            return Err(err_with_kind(
                StorageError::IdentityMismatch,
                format!(
                    "identity geometry {:?} differs from block report {:?}",
                    identity.geometry, layout.geometry
                ),
            ));
        }
        sealed(layout.zones[0])?;
        let wps = layout
            .zones
            .iter()
            .enumerate()
            .map(|(i, z)| tail(i, z, layout.logical_block_size))
            .collect::<Result<_>>()?;
        let heads = WriteHeads::with_wp_alignment(layout.geometry, wps, layout.logical_block_size)?;
        Ok(Self {
            file,
            writable,
            identity,
            layout,
            heads,
            max_active,
            window: Default::default(),
        })
    }

    fn check_write(&self) -> Result<()> {
        if !self.writable {
            return Err(err_with_kind(
                StorageError::ReadOnlyFs,
                "read-only block device inspection",
            ));
        }
        Ok(())
    }

    fn descriptor(&self, zone: u32) -> Result<ZoneInfo> {
        let i = zone as usize;
        let &orig = self.layout.zones.get(i).ok_or_else(|| {
            err_with_kind(
                StorageError::ZoneTailMismatch,
                format!("invalid Zone {zone}"),
            )
        })?;
        let z = report_one(&self.file, orig.start_sector)?;
        same_extent(i, orig, z)?;
        if zone == 0 {
            sealed(z)?;
        }
        Ok(z)
    }

    /// A single bulk report feeds both read-only inspection and writable recovery.
    fn reported_heads(&self) -> Result<(Vec<ZoneInfo>, Vec<u64>)> {
        let zones = report_all(&self.file)?;
        ensure!(
            zones.len() == self.layout.zones.len(),
            "reported zone count changed"
        );
        sealed(zones[0])?;
        let wp = zones
            .iter()
            .enumerate()
            .map(|(i, &z)| {
                same_extent(i, self.layout.zones[i], z)?;
                tail(i, &z, self.layout.logical_block_size)
            })
            .collect::<Result<_>>()?;
        Ok((zones, wp))
    }

    fn reset_reported(&mut self, zone: u32, z: ZoneInfo) -> Result<()> {
        // Even an unsuccessful RESET may have made the physical addresses reusable.
        self.window.clear();
        manage(&self.file, z, ZoneOp::Reset)?;
        sync(&self.file)?;
        let empty = self.verify_wp(zone, 0)?;
        ensure!(
            empty.condition == EMPTY,
            "Zone {zone} not EMPTY after reset: {empty:?}"
        );
        self.heads.set(zone, 0);
        Ok(())
    }

    fn verify_wp(&self, zone: u32, expected: u64) -> Result<ZoneInfo> {
        let z = self.descriptor(zone)?;
        let actual = tail(zone as usize, &z, self.layout.logical_block_size)?;
        if actual != expected {
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!("Zone {zone}: expected WP {expected} bytes, reported {actual}"),
            ));
        }
        Ok(z)
    }
}

fn sync(file: &File) -> Result<()> {
    file.sync_all()
        .map_err(operation_error)
        .context("fsync block device")
}

impl ZoneDevice for LinuxZbd {
    fn identity(&self) -> &OnDiskIdentity {
        &self.identity
    }
    fn geometry(&self) -> ZoneGeometry {
        self.identity.geometry
    }
    fn capacity(&self) -> u64 {
        self.geometry().zone_capacity
    }
    fn zone_count(&self) -> u32 {
        self.geometry().zones
    }
    fn first_data_zone(&self) -> u32 {
        self.geometry().first_data_zone
    }
    fn identity_zone(&self) -> u32 {
        self.geometry().identity_zone
    }
    fn max_active_zones(&self) -> u32 {
        self.max_active
    }
    fn finish_zone(&mut self, zone: u32) -> Result<()> {
        self.check_write()?;
        self.window.clear();
        let wp = self.heads.data_wp(zone)?;
        ensure!(
            (1..self.capacity()).contains(&wp),
            "FINISH requires a partial data zone"
        );
        let z = self.verify_wp(zone, wp)?;
        manage(&self.file, z, ZoneOp::Finish)?;
        sync(&self.file)?;
        let full = self.verify_wp(zone, self.capacity())?;
        ensure!(full.condition == FULL, "Zone {zone} not FULL after FINISH");
        self.heads.set(zone, self.capacity());
        Ok(())
    }
    fn total_data_capacity(&self) -> u64 {
        u64::from(self.geometry().data_zone_count()) * self.capacity()
    }
    fn total_remaining(&self) -> u64 {
        self.heads.total_remaining()
    }
    fn remaining(&self) -> u64 {
        self.heads.remaining()
    }

    fn zone_write_pointers(&self) -> Result<Vec<u64>> {
        let (_, wp) = self.reported_heads()?;
        Ok(wp)
    }

    fn recover_write_pointers(&mut self) -> Result<Vec<u64>> {
        self.check_write()?;
        let (zones, wp) = self.reported_heads()?;
        for zone in self.first_data_zone()..self.zone_count() {
            if active_at_start(zones[zone as usize]) {
                // Recheck the individual descriptor immediately before RESET.
                // CLOSE alone need not release the active slot.
                let current = self.verify_wp(zone, 0)?;
                if active_at_start(current) {
                    self.reset_reported(zone, current)?;
                }
            }
        }
        Ok(wp) // Every RESET was re-reported EMPTY at the same zero WP.
    }

    fn append(&mut self, data: &[u8]) -> Result<(u32, u64)> {
        self.check_write()?;
        let zone = self
            .heads
            .next_zone(padded_record_len(data, self.capacity())?)?;
        Ok((zone, self.append_to(zone, data)?))
    }
    fn append_to(&mut self, zone: u32, data: &[u8]) -> Result<u64> {
        self.check_write()?;
        self.window.clear();
        let expected = self.heads.data_wp(zone)?;
        let z = self.verify_wp(zone, expected)?;
        let (offset, end) = self
            .heads
            .append_range(zone, padded_record_len(data, self.capacity())?)?;
        write_record(&self.file, z.start_sector * SECTOR + offset, data)
            .with_context(|| format!("append to Zone {zone} at byte {offset}"))?;
        sync(&self.file)?;
        let written = self.verify_wp(zone, end)?;
        // Return the open-zone slot, not the remaining capacity, to the kernel.
        // Closing does not free an active-zone resource. Only the allocator may retire a tail.
        if matches!(written.condition, 2 | 3) {
            manage(&self.file, written, ZoneOp::Close)?;
            self.verify_wp(zone, end)?;
        }
        self.heads.set(zone, end);
        Ok(offset)
    }
    fn reset_zone(&mut self, zone: u32) -> Result<()> {
        self.check_write()?;
        let z = self.verify_wp(zone, self.heads.data_wp(zone)?)?;
        self.reset_reported(zone, z)
    }
    fn sync_all(&mut self) -> Result<()> {
        self.check_write()?;
        sync(&self.file)
    }
    fn close(self: Box<Self>) -> Result<()> {
        close_file(self.file).context("close claimed block device")
    }
    fn read(&self, zone: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.read_checked(zone, offset, buf, &mut []).map(|_| ())
    }

    fn read_mapped(&mut self, zone: u32, offset: u64, buf: &mut [u8], ahead: u64) -> Result<()> {
        if zone == self.identity_zone() || buf.is_empty() {
            return self.read(zone, offset, buf);
        }
        let mut window = std::mem::take(&mut self.window);
        window.read(zone, offset, buf, ahead, |requested, extra| {
            self.read_checked(zone, offset, requested, extra)
        })?;
        self.window = window;
        Ok(())
    }
}

impl LinuxZbd {
    /// Only the optional suffix may fail without failing the requested read.
    fn read_checked(
        &self,
        zone: u32,
        offset: u64,
        buf: &mut [u8],
        extra: &mut [u8],
    ) -> Result<bool> {
        let z = self.descriptor(zone)?; // Exactly one descriptor, even for empty tail-validation reads.
        let mut limit = tail(zone as usize, &z, self.layout.logical_block_size)?;
        if zone == self.identity_zone() && !buf.is_empty() {
            // FINISH can make physical WP larger than the one readable identity record.
            limit = limit.min(IDENTITY_HEADER_LEN as u64);
        }
        if offset
            .checked_add(buf.len() as u64)
            .is_none_or(|end| end > limit)
        {
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!(
                    "Zone {zone} read offset {offset} length {} exceeds readable tail {limit}",
                    buf.len()
                ),
            ));
        }
        if buf.is_empty() {
            return Ok(false);
        }
        let start = z.start_sector * SECTOR + offset;
        let block = self.layout.logical_block_size;
        read_bytes(&self.file, start, buf, block)?;
        let n = buf.len() as u64;
        Ok(!extra.is_empty()
            && extra.len() as u64 <= limit - offset - n
            && read_bytes(&self.file, start + n, extra, block).is_ok())
    }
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
