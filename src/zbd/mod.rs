//! Format v1 sequential zones: simulated files, crash-model test device and Linux ZBD.

use std::path::Path;

use anyhow::{Context, Result, ensure};

use crate::error::{StorageError, err_with_kind};

mod crash;
mod file;
pub mod identity;
mod install;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(any(target_os = "linux", test))]
mod reset;
#[cfg(any(target_os = "linux", test))]
#[path = "linux/window.rs"]
mod window;
#[cfg(any(target_os = "linux", test))]
pub(crate) use window::Lookup;
#[cfg(any(target_os = "linux", test))]
#[doc(hidden)]
pub use window::{ReadCache, Refill};
// Exercise the same ZBD operations without Linux ioctls.
#[cfg(all(test, not(target_os = "linux")))]
#[path = "linux/fixture.rs"]
mod fixture;

pub use crash::{CrashDeviceController, CrashZoneDevice, DeviceGateHit, DeviceGateStage};
pub use file::{FileZbd, is_legacy_device_dir, probe_device_dir, zone_path};
pub use identity::{
    ALIGN, DEVICE_LOCK_FILE, FIRST_DATA_ZONE_DEFAULT, FORMAT_VERSION_V1, GEOMETRY_FILE,
    IDENTITY_HEADER_LEN, IDENTITY_ZONE_DEFAULT, LEGACY_GEOMETRY_MAGIC, LEGACY_INSTANCE_LOCK_FILE,
    OnDiskIdentity, ZoneGeometry,
};
pub use install::{InstallRegion, ResetStage};
#[cfg(target_os = "linux")]
pub use linux::{LinuxFormat, LinuxZbd, WholeDiskReset};

/// Upper bound for metadata lookahead and a single contiguous device read.
pub(crate) const READ_WINDOW_BYTES: usize = 16 * 1024 * 1024;

/// Common interface for sequential devices (Linux blocks, simulated files and crash model).
pub trait ZoneDevice: Send {
    fn identity(&self) -> &OnDiskIdentity;
    fn geometry(&self) -> ZoneGeometry;
    /// Capacity of a single zone in bytes.
    fn capacity(&self) -> u64;
    /// Total number of zones including the reserved identity zone.
    fn zone_count(&self) -> u32;
    fn first_data_zone(&self) -> u32;
    fn identity_zone(&self) -> u32;
    /// Maximum simultaneously active sequential zones (0 means unlimited).
    fn max_active_zones(&self) -> u32 {
        0
    }
    /// Durably FINISH a partial data zone, preserving its prefix and releasing its active slot.
    /// Only called on active-limited devices after the allocator withdraws its remaining space.
    fn finish_zone(&mut self, _zone: u32) -> Result<()> {
        anyhow::bail!("device does not support FINISH")
    }
    /// Total physical capacity across data zones only (excluding the identity zone).
    fn total_data_capacity(&self) -> u64;
    /// Total remaining sequential capacity across the active and subsequent empty data zones.
    fn total_remaining(&self) -> u64;
    /// Contiguous bytes remaining in the active zone, or the next empty zone's capacity at a boundary.
    fn remaining(&self) -> u64;
    /// Re-reports each zone's current physical write pointer in bytes relative to its start.
    /// A failed block-device write can leave a sub-record tail: readable, but not appendable.
    fn zone_write_pointers(&self) -> Result<Vec<u64>>;
    /// Writable startup only, after pair validation and GC replay. Return actual tails with
    /// zero-WP data zones no longer holding open/active slots. File devices have no such slots.
    fn recover_write_pointers(&mut self) -> Result<Vec<u64>> {
        self.zone_write_pointers()
    }
    /// Appends a nonempty record padded to 4 KiB into a data zone and syncs before returning `(zone, offset)`.
    fn append(&mut self, data: &[u8]) -> Result<(u32, u64)>;
    /// Appends only to `zone`, returning the zone-relative byte offset after durable sync.
    /// As with `append`, records are nonempty and padded to 4 KiB; there is no zone rollover.
    fn append_to(&mut self, zone: u32, data: &[u8]) -> Result<u64>;
    /// Durably resets a data zone and confirms its reported write pointer is zero.
    /// The caller must first retire all references and readers. An error does not imply rollback.
    fn reset_zone(&mut self, zone: u32) -> Result<()>;
    /// Final persistence barrier across all writable zones, even if nothing was staged.
    fn sync_all(&mut self) -> Result<()>;
    /// Release every pinned backend handle and report close errors; never retry a consumed fd.
    fn close(self: Box<Self>) -> Result<()>;
    /// Reads bytes within a zone's physical write pointer. Empty read at WP validates tail reachability.
    fn read(&self, zone: u32, offset: u64, buf: &mut [u8]) -> Result<()>;
    /// Optional engine-only handle to already verified physical suffixes.
    #[cfg(any(target_os = "linux", test))]
    #[doc(hidden)]
    fn read_cache(&self) -> Option<ReadCache> {
        None
    }
    /// Optional continuation after the engine revalidated the mapping.
    #[cfg(any(target_os = "linux", test))]
    #[doc(hidden)]
    fn refill(&mut self, _hint: Refill, _mapped: u64) -> Result<()> {
        Ok(())
    }
    /// Foreground read of a published run in one data zone. The caller must
    /// protect the snapshot from RESET for the entire call, including up to
    /// `ahead` contiguous mapped bytes. A WP alone never authorizes a read.
    /// Inspection, GC and tail probes use `read` with live verification.
    fn read_mapped(&mut self, zone: u32, offset: u64, buf: &mut [u8], _ahead: u64) -> Result<()> {
        self.read(zone, offset, buf)
    }
}

/// Expected zone-relative tails. The legacy forward-only API starts at the highest nonempty
/// data zone (or the first data zone on an empty disk), identically in memory and on reopen.
/// `zone_write_pointers` reports the actual medium, not this cache.
#[derive(Debug)]
struct WriteHeads {
    geometry: ZoneGeometry,
    wps: Vec<u64>,
    active: u32,
}

impl WriteHeads {
    fn new(geometry: ZoneGeometry, wps: Vec<u64>) -> Result<Self> {
        Self::with_wp_alignment(geometry, wps, ALIGN)
    }

    fn with_wp_alignment(geometry: ZoneGeometry, wps: Vec<u64>, wp_alignment: u64) -> Result<Self> {
        ensure!(wps.len() == geometry.zones as usize, "zone count mismatch");
        let mut active = geometry.first_data_zone;
        for zone in geometry.first_data_zone..geometry.zones {
            let wp = wps[zone as usize];
            if wp > geometry.zone_capacity || !wp.is_multiple_of(wp_alignment) {
                return Err(err_with_kind(
                    StorageError::CorruptMetadata,
                    format!(
                        "数据 Zone {zone} 长度无效：{wp} 字节（容量 {}，对齐 {wp_alignment}）",
                        geometry.zone_capacity
                    ),
                ));
            }
            if wp != 0 {
                active = zone;
            }
        }
        Ok(Self {
            geometry,
            wps,
            active,
        })
    }

    fn data_wp(&self, zone: u32) -> Result<u64> {
        if !(self.geometry.first_data_zone..self.geometry.zones).contains(&zone) {
            return Err(err_with_kind(
                StorageError::InvalidArgument,
                format!("not a data zone: {zone}"),
            ));
        }
        Ok(self.wps[zone as usize])
    }

    fn set(&mut self, zone: u32, wp: u64) {
        self.wps[zone as usize] = wp;
        if wp != 0 {
            self.active = self.active.max(zone);
        } else if zone == self.active {
            self.active = (self.geometry.first_data_zone..zone)
                .rev()
                .find(|&z| self.wps[z as usize] != 0)
                .unwrap_or(self.geometry.first_data_zone);
        }
    }

    /// Keep the actual WP for reset verification; never issue a padded record at a torn tail.
    fn appendable_bytes(&self, wp: u64) -> u64 {
        if wp.is_multiple_of(ALIGN) {
            self.geometry.zone_capacity - wp
        } else {
            0
        }
    }

    fn active_remaining(&self) -> u64 {
        self.appendable_bytes(self.wps[self.active as usize])
    }

    fn remaining(&self) -> u64 {
        if self.active_remaining() == 0 && self.active + 1 < self.geometry.zones {
            self.geometry.zone_capacity
        } else {
            self.active_remaining()
        }
    }

    fn total_remaining(&self) -> u64 {
        self.active_remaining()
            + u64::from(self.geometry.zones - 1 - self.active) * self.geometry.zone_capacity
    }

    fn next_zone(&self, len: u64) -> Result<u32> {
        if len <= self.active_remaining() {
            Ok(self.active)
        } else if self.active + 1 < self.geometry.zones {
            Ok(self.active + 1)
        } else {
            Err(err_with_kind(
                StorageError::NoSpace,
                "insufficient contiguous zone space",
            ))
        }
    }

    fn append_range(&self, zone: u32, padded_len: u64) -> Result<(u64, u64)> {
        let wp = self.data_wp(zone)?;
        if padded_len > self.appendable_bytes(wp) {
            return Err(err_with_kind(
                StorageError::NoSpace,
                format!("insufficient space in zone {zone}"),
            ));
        }
        Ok((wp, wp + padded_len))
    }
}

fn padded_record_len(data: &[u8], capacity: u64) -> Result<u64> {
    ensure!(!data.is_empty(), "cannot append an empty record");
    let len = u64::try_from(data.len())?
        .checked_next_multiple_of(ALIGN)
        .context("padded record length overflow")?;
    ensure!(len <= capacity, "record exceeds single-zone capacity");
    Ok(len)
}

/// Linux zone descriptor. Every sector field uses 512-byte sectors, independent
/// of the device's logical block size. Type and condition are Linux UAPI codes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ZoneInfo {
    /// Absolute start of the zone on the device.
    pub start_sector: u64,
    pub len_sectors: u64,
    /// Usable capacity. Older kernels imply capacity equals zone length.
    pub capacity_sectors: u64,
    /// Raw absolute write pointer. Its meaning depends on zone type and condition.
    pub wp_sector: u64,
    pub zone_type: u8,
    pub condition: u8,
}

#[cfg(any(target_os = "linux", test))]
mod uapi_codes {
    pub const CONVENTIONAL: u8 = 1;
    pub const SEQWRITE_REQ: u8 = 2;
    pub const EMPTY: u8 = 1;
}

/// Open `path` read-only and enumerate its zones using Linux BLKREPORTZONE.
pub fn report(path: &Path) -> Result<Vec<ZoneInfo>> {
    #[cfg(target_os = "linux")]
    {
        linux::report(path)
    }
    #[cfg(not(target_os = "linux"))]
    anyhow::bail!("BLKREPORTZONE for {} requires Linux", path.display())
}

#[cfg(test)]
mod tests;
