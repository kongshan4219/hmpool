//! Operations on one claimed medium. The parent supplies the Linux I/O boundary;
//! unit tests compile these same operations against an in-memory medium.
use super::*;
use crate::zbd::window::{MappedRead, ReadCache};

pub(super) fn same_extent(i: usize, original: ZoneInfo, current: ZoneInfo) -> Result<()> {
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
pub(super) fn active_at_start(z: ZoneInfo) -> bool {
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

/// Pinned block device. No constructor modifies the medium; use `LinuxFormat::format`
/// for initialization. O_EXCL means even offline inspectors serialize on a block device.
#[derive(Debug)]
pub struct LinuxZbd {
    pub(super) file: File,
    writable: bool,
    pub(super) identity: OnDiskIdentity,
    layout: Layout,
    heads: WriteHeads,
    // Only recovery enables mapped reads from heads. Shared diagnostic / GC
    // probes may revoke this permission, but only &mut self can grant it.
    cache: ReadCache,
    max_active: u32,
}

impl LinuxZbd {
    pub(super) fn from_claim(file: File, writable: bool) -> Result<Self> {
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
            cache: ReadCache::default(),
            max_active,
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

    fn observe<T>(&self, result: Result<T>) -> Result<T> {
        result.inspect_err(|_| {
            self.cache.invalidate();
        })
    }

    // Disarm before the first fallible operation. An uncertain mutation may
    // already have moved the WP or made all old addresses reusable.
    fn change<T>(&mut self, op: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.check_write()?;
        let verified = self.cache.invalidate();
        let result = op(self)?;
        if verified {
            self.cache.enable()?;
        }
        Ok(result)
    }

    fn check_heads(&self, wp: &[u64]) -> Result<()> {
        for (zone, (&actual, &expected)) in wp.iter().zip(&self.heads.wps).enumerate() {
            check_wp(zone as u32, expected, actual)?;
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
        // Both recovery and change() have already discarded the old windows.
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
        check_wp(zone, expected, actual)?;
        Ok(z)
    }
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
        self.change(|dev| {
            let wp = dev.heads.data_wp(zone)?;
            ensure!(
                (1..dev.capacity()).contains(&wp),
                "FINISH requires a partial data zone"
            );
            let z = dev.verify_wp(zone, wp)?;
            manage(&dev.file, z, ZoneOp::Finish)?;
            sync(&dev.file)?;
            let full = dev.verify_wp(zone, dev.capacity())?;
            ensure!(full.condition == FULL, "Zone {zone} not FULL after FINISH");
            dev.heads.set(zone, dev.capacity());
            Ok(())
        })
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
        let (_, wp) = self.observe(self.reported_heads())?;
        if self.cache.verified()? {
            self.observe(self.check_heads(&wp))?;
        }
        Ok(wp)
    }

    fn recover_write_pointers(&mut self) -> Result<Vec<u64>> {
        self.check_write()?;
        self.cache.invalidate();
        let (zones, wp) = self.reported_heads()?;
        // Opening and GC replay must agree with the final recovery scan.
        // Never silently replace the references validated during preflight.
        self.check_heads(&wp)?;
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
        self.cache.enable()?;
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
        self.change(|dev| {
            let expected = dev.heads.data_wp(zone)?;
            let z = dev.verify_wp(zone, expected)?;
            let (offset, end) = dev
                .heads
                .append_range(zone, padded_record_len(data, dev.capacity())?)?;
            write_record(&dev.file, z.start_sector * SECTOR + offset, data)
                .with_context(|| format!("append to Zone {zone} at byte {offset}"))?;
            sync(&dev.file)?;
            let written = dev.verify_wp(zone, end)?;
            // Return the open-zone slot, not the remaining capacity, to the kernel.
            // Closing does not free an active-zone resource. Only the allocator may retire a tail.
            if matches!(written.condition, 2 | 3) {
                manage(&dev.file, written, ZoneOp::Close)?;
                dev.verify_wp(zone, end)?;
            }
            dev.heads.set(zone, end);
            Ok(offset)
        })
    }
    fn reset_zone(&mut self, zone: u32) -> Result<()> {
        self.change(|dev| {
            let z = dev.verify_wp(zone, dev.heads.data_wp(zone)?)?;
            dev.reset_reported(zone, z)
        })
    }
    fn sync_all(&mut self) -> Result<()> {
        self.check_write()?;
        self.observe(sync(&self.file))
    }
    fn close(self: Box<Self>) -> Result<()> {
        self.cache.invalidate();
        close_file(self.file).context("close claimed block device")
    }
    fn read(&self, zone: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.observe(self.read_live(zone, offset, buf))
    }

    fn read_cache(&self) -> Option<ReadCache> {
        Some(self.cache.clone())
    }

    fn refill(&mut self, hint: crate::zbd::Refill, mapped: u64) -> Result<()> {
        if !self.cache.verified()? {
            return Ok(());
        }
        let wp = self.observe(self.heads.data_wp(hint.zone))?;
        let available = mapped.min(wp.saturating_sub(hint.end));
        let start = self.layout.zones[hint.zone as usize].start_sector * SECTOR;
        self.cache.refill(hint, available, |offset, buf| {
            read_bytes(
                &self.file,
                start + offset,
                buf,
                self.layout.logical_block_size,
            )
        })
    }

    fn read_mapped(&mut self, zone: u32, offset: u64, buf: &mut [u8], ahead: u64) -> Result<()> {
        if buf.is_empty() {
            return self.read(zone, offset, buf);
        }
        // The guarded mapping authorizes the request and its contiguous
        // suffix. A WP is a second bound, never a source of mappings.
        let limit = self.observe(self.heads.data_wp(zone))?;
        let end = self.observe(checked_end(zone, offset, buf.len(), limit))?;
        let mut fill = match self
            .cache
            .prepare(zone, offset, buf, ahead.min(limit - end))?
        {
            MappedRead::Live => return self.read(zone, offset, buf),
            MappedRead::Hit => return Ok(()),
            MappedRead::Load(fill) => fill,
        };
        // The device lock still serializes all I/O and WP changes. The
        // independent cache lock is never held over a device operation.
        let start = self.layout.zones[zone as usize].start_sector * SECTOR;
        let block = self.layout.logical_block_size;
        self.observe(read_bytes(&self.file, start + offset, buf, block))?;
        let extra = fill.suffix();
        if !extra.is_empty() && read_bytes(&self.file, start + end, extra, block).is_err() {
            // Keep the completed demand, never publish a failed suffix.
            self.cache.invalidate();
            return Ok(());
        }
        self.cache.publish(fill)
    }
}

impl LinuxZbd {
    /// Inspection, GC, explicit tail probes and degraded reads use live reports.
    fn read_live(&self, zone: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        let z = self.descriptor(zone)?;
        let mut limit = tail(zone as usize, &z, self.layout.logical_block_size)?;
        if zone == self.identity_zone() {
            if !buf.is_empty() {
                // FINISH can make physical WP larger than the identity record.
                limit = limit.min(IDENTITY_HEADER_LEN as u64);
            }
        } else {
            let expected = self.heads.data_wp(zone)?;
            // A failed append can leave a longer uncommitted tail. It
            // cannot authorize new mappings. A rollback is never benign.
            if limit < expected || self.cache.verified()? {
                check_wp(zone, expected, limit)?;
            }
        }
        checked_end(zone, offset, buf.len(), limit)?;
        if !buf.is_empty() {
            read_bytes(
                &self.file,
                z.start_sector * SECTOR + offset,
                buf,
                self.layout.logical_block_size,
            )?;
        }
        Ok(())
    }
}

fn check_wp(zone: u32, expected: u64, actual: u64) -> Result<()> {
    if actual != expected {
        return Err(err_with_kind(
            StorageError::ZoneTailMismatch,
            format!("Zone {zone}: expected WP {expected} bytes, reported {actual}"),
        ));
    }
    Ok(())
}

fn checked_end(zone: u32, offset: u64, len: usize, limit: u64) -> Result<u64> {
    offset
        .checked_add(len as u64)
        .filter(|&end| end <= limit)
        .ok_or_else(|| {
            err_with_kind(
                StorageError::ZoneTailMismatch,
                format!(
                    "Zone {zone} read offset {offset} length {len} exceeds readable tail {limit}"
                ),
            )
        })
}
