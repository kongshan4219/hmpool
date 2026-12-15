#[cfg(target_os = "linux")]
use super::direct::{check_zero, read_bytes};
use crate::error::{StorageError, err_with_kind};
use crate::zbd::{ALIGN, IDENTITY_HEADER_LEN, ZoneGeometry, ZoneInfo};
use anyhow::{Result, ensure};
#[cfg(target_os = "linux")]
use std::fs::File;

pub(super) const SECTOR: u64 = 512;
pub(super) use crate::zbd::uapi_codes::{CONVENTIONAL, EMPTY, SEQWRITE_REQ};
pub(super) const FULL: u8 = 0xe;

fn invalid(zone: usize, reason: &str, report: &ZoneInfo) -> anyhow::Error {
    err_with_kind(
        StorageError::InvalidArgument,
        format!("Format v1: Zone {zone} {reason}: {report:?}"),
    )
}

/// Conventional Zone 0 has no physical WP; expose only its identity header.
/// FULL has no usable raw WP on some devices (including all-ones sentinels).
/// Account for writable capacity, not the distance to the next zone.
pub(super) fn tail(zone: usize, z: &ZoneInfo, logical_block_size: u64) -> Result<u64> {
    match (z.zone_type, z.condition) {
        (CONVENTIONAL, 0) if zone == 0 => Ok(IDENTITY_HEADER_LEN as u64),
        (CONVENTIONAL, _) if zone != 0 => Err(invalid(
            zone,
            "conventional data zone; sequential-write-required data zones only",
            z,
        )),
        (3, _) => Err(invalid(
            zone,
            "sequential-write-preferred zone has no enforced sequential-write contract",
            z,
        )),
        (SEQWRITE_REQ, FULL) => Ok(z.capacity_sectors * SECTOR),
        (SEQWRITE_REQ, EMPTY) if z.wp_sector == z.start_sector => Ok(0),
        (SEQWRITE_REQ, 2..=4) => {
            if let Some(rel) = z.wp_sector.checked_sub(z.start_sector)
                && rel < z.capacity_sectors
                && rel.is_multiple_of(logical_block_size / SECTOR)
            {
                return Ok(rel * SECTOR);
            }
            Err(invalid(zone, "invalid active WP", z))
        }
        (SEQWRITE_REQ, EMPTY) => Err(invalid(
            zone,
            "reports EMPTY but WP is not at zone start",
            z,
        )),
        (_, 0xd) => Err(invalid(zone, "is read-only", z)),
        (_, 0xf) => Err(invalid(zone, "is offline", z)),
        _ => Err(invalid(zone, "unsupported zone type/condition", z)),
    }
}

#[derive(Debug)]
pub(super) struct Layout {
    pub geometry: ZoneGeometry,
    pub zones: Vec<ZoneInfo>,
    /// Minimum readable unit in bytes; independent of the Format v1 append alignment.
    pub logical_block_size: u64,
}

impl Layout {
    pub(super) fn check_io_sizes(logical: u32, granularity: u32) -> Result<()> {
        for (name, size) in [
            ("logical_block_size", logical),
            ("zone_write_granularity", granularity),
        ] {
            ensure!(
                size >= SECTOR as u32 && ALIGN.is_multiple_of(u64::from(size)),
                "Format v1: {name}={size} is incompatible with {ALIGN}-byte I/O"
            );
        }
        Ok(())
    }

    pub fn new(zones: Vec<ZoneInfo>, logical: u32, granularity: u32) -> Result<Self> {
        Self::check_io_sizes(logical, granularity)?;
        ensure!(
            zones.len() >= 2,
            "Format v1 requires Zone 0 and at least one sequential data zone"
        );
        let capacity = zones[1].capacity_sectors;
        let mut sector = 0;
        for (i, z) in zones.iter().enumerate() {
            if z.start_sector != sector
                || !sector.is_multiple_of(ALIGN / SECTOR)
                || z.capacity_sectors > z.len_sectors
                || z.capacity_sectors < ALIGN / SECTOR
            {
                return Err(invalid(i, "invalid start/length/capacity", z));
            }
            sector = sector
                .checked_add(z.len_sectors)
                .filter(|&end| end <= i64::MAX as u64 / SECTOR)
                .ok_or_else(|| invalid(i, "exceeds Linux file offset range", z))?;
            if i > 0 && (capacity != z.capacity_sectors || !capacity.is_multiple_of(ALIGN / SECTOR))
            {
                return Err(invalid(
                    i,
                    "data capacity must be uniform and 4096-byte aligned",
                    z,
                ));
            }
            if i == 0
                && z.zone_type == CONVENTIONAL
                && (z.len_sectors != z.capacity_sectors
                    || !z.len_sectors.is_multiple_of(ALIGN / SECTOR))
            {
                return Err(invalid(
                    i,
                    "cannot verify the entire conventional identity zone",
                    z,
                ));
            }
            tail(i, z, u64::from(logical))?;
        }
        let geometry = ZoneGeometry::new_v1(zones.len().try_into()?, capacity * SECTOR)?;
        Ok(Self {
            geometry,
            zones,
            logical_block_size: logical.into(),
        })
    }

    #[cfg(target_os = "linux")]
    /// Never reset, finish or otherwise 'prepare' a nonempty medium.
    pub fn blank(&self, file: &File) -> Result<()> {
        for (i, z) in self.zones.iter().enumerate() {
            if z.zone_type != CONVENTIONAL && z.condition != EMPTY {
                return Err(err_with_kind(
                    StorageError::AlreadyExists,
                    format!("refusing format: Zone {i} is not EMPTY: {z:?}"),
                ));
            }
        }
        let z = self.zones[0];
        if z.zone_type == CONVENTIONAL {
            return check_zero(file, z.len_sectors * SECTOR);
        }
        // Unwritten sectors past WP may read back as 0xff instead of zero. We
        // already confirmed EMPTY + WP=start. Still refuse an identity header,
        // unknown signature or ambiguous partial write; never relax this check
        // for a conventional zone (it has no authoritative EMPTY condition).
        let mut block = [0; IDENTITY_HEADER_LEN];
        read_bytes(file, 0, &mut block, self.logical_block_size)?;
        if !block.iter().all(|&b| b == 0) && !block.iter().all(|&b| b == 0xff) {
            return Err(err_with_kind(
                StorageError::AlreadyExists,
                "refusing format: sequential identity Zone 0 reports EMPTY but contains nonblank identity bytes",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zbd::ALIGN;
    #[cfg(target_os = "linux")]
    use std::os::unix::fs::FileExt;

    fn zones() -> Vec<ZoneInfo> {
        (0..3)
            .map(|i| ZoneInfo {
                start_sector: i * 64,
                len_sectors: 64,
                capacity_sectors: if i == 0 { 64 } else { 48 },
                wp_sector: if i == 0 { u64::MAX } else { i * 64 },
                zone_type: if i == 0 { 1 } else { 2 },
                condition: if i == 0 { 0 } else { 1 },
            })
            .collect()
    }

    #[test]
    fn data_capacity_is_not_identity_capacity_or_zone_stride() -> Result<()> {
        let layout = Layout::new(zones(), 512, 4096)?;
        assert_eq!(layout.geometry, ZoneGeometry::new_v1(3, 6 * ALIGN)?);
        assert_eq!(layout.zones[2].start_sector, 128);
        Ok(())
    }

    #[test]
    fn refuses_incompatible_format_with_offending_zone() {
        for (field, value) in [
            ("capacity", 40),
            ("type", 1),
            ("condition", 13),
            ("condition", 15),
            ("wp", 48),
        ] {
            let mut report = zones();
            let z = &mut report[2];
            match field {
                "capacity" => z.capacity_sectors = value,
                "type" => z.zone_type = value as _,
                "condition" => z.condition = value as _,
                _ => {
                    z.condition = 2;
                    z.wp_sector += value;
                }
            }
            let error = Layout::new(report, 512, 512).unwrap_err().to_string();
            assert!(error.contains("Zone 2"), "{field}: {error}");
        }
        assert!(Layout::new(zones(), 8192, 8192).is_err());
        assert!(Layout::new(zones(), 512, 8192).is_err());
    }

    #[test]
    fn active_wp_can_end_inside_a_record_but_not_inside_a_logical_block() -> Result<()> {
        let mut report = zones();
        report[1].condition = 4;
        report[1].wp_sector += 9;
        assert!(Layout::new(report.clone(), 4096, 4096).is_err());
        Layout::new(report, 512, 512)?;
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn empty_sequential_zone_zero_can_read_as_erased_ff_but_never_as_an_identity() -> Result<()> {
        let file = tempfile::tempfile()?;
        file.set_len(64 * SECTOR)?;
        file.write_all_at(&[0xff; IDENTITY_HEADER_LEN], 0)?;
        let mut report = zones();
        assert!(Layout::new(report.clone(), 512, 512)?.blank(&file).is_err());
        report[0].zone_type = SEQWRITE_REQ;
        report[0].condition = EMPTY;
        report[0].wp_sector = 0;
        let layout = Layout::new(report, 512, 512)?;
        layout.blank(&file)?;
        file.write_all_at(b"HMPOOLID", 0)?;
        assert!(layout.blank(&file).is_err());
        Ok(())
    }

    #[test]
    fn full_maps_to_capacity_not_raw_wp_and_active_wp_is_zone_relative() -> Result<()> {
        let mut report = zones();
        report[1].condition = FULL;
        report[1].wp_sector = u64::MAX;
        report[2].condition = 4;
        report[2].wp_sector += 8;
        let layout = Layout::new(report, 4096, 4096)?;
        assert_eq!(
            tail(1, &layout.zones[1], layout.logical_block_size)?,
            48 * SECTOR
        );
        assert_eq!(tail(2, &layout.zones[2], layout.logical_block_size)?, ALIGN);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn format_checks_the_whole_conventional_identity_zone_and_all_reported_conditions() -> Result<()>
    {
        let file = tempfile::tempfile()?;
        file.set_len(64 * 512)?;
        let layout = Layout::new(zones(), 512, 512)?;
        layout.blank(&file)?;
        file.write_all_at(b"x", 64 * 512 - 1)?;
        assert!(layout.blank(&file).is_err());
        file.write_all_at(&[0], 64 * 512 - 1)?;
        let mut report = zones();
        report[2].condition = 3; // Explicitly opened, even though its WP is still at the start.
        assert!(Layout::new(report, 512, 512)?.blank(&file).is_err());
        Ok(())
    }
}
