//! Read-only planning for a new sequential-only mapping on a whole disk.
use super::ZoneGeometry;
#[cfg(any(target_os = "linux", test))]
use super::{ALIGN, IDENTITY_HEADER_LEN, ZoneInfo, identity::IDENTITY_MAGIC, uapi_codes::*};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InstallRegion {
    pub conventional: usize,
    /// Offset and length of the proposed linear mapping in 512-byte sectors.
    pub start_sector: u64,
    pub len_sectors: u64,
    pub geometry: ZoneGeometry,
}

/// Work completed in the current destructive preparation stage, before normal installation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResetStage {
    /// Conventional prefix, in bytes.
    ZeroPrefix,
    /// Read-back of the conventional prefix, in bytes.
    CheckPrefix,
    /// Sequential zones, including the identity zone, in zones.
    ResetZones,
}

#[cfg(any(target_os = "linux", test))]
pub(super) fn region(zones: &[ZoneInfo]) -> anyhow::Result<InstallRegion> {
    use anyhow::{Context, ensure};
    const SECTOR: u64 = 512;
    let conventional = zones
        .iter()
        .take_while(|z| z.zone_type == CONVENTIONAL)
        .count();
    let seq = &zones[conventional..];
    ensure!(
        seq.len() >= 3,
        "至少需要三个顺序区，分别用于身份、数据与 GC"
    );
    let mut end = 0;
    for (i, z) in zones.iter().enumerate() {
        ensure!(
            z.start_sector == end
                && z.len_sectors.is_multiple_of(ALIGN / SECTOR)
                && z.capacity_sectors >= ALIGN / SECTOR
                && z.capacity_sectors <= z.len_sectors,
            "Zone {i} 起点、长度或容量异常"
        );
        end = end
            .checked_add(z.len_sectors)
            .filter(|&n| n <= i64::MAX as u64 / SECTOR)
            .context("设备范围溢出")?;
        if i < conventional {
            ensure!(z.condition == 0, "常规区 {i} 状态异常");
        } else {
            ensure!(
                z.zone_type == SEQWRITE_REQ && z.capacity_sectors == seq[0].capacity_sectors,
                "Zone {i} 不属于容量一致的强制顺序区"
            );
        }
    }
    Ok(InstallRegion {
        conventional,
        start_sector: seq[0].start_sector,
        len_sectors: end - seq[0].start_sector,
        geometry: ZoneGeometry::new_v1(seq.len().try_into()?, seq[0].capacity_sectors * SECTOR)?,
    })
}

#[cfg(any(target_os = "linux", test))]
pub(super) fn check_header(bytes: &[u8], sequential: bool) -> anyhow::Result<()> {
    anyhow::ensure!(
        !bytes.starts_with(IDENTITY_MAGIC),
        "发现已有 hmpool 身份标记，禁止新建"
    );
    anyhow::ensure!(
        bytes.iter().all(|&b| b == 0) || sequential && bytes.iter().all(|&b| b == 0xff),
        "发现未知数据，禁止新建"
    );
    Ok(())
}

#[cfg(any(target_os = "linux", test))]
pub(super) fn plan(
    zones: &[ZoneInfo],
    mut read: impl FnMut(u64, &mut [u8]) -> anyhow::Result<()>,
) -> anyhow::Result<InstallRegion> {
    use anyhow::ensure;
    let r = region(zones)?;
    let conventional = r.conventional;
    let seq = &zones[conventional..];
    // A previous instance may start on the whole device or on an old linear mapping.
    if conventional > 0 {
        let mut header = [0; IDENTITY_HEADER_LEN];
        read(0, &mut header)?;
        check_header(&header, false)?;
    }
    let mut header = [0; IDENTITY_HEADER_LEN];
    read(r.start_sector * 512, &mut header)?;
    check_header(&header, true)?;
    for (i, z) in seq.iter().enumerate() {
        ensure!(
            z.condition == EMPTY && z.wp_sector == z.start_sector,
            "Zone {} 非空或写指针异常，禁止新建",
            conventional + i
        );
    }
    Ok(r)
}

#[cfg(any(target_os = "linux", test))]
pub(super) fn existing(
    zones: &[ZoneInfo],
    mut read: impl FnMut(u64, &mut [u8]) -> anyhow::Result<()>,
) -> anyhow::Result<(InstallRegion, super::OnDiskIdentity)> {
    let r = region(zones)?;
    anyhow::ensure!(
        zones[r.conventional].condition == 0xe,
        "未找到已封闭的顺序身份区"
    );
    let mut header = [0; IDENTITY_HEADER_LEN];
    read(r.start_sector * 512, &mut header)?;
    let id = super::OnDiskIdentity::decode(&header)?;
    anyhow::ensure!(r.geometry == id.geometry, "设备布局与原实例不匹配");
    Ok((r, id))
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use anyhow::Result;

    #[test]
    fn adoption_requires_sealed_matching_identity_and_allows_used_data_zones() -> Result<()> {
        let mut zones = disk(3);
        let id = super::super::OnDiskIdentity::new_v1(
            uuid::Uuid::new_v4(),
            ZoneGeometry::new_v1(4, 48 * 512)?,
            0,
            "test".into(),
        )?;
        let read = |offset, bytes: &mut [u8]| {
            assert_eq!(offset, 3 * 64 * 512);
            bytes.copy_from_slice(&id.encode()?);
            Ok(())
        };
        assert!(existing(&zones, read).is_err());
        zones[3].condition = 0xe;
        zones[4].condition = 4;
        zones[4].wp_sector += 8;
        assert_eq!(existing(&zones, read)?.1, id);
        assert!(existing(&zones, |_, _| Ok(())).is_err());
        assert!(existing(&zones[..6], read).is_err());
        Ok(())
    }

    #[test]
    fn only_explicit_reset_can_plan_a_disk_with_data_in_both_regions() {
        let mut z = disk(2);
        z[2].condition = 0xe;
        z[2].wp_sector = u64::MAX;
        z[4].condition = 4;
        z[4].wp_sector += 8;
        let read = |offset, data: &mut [u8]| {
            data[..8].copy_from_slice(if offset == 0 {
                b"old data"
            } else {
                b"HMPOOLID"
            });
            Ok(())
        };
        assert!(plan(&z, read).is_err());
        let r = crate::zbd::reset::Snapshot::capture(z, 512, read)
            .expect("强制初始化应允许常规区和顺序区都有旧数据")
            .region;
        assert_eq!(r.start_sector, 128);
        assert_eq!(r.len_sectors, 256);
    }

    #[test]
    fn zonefs_signature_is_not_a_blank_disk() {
        let z = disk(2);
        let read = |off, data: &mut [u8]| {
            if off == 0 {
                data[..4].copy_from_slice(b"SFOZ");
            }
            Ok(())
        };
        assert!(plan(&z, read).is_err());
        assert!(crate::zbd::reset::Snapshot::capture(z, 512, read).is_ok());
    }

    pub(in crate::zbd) fn disk(prefix: usize) -> Vec<ZoneInfo> {
        (0..prefix + 4)
            .map(|i| {
                let seq = i >= prefix;
                ZoneInfo {
                    start_sector: i as u64 * 64,
                    len_sectors: 64,
                    capacity_sectors: if seq { 48 } else { 64 },
                    wp_sector: if seq { i as u64 * 64 } else { u64::MAX },
                    zone_type: if seq { 2 } else { 1 },
                    condition: u8::from(seq),
                }
            })
            .collect()
    }

    #[test]
    fn plans_only_the_empty_suffix_using_capacity_not_stride() -> Result<()> {
        for prefix in [0, 1, 3, 524] {
            let mut reads = Vec::new();
            let region = plan(&disk(prefix), |offset, bytes| {
                reads.push(offset);
                assert_eq!(bytes.len(), IDENTITY_HEADER_LEN);
                if prefix == 0 || offset > 0 {
                    bytes.fill(0xff);
                }
                Ok(())
            })?;
            assert_eq!(region.conventional, prefix);
            assert_eq!(region.start_sector, prefix as u64 * 64);
            assert_eq!(region.len_sectors, 4 * 64);
            assert_eq!(region.geometry, ZoneGeometry::new_v1(4, 48 * 512)?);
            assert_eq!(
                reads,
                if prefix == 0 {
                    vec![0]
                } else {
                    vec![0, region.start_sector * 512]
                }
            );
        }
        Ok(())
    }

    #[test]
    fn rejects_occupied_or_incompatible_reports() {
        let good = disk(2);
        for i in 0..8 {
            let mut z = good.clone();
            match i {
                0 => z[4].zone_type = 1,
                1 => z[5].condition = 3,
                2 => z[5].wp_sector += 8,
                3 => z[2].zone_type = 3,
                4 => z.truncate(4),
                5 => z[5].capacity_sectors = 40,
                6 => z[3].start_sector += 8,
                _ => z[0].condition = 0xf,
            }
            assert!(plan(&z, |_, _| Ok(())).is_err(), "case {i}");
        }
    }

    #[test]
    fn detects_identity_or_unrecognized_data_at_either_header() {
        for position in [0, 64 * 512] {
            for signature in [b"HMPOOLID", b"unknown!"] {
                let mut z = disk(1);
                z[1].condition = 0xe;
                let err = plan(&z, |offset, bytes| {
                    if offset == position {
                        bytes[..8].copy_from_slice(signature);
                    }
                    Ok(())
                })
                .unwrap_err()
                .to_string();
                assert!(
                    err.contains(if signature == b"HMPOOLID" {
                        "已有 hmpool"
                    } else {
                        "未知数据"
                    }),
                    "{err}"
                );
            }
        }
    }
}
