//! Destructive whole-disk preparation is separate from ordinary blank-disk format.
use super::{
    ALIGN, IDENTITY_HEADER_LEN, InstallRegion, ResetStage, ZoneInfo, install, uapi_codes::EMPTY,
};
use anyhow::{Result, ensure};

const SECTOR: u64 = 512;

pub(super) trait Medium {
    fn snapshot(&self) -> Result<Snapshot>;
    fn zero_prefix(&mut self, bytes: u64, report: &mut dyn FnMut(u64)) -> Result<()>;
    fn check_prefix(&self, bytes: u64, report: &mut dyn FnMut(u64)) -> Result<()>;
    fn reset(&mut self, zone: ZoneInfo) -> Result<()>;
    fn sync(&mut self) -> Result<()>;
}

#[derive(PartialEq)]
pub(super) struct Snapshot {
    pub region: InstallRegion,
    zones: Vec<ZoneInfo>,
    logical: u32,
    headers: Vec<u8>,
}

impl Snapshot {
    pub fn capture(
        zones: Vec<ZoneInfo>,
        logical: u32,
        mut read: impl FnMut(u64, &mut [u8]) -> Result<()>,
    ) -> Result<Self> {
        let region = install::region(&zones)?;
        ensure!(
            logical >= 512 && ALIGN.is_multiple_of(u64::from(logical)),
            "无效逻辑块大小"
        );
        for (i, z) in zones.iter().enumerate() {
            let valid = if i < region.conventional {
                z.capacity_sectors == z.len_sectors
            } else {
                match z.condition {
                    EMPTY => z.wp_sector == z.start_sector,
                    2..=4 => z.wp_sector.checked_sub(z.start_sector).is_some_and(|wp| {
                        wp < z.capacity_sectors && wp.is_multiple_of(u64::from(logical) / SECTOR)
                    }),
                    0xe => true, // FULL may have a sentinel write pointer.
                    _ => false,
                }
            };
            ensure!(valid, "Zone {i} 状态、容量或写指针异常，拒绝强制初始化");
        }
        // Bind confirmation to both possible old identity locations as well as all WPs.
        let mut headers = vec![0; IDENTITY_HEADER_LEN];
        read(0, &mut headers)?;
        if region.conventional > 0 {
            headers.resize(2 * IDENTITY_HEADER_LEN, 0);
            read(
                region.start_sector * SECTOR,
                &mut headers[IDENTITY_HEADER_LEN..],
            )?;
        }
        Ok(Self {
            region,
            zones,
            logical,
            headers,
        })
    }

    pub fn restore_blank(
        &self,
        disk: &mut impl Medium,
        mut progress: impl FnMut(ResetStage, u64, u64),
    ) -> Result<()> {
        use ResetStage::*;
        ensure!(*self == disk.snapshot()?, "盘面已变化，取消强制初始化");
        let bytes = self.region.start_sector * SECTOR;
        if bytes > 0 {
            // Reserve the final update for a successful sync or verification.
            progress(ZeroPrefix, 0, bytes);
            disk.zero_prefix(bytes, &mut |n| {
                if n < bytes {
                    progress(ZeroPrefix, n, bytes);
                }
            })?;
            disk.sync()?;
            progress(ZeroPrefix, bytes, bytes);
            progress(CheckPrefix, 0, bytes);
            disk.check_prefix(bytes, &mut |n| {
                if n < bytes {
                    progress(CheckPrefix, n, bytes);
                }
            })?;
            progress(CheckPrefix, bytes, bytes);
        }
        // Invalidate and verify the old identity before making data zones reusable.
        let seq = &self.zones[self.region.conventional..];
        let count = seq.len() as u64;
        progress(ResetZones, 0, count);
        disk.reset(seq[0])?;
        disk.sync()?;
        self.verify(&disk.snapshot()?, 1)?;
        for (i, &zone) in seq.iter().enumerate().skip(1) {
            progress(ResetZones, i as u64, count);
            disk.reset(zone)?;
        }
        disk.sync()?;
        self.verify(&disk.snapshot()?, seq.len())?;
        progress(ResetZones, count, count);
        Ok(())
    }

    fn verify(&self, after: &Self, reset_count: usize) -> Result<()> {
        ensure!(
            after.region == self.region && after.logical == self.logical,
            "重置后布局发生变化"
        );
        let seq_header = after.headers.len() - IDENTITY_HEADER_LEN;
        install::check_header(&after.headers[seq_header..], true)?;
        let reset = self.region.conventional..self.region.conventional + reset_count;
        for (i, (&old, &actual)) in self.zones.iter().zip(&after.zones).enumerate() {
            let mut expected = old;
            if reset.contains(&i) {
                expected.condition = EMPTY;
                expected.wp_sector = old.start_sector;
            }
            ensure!(actual == expected, "重置后 Zone {i} 的状态与预期不符");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Disk {
        zones: Vec<ZoneInfo>,
        prefix: Vec<u8>,
        trace: Vec<String>,
        fail: Option<&'static str>,
    }

    fn used(prefix: usize) -> Disk {
        let mut zones = install::tests::disk(prefix);
        zones[prefix].condition = 0xe;
        zones[prefix + 1].condition = 4;
        zones[prefix + 1].wp_sector += 8;
        Disk {
            zones,
            prefix: vec![42; prefix * 64 * 512],
            trace: vec![],
            fail: None,
        }
    }

    impl Medium for Disk {
        fn snapshot(&self) -> Result<Snapshot> {
            Snapshot::capture(self.zones.clone(), 4096, |offset, data| {
                if offset == 0 && !self.prefix.is_empty() {
                    data.copy_from_slice(&self.prefix[..data.len()]);
                } else if self.fail == Some("stale header")
                    || self
                        .zones
                        .iter()
                        .any(|z| z.start_sector * SECTOR == offset && z.condition == 0xe)
                {
                    data[..8].copy_from_slice(b"HMPOOLID");
                }
                Ok(())
            })
        }
        fn zero_prefix(&mut self, bytes: u64, report: &mut dyn FnMut(u64)) -> Result<()> {
            self.trace.push(format!("zero {bytes}"));
            ensure!(self.fail != Some("write"), "write");
            for (i, chunk) in self.prefix.chunks_mut(32768).enumerate() {
                chunk.fill(0);
                report((i + 1) as u64 * 32768);
            }
            if self.fail == Some("short") {
                *self.prefix.last_mut().unwrap() = 1;
            }
            Ok(())
        }
        fn check_prefix(&self, bytes: u64, report: &mut dyn FnMut(u64)) -> Result<()> {
            assert_eq!(bytes, self.prefix.len() as u64);
            for (i, chunk) in self.prefix.chunks(32768).enumerate() {
                ensure!(chunk.iter().all(|b| *b == 0), "nonzero");
                report((i + 1) as u64 * 32768);
            }
            Ok(())
        }
        fn reset(&mut self, z: ZoneInfo) -> Result<()> {
            self.trace.push(format!("reset {}", z.start_sector));
            let zone = &mut self.zones[(z.start_sector / 64) as usize];
            assert_eq!(z, *zone);
            assert_eq!(z.zone_type, 2);
            ensure!(self.fail != Some("reset"), "reset");
            if self.fail != Some("ignored") && !(self.fail == Some("data") && z.condition == 4) {
                zone.condition = EMPTY;
                zone.wp_sector = zone.start_sector;
            }
            Ok(())
        }
        fn sync(&mut self) -> Result<()> {
            self.trace.push("sync".into());
            ensure!(self.fail != Some("sync"), "sync");
            Ok(())
        }
    }

    #[test]
    fn whole_disk_returns_to_ordinary_blank_install_state() -> Result<()> {
        for prefix in [0, 2] {
            let mut disk = used(prefix);
            let before = disk.snapshot()?;
            before.restore_blank(&mut disk, |_, _, _| {})?;
            let mut expected = Vec::new();
            if prefix > 0 {
                expected.extend(["zero 65536".to_owned(), "sync".to_owned()]);
            }
            for i in 0..4 {
                expected.push(format!("reset {}", (prefix + i) * 64));
                if i == 0 || i == 3 {
                    expected.push("sync".into());
                }
            }
            assert_eq!(disk.trace, expected);
            assert_eq!(install::plan(&disk.zones, |_, _| Ok(()))?, before.region);
        }
        Ok(())
    }

    #[test]
    fn changed_or_unhealthy_media_cannot_be_reset() -> Result<()> {
        for case in 0..7 {
            let mut disk = used(2);
            let before = disk.snapshot()?;
            match case {
                0 => disk.zones[3].wp_sector += 8,
                1 => disk.prefix[0] ^= 1,
                2 => disk.zones[5].condition = 0xd,
                3 => disk.zones[5].condition = 0xf,
                4 => disk.zones[3].wp_sector += 1,
                5 => disk.zones[4].wp_sector += 8,
                _ => disk.zones[0].capacity_sectors -= 8,
            }
            assert!(before.restore_blank(&mut disk, |_, _, _| {}).is_err());
            assert!(disk.trace.is_empty());
        }
        Ok(())
    }

    #[test]
    fn failed_clear_or_unverified_identity_stops_before_any_data_zone() -> Result<()> {
        for fault in ["write", "short", "sync", "reset", "ignored", "stale header"] {
            let mut disk = used(2);
            disk.fail = Some(fault);
            let before = disk.snapshot()?;
            assert!(
                before.restore_blank(&mut disk, |_, _, _| {}).is_err(),
                "{fault}"
            );
            assert_eq!(disk.zones[3], before.zones[3]);
            assert!(!disk.trace.iter().any(|s| s == "reset 192"));
        }
        Ok(())
    }

    #[test]
    fn silent_data_zone_reset_failure_cannot_pass_the_final_check() -> Result<()> {
        let mut disk = used(1);
        disk.fail = Some("data");
        let before = disk.snapshot()?;
        assert!(before.restore_blank(&mut disk, |_, _, _| {}).is_err());
        assert_eq!(disk.zones[2].condition, 4);
        Ok(())
    }

    #[test]
    fn progress_counts_bytes_and_zones_and_skips_absent_prefix() -> Result<()> {
        use ResetStage::*;
        for prefix in [0, 2] {
            let mut disk = used(prefix);
            let before = disk.snapshot()?;
            let mut events = Vec::new();
            before.restore_blank(&mut disk, |stage, done, total| {
                events.push((stage, done, total))
            })?;
            let mut expected = Vec::new();
            if prefix > 0 {
                for stage in [ZeroPrefix, CheckPrefix] {
                    expected.extend([
                        (stage, 0, 65536),
                        (stage, 32768, 65536),
                        (stage, 65536, 65536),
                    ]);
                }
            }
            expected.extend((0..=4).map(|n| (ResetZones, n, 4)));
            assert_eq!(events, expected);
        }
        Ok(())
    }

    #[test]
    fn failed_sync_readback_or_zone_verification_cannot_report_completion() -> Result<()> {
        use ResetStage::*;
        for (fault, stage) in [
            ("sync", ZeroPrefix),
            ("short", CheckPrefix),
            ("data", ResetZones),
        ] {
            let mut disk = used(2);
            disk.fail = Some(fault);
            let before = disk.snapshot()?;
            let mut last = None;
            assert!(
                before
                    .restore_blank(&mut disk, |s, n, total| last = Some((s, n == total)))
                    .is_err()
            );
            assert_eq!(last, Some((stage, false)), "{fault}");
        }
        Ok(())
    }
}
