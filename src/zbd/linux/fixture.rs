//! Substitute the medium only. Keep the Linux lifecycle, descriptor checks,
//! mapped read path and window planner under test on all development hosts.
use crate::error::{StorageError, err_with_kind};
use crate::zbd::{
    ALIGN, IDENTITY_HEADER_LEN, OnDiskIdentity, WriteHeads, ZoneDevice, ZoneGeometry, ZoneInfo,
    padded_record_len,
};
use anyhow::{Context, Result, ensure};
use std::cell::{Cell, RefCell};

#[cfg(target_os = "linux")]
use super::layout::{CONVENTIONAL, EMPTY, FULL, Layout, SECTOR, tail};
#[cfg(not(target_os = "linux"))]
#[path = "layout.rs"]
mod layout;
#[cfg(not(target_os = "linux"))]
use layout::{CONVENTIONAL, EMPTY, FULL, Layout, SECTOR, tail};

// Compile the production operations with the fake File and syscalls, keeping
// the production adapter monomorphic and free of test switches.
#[cfg_attr(target_os = "linux", expect(clippy::duplicate_mod))]
#[path = "device.rs"]
mod device;
use device::LinuxZbd;

#[path = "overlap.rs"]
mod overlap;

const MIB: usize = 1 << 20;
const CHUNK: usize = 128 << 10;

#[derive(Clone, Copy, Debug, PartialEq)]
enum ZoneOp {
    Reset,
    Close,
    Finish,
}

#[derive(Debug)]
struct File {
    header: [u8; IDENTITY_HEADER_LEN],
    zones: RefCell<Vec<ZoneInfo>>,
    reports: Cell<usize>,
    reads: RefCell<Vec<(u64, usize)>>,
    probe: Option<overlap::Probe>,
    fail_read: Cell<Option<u64>>,
    fail_write: Cell<bool>,
    fail_sync: Cell<bool>,
    fail_report: Cell<bool>,
    records: RefCell<Vec<(u64, Vec<u8>)>>,
}

fn medium(n: u32, capacity: usize) -> Result<File> {
    let geom = ZoneGeometry::new_v1(n + 1, capacity as u64)?;
    let identity = OnDiskIdentity::new_v1(uuid::Uuid::new_v4(), geom, 0, "model".into())?;
    let sectors = capacity as u64 / SECTOR;
    let zones = (0..=n)
        .map(|i| {
            let start_sector = u64::from(i) * (sectors + 8);
            ZoneInfo {
                start_sector,
                wp_sector: start_sector,
                len_sectors: sectors + 8,
                capacity_sectors: if i == 0 { sectors + 8 } else { sectors },
                zone_type: if i == 0 { CONVENTIONAL } else { 2 },
                condition: if i == 0 { 0 } else { EMPTY },
            }
        })
        .collect();
    Ok(File {
        header: identity.encode()?,
        zones: RefCell::new(zones),
        reports: Cell::default(),
        reads: RefCell::default(),
        probe: None,
        fail_read: Cell::default(),
        fail_write: Cell::default(),
        fail_sync: Cell::default(),
        fail_report: Cell::default(),
        records: RefCell::default(),
    })
}

fn layout(f: &File) -> Result<(Layout, u32)> {
    Ok((Layout::new(report_all(f)?, 512, 4096)?, 0))
}
fn report_all(f: &File) -> Result<Vec<ZoneInfo>> {
    f.reports.set(f.reports.get() + 1);
    ensure!(!f.fail_report.replace(false), "report failure");
    Ok(f.zones.borrow().clone())
}
fn report_one(f: &File, start: u64) -> Result<ZoneInfo> {
    report_all(f)?
        .into_iter()
        .find(|z| z.start_sector == start)
        .context("unknown sector")
}
fn manage(f: &File, z: ZoneInfo, op: ZoneOp) -> Result<()> {
    let mut zones = f.zones.borrow_mut();
    let d = zones
        .iter_mut()
        .find(|x| x.start_sector == z.start_sector)
        .unwrap();
    match op {
        ZoneOp::Close => d.condition = 4,
        ZoneOp::Finish => {
            d.condition = FULL;
            d.wp_sector = u64::MAX;
        }
        ZoneOp::Reset => {
            d.condition = EMPTY;
            d.wp_sector = d.start_sector;
            f.records.borrow_mut().retain(|(at, _)| {
                !((d.start_sector * SECTOR)..((d.start_sector + d.len_sectors) * SECTOR))
                    .contains(at)
            });
        }
    }
    Ok(())
}
fn sync(f: &File) -> Result<()> {
    ensure!(!f.fail_sync.replace(false), "sync failure");
    Ok(())
}
fn close_file(_: File) -> Result<()> {
    Ok(())
}
fn write_record(f: &File, at: u64, buf: &[u8]) -> Result<()> {
    let mut zones = f.zones.borrow_mut();
    let z = zones
        .iter_mut()
        .find(|z| z.wp_sector == at / SECTOR)
        .unwrap();
    if f.fail_write.replace(false) {
        z.wp_sector += 1;
        z.condition = 2;
        anyhow::bail!("short append")
    }
    z.wp_sector += (buf.len() as u64).next_multiple_of(ALIGN) / SECTOR;
    z.condition = if z.wp_sector == z.start_sector + z.capacity_sectors {
        FULL
    } else {
        2
    };
    f.records.borrow_mut().push((at, buf.to_vec()));
    Ok(())
}
fn read_bytes(f: &File, at: u64, buf: &mut [u8], _: u64) -> Result<()> {
    if at == 0 {
        buf.copy_from_slice(&f.header[..buf.len()]);
        return Ok(());
    }
    f.reads.borrow_mut().push((at, buf.len()));
    if let Some(probe) = &f.probe {
        probe.before_read(at, buf.len())?;
    }
    if f.fail_read.get() == Some(at) {
        f.fail_read.set(None);
        anyhow::bail!("read failure")
    }
    let zones = f.zones.borrow();
    let i = zones.partition_point(|d| d.start_sector * SECTOR <= at) - 1;
    let z = zones[i];
    let offset = at - z.start_sector * SECTOR;
    assert!((offset + buf.len() as u64).next_multiple_of(SECTOR) <= tail(i, &z, SECTOR)?);
    // Synthetic prefilled zones use a per-zone marker. Explicit writes
    // override it byte for byte, including across record boundaries.
    buf.fill(i as u8);
    for (pos, data) in f.records.borrow().iter() {
        let lo = at.max(*pos);
        let hi = (at + buf.len() as u64).min(*pos + data.len() as u64);
        if lo < hi {
            buf[(lo - at) as usize..(hi - at) as usize]
                .copy_from_slice(&data[(lo - pos) as usize..(hi - pos) as usize]);
        }
    }
    Ok(())
}

fn recovered(n: u32, capacity: usize) -> Result<LinuxZbd> {
    let file = medium(n, capacity)?;
    for z in &mut file.zones.borrow_mut()[1..] {
        z.condition = FULL;
        z.wp_sector = u64::MAX;
    }
    let mut d = LinuxZbd::from_claim(file, true)?;
    d.recover_write_pointers()?;
    d.file.reports.set(0);
    Ok(d)
}
fn profile(n: u32, size: usize, pattern: &str, early: bool) -> Result<usize> {
    let mut d = recovered(n, size)?;
    let cache = d.read_cache().unwrap();
    let mut refills = 0;
    let mut buf = vec![0; CHUNK];
    let count = size / CHUNK;
    let mut seed = 12345_u32;
    let mut loads = 0;
    let start = std::time::Instant::now();
    for j in 0..count {
        for z in 1..=n {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            let idx = match pattern {
                "random" => (seed >> 8) as usize % count,
                "reordered" if (j / 2 + z as usize).is_multiple_of(7) => j ^ 1,
                _ => j,
            };
            let offset = idx * CHUNK;
            let before = d.file.reads.borrow().len();
            let ahead = (size - offset - CHUNK) as u64;
            let lookup = if early {
                cache.lookup(z, offset as u64, &mut buf, ahead)?
            } else {
                crate::zbd::Lookup::Miss
            };
            match lookup {
                crate::zbd::Lookup::Hit => {}
                crate::zbd::Lookup::Miss => d.read_mapped(z, offset as u64, &mut buf, ahead)?,
                crate::zbd::Lookup::Ahead(hint) => {
                    // Immutable file per zone. Service the hint immediately
                    // to exercise the case with the largest remaining tail.
                    let mapped = size as u64 - hint.end;
                    d.refill(hint, mapped)?;
                    refills += usize::from(d.file.reads.borrow().len() > before);
                }
            }
            assert_eq!(buf[0], z as u8);
            assert_eq!(buf[CHUNK - 1], z as u8);
            loads += usize::from(d.file.reads.borrow().len() > before);
        }
    }
    let elapsed = start.elapsed();
    let bytes: usize = d.file.reads.borrow().iter().map(|(_, len)| *len).sum();
    let reports = d.file.reports.get();
    println!(
        "{pattern} {n} requests={} reports={reports} loads={loads} bytes={bytes} early={early} refills={refills} elapsed={elapsed:?}",
        count * n as usize
    );
    if pattern == "linear" {
        assert_eq!(bytes, size * n as usize);
        if !early {
            assert_eq!(
                loads,
                (1 + size / (16 * MIB).min(32 * MIB / n as usize)) * n as usize
            );
        }
        assert_eq!(refills > 0, early && n > 2);
    }
    assert_eq!(reports, 0);
    Ok(bytes)
}

#[test]
fn mapped_reads_do_not_report_in_steady_state() -> Result<()> {
    for pattern in ["linear", "reordered", "random"] {
        for n in [1, 2, 4, 8] {
            let base = profile(n, 32 * MIB, pattern, false)?;
            let early = profile(n, 32 * MIB, pattern, true)?;
            assert!(early <= base, "{pattern} {n} {early} > {base}");
        }
    }
    Ok(())
}

fn pending_refill(d: &mut LinuxZbd) -> Result<crate::zbd::Refill> {
    let cache = d.read_cache().unwrap();
    let mut buf = vec![0; CHUNK];
    for offset in [0, CHUNK] {
        for z in 1..=4 {
            d.read_mapped(z, offset as u64, &mut buf, (16 * MIB - CHUNK) as u64)?;
        }
    }
    for offset in (2 * CHUNK..8 * MIB + CHUNK).step_by(CHUNK) {
        match cache.lookup(1, offset as u64, &mut buf, (16 * MIB - CHUNK) as u64)? {
            crate::zbd::Lookup::Ahead(hint) => return Ok(hint),
            crate::zbd::Lookup::Hit => {}
            crate::zbd::Lookup::Miss => panic!("unexpected miss at {offset}"),
        }
    }
    panic!("no early refill")
}

#[test]
fn refill_obeys_the_new_mapping_and_verified_tail_without_reports() -> Result<()> {
    let end = (8 * MIB + CHUNK) as u64;
    for (mapped, remaining, expected) in [
        (MIB - 1, 3 * MIB, 0),
        (MIB + 1, 3 * MIB, MIB),
        (4 * MIB, MIB + 4096, MIB),
    ] {
        let file = medium(4, 32 * MIB)?;
        let start = {
            let mut zones = file.zones.borrow_mut();
            for z in &mut zones[2..] {
                z.condition = FULL;
                z.wp_sector = u64::MAX;
            }
            let z = &mut zones[1];
            z.condition = 4;
            z.wp_sector = z.start_sector + (end + remaining as u64) / SECTOR;
            z.start_sector * SECTOR
        };
        // The first zone has only a partially written prefix.
        let mut d = LinuxZbd::from_claim(file, true)?;
        d.recover_write_pointers()?;
        d.file.reports.set(0);
        let hint = pending_refill(&mut d)?;
        assert_eq!(hint.end, end);
        d.file.reads.borrow_mut().clear();
        d.refill(hint, mapped as u64)?;
        let reads = d.file.reads.borrow();
        if expected == 0 {
            assert!(reads.is_empty());
        } else {
            assert_eq!(&**reads, &[(start + end, expected)]);
        }
        assert_eq!(d.file.reports.get(), 0);
    }
    Ok(())
}

#[test]
fn queued_refills_do_not_survive_reset_and_read_errors_revoke_trust() -> Result<()> {
    let mut d = recovered(4, 32 * MIB)?;
    let old = pending_refill(&mut d)?;
    d.reset_zone(1)?;
    d.append_to(1, &vec![0x55; 16 * MIB])?;
    let new = pending_refill(&mut d)?;
    assert_eq!(old.end, new.end);
    d.file.reads.borrow_mut().clear();
    d.refill(old, MIB as u64)?;
    assert!(d.file.reads.borrow().is_empty());
    let at = d.file.zones.borrow()[1].start_sector * SECTOR + new.end;
    d.file.fail_read.set(Some(at));
    assert!(d.refill(new, MIB as u64).is_err());
    let cache = d.read_cache().unwrap();
    assert!(!cache.verified()?);
    assert!(!cache.hit(2, (2 * CHUNK) as u64, &mut [0; 8], 0)?);
    d.file.reports.set(0);
    let mut buf = [0; 8];
    d.read_mapped(1, (2 * CHUNK) as u64, &mut buf, 0)?;
    assert_eq!(buf, [0x55; 8]);
    assert_eq!(d.file.reports.get(), 1);
    Ok(())
}

fn warm() -> Result<LinuxZbd> {
    let mut dev = recovered(2, MIB)?;
    for off in [0, 512] {
        dev.read_mapped(1, off, &mut [0; 512], 4096)?;
    }
    Ok(dev)
}

#[test]
fn failed_probes_and_barriers_disable_even_complete_hits() -> Result<()> {
    for action in [
        "bulk", "probe", "sync", "geometry", "readonly", "offline", "rollback",
    ] {
        let mut dev = warm()?;
        let cache = dev.read_cache().unwrap();
        assert!(cache.hit(1, 1024, &mut [0; 512], 0)?);
        match action {
            "bulk" => {
                dev.file.fail_report.set(true);
                assert!(dev.zone_write_pointers().is_err());
            }
            "probe" => {
                dev.file.fail_report.set(true);
                assert!(dev.read(1, 0, &mut []).is_err());
            }
            "sync" => {
                dev.file.fail_sync.set(true);
                assert!(dev.sync_all().is_err());
            }
            _ => {
                let old = dev.file.zones.borrow()[1];
                {
                    let mut zones = dev.file.zones.borrow_mut();
                    let z = &mut zones[1];
                    match action {
                        "geometry" => z.len_sectors += 8,
                        "readonly" => z.condition = 13,
                        "offline" => z.condition = 15,
                        _ => {
                            z.condition = 4;
                            z.wp_sector = z.start_sector + 8;
                        }
                    }
                }
                assert!(dev.zone_write_pointers().is_err(), "{action}");
                dev.file.zones.borrow_mut()[1] = old;
            }
        }
        assert!(!cache.hit(1, 1024, &mut [0; 512], 0)?, "{action}");
        dev.file.reports.set(0);
        dev.read_mapped(1, 1024, &mut [0; 512], 0)?;
        assert_eq!(dev.file.reports.get(), 1, "stale hit after {action}");
    }
    Ok(())
}

#[test]
fn demand_and_speculative_errors_invalidate_all_streams() -> Result<()> {
    for speculative in [false, true] {
        let mut d = warm()?;
        let cache = d.read_cache().unwrap();
        let start = d.file.zones.borrow()[2].start_sector * SECTOR;
        d.read_mapped(2, 0, &mut [0; 512], 4096)?;
        d.file
            .fail_read
            .set(Some(start + if speculative { 1024 } else { 512 }));
        let mut data = [0; 512];
        let result = d.read_mapped(2, 512, &mut data, 4096);
        if speculative {
            result?;
            assert_eq!(data, [2; 512]);
        } else {
            assert!(result.is_err());
        }
        assert!(!cache.hit(1, 1024, &mut data, 0)?);
        assert!(!cache.hit(2, 1024, &mut data, 0)?);
        d.file.reports.set(0);
        d.read_mapped(1, 1024, &mut data, 0)?;
        assert_eq!(d.file.reports.get(), 1);
    }
    Ok(())
}

#[test]
fn reopen_and_recovery_must_agree_before_trusting_heads() -> Result<()> {
    let mut d = LinuxZbd::from_claim(medium(2, MIB)?, true)?;
    {
        let mut zones = d.file.zones.borrow_mut();
        let z = &mut zones[1];
        z.condition = 4;
        z.wp_sector = z.start_sector + 8;
    }
    assert!(d.recover_write_pointers().is_err());
    let mut d = LinuxZbd::from_claim(d.file, true)?;
    assert_eq!(d.recover_write_pointers()?[1], ALIGN);
    d.file.reports.set(0);
    d.read_mapped(1, 4095, &mut [0], 1024)?;
    assert_eq!(d.file.reports.get(), 0);
    for at in [4096, u64::MAX] {
        assert!(d.read_mapped(1, at, &mut [0], 0).is_err());
    }
    assert!(d.read_mapped(9, 0, &mut [0], 0).is_err());
    Ok(())
}

#[test]
fn confirmed_mutations_preserve_fast_reads_without_leaking_reset_data() -> Result<()> {
    let mut d = LinuxZbd::from_claim(medium(2, MIB)?, true)?;
    d.recover_write_pointers()?;
    let cache = d.read_cache().unwrap();
    for marker in [0x41, 0x51] {
        d.append_to(1, &[marker; 4096])?;
        assert!(d.file.reports.get() >= 3);
        d.file.reports.set(0);
        let mut buf = [0; 512];
        for off in [0, 512, 1024] {
            d.read_mapped(1, off, &mut buf, 3072)?;
            assert_eq!(buf, [marker; 512]);
        }
        assert_eq!(d.file.reports.get(), 0);
        assert!(cache.hit(1, 1024, &mut buf, 0)?);
        assert_eq!(buf, [marker; 512]);
        d.finish_zone(1)?;
        assert!(!cache.hit(1, 1024, &mut buf, 0)?);
        d.file.reports.set(0);
        for off in [0, 512] {
            d.read_mapped(1, off, &mut buf, 3072)?;
        }
        assert!(cache.hit(1, 1024, &mut buf, 0)?);
        assert_eq!(d.file.reports.get(), 0);
        d.reset_zone(1)?;
        assert!(!cache.hit(1, 1024, &mut buf, 0)?);
        assert_eq!(d.zone_write_pointers()?[1], 0);
        // An explicit probe always consults the medium.
        d.read(1, 0, &mut [])?;
    }
    assert!(d.read_mapped(1, 1024, &mut [0; 512], 0).is_err());
    Ok(())
}

#[test]
fn ambiguous_operations_fall_back_and_reopen_at_actual_tail() -> Result<()> {
    for action in ["append", "sync", "finish", "reset", "precheck"] {
        let mut d = warm()?;
        d.reset_zone(2)?;
        d.append_to(2, &[8; 4096])?;
        if action == "append" {
            d.file.fail_write.set(true);
        } else if action == "precheck" {
            d.file.fail_report.set(true);
        } else {
            d.file.fail_sync.set(true);
        }
        match action {
            "reset" => assert!(d.reset_zone(2).is_err()),
            "finish" => assert!(d.finish_zone(2).is_err()),
            _ => assert!(d.append_to(2, &[7; 4096]).is_err()),
        }
        d.file.reports.set(0);
        d.read_mapped(1, 0, &mut [0], 0)?;
        d.read_mapped(1, 1, &mut [0], 16)?;
        d.read_mapped(1, 2, &mut [0], 0)?;
        assert_eq!(d.file.reports.get(), 3, "{action}");
        let actual = d.zone_write_pointers()?[2];
        assert_eq!(
            actual,
            match action {
                "reset" => 0,
                "finish" => MIB as u64,
                "append" => 4608,
                "precheck" => 4096,
                _ => 8192,
            }
        );
        let mut reopened = LinuxZbd::from_claim(d.file, true)?;
        assert_eq!(reopened.recover_write_pointers()?[2], actual);
        if action == "append" {
            assert!(reopened.append_to(2, &[1]).is_err());
        }
    }
    Ok(())
}

#[test]
fn only_published_runs_supply_bytes_across_zones_and_new_views() -> Result<()> {
    use crate::meta::{DATABASE_FILE, ROOT_INODE, Store, Timestamp};
    let temp = tempfile::tempdir()?;
    let mut d = LinuxZbd::from_claim(medium(3, MIB)?, true)?;
    let store = Store::create_v1(
        &temp.path().join(DATABASE_FILE),
        d.identity(),
        0,
        0,
        Timestamp::now(),
    )?;
    d.recover_write_pointers()?;
    let inode = store.create_file("mapped")?;
    let mut expected = vec![0; 5 * 4096];
    for (i, z) in [(0, 1), (1, 1), (2, 2), (4, 2)] {
        let bytes = [i as u8 + 10; 4096];
        expected[i * 4096..(i + 1) * 4096].copy_from_slice(&bytes);
        store.write(inode, i as u64 * ALIGN, &bytes)?;
        let p = store.pending(4096)?.unwrap();
        let at = d.append_to(z, &p.data)?;
        assert!(store.commit_flush(&p, z, at)?.0);
    }
    // Crash window: durable bytes beyond the last published extent.
    d.append_to(2, &[0xee; 4096])?;
    d.finish_zone(2)?;
    let start2 = d.file.zones.borrow()[2].start_sector * SECTOR;
    d.file.reports.set(0);
    let cache = d.read_cache().unwrap();
    let mut read = |at, len| {
        store.read_mapped(inode, at, len, |z, off, buf, ahead| {
            if cache.hit(z, off, buf, ahead)? {
                return Ok(());
            }
            d.read_mapped(z, off, buf, ahead)
        })
    };
    assert_eq!(read(0, 512)?, expected[..512]);
    assert_eq!(read(512, 512)?, expected[512..1024]);
    // Warm a second suffix ending immediately before the unreferenced bytes.
    assert_eq!(read(4 * ALIGN, 512)?, expected[16384..16896]);
    assert_eq!(read(4 * ALIGN + 512, 512)?, expected[16896..17408]);
    assert_eq!(read(3, 6 * 4096)?, expected[3..]);
    store.write(inode, 1025, b"new")?;
    expected[1025..1028].copy_from_slice(b"new");
    store.truncate(inode, 2 * ALIGN + 7)?;
    expected.truncate(8199);
    assert_eq!(read(1019, 5 * 4096)?, expected[1019..]);
    assert!(read(8199, 1)?.is_empty());
    store.remove_entry(ROOT_INODE, b"mapped", false)?;
    assert_eq!(read(0, 2)?, expected[..2]);
    store.reap_orphan(inode, false)?;
    assert!(read(0, 1)?.is_empty());
    store.reap_orphan(inode, true)?;
    assert!(read(0, 1).is_err());
    assert_eq!(d.file.reports.get(), 0);
    for &(at, n) in d.file.reads.borrow().iter() {
        let base = if at < start2 {
            d.file.zones.borrow()[1].start_sector * SECTOR
        } else {
            start2
        };
        assert!(at + n as u64 <= base + 2 * ALIGN);
    }
    Ok(())
}

#[test]
fn live_checks_stay_live_and_rollback_cannot_hit_a_warm_window() -> Result<()> {
    let mut d = warm()?;
    d.file.reports.set(0);
    d.read(1, 0, &mut [0; 512])?;
    d.read_mapped(1, MIB as u64, &mut [], 0)?;
    d.read(0, 0, &mut [0; 16])?;
    assert_eq!(d.file.reports.get(), 3);
    let mut zones = d.file.zones.borrow_mut();
    zones[1].condition = EMPTY;
    zones[1].wp_sector = zones[1].start_sector;
    drop(zones);
    assert!(d.read(1, 4096, &mut []).is_err());
    assert!(d.read_mapped(1, 1024, &mut [0; 512], 0).is_err());
    assert_eq!(d.file.reports.get(), 5);
    let reopened = LinuxZbd::from_claim(d.file, true)?;
    assert!(reopened.read(1, 4096, &mut []).is_err());
    Ok(())
}

#[test]
fn crc_verified_cache_hits_do_not_hide_corruption_from_a_live_scrub() -> Result<()> {
    use crate::meta::{DATABASE_FILE, Store, Timestamp};
    let tmp = tempfile::tempdir()?;
    let mut d = LinuxZbd::from_claim(medium(3, 2 * MIB)?, true)?;
    d.recover_write_pointers()?;
    let s = Store::create(
        &tmp.path().join(DATABASE_FILE),
        d.identity(),
        0,
        0,
        Timestamp::now(),
        true,
    )?;
    let i = s.create_file("warm")?;
    let data = vec![27; MIB];
    s.write(i, 0, &data)?;
    let batch = s.pending_batch(MIB, i..=i)?;
    let at = d.append_to(1, &data)?;
    s.commit_batch(&batch, 1, at)?;
    d.file.reports.set(0);
    for off in [0, CHUNK] {
        let bytes = s.read_mapped(i, off as u64, CHUNK, |z, p, b, a| d.read_mapped(z, p, b, a))?;
        assert_eq!(bytes, &data[off..off + CHUNK]);
    }
    let pos = 2 * CHUNK;
    d.file.records.borrow_mut()[0].1[pos] ^= 1;
    let cache = d.read_cache().unwrap();
    let hit = s.read_mapped(i, pos as u64, CHUNK, |z, p, b, a| {
        assert!(cache.hit(z, p, b, a)?);
        Ok(())
    })?;
    assert_eq!(hit, &data[pos..pos + CHUNK]);
    assert_eq!(d.file.reports.get(), 0);
    let mut cursor = s.scrub_cursor()?;
    let found = s
        .scrub_next(&mut cursor, &|z, p, b| d.read(z, p, b))?
        .unwrap();
    assert!(found.damage.is_some());
    assert!(d.file.reports.get() > 0);
    Ok(())
}
