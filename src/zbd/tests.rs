use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Result;
use uuid::Uuid;

use super::{
    ALIGN, CrashZoneDevice, DEVICE_LOCK_FILE, DeviceGateStage, FileZbd, GEOMETRY_FILE,
    IDENTITY_HEADER_LEN, OnDiskIdentity, ZoneDevice, ZoneGeometry, report, zone_path,
};
use crate::error::{StorageError, storage_error};

const BLOCK: u64 = ALIGN;

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("smr-zbd-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn create_v1_device(dir: &Path, zones: u32, capacity: u64) -> Result<FileZbd> {
    let geom = ZoneGeometry::new_v1(zones, capacity)?;
    let uuid = Uuid::new_v4();
    let id = OnDiskIdentity::new_v1(uuid, geom, 1_700_000_000, format!("sim-zbd:{uuid}"))?;
    File::create_new(dir.join(DEVICE_LOCK_FILE))?.sync_all()?;
    FileZbd::create_with_identity(dir, id)
}

#[test]
fn packs_records_in_data_zones_and_preserves_sealed_identity_zone() -> Result<()> {
    let dir = TestDir::new()?;
    // 3 total zones: zone 0 = identity zone, zones 1..=2 = data zones.
    let mut dev = create_v1_device(&dir.0, 3, 3 * BLOCK)?;
    assert_eq!(dev.identity_zone(), 0);
    assert_eq!(dev.first_data_zone(), 1);
    assert_eq!(dev.capacity(), 3 * BLOCK);
    assert_eq!(dev.total_data_capacity(), 2 * 3 * BLOCK);
    assert_eq!(dev.remaining(), 3 * BLOCK);

    assert_eq!(dev.append(b"abc")?, (1, 0));
    assert_eq!(dev.remaining(), 2 * BLOCK);
    let record = vec![7; BLOCK as usize + 1];
    assert_eq!(dev.append(&record)?, (1, BLOCK));
    assert_eq!(dev.remaining(), 3 * BLOCK);
    drop(dev);

    let mut dev = FileZbd::open(&dir.0)?;
    assert_eq!(dev.zone_write_pointers()?[0], IDENTITY_HEADER_LEN as u64);
    let mut image = vec![0xff; (3 * BLOCK) as usize];
    dev.read(1, 0, &mut image)?;
    let mut expected = vec![0; image.len()];
    expected[..3].copy_from_slice(b"abc");
    expected[BLOCK as usize..BLOCK as usize + record.len()].copy_from_slice(&record);
    assert_eq!(image, expected);
    assert_eq!(dev.append(&expected)?, (2, 0));
    assert_eq!(dev.remaining(), 0);
    assert!(dev.append(b"x").is_err());
    drop(dev);
    assert_eq!(FileZbd::open(&dir.0)?.remaining(), 0);
    Ok(())
}

#[test]
fn skips_short_tail_only_when_a_later_data_zone_can_hold_the_record() -> Result<()> {
    let dir = TestDir::new()?;
    let mut dev = create_v1_device(&dir.0, 3, 3 * BLOCK)?;
    let record = vec![0x5a; 2 * BLOCK as usize];
    assert_eq!(dev.append(&record)?, (1, 0));
    assert_eq!(dev.remaining(), BLOCK);
    assert!(dev.append(&vec![0; (3 * BLOCK + 1) as usize]).is_err());
    assert!(dev.append(&[]).is_err());
    assert_eq!(dev.append(&record)?, (2, 0));
    drop(dev);

    let mut dev = FileZbd::open(&dir.0)?;
    assert_eq!(dev.remaining(), BLOCK);
    assert!(dev.append(&record).is_err());
    assert_eq!(dev.append(b"last")?, (2, 2 * BLOCK));
    assert_eq!(dev.remaining(), 0);
    Ok(())
}

#[test]
fn aligned_uncommitted_tail_is_consumed_after_restart() -> Result<()> {
    let dir = TestDir::new()?;
    let mut dev = create_v1_device(&dir.0, 2, 3 * BLOCK)?;
    dev.append(b"committed")?;
    drop(dev);

    let file = File::options().write(true).open(zone_path(&dir.0, 1))?;
    file.set_len(2 * BLOCK)?;
    file.sync_data()?;
    drop(file);

    let mut dev = FileZbd::open(&dir.0)?;
    assert_eq!(dev.remaining(), BLOCK);
    assert_eq!(dev.append(b"next")?, (1, 2 * BLOCK));
    Ok(())
}

#[test]
fn simulated_reopen_rejects_a_sector_aligned_partial_record() -> Result<()> {
    let dir = TestDir::new()?;
    drop(create_v1_device(&dir.0, 3, 2 * BLOCK)?);
    File::options()
        .write(true)
        .open(zone_path(&dir.0, 1))?
        .set_len(BLOCK + 512)?;
    for err in [
        FileZbd::open(&dir.0).unwrap_err(),
        FileZbd::open_readonly(&dir.0).unwrap_err(),
    ] {
        assert_eq!(storage_error(&err), Some(StorageError::CorruptMetadata));
    }
    Ok(())
}

#[test]
fn read_checks_zone_write_pointer_and_byte_range() -> Result<()> {
    let dir = TestDir::new()?;
    let mut dev = create_v1_device(&dir.0, 3, 2 * BLOCK)?;
    dev.append(b"hello")?;
    let mut buf = [0; 2];
    dev.read(1, 1, &mut buf)?;
    assert_eq!(&buf, b"el");
    dev.read(1, BLOCK, &mut [])?;
    dev.read(2, 0, &mut [])?;
    assert_eq!(
        storage_error(&dev.read(2, 0, &mut buf).unwrap_err()),
        Some(StorageError::ZoneTailMismatch)
    );
    assert_eq!(
        storage_error(&dev.read(3, 0, &mut []).unwrap_err()),
        Some(StorageError::ZoneTailMismatch)
    );
    assert_eq!(
        storage_error(&dev.read(1, BLOCK - 1, &mut buf).unwrap_err()),
        Some(StorageError::ZoneTailMismatch)
    );
    assert_eq!(
        storage_error(&dev.read(1, BLOCK + 1, &mut []).unwrap_err()),
        Some(StorageError::ZoneTailMismatch)
    );
    assert!(dev.read(1, u64::MAX, &mut buf).is_err());
    Ok(())
}

#[test]
fn rejects_corrupt_geometry_identity_and_legacy_magic() -> Result<()> {
    let dir = TestDir::new()?;
    create_v1_device(&dir.0, 2, BLOCK)?;
    let geom_path = dir.0.join(GEOMETRY_FILE);
    let geom_bytes = fs::read(&geom_path)?;

    // Legacy SMRZBD01 detected explicitly.
    let mut legacy = [0u8; 32];
    legacy[..8].copy_from_slice(b"SMRZBD01");
    fs::write(&geom_path, legacy)?;
    assert_eq!(
        storage_error(&FileZbd::open(&dir.0).unwrap_err()),
        Some(StorageError::LegacyUnversioned)
    );

    // Unknown format version detected explicitly.
    let mut future = geom_bytes.clone();
    future[8..12].copy_from_slice(&7u32.to_le_bytes());
    fs::write(&geom_path, &future)?;
    assert_eq!(
        storage_error(&FileZbd::open(&dir.0).unwrap_err()),
        Some(StorageError::UnsupportedVersion)
    );

    // Restore valid geometry, then corrupt zone 0 identity header.
    fs::write(&geom_path, &geom_bytes)?;
    let id_path = zone_path(&dir.0, 0);
    let mut id_bytes = fs::read(&id_path)?;
    id_bytes[16] ^= 0xff;
    fs::write(&id_path, &id_bytes)?;
    assert_eq!(
        storage_error(&FileZbd::open(&dir.0).unwrap_err()),
        Some(StorageError::CorruptMetadata)
    );
    Ok(())
}

#[test]
fn crash_device_discards_unsynced_writes_on_export() -> Result<()> {
    let dir = TestDir::new()?;
    let cold = TestDir::new()?;
    let base = create_v1_device(&dir.0, 2, 3 * BLOCK)?;
    let (mut crash_dev, ctrl) = CrashZoneDevice::from_file_zbd(&base)?;
    drop(base);

    assert_eq!(crash_dev.append(b"durable-first")?, (1, 0));
    assert_eq!(ctrl.durable_write_pointers()[1], BLOCK);

    // Next append fails after writing volatile buffer, preserving durable WP at BLOCK.
    ctrl.inject_next_append_error(None);
    assert_eq!(
        storage_error(&crash_dev.append(b"lost-on-power-loss").unwrap_err()),
        Some(StorageError::IoError)
    );
    assert_eq!(ctrl.volatile_write_pointers()[1], 2 * BLOCK);
    assert_eq!(ctrl.durable_write_pointers()[1], BLOCK);

    ctrl.export_durable_to_dir(&cold.0)?;
    let reopened = FileZbd::open(&cold.0)?;
    assert_eq!(reopened.zone_write_pointers()?[1], BLOCK);
    let mut out = [0u8; 13];
    reopened.read(1, 0, &mut out)?;
    assert_eq!(&out, b"durable-first");
    Ok(())
}

// Build a layout the legacy forward-only allocator could not produce. Both backends must
// agree on the physical tails, independently of the order in which the zones were touched.
fn create_reset_layout(dev: &mut dyn ZoneDevice) -> Result<()> {
    let identity = dev.identity().encode()?;
    assert_eq!(dev.append(b"old")?, (1, 0));
    assert_eq!(dev.append_to(3, b"keep")?, 0);
    assert_eq!(dev.append_to(2, b"middle")?, 0);
    assert_eq!(dev.append_to(3, b"tail")?, BLOCK);

    let before = dev.zone_write_pointers()?;
    for bad in [dev.identity_zone(), dev.zone_count(), u32::MAX] {
        assert!(dev.append_to(bad, b"bad").is_err());
        assert!(dev.reset_zone(bad).is_err());
    }
    assert!(dev.append_to(1, &[]).is_err());
    assert!(dev.append_to(3, &vec![0; BLOCK as usize + 1]).is_err());
    assert_eq!(dev.zone_write_pointers()?, before);
    dev.reset_zone(1)?;
    dev.reset_zone(1)?;
    assert_eq!(dev.zone_write_pointers()?, [BLOCK, 0, BLOCK, 2 * BLOCK]);
    assert!(dev.read(1, 0, &mut [0]).is_err());
    let mut actual = [0; IDENTITY_HEADER_LEN];
    dev.read(0, 0, &mut actual)?;
    assert_eq!(actual, identity);
    Ok(())
}

fn resume_reset_layout(dev: &mut dyn ZoneDevice) -> Result<()> {
    assert_eq!(dev.zone_write_pointers()?, [BLOCK, 0, BLOCK, 2 * BLOCK]);
    let mut tail = [0xff; 5];
    dev.read(3, BLOCK, &mut tail)?;
    assert_eq!(&tail, b"tail\0");
    assert_eq!(dev.append_to(1, b"new")?, 0);
    // Explicit writes to lower zones do not move the legacy cursor backwards.
    assert_eq!(dev.remaining(), BLOCK);
    assert_eq!(dev.total_remaining(), BLOCK);
    assert_eq!(dev.append(b"last")?, (3, 2 * BLOCK));
    assert!(dev.append(b"full").is_err());
    dev.reset_zone(3)?;
    assert_eq!(dev.total_remaining(), 5 * BLOCK);
    assert_eq!(dev.append(b"after-reset")?, (2, BLOCK));
    Ok(())
}

#[test]
fn file_reset_reopens_nonsequential_zones_without_changing_identity() -> Result<()> {
    let dir = TestDir::new()?;
    let mut dev = create_v1_device(&dir.0, 4, 3 * BLOCK)?;
    create_reset_layout(&mut dev)?;
    drop(dev);
    let mut ro = FileZbd::open_readonly(&dir.0)?;
    assert!(ro.reset_zone(3).is_err());
    assert!(ro.append_to(1, b"no").is_err());
    drop(ro);
    resume_reset_layout(&mut FileZbd::open(&dir.0)?)
}

#[test]
fn file_reports_changed_physical_tail_and_refuses_stale_mutations() -> Result<()> {
    let dir = TestDir::new()?;
    let mut dev = create_v1_device(&dir.0, 3, 3 * BLOCK)?;
    dev.append_to(2, b"committed")?;
    let zone = File::options().write(true).open(zone_path(&dir.0, 2))?;
    zone.set_len(2 * BLOCK)?;
    zone.sync_all()?;
    assert_eq!(dev.zone_write_pointers()?, [BLOCK, 0, 2 * BLOCK]);
    for err in [
        dev.append_to(2, b"stale").unwrap_err(),
        dev.reset_zone(2).unwrap_err(),
    ] {
        assert_eq!(storage_error(&err), Some(StorageError::ZoneTailMismatch));
    }
    assert_eq!(zone.metadata()?.len(), 2 * BLOCK);
    drop(dev);
    let mut reopened = FileZbd::open(&dir.0)?;
    assert_eq!(reopened.append_to(2, b"safe")?, 2 * BLOCK);
    Ok(())
}

#[test]
fn crash_reset_reopens_nonsequential_durable_image() -> Result<()> {
    let dir = TestDir::new()?;
    let cold = TestDir::new()?;
    let base = create_v1_device(&dir.0, 4, 3 * BLOCK)?;
    let (mut dev, controller) = CrashZoneDevice::from_file_zbd(&base)?;
    create_reset_layout(&mut dev)?;
    controller.export_durable_to_dir(&cold.0)?;
    resume_reset_layout(&mut dev)?;
    let reopened = FileZbd::open(&cold.0)?;
    let (mut recovered, _) = CrashZoneDevice::from_file_zbd(&reopened)?;
    resume_reset_layout(&mut recovered)
}

#[test]
fn targeted_append_failure_recovers_partial_physical_tail_of_target_only() -> Result<()> {
    let dir = TestDir::new()?;
    let cold = TestDir::new()?;
    let mut base = create_v1_device(&dir.0, 4, 4 * BLOCK)?;
    base.append(b"untouched")?;
    let (mut dev, ctrl) = CrashZoneDevice::from_file_zbd(&base)?;
    dev.append_to(3, b"first")?;
    ctrl.inject_next_append_error(Some(BLOCK as usize));
    let err = dev
        .append_to(3, &vec![0x71; 2 * BLOCK as usize])
        .unwrap_err();
    assert_eq!(storage_error(&err), Some(StorageError::IoError));
    assert_eq!(dev.zone_write_pointers()?, [BLOCK, BLOCK, 0, 3 * BLOCK]);
    ctrl.export_durable_to_dir(&cold.0)?;
    let mut recovered = FileZbd::open(&cold.0)?;
    assert_eq!(
        recovered.zone_write_pointers()?,
        [BLOCK, BLOCK, 0, 2 * BLOCK]
    );
    let mut prefix = vec![0; BLOCK as usize];
    recovered.read(3, BLOCK, &mut prefix)?;
    assert!(prefix.iter().all(|&b| b == 0x71));
    assert_eq!(recovered.append_to(3, b"next")?, 2 * BLOCK);
    Ok(())
}

#[test]
fn reset_failure_recovers_old_or_empty_zone_according_to_sync_stage() -> Result<()> {
    for (stage, live_wp, durable_wp) in [
        (DeviceGateStage::BeforeReset, BLOCK, BLOCK),
        (DeviceGateStage::AfterVolatileResetBeforeSync, 0, BLOCK),
        (DeviceGateStage::AfterResetSync, 0, 0),
    ] {
        let dir = TestDir::new()?;
        let cold = TestDir::new()?;
        let mut base = create_v1_device(&dir.0, 3, BLOCK)?;
        base.append(b"survivor")?;
        base.append(b"victim")?;
        let (mut dev, ctrl) = CrashZoneDevice::from_file_zbd(&base)?;
        ctrl.arm_gate(stage);
        let (result, hit) = std::thread::scope(|scope| {
            let worker = scope.spawn(|| dev.reset_zone(2));
            let hit = ctrl.wait_for_gate_hit(Duration::from_secs(2));
            ctrl.release_gate_with_io_error();
            (worker.join().unwrap(), hit)
        });
        assert_eq!(
            storage_error(&result.unwrap_err()),
            Some(StorageError::IoError)
        );
        let hit = hit?;
        assert_eq!((hit.stage, hit.zone, hit.offset), (stage, 2, BLOCK));
        assert_eq!(dev.zone_write_pointers()?, [BLOCK, BLOCK, live_wp]);
        ctrl.export_durable_to_dir(&cold.0)?;
        let mut recovered = FileZbd::open(&cold.0)?;
        assert_eq!(recovered.zone_write_pointers()?, [BLOCK, BLOCK, durable_wp]);
        let mut survivor = [0; 8];
        recovered.read(1, 0, &mut survivor)?;
        assert_eq!(&survivor, b"survivor");
        if durable_wp != 0 {
            let mut victim = [0; 6];
            recovered.read(2, 0, &mut victim)?;
            assert_eq!(&victim, b"victim");
        }
        recovered.reset_zone(2)?;
        assert_eq!(recovered.append_to(2, b"reuse")?, 0);
    }
    Ok(())
}

#[test]
fn reporting_a_regular_file_returns_a_readable_error() -> Result<()> {
    let dir = TestDir::new()?;
    let path = dir.0.join("ordinary-file");
    File::create_new(&path)?;
    let err = report(&path).unwrap_err().to_string();
    assert!(err.contains("BLKREPORTZONE"));
    #[cfg(not(target_os = "linux"))]
    assert!(err.contains("Linux"));
    Ok(())
}
