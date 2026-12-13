use super::*;
use crate::engine::{Engine, OfflineInspector};
use crate::error::storage_error;
use crate::meta::{DATABASE_FILE, Store};
use crate::zbd::ALIGN;
use std::os::unix::fs::FileExt;

#[test]
fn only_open_or_closed_data_zones_at_their_start_qualify_for_normalization() {
    let zone = ZoneInfo {
        start_sector: 128,
        len_sectors: 64,
        capacity_sectors: 48,
        wp_sector: 128,
        zone_type: 2,
        condition: EMPTY,
    };
    for (condition, eligible) in [
        (EMPTY, false),
        (2, true),
        (3, true),
        (4, true),
        (FULL, false),
    ] {
        let z = ZoneInfo { condition, ..zone };
        assert_eq!(active_at_start(z), eligible, "{z:?}");
        assert!(!active_at_start(ZoneInfo {
            wp_sector: z.start_sector + 1,
            ..z
        }));
    }
}

/// Run the libtest binary with `--ignored partial_wp_gc_reopen` in the diskless M6
/// initramfs after mounting configfs and loading null_blk with nr_devices=0.
#[test]
#[ignore = "requires disposable M6 KVM guest; never use a host device"]
fn partial_wp_gc_reopen() -> Result<()> {
    let cmdline = fs::read_to_string("/proc/cmdline")?;
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    ensure!(cmdline.split_whitespace().any(|s| s == "rdinit=/init"));
    ensure!(cmdline.split_whitespace().any(|s| {
        s.strip_prefix("hmpool_m6=")
            .is_some_and(|id| !id.is_empty() && id != boot.trim())
    }));
    // No device argument or reuse: configure a new memory-backed device in this guest.
    let cfg = Path::new("/sys/kernel/config/nullb/nullb0");
    fs::create_dir(cfg)?;
    for (key, value) in [
        ("memory_backed", "1"),
        ("zoned", "1"),
        ("blocksize", "512"),
        ("size", "6"), // Zone 0 identity, Zone 1 victim, Zone 2 GC workspace.
        ("zone_size", "2"),
        ("zone_capacity", "1"),
        ("zone_nr_conv", "1"),
        ("power", "1"),
    ] {
        fs::write(cfg.join(key), value)?;
    }
    let index: u32 = fs::read_to_string(cfg.join("index"))?.trim().parse()?;
    let path = std::path::PathBuf::from(format!("/dev/nullb{index}"));
    let meta = tempfile::tempdir()?;
    let engine = Engine::create_block_pair(&path, meta.path(), None, Default::default())?;
    let inode = engine.create_file("live")?;
    engine.write(inode, 0, b"published")?;
    engine.flush()?;
    assert_eq!(engine.zone_write_pointers()?[1], ALIGN);
    drop(engine);

    let db = meta.path().join(DATABASE_FILE);
    let store = Store::open_existing_v1(&db)?;
    assert_eq!(store.begin_gc(1, 2)?.len(), 1);
    drop(store); // Crash during the copy: the target has no published references.
    let zones = report(&path)?;
    let file = claim(&path, true)?;
    #[repr(align(4096))]
    struct Sector([u8; SECTOR as usize]);
    for z in &zones[1..=2] {
        assert_eq!(
            file.write_at(&Sector([0xab; SECTOR as usize]).0, z.wp_sector * SECTOR)?,
            SECTOR as usize
        );
    }
    file.sync_all()?;
    drop(file);

    let wp = ALIGN + SECTOR;
    let inspector = OfflineInspector::open_pair(&path, meta.path())?;
    assert_eq!(
        &inspector.inspection()?.zone_write_pointers[1..],
        &[wp, SECTOR]
    );
    assert_eq!(inspector.read_on_disk_only(inode)?, b"published");
    drop(inspector);
    let mut dev = LinuxZbd::open(&path)?;
    assert_eq!(&dev.zone_write_pointers()?[1..], &[wp, SECTOR]);
    let mut last = [0; 3];
    dev.read(1, wp - 3, &mut last)?;
    assert_eq!(last, [0xab; 3]);
    dev.read(1, wp, &mut [])?;
    for err in [
        dev.read(1, wp - 1, &mut last).unwrap_err(),
        dev.read(1, wp + 1, &mut []).unwrap_err(),
    ] {
        assert_eq!(storage_error(&err), Some(StorageError::ZoneTailMismatch));
    }
    assert_eq!((dev.remaining(), dev.total_remaining()), (0, 0));
    for err in [
        dev.append_to(2, b"no").unwrap_err(),
        dev.append(b"no").unwrap_err(),
    ] {
        assert_eq!(storage_error(&err), Some(StorageError::NoSpace));
    }
    assert_eq!(&dev.zone_write_pointers()?[1..=2], &[wp, SECTOR]);
    drop(dev);

    let engine = Engine::open_pair(&path, meta.path())?;
    assert_eq!(&engine.zone_write_pointers()?[1..=2], &[wp, 0]);
    assert_eq!(engine.read(inode, 0, 9)?, b"published");
    drop(engine);
    assert!(Store::open_existing_v1(&db)?.gc_state()?.is_none());
    let mut dev = LinuxZbd::open(&path)?;
    assert_eq!(dev.remaining(), dev.capacity());
    assert_eq!(dev.append(b"reused")?, (2, 0));
    // Read ahead into a physical prefix, then retire it. A hit after RESET
    // would mask the tail mismatch or return bytes from the previous use.
    let mut sector = [0; 512];
    dev.read_mapped(2, 0, &mut sector, 3584)?;
    dev.read_mapped(2, 512, &mut sector, 3072)?;
    dev.reset_zone(2)?;
    let error = dev.read_mapped(2, 1024, &mut sector, 0).unwrap_err();
    assert_eq!(storage_error(&error), Some(StorageError::ZoneTailMismatch));
    dev.append_to(2, &[0x42; 4096])?;
    dev.read_mapped(2, 1024, &mut sector, 0)?;
    assert_eq!(sector, [0x42; 512]);
    // A speculative suffix that exceeds WP cannot fail the valid prefix.
    dev.read_mapped(2, 1536, &mut sector, 4096)?;
    let error = dev.read_mapped(2, 4096, &mut sector, 0).unwrap_err();
    assert_eq!(storage_error(&error), Some(StorageError::ZoneTailMismatch));
    Ok(())
}
