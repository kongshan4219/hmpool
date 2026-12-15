use super::tests::test_identity;
use super::*;
use crate::error::storage_error;
use tempfile::{TempDir, tempdir};

fn fresh() -> Result<(TempDir, Store)> {
    let d = tempdir()?;
    File::create_new(d.path().join(METADATA_LOCK_FILE))?;
    let s = Store::create_v1(
        &d.path().join(DATABASE_FILE),
        &test_identity(),
        0,
        0,
        Timestamp::now(),
    )?;
    Ok((d, s))
}

fn flush_at(s: &Store, zone: u32, offset: u64) -> Result<()> {
    assert!(
        s.commit_flush(&s.pending(usize::MAX)?.unwrap(), zone, offset)?
            .0
    );
    Ok(())
}

#[test]
fn warm_admission_accounts_for_staged_splits_without_rescanning() -> Result<()> {
    let (d, s) = fresh()?;
    let a = s.create_file("a")?;
    s.write(a, 0, &vec![1; 8192])?;
    assert_eq!(s.space_usage(None, None)?.reserved_bytes, 8192);
    let scans = reservation::FULL_SCANS.get();
    for i in 1..=8 {
        let offset = i * 2;
        let expected = s.space_usage(Some((a, offset, 1)), None)?;
        s.write(a, offset, b"x")?;
        assert_eq!(expected, s.space_usage(None, None)?);
        assert_eq!(expected.staged_bytes, 8192);
        assert_eq!(expected.reserved_bytes, (2 * i + 2) * ALIGN);
    }
    s.truncate(a, 5)?;
    assert_eq!(
        s.space_usage(None, None)?,
        SpaceUsage {
            staged_bytes: 5,
            reserved_bytes: 4 * ALIGN
        }
    );
    flush_at(&s, 1, 0)?;
    assert_eq!(
        s.space_usage(None, None)?,
        SpaceUsage {
            staged_bytes: 3,
            reserved_bytes: 3 * ALIGN
        }
    );
    assert_eq!(reservation::FULL_SCANS.get(), scans);
    drop(s);
    let s = Store::open_existing_v1(&d.path().join(DATABASE_FILE))?;
    assert_eq!(
        s.space_usage(None, None)?,
        SpaceUsage {
            staged_bytes: 3,
            reserved_bytes: 3 * ALIGN
        }
    );
    Ok(())
}

#[test]
fn m4_gc_publishes_only_surviving_slices_as_one_round() -> Result<()> {
    let (d, s) = fresh()?;
    let a = s.create_file("a")?;
    let b = s.create_file("b")?;
    s.write(a, 0, b"0123456789")?;
    flush_at(&s, 1, ALIGN)?;
    s.write(b, 0, b"abcdefghij")?;
    flush_at(&s, 1, 2 * ALIGN)?;
    assert_eq!(s.gc_state()?, None); // Older v1 databases have no journal key.
    let copying = GcState {
        victim: 1,
        target: 2,
        published: false,
    };
    let published = GcState {
        published: true,
        ..copying
    };
    let live = s.begin_gc(1, 2)?;
    assert_eq!(s.zone_live(1)?, live);
    assert_eq!(live.len(), 2);
    let copies = [(live[0], 0), (live[1], 10)]; // One 4K append, two byte extents.
    s.write(a, 3, b"XY")?; // left and right survivor, same old generation
    s.truncate(b, 6)?;
    let attr = s.stat(a)?;
    let pending = s.pending(32)?.unwrap();
    assert!(s.commit_flush(&pending, 1, 3 * ALIGN).is_err());
    assert!(s.commit_flush(&pending, 2, 0).is_err());
    let before = s.inspect()?;
    assert!(s.finish_gc(1, 2, &copies[..1]).is_err());
    let mut stale = copies;
    stale[1].0.generation += 1;
    assert!(s.finish_gc(1, 2, &stale).is_err());
    let mut wrong_owner = copies;
    wrong_owner[1].0.inode = a;
    assert!(s.finish_gc(1, 2, &wrong_owner).is_err());
    let mut wrong_offset = copies;
    wrong_offset[1].0.logical_offset += 1;
    assert!(s.finish_gc(1, 2, &wrong_offset).is_err());
    assert!(s.finish_gc(1, 2, &[(live[0], 0), (live[1], 9)]).is_err());
    assert_eq!(s.inspect()?, before);
    assert_eq!(s.gc_state()?, Some(copying));
    assert_eq!(copying.reset_zone(), 2);
    drop(s);
    let path = d.path().join(DATABASE_FILE);
    let s = Store::open_existing_v1(&path)?;
    assert_eq!(s.gc_state()?, Some(copying));
    assert!(s.zone_live(copying.reset_zone())?.is_empty());
    s.finish_gc(1, 2, &copies)?;
    drop(s);
    let s = Store::open_existing_v1(&path)?;
    assert_eq!(s.gc_state()?, Some(published));
    assert_eq!(published.reset_zone(), 1);
    assert!(s.zone_live(published.reset_zone())?.is_empty());
    assert_eq!(s.stat(a)?, attr);
    let migrated = s.zone_live(2)?;
    assert_eq!(
        migrated
            .iter()
            .map(|e| (e.physical, e.length, e.generation))
            .collect::<Vec<_>>(),
        vec![
            (0, 3, live[0].generation),
            (5, 5, live[0].generation),
            (10, 6, live[1].generation)
        ]
    );
    let read_target = |zone, pos, buf: &mut [u8]| {
        assert_eq!(zone, 2);
        let pos = pos as usize;
        buf.copy_from_slice(&b"0123456789abcdefghij"[pos..pos + buf.len()]);
        Ok(())
    };
    assert_eq!(s.read(a, 0, 20, read_target)?, b"012XY56789");
    assert_eq!(s.read(b, 0, 20, read_target)?, b"abcdef");
    assert_eq!(s.zone_valid_bytes()?, BTreeMap::from([(2, 14)]));
    assert!(s.clear_gc(copying).is_err());
    s.clear_gc(published)?; // Caller has reset victim and re-reported its empty WP.
    assert_eq!(s.gc_state()?, None);
    Ok(())
}

#[test]
fn m4_gc_cannot_select_reserved_zones_or_nonempty_target_and_can_abort_copying() -> Result<()> {
    let (_d, s) = fresh()?;
    let a = s.create_file("a")?;
    s.write(a, 0, b"source")?;
    flush_at(&s, 1, 0)?;
    for (v, t) in [(0, 1), (1, 0), (1, 4), (9, 2), (1, 1), (2, 1)] {
        assert!(s.begin_gc(v, t).is_err());
        assert_eq!(s.gc_state()?, None);
    }
    s.begin_gc(1, 2)?;
    assert!(s.begin_gc(2, 3).is_err());
    let state = s.gc_state()?.unwrap();
    assert!(s.finish_gc(1, 3, &[]).is_err());
    s.clear_gc(state)?; // reset unreferenced target while keeping the original mappings
    assert_eq!(s.gc_state()?, None);
    assert_eq!(s.zone_live(1)?.len(), 1);
    Ok(())
}

#[test]
fn m4_gc_preflight_rejects_invalid_journal_without_writes() -> Result<()> {
    let (d, s) = fresh()?;
    let a = s.create_file("a")?;
    s.write(a, 0, b"referenced")?;
    flush_at(&s, 1, 0)?;
    drop(s);
    let path = d.path().join(DATABASE_FILE);
    // [phase, victim LE32, target LE32]; states requiring a reset of live Zone 1 are corrupt.
    for raw in [
        vec![],
        vec![1; 10],
        vec![5, 1, 0, 0, 0, 2, 0, 0, 0],
        vec![1, 0, 0, 0, 0, 2, 0, 0, 0],
        vec![2, 1, 0, 0, 0, 4, 0, 0, 0],
        vec![1, 2, 0, 0, 0, 2, 0, 0, 0],
        vec![1, 2, 0, 0, 0, 1, 0, 0, 0],
        vec![2, 1, 0, 0, 0, 2, 0, 0, 0],
    ] {
        let db = Database::open(&path)?;
        let tx = db.begin_write()?;
        tx.open_table(SUPERBLOCK)?.insert("gc", raw.as_slice())?;
        tx.commit()?;
        drop(db);
        let before = std::fs::read(&path)?;
        let err =
            probe_metadata_dir(d.path()).expect_err("invalid GC journal passed read-only probe");
        assert_eq!(
            storage_error(&err),
            Some(StorageError::CorruptMetadata),
            "{err:#}"
        );
        assert_eq!(std::fs::read(&path)?, before);
    }
    Ok(())
}

fn reject_corrupt_gc(corrupt: impl FnOnce(&mut Mappings<'_>, u64) -> Result<()>) -> Result<()> {
    let (d, s) = fresh()?;
    let inode = s.create_file("live")?;
    s.write(inode, 0, b"live")?;
    flush_at(&s, 1, ALIGN)?;
    s.write(inode, 5, b"x")?; // Leave a one-byte hole at offset 4.
    flush_at(&s, 3, 0)?;
    s.begin_gc(1, 2)?;
    let tx = s.begin_write()?;
    corrupt(&mut Mappings::open(&tx, false)?, inode)?;
    tx.commit()?;

    let error = s.gc_state().expect_err("authorized an unsafe RESET");
    assert_eq!(storage_error(&error), Some(StorageError::CorruptMetadata));
    drop(s);
    let error = probe_metadata_dir(d.path()).expect_err("accepted a corrupt GC round");
    assert_eq!(storage_error(&error), Some(StorageError::CorruptMetadata));
    Ok(())
}

#[test]
fn gc_recovery_rejects_forward_only_references_on_either_side() -> Result<()> {
    for zone in [1, 2] {
        reject_corrupt_gc(|maps, inode| {
            // All reverse entries and their byte counts still match a live extent.
            maps.extents.insert((inode, 4), (1, 1, Some((zone, 0))))?;
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn gc_recovery_rejects_missing_or_mismatched_forward_extent() -> Result<()> {
    reject_corrupt_gc(|maps, inode| {
        maps.extents.remove((inode, 0))?;
        Ok(())
    })?;
    reject_corrupt_gc(|maps, inode| {
        maps.extents.insert((inode, 0), (3, 1, Some((1, ALIGN))))?;
        Ok(())
    })
}

#[test]
fn gc_recovery_rejects_a_redirect_from_another_zone_with_equal_index_counts() -> Result<()> {
    reject_corrupt_gc(|maps, inode| {
        // Both GC zones' reverse indexes stay intact. Redirect only the slice in Zone 3.
        let key = (inode, 5);
        let (len, generation, location) = maps.extents.get(key)?.unwrap().value();
        assert_eq!(location, Some((3, 0)));
        maps.extents.insert(key, (len, generation, Some((2, 0))))?;
        Ok(())
    })
}

#[test]
fn gc_recovery_rejects_an_extra_reverse_entry_for_an_already_mapped_extent() -> Result<()> {
    reject_corrupt_gc(|maps, inode| {
        // The correct entry in Zone 1 still matches. A forward lookup alone misses this one.
        maps.reverse.insert((3, ALIGN), (inode, 0, 4))?;
        maps.valid.insert(3, 5)?;
        Ok(())
    })
}

#[test]
fn gc_recovery_rejects_wrong_live_byte_count_below_the_physical_tail() -> Result<()> {
    reject_corrupt_gc(|maps, _| {
        maps.valid.insert(1, 3)?;
        Ok(())
    })
}

#[test]
fn m4_staged_reservations_charge_separate_appends_and_only_credit_publishable_prefixes()
-> Result<()> {
    let (_d, s) = fresh()?;
    let a = s.create_file("a")?;
    let b = s.create_file("b")?;
    s.write(b, 1, b"x")?;
    s.write(a, 0, &vec![3; ALIGN as usize + 1])?;
    let p = s.pending(ALIGN as usize)?.unwrap();
    let expected = SpaceUsage {
        staged_bytes: ALIGN + 2,
        reserved_bytes: 2 * ALIGN,
    };
    assert_eq!(s.space_usage(None, Some(&p))?, expected);
    // Even a write beyond the frozen prefix changes the generation of the retained prefix.
    let projected = s.space_usage(Some((a, ALIGN, 1)), Some(&p))?;
    assert_eq!(
        projected,
        SpaceUsage {
            staged_bytes: 2 * ALIGN + 2,
            reserved_bytes: 3 * ALIGN
        }
    );
    assert_eq!(s.space_usage(Some((b, 1, 1)), Some(&p))?, expected);
    assert_eq!(s.space_usage(Some((a, 1, 0)), Some(&p))?, expected);
    assert_eq!(s.space_usage(None, Some(&p))?, expected); // projection never commits
    s.write(a, ALIGN, b"!")?;
    assert_eq!(s.space_usage(None, Some(&p))?, projected);
    // One byte of a 4K record: still overlaps in cache, no disk credit.
    let small = s.pending(1)?.unwrap();
    assert_eq!(
        s.space_usage(None, Some(&small))?,
        SpaceUsage {
            staged_bytes: ALIGN + 2,
            reserved_bytes: 3 * ALIGN
        }
    );
    let middle = s.space_usage(Some((a, 3, 1)), Some(&small))?;
    assert_eq!(
        middle,
        SpaceUsage {
            reserved_bytes: 5 * ALIGN,
            staged_bytes: ALIGN + 3
        }
    );
    s.write(a, 3, b"y")?;
    assert_eq!(s.space_usage(None, Some(&small))?, middle);
    Ok(())
}
