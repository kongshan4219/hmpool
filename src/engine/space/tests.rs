use super::*;
use tempfile::tempdir;

const K: usize = 1024;
const CAP: u64 = 1024 * 1024;
type FinishLog = Arc<Mutex<Vec<(u32, u64)>>>;

#[test]
fn high_water_drains_multiple_batches_to_low_water_before_timer() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let options = EngineOptions {
        cache_limit_bytes: 8 * CAP,
        flush_interval: Duration::from_secs(600),
        ..paused()
    };
    let e = Engine::create_pair(&d, &m, 8, CAP, None, options)?;
    let file = e.create_file("video")?;
    let block = vec![7; CAP as usize];
    for offset in 0..3 {
        e.write(file, offset * CAP, &block)?;
    }
    assert!(!e.control.lock()?.schedule.running());
    e.write(file, 3 * CAP, &block)?;
    assert_eq!(e.flush_append_count(), 0);
    for remaining in [3, 2] {
        assert!(e.control.lock()?.schedule.running());
        assert!(e.storage.flush_one()?);
        assert_eq!(e.staged_summary()?.bytes, remaining * CAP);
    }
    assert!(!e.control.lock()?.schedule.running());
    e.flush()?;
    assert_eq!(e.staged_summary()?.bytes, 0);
    Ok(())
}

#[test]
fn large_group_starts_a_flush_with_a_full_batch_above_low_water() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 6, 16 * CAP, None, paused())?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    let data = vec![1; CAP as usize];
    for i in 0..8 {
        e.write(a, i * CAP, &data)?;
        e.write(b, i * CAP, &data)?;
    }
    for i in [8, 9] {
        assert!(!e.control.lock()?.schedule.running());
        assert!(matches!(
            e.try_block_appends(&[(a, i * CAP, &data), (b, i * CAP, &data)])?,
            AppendGroup::Committed(_)
        ));
    }
    assert!(e.control.lock()?.schedule.running());
    assert_eq!(e.flush_append_count(), 0);
    assert!(e.storage.flush_one()?);
    assert_eq!(e.staged_summary()?.bytes, 16 * CAP);
    assert!(!e.control.lock()?.schedule.running());
    Ok(())
}

#[test]
fn high_water_wakes_worker_without_pressure_or_timer() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let options = EngineOptions {
        cache_limit_bytes: 8 * CAP,
        flush_interval: Duration::from_secs(600),
        ..Default::default()
    };
    let e = Engine::create_pair(&d, &m, 4, 4 * CAP, None, options)?;
    let file = e.create_file("video")?;
    e.write(file, 0, &vec![7; 4 * CAP as usize])?;
    let (state, timeout) = e
        .control
        .condvar
        .wait_timeout_while(e.control.lock()?, Duration::from_secs(60), |s| {
            s.fault.is_none() && (s.flushing || e.flush_append_count() == 0)
        })
        .unwrap();
    state.check_fault()?;
    assert!(!timeout.timed_out());
    drop(state);
    assert_eq!(e.staged_summary()?.bytes, 0);
    Ok(())
}

#[test]
fn large_file_keeps_its_turn_when_a_lower_inode_arrives() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 4, 16 * CAP, None, paused())?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.write(b, 0, &vec![2; 6 * CAP as usize])?;
    assert!(e.storage.flush_one()?);
    e.write(a, 0, &vec![1; CAP as usize])?;
    assert!(e.storage.flush_one()?);
    assert_eq!(e.storage.store.pending(1)?.unwrap().inode, a);
    assert_eq!(e.staged_summary()?.bytes, CAP);
    Ok(())
}

#[test]
fn closed_stream_gets_one_turn_without_skipping_the_normal_queue() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 5, CAP, None, paused())?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    let c = e.create_file("c")?;
    for ino in [a, b, c] {
        e.write(ino, 0, &[0; 8192])?;
    }
    e.control.lock()?.schedule.note_closed(b);
    assert!(e.storage.flush_one()?);
    assert_eq!(e.storage.store.pending(1)?.unwrap().inode, a);
    e.control.lock()?.schedule.note_closed(c);
    assert!(e.storage.flush_one()?);
    assert_eq!(e.storage.store.pending(1)?.unwrap().inode, c);
    Ok(())
}

#[test]
fn large_stream_yields_after_64_mib_even_with_pending_data() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 4, 4 * CAP, None, paused())?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.write(a, 0, &vec![1; BATCH_BYTES])?;
    e.write(b, 0, &[2; 8192])?;
    // Replay a constantly replenished head without writing 64 MiB of fixtures.
    let store = &e.storage.store;
    let mut scheduler = schedule::FlushSchedule::default();
    for _ in 0..16 {
        let batch = scheduler.select(store, BATCH_BYTES)?;
        assert_eq!(batch[0].inode, a);
        scheduler.published(&batch, store)?;
    }
    assert_eq!(scheduler.select(store, BATCH_BYTES)?[0].inode, b);
    Ok(())
}

#[test]
fn admission_stops_at_sufficient_space_but_reports_exact_shortfall() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 6, CAP, None, paused())?;
    let state = e.control.lock()?;
    let space = &state.space;
    assert_eq!(space.direct_up_to(1), CAP);
    assert_eq!(space.direct_up_to(CAP + 1), 2 * CAP);
    assert_eq!(space.direct_up_to(4 * CAP + 1), 4 * CAP);
    assert_eq!(space.direct(), 4 * CAP);
    Ok(())
}

#[test]
fn grouped_appends_only_accept_independent_funded_writes() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let opts = EngineOptions {
        cache_limit_bytes: 2 * ALIGN,
        ..paused()
    };
    let e = Engine::create_pair(&d, &m, 4, CAP, None, opts)?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    let start = e.current_tx_seq()?;
    let writes: [(u64, u64, &[u8]); 2] = [(a, 0, &[1; 4096]), (b, 0, &[2; 4096])];
    assert!(matches!(
        e.try_block_appends(&[writes[0], writes[0]])?,
        AppendGroup::Single
    ));
    assert!(matches!(
        e.try_block_appends(&[writes[0], (b, ALIGN, &[2; 4096])])?,
        AppendGroup::Single
    ));
    assert!(matches!(
        e.try_block_appends(&[writes[0], (b, 0, &[2; 4095])])?,
        AppendGroup::Single
    ));
    assert_eq!(e.current_tx_seq()?, start);
    let AppendGroup::Committed(saved) = e.try_block_appends(&writes)? else {
        panic!("funded appends")
    };
    assert_eq!(saved[0].1, start + 1);
    assert_eq!(saved[1].1, start + 2);
    assert_eq!(saved[1].0.generation, saved[0].0.generation + 1);
    let next = [(a, ALIGN, writes[0].2), (b, ALIGN, writes[1].2)];
    assert!(matches!(e.try_block_appends(&next)?, AppendGroup::Wait));
    assert_eq!(e.staged_summary()?.bytes, 2 * ALIGN);
    e.flush()?;
    assert_eq!(e.flush_append_count(), 1);
    assert!(matches!(e.try_block_appends(&writes)?, AppendGroup::Single));
    assert!(matches!(
        e.try_block_appends(&next)?,
        AppendGroup::Committed(_)
    ));
    drop(e);
    let e = Engine::open_pair(&d, &m)?;
    assert_eq!(e.read(a, 0, 8192)?, [1; 8192]);
    assert_eq!(e.read(b, 0, 8192)?, [2; 8192]);
    Ok(())
}

#[test]
fn group_admission_checks_both_budgets_and_the_transaction_bound() -> Result<()> {
    let full = vec![1; CAP as usize];
    // Vary SSD quota and usable device space independently. One existing
    // block must prevent the two full appends even though either fits.
    for (zones, quota) in [(6, 2 * CAP), (4, 8 * CAP)] {
        let dir = tempdir()?;
        let (d, m) = (dir.path().join("d"), dir.path().join("m"));
        let opts = EngineOptions {
            cache_limit_bytes: quota,
            ..paused()
        };
        let e = Engine::create_pair(&d, &m, zones, CAP, None, opts)?;
        let a = e.create_file("a")?;
        let b = e.create_file("b")?;
        e.write(a, 0, &[7; 4096])?;
        let seq = e.current_tx_seq()?;
        assert!(matches!(
            e.try_block_appends(&[(a, ALIGN, &full), (b, 0, &full)])?,
            AppendGroup::Single
        ));
        assert_eq!(e.current_tx_seq()?, seq);
        assert_eq!(e.staged_summary()?.bytes, ALIGN);
        assert!(matches!(
            e.try_block_appends(&[(a, ALIGN, &full), (b, 0, &full[4096..])])?,
            AppendGroup::Committed(_)
        ));
        assert_eq!(e.staged_summary()?.bytes, 2 * CAP);
    }
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 8, CAP, None, paused())?;
    let mut writes = Vec::new();
    for i in 0..5 {
        writes.push((e.create_file(&format!("f{i}"))?, 0, full.as_slice()));
    }
    let seq = e.current_tx_seq()?;
    assert!(matches!(e.try_block_appends(&writes)?, AppendGroup::Single));
    assert_eq!(e.current_tx_seq()?, seq);
    assert!(matches!(
        e.try_block_appends(&writes[..4])?,
        AppendGroup::Committed(_)
    ));
    assert_eq!(e.staged_summary()?.bytes, 4 * CAP);
    Ok(())
}

#[test]
fn large_appends_share_one_sync_and_recover_before_flush() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 6, CAP, None, paused())?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.write(b, 0, &[7; 4096])?;
    let start = e.current_tx_seq()?;
    drop(e);
    let (e, dev, meta) = Engine::open_crash_pair(&d, &m, paused())?;
    let full = vec![1; CAP as usize];
    let half = vec![2; CAP as usize / 2];
    let before = meta.sync_calls_seen();
    let AppendGroup::Committed(saved) = e.try_block_appends(&[(a, 0, &full), (b, ALIGN, &half)])?
    else {
        panic!("aligned appends should share a commit")
    };
    assert_eq!(meta.sync_calls_seen() - before, 1);
    assert_eq!((saved[0].1, saved[1].1), (start + 1, start + 2));
    assert_eq!(saved[0].0.generation + 1, saved[1].0.generation);
    assert_eq!(e.staged_summary()?.bytes, CAP + CAP / 2 + ALIGN);
    let (cd, cm) = (dir.path().join("cold-d"), dir.path().join("cold-m"));
    dev.export_durable_to_dir(&cd)?;
    meta.export_durable_to_dir(&cm)?;
    let cold = Engine::open_pair_with_options(&cd, &cm, paused())?;
    assert_eq!(cold.current_tx_seq()?, start + 2);
    assert_eq!(cold.read(a, 0, full.len())?, full);
    assert_eq!(cold.read(b, ALIGN, half.len())?, half);
    cold.flush()?;
    cold.close()?;
    let disk = Engine::open_inspector_pair(&cd, &cm)?;
    assert_eq!(disk.read_on_disk_only(a)?, full);
    assert_eq!(disk.read_on_disk_only(b)?, [vec![7; 4096], half].concat());
    Ok(())
}

#[test]
fn grouped_appends_recover_one_durable_root_across_sync_failure() -> Result<()> {
    for stage in [MetaSyncStage::BeforeSync, MetaSyncStage::AfterSync] {
        let dir = tempdir()?;
        let (d, m) = (dir.path().join("d"), dir.path().join("m"));
        let e = Engine::create_pair(&d, &m, 4, CAP, None, paused())?;
        let a = e.create_file("a")?;
        let b = e.create_file("b")?;
        let seq = e.current_tx_seq()?;
        drop(e);
        let (e, dev, meta) = Engine::open_crash_pair(&d, &m, paused())?;
        let e = Arc::new(e);
        meta.arm_sync_gate(stage);
        let worker = e.clone();
        let write = thread::spawn(move || {
            worker.try_block_appends(&[(a, 0, &vec![1; CAP as usize]), (b, 0, &[2; 4096])])
        });
        meta.wait_for_gate_hit(Duration::from_secs(5))?;
        assert!(!write.is_finished());
        let (cd, cm) = (dir.path().join("cold-d"), dir.path().join("cold-m"));
        dev.export_durable_to_dir(&cd)?;
        meta.export_durable_to_dir(&cm)?;
        meta.release_gate_with_io_error();
        assert!(write.join().unwrap().is_err());
        assert!(e.write(a, 0, b"x").is_err());
        let cold = Engine::open_pair_with_options(&cd, &cm, paused())?;
        let saved = stage == MetaSyncStage::AfterSync;
        assert_eq!(cold.current_tx_seq()?, seq + if saved { 2 } else { 0 });
        for (ino, byte, len) in [(a, 1, CAP as usize), (b, 2, 4096)] {
            assert_eq!(
                cold.read(ino, 0, len)?,
                vec![byte; if saved { len } else { 0 }]
            );
        }
    }
    Ok(())
}

/// File-backed media with the active-slot rule enforced at each physical write. `short`
/// models a sector consumed after the last synced record; FileZbd stays strictly aligned.
struct OneActive {
    file: FileZbd,
    short: Option<u32>,
    active_at_start: Option<u32>,
    finished: FinishLog,
}

impl ZoneDevice for OneActive {
    fn identity(&self) -> &OnDiskIdentity {
        self.file.identity()
    }
    fn geometry(&self) -> ZoneGeometry {
        self.file.geometry()
    }
    fn capacity(&self) -> u64 {
        self.file.capacity()
    }
    fn zone_count(&self) -> u32 {
        self.file.zone_count()
    }
    fn first_data_zone(&self) -> u32 {
        self.file.first_data_zone()
    }
    fn identity_zone(&self) -> u32 {
        self.file.identity_zone()
    }
    fn total_data_capacity(&self) -> u64 {
        self.file.total_data_capacity()
    }
    fn remaining(&self) -> u64 {
        self.file.remaining()
    }
    fn total_remaining(&self) -> u64 {
        self.file.total_remaining()
    }
    fn max_active_zones(&self) -> u32 {
        1
    }
    fn zone_write_pointers(&self) -> Result<Vec<u64>> {
        let mut wp = self.file.zone_write_pointers()?;
        if let Some(z) = self.short {
            wp[z as usize] += 512;
        }
        Ok(wp)
    }
    fn recover_write_pointers(&mut self) -> Result<Vec<u64>> {
        if let Some(z) = self.active_at_start {
            ensure!(self.zone_write_pointers()?[z as usize] == 0);
            self.reset_zone(z)?;
        }
        self.zone_write_pointers()
    }
    fn append(&mut self, _: &[u8]) -> Result<(u32, u64)> {
        unreachable!()
    }
    fn append_to(&mut self, z: u32, data: &[u8]) -> Result<u64> {
        let wp = self.zone_write_pointers()?;
        ensure!(
            wp[z as usize].is_multiple_of(ALIGN),
            "append at sector-short WP"
        );
        for other in 1..self.zone_count() {
            ensure!(
                other == z
                    || (Some(other) != self.active_at_start
                        && !(1..self.capacity()).contains(&wp[other as usize])),
                "Zone {other} holds sole active slot during append to {z}"
            );
        }
        self.file.append_to(z, data)
    }
    fn finish_zone(&mut self, z: u32) -> Result<()> {
        let wp = self.zone_write_pointers()?[z as usize];
        self.finished.lock().unwrap().push((z, wp));
        let tail = self.file.zone_write_pointers()?[z as usize];
        self.file
            .append_to(z, &vec![0; (self.capacity() - tail) as usize])?;
        if self.short == Some(z) {
            self.short = None;
        }
        Ok(())
    }
    fn reset_zone(&mut self, z: u32) -> Result<()> {
        if self.active_at_start == Some(z) {
            self.active_at_start = None;
        }
        if self.short == Some(z) {
            self.short = None;
        }
        self.file.reset_zone(z)
    }
    fn read(&self, z: u32, off: u64, data: &mut [u8]) -> Result<()> {
        self.file.read(z, off, data)
    }
    fn sync_all(&mut self) -> Result<()> {
        self.file.sync_all()
    }
    fn close(self: Box<Self>) -> Result<()> {
        Box::new(self.file).close()
    }
}

fn paused() -> EngineOptions {
    EngineOptions {
        pause_background_flush: true,
        flush_interval: Duration::from_millis(5),
        ..Default::default()
    }
}

fn reopen(
    d: &Path,
    m: &Path,
    short: Option<u32>,
    active_at_start: Option<u32>,
) -> Result<(Engine, FinishLog)> {
    let (file, handles) = lock_and_verify_file_pair(d, m, true)?;
    let finished = Arc::new(Mutex::new(vec![]));
    let dev = OneActive {
        file,
        short,
        active_at_start,
        finished: finished.clone(),
    };
    Ok((
        Engine::open_verified(Box::new(dev), handles, paused())?,
        finished,
    ))
}

#[test]
fn zero_wp_workspace_must_release_its_active_slot_before_flush() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 3, CAP, None, paused())?;
    let inode = e.create_file("pending")?;
    e.write(inode, 0, b"accepted")?;
    drop(e);

    // An external OPEN of the reserved workspace consumed the only active slot,
    // but neither wrote a sector nor changed any committed reference.
    let (e, finished) = reopen(&d, &m, None, Some(2))?;
    e.flush()?;
    assert_eq!(e.zone_write_pointers()?[1..], [ALIGN, 0]);
    assert!(finished.lock().unwrap().is_empty());
    drop(e);
    let cold = Engine::open_inspector_pair(&d, &m)?;
    assert_eq!(cold.read_on_disk_only(inode)?, b"accepted");
    Ok(())
}

#[test]
fn single_active_stream_uses_source_tail_before_gc() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    drop(Engine::create_pair(&d, &m, 3, CAP, None, paused())?);
    let (e, finished) = reopen(&d, &m, None, None)?;
    let keep = e.create_file("keep")?;
    let dead = e.create_file("dead")?;
    let fresh = e.create_file("fresh")?;
    e.write(keep, 0, &vec![1; 256 * K])?;
    e.write(dead, 0, &vec![2; 256 * K])?;
    e.flush()?;
    assert_eq!(e.zone_write_pointers()?[1..], [CAP / 2, 0]);
    e.remove_entry(ROOT_INODE, b"dead", false)?;
    e.reap_orphan(dead, true)?;
    e.resume_background_flush();
    let data: Vec<_> = (0..768 * K).map(|n| (n % 251) as u8).collect();
    assert_eq!(e.write_some(fresh, 0, &data, false)?.2, data.len());
    e.flush()?;
    assert!(
        finished.lock().unwrap().is_empty(),
        "stream wasted a writable tail"
    );
    assert_eq!(e.zone_write_pointers()?[1..], [0, CAP]);
    drop(e);
    let cold = Engine::open_inspector_pair(&d, &m)?;
    assert_eq!(cold.read_on_disk_only(keep)?, vec![1; 256 * K]);
    assert_eq!(cold.read_on_disk_only(fresh)?, data);
    Ok(())
}

#[test]
fn atomic_gc_uses_earlier_reservation_before_finishing_partial_victim() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    drop(Engine::create_pair(&d, &m, 3, CAP, None, paused())?);
    let (e, finished) = reopen(&d, &m, None, None)?;
    let dead = e.create_file("dead")?;
    let keep = e.create_file("keep")?;
    let fresh = e.create_file("fresh")?;
    e.write(dead, 0, &vec![1; 256 * K])?;
    e.write(keep, 0, &vec![2; 256 * K])?;
    e.flush()?;
    e.remove_entry(ROOT_INODE, b"dead", false)?;
    e.reap_orphan(dead, true)?;
    e.write(keep, (256 * K) as u64, &vec![2; 128 * K])?;

    // The atomic request cannot first publish a smaller piece. Ask for GC while the
    // worker is still paused so the FINISH decision must account for the pending 128 KiB.
    let data = vec![3; 640 * K];
    assert!(e.admit(fresh, 0, &data, false, false)?.is_none());
    e.flush()?;
    assert_eq!(*finished.lock().unwrap(), [(1, (640 * K) as u64)]);
    e.write(fresh, 0, &data)?;
    e.flush()?;
    drop(e);
    let cold = Engine::open_inspector_pair(&d, &m)?;
    assert_eq!(cold.read_on_disk_only(keep)?, vec![2; 384 * K]);
    assert_eq!(cold.read_on_disk_only(fresh)?, data);
    Ok(())
}

#[test]
fn short_middle_wp_is_not_advertised_even_with_an_empty_append_slot() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 4, CAP, None, paused())?;
    let keep = e.create_file("keep")?;
    e.write(keep, 0, &[7; 4096])?;
    e.flush()?;
    drop(e);
    let (e, finished) = reopen(&d, &m, Some(1), None)?;
    // One ordinary empty zone, one workspace. Almost all of zone 1 is physically
    // empty but not one block of its tail may be offered to an appending writer.
    assert_eq!(e.capacity_stats()?.total_remaining, CAP);
    assert_eq!(e.zone_write_pointers()?[1], ALIGN + 512);
    assert!(finished.lock().unwrap().is_empty());
    e.write(keep, ALIGN, &[8; 4096])?;
    e.flush()?;
    assert_eq!(*finished.lock().unwrap(), [(1, ALIGN + 512)]);
    assert_eq!(e.zone_write_pointers()?[1..], [CAP, ALIGN, 0]);
    drop(e);
    let cold = Engine::open_inspector_pair(&d, &m)?;
    assert_eq!(
        cold.read_on_disk_only(keep)?,
        [[7; 4096], [8; 4096]].concat()
    );
    Ok(())
}

#[test]
fn sector_short_wp_with_live_prefix_recovers_already_accepted_write() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 3, CAP, None, paused())?;
    let keep = e.create_file("keep")?;
    let fresh = e.create_file("fresh")?;
    let prefix = vec![7; (CAP - ALIGN) as usize];
    e.write(keep, 0, &prefix)?;
    e.flush()?;
    e.write(fresh, 0, &[9; 4096])?;
    drop(e);
    let (e, finished) = reopen(&d, &m, Some(1), None)?;
    assert_eq!(e.zone_write_pointers()?[1], CAP - ALIGN + 512);
    assert_eq!(e.read(keep, 0, CAP as usize)?, prefix);
    assert_eq!(e.staged_summary()?.bytes, ALIGN);
    e.flush()?;
    assert_eq!(*finished.lock().unwrap(), [(1, CAP - ALIGN + 512)]);
    assert_eq!(e.zone_write_pointers()?[1..], [0, CAP]);
    drop(e);
    let cold = Engine::open_inspector_pair(&d, &m)?;
    assert_eq!(cold.read_on_disk_only(keep)?, prefix);
    assert_eq!(cold.read_on_disk_only(fresh)?, vec![9; 4096]);
    Ok(())
}

#[test]
fn gc_rejects_a_corrupt_source_before_reset() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(&d, &m, 4, CAP, None, paused())?;
    let inode = e.create_file("damaged")?;
    e.write(inode, 0, &[8; 8192])?;
    e.flush()?;
    e.close()?;
    let file = crate::zbd::zone_path(&d, 1);
    let mut data = std::fs::read(&file)?;
    data[7] ^= 1;
    std::fs::write(&file, &data)?;
    let e = Engine::open_pair_with_options(&d, &m, paused())?;
    let moved = e.storage.reclaim_zone(1, Some(2));
    assert!(moved.is_err(), "GC accepted corrupt source");
    assert_eq!(std::fs::read(&file)?, data);
    assert!(!e.storage.store.gc_state()?.unwrap().published);
    Ok(())
}
