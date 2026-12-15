//! Per-instance admission and relocation. The worker is the sole physical writer.
//! Admission, the provisional append pointer, and sleep/wakeup use the same mutex.
use super::*;
use crate::meta::GcExtent;
use std::collections::BTreeMap;

#[cfg(test)]
mod tests;

/// Distinguish exhaustion of the allocator from ENOSPC returned by either medium.
#[derive(Debug)]
pub(super) struct AllocationFull;

impl fmt::Display for AllocationFull {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("前台盘空间不足")
    }
}

impl AllocationFull {
    fn error() -> anyhow::Error {
        anyhow::Error::new(StorageError::NoSpace).context(Self)
    }
}

#[derive(Default)]
pub(crate) struct WriteProgress {
    count: usize,
    last: Option<(InodeAttr, u64)>,
}

impl WriteProgress {
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn can_group(&self) -> bool {
        self.count == 0
    }

    pub(crate) fn result(&self) -> Result<(InodeAttr, u64, usize)> {
        let (attr, seq) = self.last.context("缺少已提交的写入结果")?;
        Ok((attr, seq, self.count))
    }
}

pub(super) struct ZoneSpace {
    pub(super) wp: Vec<u64>,
    capacity: u64,
    max_active: u32,
    work: Option<u32>,
    moving: Option<u32>,
}

struct Reclaim {
    victim: u32,
    finish: Option<u32>,
    gain: u64,
}

fn reset_verified(device: &mut dyn ZoneDevice, zone: u32) -> Result<()> {
    device.reset_zone(zone)?;
    ensure!(
        device.zone_write_pointers()?[zone as usize] == 0,
        "Zone {zone} reset 后写指针未归零"
    );
    Ok(())
}

impl ZoneSpace {
    pub(super) fn recover(store: &Store, device: &mut dyn ZoneDevice) -> Result<Self> {
        let mut work = None;
        if let Some(round) = store.gc_state()? {
            let zone = round.reset_zone();
            reset_verified(device, zone)?;
            store.clear_gc(round)?;
            work = Some(zone);
        }
        let wp = device.recover_write_pointers()?;
        let data = device.first_data_zone()..device.zone_count();
        let work = work.or_else(|| data.rev().find(|&z| wp[z as usize] == 0));
        Ok(Self {
            wp,
            capacity: device.capacity(),
            max_active: device.max_active_zones(),
            work,
            moving: None,
        })
    }

    // Keep the physical WP for reads/reports. An interrupted record makes its whole
    // remaining tail unusable for aligned appends, not just the next partial block.
    fn alloc_wp(&self, wp: u64) -> u64 {
        if wp.is_multiple_of(ALIGN) {
            wp
        } else {
            self.capacity
        }
    }

    fn ordinary(&self) -> impl Iterator<Item = (u32, u64)> + '_ {
        self.wp
            .iter()
            .enumerate()
            .skip(1)
            .map(|(z, &wp)| (z as u32, self.alloc_wp(wp)))
            .filter(|(z, _)| Some(*z) != self.work && Some(*z) != self.moving)
    }

    fn foreground_capacity(&self) -> u64 {
        (self.wp.len() as u64 - 2) * self.capacity
    }

    fn direct(&self) -> u64 {
        self.direct_up_to(u64::MAX)
    }

    // Admission only needs proof of sufficient space. On a shortfall callers
    // still need the exact sum to choose a prefix or schedule reclamation.
    fn direct_up_to(&self, needed: u64) -> u64 {
        if self.work.is_none() {
            return 0;
        }
        let mut free = 0;
        for (_, wp) in self.ordinary() {
            free += self.capacity - wp;
            if free >= needed {
                break;
            }
        }
        free
    }

    fn next_append(&self) -> Option<(u32, u64)> {
        // Finish a partial zone before opening an empty one. After GC the target
        // can precede or follow the reset zone in physical order.
        self.ordinary()
            .filter(|(_, wp)| *wp < self.capacity)
            .min_by_key(|&(z, wp)| (wp == 0, z))
    }

    // If activating another zone would exceed the device limit, prefer releasing
    // an unusable tail, otherwise the smallest writable tail. CLOSE isn't enough.
    fn active_blocker(&self) -> Option<u32> {
        if self.max_active == 0 {
            return None;
        }
        let mut count = 0;
        let blocker = self
            .wp
            .iter()
            .enumerate()
            .skip(1)
            .filter(|&(_, &wp)| (1..self.capacity).contains(&wp))
            .inspect(|_| count += 1)
            .max_by_key(|&(_, &wp)| self.alloc_wp(wp))
            .map(|(z, _)| z as u32);
        blocker.filter(|_| count >= self.max_active)
    }

    fn gains<'a>(&'a self, valid: &'a BTreeMap<u32, u64>) -> impl Iterator<Item = Reclaim> + 'a {
        let blocker = self.active_blocker();
        self.ordinary().filter_map(move |(z, wp)| {
            let live = valid.get(&z).copied().unwrap_or(0);
            // An older Format v1 pair may have consumed every data zone. Its first
            // workspace must then come from a wholly unreferenced zone.
            if self.work.is_none() && live != 0 {
                return None;
            }
            // Empty victims need no target append. Finishing the victim itself costs
            // no net capacity: its unused suffix returns on the compacted target.
            let finish = blocker.filter(|_| live != 0).map(|other| {
                if (1..self.capacity).contains(&self.wp[z as usize]) {
                    z
                } else {
                    other
                }
            });
            let lost = finish.filter(|&other| other != z).map_or(0, |other| {
                self.capacity - self.alloc_wp(self.wp[other as usize])
            });
            let gain = wp
                .saturating_sub(live.next_multiple_of(ALIGN))
                .saturating_sub(lost);
            (gain > 0).then_some(Reclaim {
                victim: z,
                finish,
                gain,
            })
        })
    }
}

impl WorkerState {
    pub(super) fn latch(&mut self, error: &anyhow::Error) {
        self.fault.get_or_insert_with(|| {
            (
                storage_error(error)
                    .or_else(|| {
                        error
                            .downcast_ref::<std::io::Error>()
                            .map(crate::error::classify_io_error)
                    })
                    .unwrap_or(StorageError::IoError),
                format!("{error:#}"),
            )
        });
    }

    pub(super) fn record_metadata_result<T>(&mut self, result: &Result<T>) {
        if let Err(err) = result
            && matches!(
                storage_error(err),
                Some(StorageError::IoError | StorageError::NoSpace | StorageError::ReadOnlyFs)
            )
        {
            self.latch(err);
        }
    }

    pub(super) fn check_fault(&self) -> Result<()> {
        if let Some((kind, detail)) = &self.fault {
            return Err(err_with_kind(*kind, detail));
        }
        Ok(())
    }
}

impl Storage {
    pub(super) fn flush_one(&self) -> Result<bool> {
        let mut state = self.control.lock()?;
        state.check_fault()?;
        let slot = state.space.next_append();
        let limit = slot.map_or(1, |(_, wp)| {
            (state.space.capacity - wp).min(BATCH_BYTES as u64) as usize
        });
        let batch = state.schedule.select(&self.store, limit)?;
        // Never spend an active tail on a GC copy while acknowledged pending
        // bytes can use it. The physical writer syncs and publishes each piece.
        let drain_tail =
            !batch.is_empty() && slot.is_some() && state.space.active_blocker().is_some();
        if (state.reclaim && !drain_tail) || (!batch.is_empty() && slot.is_none()) {
            state.reclaim = false;
            let live = self.store.zone_valid_bytes()?;
            let candidate = state
                .space
                .gains(&live)
                .max_by_key(|r| (r.gain, r.finish.is_none()));
            if let Some(Reclaim { victim, finish, .. }) = candidate {
                state.space.moving = Some(victim);
                let work = state.space.work;
                if let Some(z) = finish {
                    state.space.wp[z as usize] = state.space.capacity;
                }
                drop(state);
                if let Some(z) = finish {
                    self.device()?.finish_zone(z)?;
                }
                self.reclaim_zone(victim, work)?;
                return Ok(true);
            }
        }
        if batch.is_empty() {
            state.schedule = Default::default();
            return Ok(false);
        }
        let (zone, expected) = slot.ok_or_else(AllocationFull::error)?;
        let batch: Arc<[Pending]> = batch.into();
        let length: usize = batch.iter().map(|p| p.data.len()).sum();
        // An empty append slot can still be blocked by a sector-short WP elsewhere.
        // next_append prefers every writable partial zone, so no reserved bytes live there.
        let finish = if expected == 0 {
            state.space.active_blocker()
        } else {
            None
        };
        if let Some(z) = finish {
            state.space.wp[z as usize] = state.space.capacity;
        }
        state.flight = Some(Arc::clone(&batch));
        state.space.wp[zone as usize] += (length as u64).next_multiple_of(ALIGN);
        drop(state);
        if let Some(z) = finish {
            self.device()?.finish_zone(z)?;
        }
        let mut payload = Vec::new();
        if batch.len() > 1 {
            payload.reserve_exact(length);
        }
        for p in batch.iter() {
            self.hooks.on_flush_picked(p);
            if batch.len() > 1 {
                payload.extend_from_slice(&p.data);
            }
        }
        let bytes = if batch.len() == 1 {
            &batch[0].data
        } else {
            &payload
        };
        let physical = self.device()?.append_to(zone, bytes)?;
        ensure!(
            physical == expected,
            "Zone {zone} 写指针变化：预期 {expected}，实际 {physical}"
        );
        self.flush_append_count.fetch_add(1, Ordering::AcqRel);
        let mut offset = physical;
        for p in batch.iter() {
            self.hooks.on_flush_synced_before_commit(p, zone, offset);
            offset += p.data.len() as u64;
        }
        let mut state = self.control.lock()?;
        let (committed, seq) = self.store.commit_batch(&batch, zone, physical)?;
        state.flight = None;
        state.schedule.published(&batch, &self.store)?;
        self.control.changed(&mut state);
        drop(state);
        let mut offset = physical;
        for (p, live) in batch.iter().zip(committed) {
            self.hooks.on_flush_committed(p, zone, offset, live, seq);
            offset += p.data.len() as u64;
        }
        Ok(true)
    }

    fn reclaim_zone(&self, victim: u32, work: Option<u32>) -> Result<()> {
        let mut target_end = 0;
        let mut published = None;
        if let Some(target) = work {
            let live = self.store.gc_sources(victim, target)?;
            let copies = self.copy_extents(target, live)?;
            target_end = self.device()?.zone_write_pointers()?[target as usize];
            self.hooks.on_gc_copied(victim, target);
            self.store.finish_gc(victim, target, &copies)?;
            published = Some(self.store.published_gc(victim, target)?);
            self.hooks.on_gc_published(victim, target);
        } else {
            ensure!(
                self.store.zone_live(victim)?.is_empty(),
                "旧布局首个工作 Zone 仍有活引用"
            );
        }
        // Readers enter before starting their redb view. Publication can run in
        // parallel with them; resetting the source must wait for their last I/O.
        let readers = self
            .readers
            .write()
            .map_err(|_| anyhow!("读快照锁已中毒"))?;
        reset_verified(&mut **self.device()?, victim)?;
        drop(readers);
        if let Some(round) = published {
            self.store.clear_gc(round)?;
        }
        let mut state = self.control.lock()?;
        if let Some(target) = work {
            state.space.wp[target as usize] = target_end;
        }
        state.space.wp[victim as usize] = 0;
        state.space.work = Some(victim);
        state.space.moving = None;
        self.control.changed(&mut state);
        Ok(())
    }

    fn copy_extents(
        &self,
        target: u32,
        live: Vec<crate::meta::GcSource>,
    ) -> Result<Vec<(GcExtent, u64)>> {
        let mut copies = Vec::with_capacity(live.len());
        let mut buffer = Vec::new();
        let mut flushed = 0;
        let mut verified = Vec::new();
        for source in live {
            let extent = source.extent;
            if let Some(sum) = &source.checksum {
                verified.resize(extent.length as usize, 0);
                self.device()?
                    .read(extent.zone, extent.physical, &mut verified)?;
                sum.verify(0, &verified).with_context(|| {
                    format!(
                        "GC source zone={} physical={}",
                        extent.zone, extent.physical
                    )
                })?;
            }
            copies.push((extent, flushed + buffer.len() as u64));
            let mut copied = 0;
            while copied < extent.length {
                let start = buffer.len();
                let count = (extent.length - copied).min((BATCH_BYTES - start) as u64) as usize;
                buffer.resize(start + count, 0);
                if source.checksum.is_some() {
                    let i = copied as usize;
                    buffer[start..].copy_from_slice(&verified[i..i + count]);
                } else {
                    self.device()?.read(
                        extent.zone,
                        extent.physical + copied,
                        &mut buffer[start..],
                    )?;
                }
                copied += count as u64;
                if buffer.len() == BATCH_BYTES {
                    ensure!(
                        self.device()?.append_to(target, &buffer)? == flushed,
                        "GC 目标写指针不一致"
                    );
                    flushed += buffer.len() as u64;
                    buffer.clear();
                }
            }
        }
        if !buffer.is_empty() {
            ensure!(
                self.device()?.append_to(target, &buffer)? == flushed,
                "GC 目标写指针不一致"
            );
        }
        Ok(copies)
    }
}

#[cfg(any(target_os = "linux", test))]
pub(crate) enum AppendGroup {
    Single,
    Wait,
    // Strictly shorter hint, not a reservation. Recheck under the lock.
    Prefix(usize),
    Committed(Vec<(InodeAttr, u64)>),
}

impl Engine {
    /// A set of disjoint, whole-block appends has an exact additive cost:
    /// none cuts an existing record or invalidates an in-flight prefix.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn try_block_appends(&self, writes: &[(u64, u64, &[u8])]) -> Result<AppendGroup> {
        if !(2..=MAX_GROUP_WRITES).contains(&writes.len()) {
            return Ok(AppendGroup::Single);
        }
        let mut state = self.control.lock()?;
        state.check_fault()?;
        let mut bytes = 0;
        for (i, &(inode, offset, data)) in writes.iter().enumerate() {
            if data.is_empty()
                || data.len() > MAX_GROUP_BYTES - bytes
                || !data.len().is_multiple_of(ALIGN as usize)
                || !offset.is_multiple_of(ALIGN)
                || offset.checked_add(data.len() as u64).is_none()
                || writes[..i].iter().any(|w| w.0 == inode)
                || !self
                    .stat(inode)?
                    .is_some_and(|attr| attr.kind == InodeKind::RegularFile && attr.size == offset)
            {
                return Ok(AppendGroup::Single);
            }
            bytes += data.len();
        }
        let store = &self.storage.store;
        let usage = store.batch_usage(None, state.flight.as_deref().unwrap_or_default())?;
        // All staging splits, including 1020 KiB + 4 KiB, stay block aligned.
        let bytes = bytes as u64;
        let needed = usage
            .reserved_bytes
            .checked_add(bytes)
            .context("append reservation overflow")?;
        // Leave device pressure, GC and any partial progress to admit_piece.
        if state.space.direct_up_to(needed) < needed {
            return Ok(AppendGroup::Single);
        }
        let free = self.control.cache_limit.saturating_sub(usage.staged_bytes);
        if free < bytes {
            #[cfg(test)]
            self.storage.hooks.on_append_check(writes, Some(free));
            let mut left = free;
            let mut fit = 0;
            for (_, _, data) in writes {
                let Some(next) = left.checked_sub(data.len() as u64) else {
                    break;
                };
                left = next;
                fit += 1;
            }
            if fit >= 2 {
                return Ok(AppendGroup::Prefix(fit));
            }
            // No member could progress, even alone. Larger-than-limit writes
            // must still try the usual bounded piece before they can sleep.
            if writes.iter().all(|w| {
                let len = w.2.len() as u64;
                len > free && len <= self.control.cache_limit
            }) {
                self.request_space(&mut state);
                return Ok(AppendGroup::Wait);
            }
            return Ok(AppendGroup::Single);
        }
        #[cfg(test)]
        self.storage.hooks.on_append_check(writes, None);
        let result = store.write_group(writes, Timestamp::now());
        if result.is_ok() {
            state.schedule.admitted_group(
                usage.staged_bytes + bytes,
                self.control.cache_limit,
                bytes,
            );
        }
        state.record_metadata_result(&result);
        self.control.changed(&mut state);
        result.map(AppendGroup::Committed)
    }

    pub(super) fn setattr_with_space(
        &self,
        inode: u64,
        changes: SetAttr,
    ) -> Result<(InodeAttr, u64)> {
        let store = &self.storage.store;
        let mut state = self.control.lock()?;
        let result = loop {
            if let (Some(size), Some(flight)) = (changes.size, state.flight.as_deref()) {
                match store.shrink_usage(inode, size, flight) {
                    Err(err) => break Err(err),
                    Ok(Some(usage))
                        if usage.staged_bytes > self.control.cache_limit
                            || usage.reserved_bytes > state.space.direct() =>
                    {
                        // FUSE may hold its refs guard. Wait only for an already selected
                        // append: its commit (or fault cleanup) needs no foreground request.
                        self.storage.hooks.on_space_queued();
                        state = self
                            .control
                            .condvar
                            .wait(state)
                            .map_err(|_| anyhow!("空间等待锁已中毒"))?;
                        continue;
                    }
                    _ => (),
                }
            }
            // Do not gate setattr on write faults: shrinking must still release space.
            break store.setattr_with_reader(
                inode,
                changes,
                Timestamp::now(),
                Some(&|z, p, b| self.storage.device()?.read(z, p, b)),
            );
        };
        state.record_metadata_result(&result);
        self.control.changed(&mut state);
        result
    }

    /// Commit bounded pieces of one request. A failure after progress reports only
    /// its durable prefix. The kernel can retry the remainder at its new offset.
    pub fn write_some(
        &self,
        inode: u64,
        offset: u64,
        data: &[u8],
        writeback: bool,
    ) -> Result<(InodeAttr, u64, usize)> {
        let mut progress = WriteProgress::default();
        self.advance_write(inode, offset, data, writeback, &mut progress, true)?;
        progress.result()
    }

    /// In nonblocking mode keep any durable prefix in progress and return false
    /// when admission would sleep. Retrying always starts at the first unpaid byte.
    pub(crate) fn advance_write(
        &self,
        inode: u64,
        offset: u64,
        data: &[u8],
        writeback: bool,
        progress: &mut WriteProgress,
        wait: bool,
    ) -> Result<bool> {
        offset
            .checked_add(data.len() as u64)
            .ok_or(StorageError::FileTooLarge)?;
        let limit = self.control.cache_limit.min(BATCH_BYTES as u64) as usize;
        let mut piece = limit;
        loop {
            let start = progress.count;
            let end = start + (data.len() - start).min(piece);
            match self.admit_piece(
                inode,
                offset + start as u64,
                &data[start..end],
                writeback,
                wait,
                true,
            ) {
                Ok(Some((attr, seq, count))) => {
                    progress.last = Some((attr, seq));
                    progress.count += count;
                    piece = limit;
                    if progress.count < end || progress.count == data.len() {
                        return Ok(true);
                    }
                }
                Ok(None) => return Ok(false),
                Err(err) if err.is::<AllocationFull>() && end - start > ALIGN as usize => {
                    piece = ((end - start).div_ceil(ALIGN as usize) / 2) * ALIGN as usize;
                }
                Err(_) if !writeback && start > 0 => return Ok(true),
                Err(err) => return Err(err),
            }
        }
    }

    pub(super) fn admit(
        &self,
        inode: u64,
        offset: u64,
        data: &[u8],
        writeback: bool,
        wait: bool,
    ) -> Result<Option<(InodeAttr, u64, usize)>> {
        self.admit_piece(inode, offset, data, writeback, wait, false)
    }

    fn request_space(&self, state: &mut WorkerState) {
        if !state.pressure {
            state.pressure = true;
            self.control.condvar.notify_all();
        }
    }

    fn admit_piece(
        &self,
        inode: u64,
        offset: u64,
        data: &[u8],
        writeback: bool,
        wait: bool,
        split: bool,
    ) -> Result<Option<(InodeAttr, u64, usize)>> {
        let mut observed = false;
        let mut state = self.control.lock()?;
        loop {
            state.check_fault()?;
            let data = if writeback {
                let attr = self.stat(inode)?.ok_or(StorageError::NotFound)?;
                &data[..attr.size.saturating_sub(offset).min(data.len() as u64) as usize]
            } else {
                data
            };
            let usage = self.storage.store.batch_usage(
                Some((inode, offset, data.len())),
                state.flight.as_deref().unwrap_or_default(),
            )?;
            let direct = state.space.direct_up_to(usage.reserved_bytes);
            let needs_gc = usage.reserved_bytes > direct;
            #[cfg(test)]
            if !wait && !needs_gc && !writeback && !data.is_empty() {
                let short = (usage.staged_bytes > self.control.cache_limit).then(|| {
                    self.control
                        .cache_limit
                        .saturating_sub(usage.staged_bytes.saturating_sub(data.len() as u64))
                });
                self.storage
                    .hooks
                    .on_append_check(&[(inode, offset, data)], short);
            }
            if data.is_empty() || (!needs_gc && usage.staged_bytes <= self.control.cache_limit) {
                let result = self
                    .storage
                    .store
                    .write_group_with_reader(
                        &[(inode, offset, data)],
                        Timestamp::now(),
                        Some(&|z, p, b| self.storage.device()?.read(z, p, b)),
                    )
                    .map(|v| v[0]);
                if result.is_ok() && !data.is_empty() {
                    state
                        .schedule
                        .admitted(usage.staged_bytes, self.control.cache_limit);
                }
                state.record_metadata_result(&result);
                self.control.changed(&mut state);
                return result.map(|(attr, seq)| Some((attr, seq, data.len())));
            }
            if needs_gc && state.space.moving.is_none() {
                // Streaming callers can pay for a smaller prefix now, fill the active
                // zone, and only then request GC. Atomic write_stat cannot be split.
                if split
                    && data.len() > ALIGN as usize
                    && direct > 0
                    && state.space.active_blocker().is_some()
                {
                    return Err(AllocationFull::error());
                }
                let valid = self.storage.store.zone_valid_bytes()?;
                let reclaimable: u64 = state.space.gains(&valid).map(|r| r.gain).sum();
                // In pre-M4 layouts every zone can already be in use. Resetting
                // a dead one establishes the workspace and unlocks the other tails.
                let bootstrap = state.space.work.is_none() && reclaimable > 0;
                if !bootstrap
                    && usage.reserved_bytes > direct + reclaimable
                    && state.flight.is_none()
                {
                    // A partial overwrite can turn one staged record into three padded
                    // appends. Flushing first preserves its sides as on-disk slices.
                    // Several short staged records can also share a block in a GC round.
                    let staged = self.storage.store.staged_summary()?.bytes;
                    let live = valid.values().sum::<u64>().saturating_add(staged);
                    let after_drain = state.space.foreground_capacity().saturating_sub(live);
                    if staged == 0
                        || (reclaimable == 0 && state.space.next_append().is_none())
                        || after_drain < (data.len() as u64).next_multiple_of(ALIGN)
                    {
                        return Err(AllocationFull::error());
                    }
                }
                state.reclaim |= reclaimable > 0;
            }
            self.request_space(&mut state);
            if !wait {
                return Ok(None);
            }
            if !observed {
                drop(state);
                self.storage.hooks.on_space_wait();
                observed = true;
                state = self.control.lock()?;
            } else {
                self.storage.hooks.on_space_queued();
                state = self
                    .control
                    .condvar
                    .wait(state)
                    .map_err(|_| anyhow!("空间等待锁已中毒"))?;
            }
        }
    }

    pub fn capacity_stats(&self) -> Result<CapacityStats> {
        let state = self.control.lock()?;
        state.check_fault()?;
        let geom = self.identity().geometry;
        let reserved = self
            .storage
            .store
            .batch_usage(None, state.flight.as_deref().unwrap_or_default())?
            .reserved_bytes;
        Ok(CapacityStats {
            zones: geom.zones,
            data_zones: geom.data_zone_count(),
            zone_capacity: geom.zone_capacity,
            total_capacity: state.space.foreground_capacity(),
            total_remaining: state.space.direct().saturating_sub(reserved),
        })
    }
}
