//! Bounded physical read streams per exclusively owned device. The caller
//! resolves mappings under the reader guard; no entry caches a write pointer.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::{Result, anyhow};

use crate::zbd::READ_WINDOW_BYTES as WINDOW;

// Out-of-order requests can split one reader into two physical runs.
const STREAMS: usize = 32;
const BUDGET: usize = 32 * 1024 * 1024;
const MIN_WINDOW: usize = BUDGET / STREAMS;
const LARGE_LOAD: usize = BUDGET / 8;
const STARTUP_BYTES: u64 = (BUDGET / LARGE_LOAD * MIN_WINDOW) as u64;

/// Non-authoritative hint. The engine must check a new mapping and the
/// device must match the original stream before issuing any speculative I/O.
#[doc(hidden)]
pub struct Refill {
    pub(crate) zone: u32,
    pub(crate) end: u64,
    serial: u64,
    chunk: usize,
}

pub(crate) enum Lookup {
    Miss,
    Hit,
    Ahead(Refill),
}

/// The engine can only copy a complete hit. The device owns the sole
/// producer and serializes fills, recovery, mutation and live probes.
#[doc(hidden)]
#[derive(Clone, Default, Debug)]
pub struct ReadCache(Arc<Mutex<ReadWindow>>);

#[cfg(test)]
#[derive(Default)]
pub(crate) struct RefillStats {
    pub hints: usize,
    pub waits: Vec<std::time::Duration>,
    pub attempts: usize,
    pub budget: usize,
    pub tier: usize,
    pub short: usize,
    pub gaps: usize,
    pub started_early: usize,
    pub loaded: usize,
    pub bytes: usize,
    pub peak: usize,
}

impl ReadCache {
    #[cfg(test)]
    pub(crate) fn take_stats(&self) -> RefillStats {
        std::mem::take(&mut self.lock().unwrap().stats)
    }

    #[cfg(test)]
    pub(crate) fn queued_for(&self, duration: std::time::Duration) {
        self.lock().unwrap().stats.waits.push(duration);
    }

    fn lock(&self) -> Result<MutexGuard<'_, ReadWindow>> {
        self.0.lock().map_err(|_| anyhow!("预读窗口锁已中毒"))
    }

    pub(super) fn verified(&self) -> Result<bool> {
        Ok(self.lock()?.verified)
    }

    pub(super) fn enable(&self) -> Result<()> {
        self.lock()?.verified = true;
        Ok(())
    }

    // No detached buffer is ever readable through this handle. Invalidate
    // under the same lock that covers the complete hit and its copy.
    pub(super) fn invalidate(&self) -> bool {
        let mut window = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let old = std::mem::take(&mut *window);
        window.serial = old.serial;
        #[cfg(test)]
        {
            window.stats = old.stats;
        }
        old.verified
    }

    pub(crate) fn hit(&self, zone: u32, offset: u64, out: &mut [u8], ahead: u64) -> Result<bool> {
        let mut window = self.lock()?;
        Ok(window.verified && window.hit(zone, offset, out, ahead))
    }

    pub(crate) fn lookup(
        &self,
        zone: u32,
        offset: u64,
        out: &mut [u8],
        ahead: u64,
    ) -> Result<Lookup> {
        let mut window = self.lock()?;
        if !window.verified || !window.hit(zone, offset, out, ahead) {
            if let Some((z, start)) = window.probing
                && (z != zone || start.abs_diff(offset) >= LARGE_LOAD as u64)
            {
                window.contention = Some(window.demanded);
            }
            if window.loading
                && let Some(s) = window
                    .streams
                    .iter_mut()
                    .rev()
                    .find(|s| s.zone == zone && s.end == offset && s.bytes.is_empty())
            {
                s.queued = true;
            }
            return Ok(Lookup::Miss);
        }
        Ok(window
            .hint(offset + out.len() as u64, out.len(), ahead)
            .map_or(Lookup::Hit, Lookup::Ahead))
    }

    pub(super) fn refill(
        &self,
        hint: Refill,
        mapped: u64,
        load: impl FnOnce(u64, &mut [u8]) -> Result<()>,
    ) -> Result<()> {
        let Some((mut bytes, keep, extra)) = self.lock()?.reserve_refill(&hint, mapped) else {
            return Ok(());
        };
        #[cfg(test)]
        {
            let mut w = self.lock()?;
            w.stats.peak = w.stats.peak.max(w.used() + bytes.capacity());
        }
        bytes.resize(keep + extra, 0);
        if let Err(error) = load(hint.end, &mut bytes[keep..]) {
            self.invalidate();
            return Err(error);
        }
        let mut window = self.lock()?;
        // The device lock excludes mutation, eviction and other fills.
        // Hits can change the LRU order or advance the retained tail.
        if let Some(s) = window.streams.iter_mut().find(|s| s.serial == hint.serial) {
            s.start = hint.end - keep as u64;
            s.end = s.start + bytes.len() as u64;
            s.at_boundary = s.end - hint.end == mapped;
            s.bytes = bytes;
            s.hinted = false;
            #[cfg(test)]
            {
                window.stats.loaded += 1;
                window.stats.bytes += extra;
                window.stats.started_early += usize::from(keep > 0);
            }
        }
        Ok(())
    }

    pub(super) fn prepare(
        &self,
        zone: u32,
        offset: u64,
        out: &mut [u8],
        ahead: u64,
    ) -> Result<MappedRead> {
        let mut window = self.lock()?;
        if !window.verified {
            return Ok(MappedRead::Live);
        }
        Ok(match window.prepare(zone, offset, out, ahead) {
            None => MappedRead::Hit,
            Some(fill) => {
                #[cfg(test)]
                {
                    window.stats.peak = window
                        .stats
                        .peak
                        .max(window.used() + fill.stream.bytes.capacity());
                }
                window.probing = (fill.suffix_len == 0).then_some((zone, offset));
                window.loading = true;
                MappedRead::Load(fill)
            }
        })
    }

    pub(super) fn publish(&self, fill: Fill) -> Result<()> {
        let mut window = self.lock()?;
        // Only the device owner can revoke trust or publish a fill.
        debug_assert!(window.verified);
        window.probing = None;
        window.loading = false;
        window.publish(fill);
        Ok(())
    }
}

pub(super) enum MappedRead {
    Live,
    Hit,
    Load(Fill),
}

// Removed from the LRU before I/O. Only the device lock holder can
// allocate, reuse or evict buffers, so this allocation is still charged.
pub(super) struct Fill {
    stream: Stream,
    prepend: bool,
    suffix_len: usize,
    len: usize,
    ahead: u64,
}

impl Fill {
    pub(super) fn suffix(&mut self) -> &mut [u8] {
        // Capacity is already charged. Touch potentially many MiB of
        // fresh pages only after the shared lock has been released.
        let bytes = &mut self.stream.bytes;
        if bytes.capacity() != 0 {
            bytes.resize(self.suffix_len, 0);
        }
        bytes
    }
}

#[derive(Default)]
struct ReadWindow {
    #[cfg(test)]
    stats: RefillStats,
    verified: bool,
    loading: bool,
    probing: Option<(u32, u64)>,
    contention: Option<u64>,
    burst: Option<u64>,
    serial: u64,
    // Least recently used first. Empty suffixes track the first demand read.
    streams: VecDeque<Stream>,
    // Count demand bytes only. Prefetch must not age out competing readers.
    demanded: u64,
    // Reader count just before a group crosses mapping boundaries.
    transition: Option<(usize, u64)>,
    // Demand position at the last load of at least one eight-reader window.
    last_large_load: Option<u64>,
}

struct Stream {
    zone: u32,
    // First demand of an unbuffered run. Never part of the hit range.
    start: u64,
    end: u64,
    bytes: Vec<u8>,
    // None after the run ends or a partial hit supersedes it.
    last_used: Option<u64>,
    // The verified suffix reaches a known break in this mapping.
    at_boundary: bool,
    interrupted: bool,
    serial: u64,
    // End of consecutively consumed bytes, never inferred from a late hit.
    consumed: u64,
    // At most three disjoint runs ahead of a missing worker in the
    // four-worker pool. Extra runs may lose a hint, never invent a hit.
    pending: [(u64, u64); 3],
    hinted: bool,
    queued: bool,
}

impl Stream {
    fn consume(&mut self, mut start: u64, mut end: u64) {
        if start <= self.consumed && self.pending[0].1 == 0 {
            self.consumed = self.consumed.max(end);
            return;
        }
        // Keep the closest disjoint intervals sorted. An adjacent swap can
        // close a hole, but neither a seek nor a duplicate can skip it.
        let mut kept = 0;
        for (lo, hi) in std::mem::take(&mut self.pending) {
            if hi == 0 {
                break;
            }
            if hi < start {
                self.pending[kept] = (lo, hi);
            } else if end < lo {
                if start <= self.consumed {
                    self.consumed = self.consumed.max(end);
                    (start, end) = (lo, hi);
                    continue;
                }
                self.pending[kept] = (start, end);
                (start, end) = (lo, hi);
            } else {
                start = start.min(lo);
                end = end.max(hi);
                continue;
            }
            kept += 1;
        }
        if start <= self.consumed {
            self.consumed = self.consumed.max(end);
        } else if kept < self.pending.len() {
            self.pending[kept] = (start, end);
        }
    }
}

impl std::fmt::Debug for ReadWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadWindow")
            .field("streams", &self.streams.len())
            .finish_non_exhaustive()
    }
}

impl ReadWindow {
    #[cfg(test)]
    fn clear(&mut self) {
        *self = Self::default();
    }

    #[cfg(test)]
    fn read(
        &mut self,
        zone: u32,
        offset: u64,
        out: &mut [u8],
        ahead: u64,
        load: impl FnOnce(&mut [u8], &mut [u8]) -> Result<bool>,
    ) -> Result<()> {
        if let Some(mut fill) = self.prepare(zone, offset, out, ahead) {
            if !load(out, fill.suffix())? {
                fill.stream.bytes = Vec::new();
            }
            self.publish(fill);
        }
        Ok(())
    }

    // The caller already resolved this demand under the reader guard.
    // Every published suffix was bounded by the verified WP, and the
    // device must invalidate it before the WP can change.
    fn hit(&mut self, zone: u32, offset: u64, out: &mut [u8], ahead: u64) -> bool {
        let Some(next) = offset.checked_add(out.len() as u64) else {
            return false;
        };
        if out.is_empty() {
            return false;
        }
        for (i, stream) in self.streams.iter().enumerate().rev() {
            if stream.zone == zone
                && next <= stream.end
                && stream.end - offset <= stream.bytes.len() as u64
            {
                let pos = stream.bytes.len() - (stream.end - offset) as usize;
                out.copy_from_slice(&stream.bytes[pos..pos + out.len()]);
                self.record_hit(i, next, out.len(), ahead);
                return true;
            }
        }
        false
    }

    fn prepare(&mut self, zone: u32, offset: u64, out: &mut [u8], ahead: u64) -> Option<Fill> {
        if self.hit(zone, offset, out, ahead) {
            return None;
        }
        let next = offset + out.len() as u64;
        let mut adjacent = None;
        let mut prepend = None;
        for (i, stream) in self.streams.iter_mut().enumerate().rev() {
            if stream.zone != zone {
                continue;
            }
            if stream.end == offset {
                adjacent.get_or_insert(i);
                continue;
            }
            if stream.bytes.is_empty() && stream.start == next {
                prepend.get_or_insert(i);
                continue;
            }
            // Only a locked miss supersedes a partially covered run.
            if let Some(back) = stream.end.checked_sub(offset)
                && back <= stream.bytes.len() as u64
            {
                stream.last_used = None;
            }
        }

        let mut suffix_len = 0;
        let stream = if let Some(i) = adjacent.filter(|&i| self.can_continue(i)) {
            let distance = self.streams.len() - i;
            let mut stream = self.streams.remove(i).unwrap();
            stream.bytes = if stream.interrupted || out.is_empty() {
                Vec::new()
            } else {
                let limit = self.limit(distance, !stream.bytes.is_empty());
                let extra = ahead.min(limit.saturating_sub(out.len()) as u64) as usize;
                let extra = self.before_cached(zone, next, extra);
                let extra = if stream.bytes.is_empty() && out.len() + extra == limit {
                    self.stagger(limit, out.len(), ahead, stream.queued)
                } else {
                    extra
                };
                // A partial hit would reload the whole next request and lose
                // adjacency. Round only the optional suffix, never the demand.
                suffix_len = extra - extra % out.len();
                // In a contended startup, leave space for one complete
                // refill. Never displace a peer for this optional capacity.
                let capacity = if stream.queued
                    && (LARGE_LOAD..WINDOW).contains(&limit)
                    && out.len() <= MIN_WINDOW / 8
                    && suffix_len + 2 * out.len() >= limit
                    && self.used() + limit <= BUDGET
                {
                    limit
                } else {
                    suffix_len
                };
                self.reserve_buffer(stream.bytes, capacity, limit)
            };
            stream.interrupted = false;
            stream.start = offset;
            stream
        } else if let Some(i) = prepend {
            // The first two requests arrived in reverse order. Check the
            // entire earlier demand and keep just the forward endpoint.
            let mut stream = self.streams.remove(i).unwrap();
            stream.start = offset;
            return Some(Fill {
                stream,
                prepend: true,
                suffix_len: 0,
                len: out.len(),
                ahead,
            });
        } else {
            // Displacing a buffered stream delays speculation until the third read.
            let interrupted = self.streams.len() == STREAMS
                && !self.streams.pop_front().unwrap().bytes.is_empty();
            Stream {
                zone,
                start: offset,
                end: offset,
                bytes: Vec::new(),
                last_used: None,
                at_boundary: false,
                interrupted,
                serial: 0,
                consumed: 0,
                pending: Default::default(),
                hinted: false,
                queued: false,
            }
        };
        Some(Fill {
            stream,
            prepend: false,
            suffix_len,
            len: out.len(),
            ahead,
        })
    }

    fn publish(&mut self, fill: Fill) {
        let Fill {
            mut stream,
            prepend,
            len,
            ahead,
            ..
        } = fill;
        if prepend {
            let live = stream.last_used.is_some();
            self.record(stream, len, live && ahead != 0);
            return;
        }
        if len + stream.bytes.len() >= LARGE_LOAD {
            self.last_large_load = Some(self.demanded);
        }
        self.serial = self.serial.wrapping_add(1);
        stream.serial = self.serial;
        stream.consumed = stream.start + len as u64;
        stream.pending = Default::default();
        stream.hinted = false;
        stream.queued = false;
        stream.end = stream.consumed + stream.bytes.len() as u64;
        stream.at_boundary = stream_boundary(len, ahead, stream.bytes.len() as u64);
        self.record(stream, len, ahead != 0);
    }

    fn hint(&mut self, next: u64, chunk: usize, ahead: u64) -> Option<Refill> {
        let s = self.streams.back()?;
        let left = s.end - s.consumed;
        #[cfg(test)]
        if next == s.end && !s.hinted && left > 0 && ahead >= MIN_WINDOW as u64 {
            self.stats.gaps += 1;
        }
        if s.hinted
            || s.last_used.is_none()
            || s.at_boundary
            || next > s.consumed
            || !(4096..=MIN_WINDOW / 8).contains(&chunk)
            || left == 0
            || left > (chunk * 5) as u64
            || ahead < (s.end - next) + MIN_WINDOW as u64
            || s.bytes.len() < LARGE_LOAD - MIN_WINDOW
        {
            return None;
        }
        let readers = self.recent();
        if !(3..=8).contains(&readers) {
            return None;
        }
        let s = self.streams.back_mut()?;
        // Four shared workers can exhaust several requests before an
        // eight-way refill gets its turn.
        let chunks = if readers > 4 { 4 } else { 1 };
        let lead = chunk * (chunks + (s.serial % 2) as usize);
        if left > lead as u64 {
            return None;
        }
        s.hinted = true;
        #[cfg(test)]
        {
            self.stats.hints += 1;
        }
        Some(Refill {
            zone: s.zone,
            end: s.end,
            serial: s.serial,
            chunk,
        })
    }

    // Keep the unread tail reachable during I/O. Reuse the old allocation
    // for the new data and charge the temporary copy to actual spare space.
    // A speculative refill never evicts another reader.
    fn reserve_refill(&mut self, hint: &Refill, mapped: u64) -> Option<(Vec<u8>, usize, usize)> {
        #[cfg(test)]
        {
            self.stats.attempts += 1;
        }
        let readers = self.recent().max(self.transition_readers());
        if !self.verified || !(3..=8).contains(&readers) {
            return None;
        }
        let limit = BUDGET / readers.next_power_of_two();
        let i = self.streams.iter().position(|s| {
            s.serial == hint.serial
                && s.zone == hint.zone
                && s.end == hint.end
                && s.hinted
                && s.last_used.is_some()
        })?;
        let s = &self.streams[i];
        let keep = usize::try_from(s.end - s.consumed).ok()?;
        let cap = s.bytes.capacity();
        // A contended first load may have used the smaller tier. Once
        // its tail is consumed we can release it before growing, subject
        // to the same budget as every other refill.
        let grow = keep == 0 && limit == BUDGET / 4 && cap <= LARGE_LOAD;
        if cap > limit || keep > s.bytes.len() || (cap + hint.chunk < limit && !grow) {
            #[cfg(test)]
            {
                self.stats.tier += 1;
            }
            return None;
        }
        // A queued hint can reach the head after the old tail was consumed.
        // Recover the demand chunk in that case, so subsequent refills need
        // no short extra seek at the end of an aligned run.
        let used = self.used();
        let full = keep == 0 && limit - cap <= BUDGET - used;
        let room = if full { limit } else { cap - keep };
        let extra = mapped.min(room as u64) as usize;
        let extra = self.before_cached(s.zone, s.end, extra);
        let extra = extra - extra % hint.chunk;
        if extra < MIN_WINDOW {
            #[cfg(test)]
            {
                self.stats.short += 1;
            }
            return None;
        }
        if extra > cap {
            debug_assert_eq!(keep, 0);
            self.streams[i].bytes = Vec::new();
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(extra).ok()?;
            if bytes.capacity() > BUDGET - (used - cap) {
                return None;
            }
            return Some((bytes, 0, extra));
        }
        if keep > BUDGET - used {
            #[cfg(test)]
            {
                self.stats.budget += 1;
            }
            return None;
        }
        let mut tail = Vec::new();
        tail.try_reserve_exact(keep).ok()?;
        if tail.capacity() > BUDGET - used {
            return None;
        }
        let s = &mut self.streams[i];
        let from = s.bytes.len() - keep;
        tail.extend_from_slice(&s.bytes[from..]);
        let mut bytes = std::mem::replace(&mut s.bytes, tail);
        bytes.copy_within(from.., 0);
        Some((bytes, keep, extra))
    }

    fn can_continue(&self, index: usize) -> bool {
        let run = &self.streams[index];
        if !run.at_boundary && run.last_used.is_some() {
            return true;
        }
        // An isolated reader can continue past a scan boundary. Under
        // contention, a physical neighbor must establish its own run.
        self.transition_readers() == 0
            && !self
                .streams
                .iter()
                .enumerate()
                .any(|(i, s)| i != index && !s.bytes.is_empty())
    }

    fn record_hit(&mut self, index: usize, next: u64, len: usize, ahead: u64) {
        let mut hit = self.streams.remove(index).unwrap();
        hit.consume(next - len as u64, next);
        hit.at_boundary = stream_boundary(len, ahead, hit.end - next);
        // Late hits can consume verified bytes but cannot reactivate
        // a finished or superseded run.
        let live = hit.last_used.is_some();
        if live && ahead == 0 {
            let readers = 1 + self.recent();
            if readers > 2 && readers >= self.transition_readers() {
                self.transition = Some((readers, self.demanded));
            }
        }
        self.record(hit, len, live && ahead != 0);
    }

    fn record(&mut self, mut stream: Stream, len: usize, live: bool) {
        self.demanded = self.demanded.wrapping_add(len as u64);
        stream.last_used = live.then_some(self.demanded);
        self.streams.push_back(stream);
    }

    fn recent(&self) -> usize {
        // Count only live suffixes. Reordered misses can leave many empty
        // candidate positions behind the same reader. Allow one full window
        // of demand per more recent reader before considering a peer idle.
        self.streams
            .iter()
            .rev()
            .filter(|s| !s.bytes.is_empty())
            .filter_map(|s| s.last_used)
            .enumerate()
            .take_while(|&(i, last)| self.demanded.wrapping_sub(last) < ((i + 1) * WINDOW) as u64)
            .count()
    }

    fn transition_readers(&self) -> usize {
        self.transition
            .filter(|&(_, at)| self.demanded.wrapping_sub(at) < WINDOW as u64)
            .map_or(0, |(readers, _)| readers)
    }

    fn limit(&mut self, distance: usize, refill: bool) -> usize {
        let recent = self.recent();
        let crossing = self.transition_readers();
        // Keep the previous concurrency for at most one window of demand.
        // Readers changing runs are already included, so never add the two.
        // At startup the LRU distance includes readers still waiting for
        // their second request. Once competing windows exist, don't count
        // those transient positions again on each established refill.
        let readers = if crossing > 0 || (refill && recent > 0) {
            crossing.max(recent + 1)
        } else {
            distance.max(recent + 1)
        };
        let limit = WINDOW.min(BUDGET / readers.next_power_of_two());
        if refill || limit <= LARGE_LOAD {
            return limit;
        }
        // When a distant miss overlaps a probe but its next request comes
        // straight back, the LRU distance hides waiting peers. Keep the
        // initial allocation conservative for one MiB per potential reader.
        let recent = |at| self.demanded.wrapping_sub(at) < STARTUP_BYTES;
        if self.contention.is_some_and(recent)
            && (distance == 1
                || self
                    .streams
                    .iter()
                    .filter_map(|s| s.last_used)
                    .filter(|&at| recent(at))
                    .count()
                    >= readers)
        {
            self.burst = Some(self.demanded);
        }
        if self.burst.is_some_and(recent) {
            LARGE_LOAD
        } else {
            limit
        }
    }

    // Phase the first long run only on observed contention. For shorter
    // runs, move a short final load to the front without adding a load.
    fn stagger(&self, limit: usize, len: usize, ahead: u64, queued: bool) -> usize {
        let full = limit - len;
        let available = ahead.saturating_add(len as u64);
        if queued
            && (LARGE_LOAD..WINDOW).contains(&limit)
            && available >= WINDOW as u64
            && len <= MIN_WINDOW / 8
        {
            return full - (self.recent() % 2) * len;
        }
        if limit == WINDOW
            || limit < LARGE_LOAD
            || available >= WINDOW as u64
            || !limit.is_multiple_of(len)
        {
            return full;
        }
        let tail = available as usize % limit;
        if tail <= MIN_WINDOW.max(len) || !tail.is_multiple_of(len) {
            return full;
        }
        if self
            .last_large_load
            .is_some_and(|at| self.demanded.wrapping_sub(at) < MIN_WINDOW as u64)
        {
            tail - len
        } else {
            full
        }
    }

    fn before_cached(&self, zone: u32, next: u64, mut extra: usize) -> usize {
        // Two delayed requests can look sequential just behind a live
        // suffix. Don't open another window for a sub-tier gap, but keep
        // useful lookahead when readers are further apart in the same zone.
        for s in &self.streams {
            if s.zone == zone && !s.bytes.is_empty() && s.end > next {
                let gap = (s.end - s.bytes.len() as u64).saturating_sub(next);
                if gap < extra as u64 {
                    if gap < MIN_WINDOW as u64 {
                        return 0;
                    }
                    extra = gap as usize;
                }
            }
        }
        extra
    }

    fn used(&self) -> usize {
        self.streams.iter().map(|s| s.bytes.capacity()).sum()
    }

    fn reserve_buffer(&mut self, mut bytes: Vec<u8>, extra: usize, limit: usize) -> Vec<u8> {
        if extra == 0 {
            return Vec::new();
        }
        if bytes.capacity() > limit || bytes.capacity() < extra {
            // Release the old allocation before switching tiers. No suffix
            // data survives a refill, and both buffers might exceed BUDGET.
            bytes = Vec::new();
            let mut used = self.used();
            while used + extra > BUDGET {
                // On a downshift, a single oversized buffer can otherwise
                // keep displacing smaller windows every time readers switch.
                let victim = self
                    .streams
                    .iter()
                    .position(|s| s.last_used.is_none() || s.bytes.capacity() > limit)
                    .unwrap_or(0);
                used -= self.streams.remove(victim).unwrap().bytes.capacity();
            }
            if bytes.try_reserve_exact(extra).is_err() || bytes.capacity() > BUDGET - used {
                return Vec::new();
            }
        }
        bytes
    }
}

fn stream_boundary(len: usize, ahead: u64, remaining: u64) -> bool {
    ahead == remaining && ahead.saturating_add(len as u64) < WINDOW as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::{DATABASE_FILE, Store, Timestamp};
    use crate::zbd::{OnDiskIdentity, ZoneGeometry};

    const MIB: usize = 1 << 20;
    const CHUNK: usize = 128 << 10;
    const ZONE: usize = 256 * MIB;

    #[test]
    fn queued_streams_start_at_different_phases_then_return_to_full_size() -> Result<()> {
        for n in [4, 8] {
            let cache = ReadCache::default();
            cache.enable()?;
            let mut out = vec![0; CHUNK];
            let tier = BUDGET / n as usize;
            for zone in 1..=n {
                let MappedRead::Load(fill) = cache.prepare(zone, 0, &mut out, WINDOW as u64)?
                else {
                    panic!()
                };
                cache.publish(fill)?;
            }
            let mut sizes = Vec::new();
            for zone in 1..=n {
                let MappedRead::Load(mut fill) =
                    cache.prepare(zone, CHUNK as u64, &mut out, (WINDOW - CHUNK) as u64)?
                else {
                    panic!()
                };
                if zone == 1 {
                    for queued in 2..=n {
                        assert!(matches!(
                            cache.lookup(
                                queued,
                                CHUNK as u64,
                                &mut out,
                                (WINDOW - CHUNK) as u64
                            )?,
                            Lookup::Miss
                        ));
                    }
                }
                sizes.push(fill.suffix().len() + CHUNK);
                cache.publish(fill)?;
            }
            assert_eq!(cache.lock()?.used(), BUDGET - CHUNK);
            for (i, size) in sizes.iter().enumerate() {
                assert_eq!(*size, tier - (i % 2) * CHUNK);
            }
            for (i, size) in sizes.into_iter().enumerate() {
                let MappedRead::Load(mut fill) = cache.prepare(
                    i as u32 + 1,
                    (CHUNK + size) as u64,
                    &mut out,
                    (WINDOW - CHUNK) as u64,
                )?
                else {
                    panic!()
                };
                assert_eq!(fill.suffix().len() + CHUNK, tier);
                cache.publish(fill)?;
            }
        }
        Ok(())
    }

    #[test]
    fn a_split_probe_with_waiting_peers_does_not_take_half_the_budget() -> Result<()> {
        let cache = ReadCache::default();
        cache.enable()?;
        let mut buf = vec![0; CHUNK];
        let MappedRead::Load(first) = cache.prepare(1, 0, &mut buf[..4096], WINDOW as u64)? else {
            panic!()
        };
        for z in 2..=4 {
            assert!(matches!(
                cache.lookup(z, 0, &mut buf, WINDOW as u64)?,
                Lookup::Miss
            ));
        }
        cache.publish(first)?;
        let MappedRead::Load(mut next) = cache.prepare(1, 4096, &mut buf[4096..], WINDOW as u64)?
        else {
            panic!()
        };
        assert!(next.suffix().len() + CHUNK - 4096 <= LARGE_LOAD);
        cache.publish(next)?;
        let mut w = cache.lock()?;
        w.demanded += STARTUP_BYTES;
        assert_eq!(w.limit(1, false), WINDOW);
        Ok(())
    }

    #[test]
    fn consumed_startup_buffers_can_grow_back_to_the_four_way_tier() -> Result<()> {
        let cache = ReadCache::default();
        cache.enable()?;
        let mut buf = vec![0; CHUNK];
        for z in 1..=4 {
            let MappedRead::Load(first) = cache.prepare(z, 0, &mut buf, WINDOW as u64)? else {
                panic!()
            };
            assert!(matches!(
                cache.lookup(z + 1, 0, &mut buf, WINDOW as u64)?,
                Lookup::Miss
            ));
            cache.publish(first)?;
            let MappedRead::Load(mut fill) =
                cache.prepare(z, CHUNK as u64, &mut buf, WINDOW as u64)?
            else {
                panic!()
            };
            assert_eq!(fill.suffix().len() + CHUNK, LARGE_LOAD);
            cache.publish(fill)?;
        }
        let mut pending = None;
        let end = CHUNK + LARGE_LOAD;
        for off in (2 * CHUNK..end).step_by(CHUNK) {
            if let Lookup::Ahead(h) = cache.lookup(1, off as u64, &mut buf, WINDOW as u64)? {
                pending = Some(h);
            }
        }
        let mut loaded = 0;
        cache.refill(pending.unwrap(), WINDOW as u64, |at, bytes| {
            assert_eq!(at, end as u64);
            loaded = bytes.len();
            Ok(())
        })?;
        assert_eq!(loaded, BUDGET / 4);
        assert!(cache.lock()?.used() <= BUDGET);
        Ok(())
    }

    #[test]
    fn adjacent_swaps_can_close_gaps_before_an_eight_way_refill() -> Result<()> {
        let cache = ReadCache::default();
        cache.enable()?;
        let mut buf = vec![0; CHUNK];
        for offset in [0, CHUNK] {
            for zone in 1..=8 {
                let MappedRead::Load(mut fill) =
                    cache.prepare(zone, offset as u64, &mut buf, WINDOW as u64)?
                else {
                    panic!()
                };
                fill.suffix().fill(zone as u8);
                cache.publish(fill)?;
            }
        }
        // Both readers get the later block first. Only one closes its gap.
        for zone in 1..=2 {
            let mut hints = 0;
            for i in [3, 5, 7, 2, 4, 6].into_iter().chain(8..33) {
                if zone == 2 && i == 2 {
                    continue;
                }
                match cache.lookup(zone, (i * CHUNK) as u64, &mut buf, WINDOW as u64)? {
                    Lookup::Ahead(h) => {
                        assert!(i < 29, "too late to overlap four worker requests at {i}");
                        assert_eq!(h.end, (CHUNK + 4 * MIB) as u64);
                        hints += 1;
                    }
                    Lookup::Hit => {}
                    Lookup::Miss => panic!("unexpected miss"),
                }
            }
            assert_eq!(
                hints,
                usize::from(zone == 1),
                "one hint only after filling the gap"
            );
        }
        Ok(())
    }

    #[test]
    fn refill_charges_the_tail_and_does_not_skip_a_gap() -> Result<()> {
        for n in [4, 8] {
            let cache = ReadCache::default();
            cache.enable()?;
            let mut buf = vec![0; CHUNK];
            for offset in [0, CHUNK] {
                for z in 1..=n {
                    let MappedRead::Load(mut fill) =
                        cache.prepare(z, offset as u64, &mut buf, WINDOW as u64)?
                    else {
                        panic!()
                    };
                    fill.suffix().fill(z as u8);
                    cache.publish(fill)?;
                }
            }
            let end = CHUNK + BUDGET / n as usize;
            let last = (end - CHUNK) as u64;
            let mut lookup = |offset| cache.lookup(1, offset, &mut buf, WINDOW as u64);
            assert!(matches!(lookup(last - CHUNK as u64)?, Lookup::Hit));
            let hint = (2 * CHUNK..end - CHUNK)
                .step_by(CHUNK)
                .find_map(|off| match lookup(off as u64).unwrap() {
                    Lookup::Ahead(hint) => Some(hint),
                    _ => None,
                })
                .expect("continuous consumption should schedule one refill");
            assert!(matches!(lookup(last - CHUNK as u64)?, Lookup::Hit));
            let mut w = cache.lock()?;
            let (detached, keep, _) = w.reserve_refill(&hint, WINDOW as u64).unwrap();
            assert!(w.used() + detached.capacity() <= BUDGET);
            assert!(keep > 0);
            assert_eq!(w.streams.len(), n as usize);
            assert!(w.hit(1, last, &mut buf, WINDOW as u64));
            assert!(buf.iter().all(|&byte| byte == 1));
            assert!(!w.hit(1, end as u64, &mut buf, WINDOW as u64));
        }
        Ok(())
    }

    #[test]
    fn loading_buffers_share_the_budget_but_cannot_be_hit() -> Result<()> {
        let cache = ReadCache::default();
        cache.enable()?;
        let mut buf = vec![0; CHUNK];
        let mut begin = |zone, at| -> Result<Fill> {
            let MappedRead::Load(fill) = cache.prepare(zone, at, &mut buf, WINDOW as u64)? else {
                panic!("expected a fresh load");
            };
            Ok(fill)
        };
        for zone in 1..=2 {
            cache.publish(begin(zone, 0)?)?;
        }
        let mut first = begin(1, CHUNK as u64)?;
        first.suffix().fill(1);
        cache.publish(first)?;
        let mut second = begin(2, CHUNK as u64)?;
        second.suffix().fill(2);
        let used = cache.lock()?.used();
        assert_eq!(used, WINDOW - CHUNK);
        assert_eq!(second.suffix().len(), WINDOW - CHUNK);
        assert!(used + second.stream.bytes.capacity() <= BUDGET);

        let offset = (2 * CHUNK) as u64;
        assert!(cache.hit(1, offset, &mut buf, 0)?);
        assert!(buf.iter().all(|&b| b == 1));
        for (zone, at) in [
            (2, offset),
            (1, offset - 1),
            (1, WINDOW as u64 + 1),
            (1, u64::MAX),
        ] {
            assert!(!cache.hit(zone, at, &mut buf, 0)?);
        }
        assert!(!cache.hit(1, offset, &mut [], 0)?);
        assert!(buf.iter().all(|&b| b == 1));
        cache.publish(second)?;
        assert!(cache.hit(2, offset, &mut buf, 0)?);
        assert!(buf.iter().all(|&b| b == 2));
        Ok(())
    }

    fn published_file(
        dir: &std::path::Path,
        size: usize,
        write_size: usize,
    ) -> Result<(Store, u64, Vec<u8>)> {
        let uuid = uuid::Uuid::new_v4();
        let geometry = ZoneGeometry::new_v1(4, 256 << 20)?;
        let id = OnDiskIdentity::new_v1(uuid, geometry, 0, format!("sim-zbd:{uuid}"))?;
        let store = Store::create_v1(&dir.join(DATABASE_FILE), &id, 0, 0, Timestamp::now())?;
        let inode = store.create_file("sequential")?;
        let mut disk = Vec::with_capacity(size);
        for offset in (0..size).step_by(write_size) {
            let data = vec![(offset / write_size) as u8; write_size.min(size - offset)];
            store.write(inode, offset as u64, &data)?;
            let end = offset + data.len();
            while end - disk.len() >= 4 * MIB || (end == size && disk.len() < end) {
                let batch = store.pending_batch(4 * MIB, inode..=inode)?;
                assert!(!batch.is_empty());
                let (published, _) = store.commit_batch(&batch, 1, disk.len() as u64)?;
                assert!(published.into_iter().all(|live| live));
                for p in batch {
                    assert_eq!(p.offset, disk.len() as u64);
                    disk.extend_from_slice(&p.data);
                }
            }
        }
        assert_eq!(disk.len(), size);
        Ok((store, inode, disk))
    }

    fn sequential_loads(
        store: &Store,
        inode: u64,
        disk: &[u8],
        window: &mut ReadWindow,
    ) -> Result<Vec<(usize, usize)>> {
        let mut loads = Vec::new();
        for offset in (0..disk.len()).step_by(CHUNK) {
            let got = store.read_mapped(inode, offset as u64, CHUNK, |zone, off, buf, ahead| {
                assert_eq!(zone, 1);
                window.read(zone, off, buf, ahead, |requested, extra| {
                    let start = off as usize;
                    let split = start + requested.len();
                    let end = split + extra.len();
                    loads.push((start, end));
                    requested.copy_from_slice(&disk[start..split]);
                    extra.copy_from_slice(&disk[split..end]);
                    Ok(!extra.is_empty())
                })
            })?;
            assert_eq!(got, disk[offset..(offset + CHUNK).min(disk.len())]);
        }
        Ok(loads)
    }

    #[test]
    fn sequential_reads_do_not_reload_a_partial_request_at_the_extent_limit() -> Result<()> {
        const EXTENT: usize = 96 << 10;
        let dir = tempfile::tempdir()?;
        let (store, inode, disk) = published_file(dir.path(), 40 * EXTENT, EXTENT)?;
        let loads = sequential_loads(&store, inode, &disk, &mut ReadWindow::default())?;
        // The 32nd mapping ends at 3168 KiB, inside the request at 3072 KiB.
        assert_eq!(loads, [(0, CHUNK), (CHUNK, 3 * MIB), (3 * MIB, disk.len())]);
        Ok(())
    }

    #[test]
    fn alignment_is_relative_to_the_request_and_never_expands_the_suffix() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 13];
        let mut loads = Vec::new();
        // A short optional tail cannot justify reading a whole extra request.
        for (offset, len, ahead) in [(7, 13, 38), (20, 13, 25), (33, 13, 12), (46, 12, 0)] {
            window.read(1, offset, &mut out[..len], ahead, |requested, extra| {
                loads.push((offset, requested.len(), extra.len()));
                requested.fill(1);
                extra.fill(2);
                Ok(!extra.is_empty())
            })?;
            let expected = if offset == 33 { 2 } else { 1 };
            assert!(out[..len].iter().all(|&byte| byte == expected));
        }
        assert_eq!(loads, [(7, 13, 0), (20, 13, 13), (46, 12, 0)]);
        Ok(())
    }

    #[test]
    #[ignore = "large sequential read comparison with temporary redb stores"]
    fn profile_sequential_windows() -> Result<()> {
        for write_size in [MIB, CHUNK, 96 << 10] {
            let dir = tempfile::tempdir()?;
            let (store, inode, disk) = published_file(dir.path(), 192 * MIB, write_size)?;
            let loads = sequential_loads(&store, inode, &disk, &mut ReadWindow::default())?;
            let bytes: usize = loads.iter().map(|(lo, hi)| hi - lo).sum();
            let single = loads.iter().filter(|(lo, hi)| hi - lo == CHUNK).count();
            println!(
                "window={} MiB write={} KiB loads={} demand_only={single} read={} KiB",
                WINDOW / MIB,
                write_size >> 10,
                loads.len(),
                bytes >> 10
            );
            assert_eq!(bytes, disk.len());
        }
        Ok(())
    }

    #[test]
    #[ignore = "compare interleaved read streams under the shared device budget"]
    fn profile_interleaved_windows() -> Result<()> {
        const SIZE: usize = 32 * MIB;
        for (count, mib) in [(1, 16), (2, 16), (4, 8), (8, 4), (16, 2), (32, 1)] {
            let (loads, bytes) = grouped_reads(count, SIZE, CHUNK, false)?;
            assert_eq!(bytes, count * SIZE);
            assert_eq!(loads, count * (1 + (SIZE - CHUNK).div_ceil(mib * MIB)));
        }
        Ok(())
    }

    #[test]
    #[ignore = "large-file replay with staggered pairs and 256 MiB zones"]
    fn profile_grouped_windows() -> Result<()> {
        for (count, mib) in [(1, 4096), (2, 512), (4, 256), (8, 256)] {
            check_staggered_pairs(count, mib * MIB, MIB)?;
        }
        Ok(())
    }

    #[test]
    fn sequential_reads_share_checks_across_published_extents() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (store, inode, disk) = published_file(dir.path(), 24 * MIB, MIB)?;
        assert_eq!(store.inspect()?.zone_extents.len(), 24);
        // An unaligned demand ends a window inside an extent.
        let mut reads = 0;
        let got = store.read(inode, 17, disk.len(), |zone, off, buf| {
            assert_eq!(zone, 1);
            assert!(buf.len() <= WINDOW);
            reads += 1;
            buf.copy_from_slice(&disk[off as usize..off as usize + buf.len()]);
            Ok(())
        })?;
        assert_eq!(got, disk[17..]);
        assert_eq!(reads, 2);

        let mut window = ReadWindow::default();
        let loads = sequential_loads(&store, inode, &disk, &mut window)?;
        let boundary = CHUNK + 16 * MIB;
        assert_eq!(
            loads,
            [(0, CHUNK), (CHUNK, boundary), (boundary, disk.len())]
        );

        // The last window spans this overwrite. Resolve the new snapshot first,
        // even when all remaining on-disk bytes can be served by that window.
        let at = 22 * MIB as u64;
        store.write(inode, at, b"new")?;
        store.truncate(inode, at + 5)?;
        let got = store.read_mapped(inode, at - 1, CHUNK, |zone, off, buf, ahead| {
            window.read(zone, off, buf, ahead, |_, _| {
                anyhow::bail!("unexpected reload")
            })
        })?;
        assert_eq!(got, b"\x15new\x16\x16");
        Ok(())
    }

    #[test]
    fn interleaved_streams_reuse_independent_ranges_until_reset() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        let mut loads = 0;
        for block in 0..8 {
            for file in 0..16 {
                let offset = file * 65536 + block * 4096;
                window.read(
                    1,
                    offset,
                    &mut out,
                    (7 - block) * 4096,
                    |requested, extra| {
                        loads += 1;
                        requested.fill(file as u8);
                        extra.fill(file as u8);
                        Ok(true)
                    },
                )?;
                assert_eq!(out, [file as u8; 4096]);
            }
        }
        assert_eq!(loads, 32);
        window.clear();
        for file in 0..16 {
            window.read(1, file * 65536 + 8192, &mut out, 0, |requested, _| {
                requested.fill(99);
                Ok(false)
            })?;
            assert_eq!(out, [99; 4096]);
        }
        Ok(())
    }

    #[test]
    fn failed_fill_and_other_zones_never_supply_bytes() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        window.read(1, 0, &mut out, u64::MAX, |_, extra| {
            assert!(extra.is_empty());
            Ok(false)
        })?;
        window.read(1, 4096, &mut out, u64::MAX, |requested, extra| {
            assert_eq!(requested.len() + extra.len(), WINDOW);
            requested.fill(1);
            extra.fill(2);
            Ok(false)
        })?;
        assert_eq!(out, [1; 4096]);
        let error = window
            .read(1, 8192, &mut out, 4096, |_, _| {
                anyhow::bail!("demand read failed")
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "demand read failed");
        for offset in [0, 4096] {
            window.read(1, offset, &mut out, 4096, |_, extra| {
                extra.fill(3);
                Ok(true)
            })?;
        }
        window.read(2, 8192, &mut out, 4096, |requested, extra| {
            assert!(extra.is_empty());
            requested.fill(4);
            Ok(false)
        })?;
        assert_eq!(out, [4; 4096]);
        Ok(())
    }

    #[test]
    fn alternating_pairs_keep_both_zones_hot() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        let mut fills = Vec::new();
        let pairs = [
            (1, 0),
            (1, 1),
            (2, 0),
            (2, 1),
            (1, 2),
            (1, 3),
            (2, 2),
            (2, 3),
            (2, 4),
        ];
        for (i, (zone, block)) in pairs.into_iter().enumerate() {
            window.read(zone, block * 4096, &mut out, 8192, |_, extra| {
                if !extra.is_empty() {
                    fills.push(i);
                }
                Ok(!extra.is_empty())
            })?;
        }
        assert_eq!(fills, [1, 3, 8]);
        Ok(())
    }

    #[test]
    fn eviction_delays_speculation_and_bounds_live_buffers() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        for zone in 1..=STREAMS as u32 + 1 {
            for block in 0..3 {
                window.read(zone, block * 4096, &mut out, 8192, |_, extra| {
                    let expected = if zone > STREAMS as u32 { 2 } else { 1 };
                    assert_eq!(!extra.is_empty(), block == expected);
                    Ok(true)
                })?;
                assert!(window.streams.len() <= STREAMS);
            }
        }
        window.read(1, 8192, &mut out, 0, |buf, _| {
            buf.fill(7);
            Ok(false)
        })?;
        assert_eq!(out, [7; 4096]);
        Ok(())
    }

    #[test]
    fn queued_reads_can_arrive_out_of_order_inside_one_extent() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut loads = Vec::new();
        let mut out = vec![0; CHUNK];
        let next = WINDOW / CHUNK;
        for i in [0, 1, 3, 2, 4, 5, 7, 6, next, next + 1] {
            let offset = i * CHUNK;
            let ahead = WINDOW - offset % WINDOW - CHUNK;
            window.read(1, offset as u64, &mut out, ahead as u64, |buf, extra| {
                loads.push((offset, buf.len() + extra.len()));
                buf.fill(i as u8);
                for (j, chunk) in extra.chunks_mut(CHUNK).enumerate() {
                    chunk.fill((i + 1 + j) as u8);
                }
                Ok(true)
            })?;
            assert!(out.iter().all(|&b| b == i as u8));
        }
        assert_eq!(
            loads,
            [(0, CHUNK), (CHUNK, WINDOW - CHUNK), (WINDOW, WINDOW)]
        );
        Ok(())
    }

    #[test]
    fn window_sizes_follow_each_interleaving_threshold() -> Result<()> {
        let mut out = vec![0; CHUNK];
        let mut observed = Vec::new();
        for count in [1, 2, 3, 4, 5, 8, 9, 16, 17, 32] {
            let mut window = ReadWindow::default();
            for zone in 1..=count {
                window.read(zone, 0, &mut out, u64::MAX, |_, extra| {
                    assert!(extra.is_empty());
                    Ok(false)
                })?;
            }
            window.read(1, CHUNK as u64, &mut out, u64::MAX, |requested, extra| {
                observed.push(requested.len() + extra.len());
                Ok(true)
            })?;
        }
        assert_eq!(observed, [16, 16, 8, 8, 4, 4, 2, 2, 1, 1].map(|n| n * MIB));
        Ok(())
    }

    fn grouped_reads(
        count: usize,
        size: usize,
        burst: usize,
        warm: bool,
    ) -> Result<(usize, usize)> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let (mut loads, mut bytes, mut peak) = (0, 0, 0);
        let mut start = 0;
        while start < size {
            // A pair alternates for one burst before the next pair runs.
            // Optionally let every stream establish its first window together.
            let step = if warm && start < 2 * CHUNK {
                CHUNK
            } else {
                burst
            };
            let end = size.min(start + step);
            for first in (0..count).step_by(2) {
                for offset in (start..end).step_by(CHUNK) {
                    for reader in first..count.min(first + 2) {
                        let zone = (offset / ZONE * count + reader + 1) as u32;
                        let pos = offset % ZONE;
                        let ahead = ((size - offset).min(ZONE - pos) - CHUNK) as u64;
                        window.read(zone, pos as u64, &mut out, ahead, |buf, extra| {
                            loads += 1;
                            bytes += buf.len() + extra.len();
                            buf.fill(zone as u8);
                            extra.fill(zone as u8);
                            Ok(!extra.is_empty())
                        })?;
                        assert_eq!([out[0], out[CHUNK - 1]], [zone as u8; 2]);
                        let used: usize = window.streams.iter().map(|s| s.bytes.capacity()).sum();
                        peak = peak.max(used);
                    }
                }
            }
            start = end;
        }
        println!(
            "streams={count} warm={warm} burst={} KiB loads={loads} demand={} KiB read={} KiB peak={} KiB",
            burst >> 10,
            (count * size) >> 10,
            bytes >> 10,
            peak >> 10
        );
        assert!(peak <= 32 * MIB);
        Ok((loads, bytes))
    }

    #[test]
    fn late_hit_on_a_finished_run_does_not_create_a_ninth_reader() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        for block in 0..2 {
            for zone in 1..=8 {
                let pos = block * CHUNK;
                let end = if zone == 1 { 4 * MIB + CHUNK } else { ZONE };
                window.read(
                    zone,
                    pos as u64,
                    &mut out,
                    (end - pos - CHUNK) as u64,
                    |_, extra| {
                        extra.fill(zone as u8);
                        Ok(!extra.is_empty())
                    },
                )?;
            }
        }
        // The last two demands of the first run arrive in reverse order.
        for back in [0, CHUNK] {
            window.read(1, (4 * MIB - back) as u64, &mut out, back as u64, |_, _| {
                anyhow::bail!("the verified tail should still be cached")
            })?;
            assert_eq!(out[0], 1);
        }
        // The same reader continues at a physically disconnected location.
        let mut loads = Vec::new();
        for pos in [0, CHUNK] {
            window.read(9, pos as u64, &mut out, WINDOW as u64, |buf, extra| {
                loads.push(buf.len() + extra.len());
                Ok(!extra.is_empty())
            })?;
        }
        assert_eq!(loads, [CHUNK, 4 * MIB]);
        Ok(())
    }

    #[test]
    fn competing_physical_neighbor_preserves_the_previous_tail() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let mut loads = Vec::new();
        for block in 0..2 {
            window.read(
                2,
                (block * CHUNK) as u64,
                &mut out,
                WINDOW as u64,
                |_, extra| Ok(!extra.is_empty()),
            )?;
        }
        for (block, ahead) in [(0, 2 * CHUNK), (1, CHUNK), (3, WINDOW), (2, 0)] {
            window.read(
                1,
                (block * CHUNK) as u64,
                &mut out,
                ahead as u64,
                |buf, extra| {
                    loads.push((block, buf.len() + extra.len()));
                    extra.fill(7);
                    Ok(!extra.is_empty())
                },
            )?;
        }
        assert_eq!(loads, [(0, CHUNK), (1, 2 * CHUNK), (3, CHUNK)]);
        assert_eq!(out[0], 7);
        Ok(())
    }

    #[test]
    fn simultaneous_run_ends_preserve_shares_only_during_the_transition() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        for pos in [0, CHUNK, 4 * MIB] {
            for zone in 1..=8 {
                window.read(
                    zone,
                    pos as u64,
                    &mut out,
                    (4 * MIB - pos) as u64,
                    |_, extra| Ok(!extra.is_empty()),
                )?;
            }
        }
        // Only the first of the eight readers has reached its next run.
        let mut loads = Vec::new();
        for pos in (0..20 * MIB).step_by(CHUNK) {
            window.read(9, pos as u64, &mut out, WINDOW as u64, |buf, extra| {
                loads.push(buf.len() + extra.len());
                Ok(!extra.is_empty())
            })?;
        }
        assert_eq!(loads[1], 4 * MIB);
        assert_eq!(loads.last(), Some(&WINDOW));
        Ok(())
    }

    #[test]
    fn stagger_short_runs_without_extra_loads_or_bytes() -> Result<()> {
        for readers in [4, 8] {
            let mut window = ReadWindow::default();
            let mut out = vec![0; CHUNK];
            let target = BUDGET / readers;
            let size = CHUNK + target + 3 * MIB;
            let (mut loads, mut bytes, mut peak) = (0, 0, 0);
            for pos in (0..size).step_by(CHUNK) {
                let mut wave = 0;
                for zone in 1..=readers as u32 {
                    window.read(
                        zone,
                        pos as u64,
                        &mut out,
                        (size - pos - CHUNK) as u64,
                        |buf, extra| {
                            loads += 1;
                            wave += buf.len() + extra.len();
                            Ok(!extra.is_empty())
                        },
                    )?;
                }
                peak = peak.max(wave);
                bytes += wave;
            }
            assert_eq!(bytes, readers * size);
            assert_eq!(loads, readers * 3);
            assert!(
                peak < readers * target,
                "{readers} readers loaded {peak} bytes together"
            );
        }
        Ok(())
    }

    #[test]
    fn reverse_start_does_not_give_two_readers_three_shares() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let mut fills = Vec::new();
        for (zone, block) in [(2, 0), (1, 1), (2, 1), (1, 0), (1, 2)] {
            window.read(
                zone,
                block * CHUNK as u64,
                &mut out,
                WINDOW as u64,
                |buf, extra| {
                    if !extra.is_empty() {
                        fills.push(buf.len() + extra.len());
                    }
                    buf.fill(block as u8);
                    Ok(!extra.is_empty())
                },
            )?;
            assert_eq!(out[0], block as u8);
        }
        assert_eq!(fills, [WINDOW, WINDOW]);
        Ok(())
    }

    #[test]
    fn a_delayed_pair_does_not_prefetch_an_already_buffered_suffix() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let mut loads = Vec::new();
        for i in [2, 3, 0, 1, 4, 5] {
            let pos = i * CHUNK;
            window.read(1, pos as u64, &mut out, WINDOW as u64, |buf, extra| {
                loads.push((pos, pos + buf.len() + extra.len()));
                buf.fill(i as u8);
                for (j, chunk) in extra.chunks_mut(CHUNK).enumerate() {
                    chunk.fill((i + j + 1) as u8);
                }
                Ok(!extra.is_empty())
            })?;
            assert_eq!(out[0], i as u8);
        }
        assert_eq!(loads.len(), 4);
        assert!(loads[3].1 <= 4 * CHUNK, "{loads:?}");
        Ok(())
    }

    #[test]
    fn a_reader_before_a_cached_range_can_prefetch_the_gap() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let mut loads = Vec::new();
        for offset in [
            8 * MIB,
            8 * MIB + CHUNK,
            0,
            CHUNK,
            2 * CHUNK,
            8 * MIB + 2 * CHUNK,
        ] {
            window.read(1, offset as u64, &mut out, WINDOW as u64, |buf, extra| {
                loads.push((offset, offset + buf.len() + extra.len()));
                Ok(!extra.is_empty())
            })?;
        }
        assert_eq!(loads.len(), 4, "{loads:?}");
        assert!((8 * MIB..=8 * MIB + 2 * CHUNK).contains(&loads[3].1));
        Ok(())
    }

    #[test]
    fn reordered_requests_keep_the_active_readers_window_size() -> Result<()> {
        check_reordered(4, 64 * MIB, 8 * MIB)?;
        check_reordered(8, 64 * MIB, 4 * MIB)
    }

    #[test]
    #[ignore = "interleaved physical runs with splits and reordered requests"]
    fn profile_segmented_windows() -> Result<()> {
        const RUN: usize = 13 * MIB;
        for readers in [4, 8] {
            let target = BUDGET / readers;
            let mut window = ReadWindow::default();
            let mut out = vec![0; CHUNK];
            let (mut loads, mut bytes, mut peak) = (0, 0, 0);
            let (mut full, mut two) = (0, 0);
            let mut spans = Vec::new();
            let mut starts = vec![0; readers];
            for i in 0..ZONE / CHUNK {
                for (reader, start) in starts.iter_mut().enumerate() {
                    // Count all serialized device bytes from this reader's
                    // first to last chunk of a 1 MiB request, including peers.
                    if i % 8 == 0 {
                        *start = bytes;
                    }
                    let block = i ^ usize::from((i / 2 + reader + 1) % 7 == 0);
                    let pos = block * CHUNK;
                    let physical = (pos / RUN * readers + reader) * RUN + pos % RUN;
                    let zone = (physical / ZONE + 1) as u32;
                    let off = physical % ZONE;
                    let available = (RUN - pos % RUN).min(ZONE - off).min(ZONE - pos);
                    let split = (block + 7 * reader + 1) % 12 == 0;
                    let first = if split { 4096 } else { CHUNK };
                    for (lo, hi) in [(0, first), (first, CHUNK)] {
                        if lo == hi {
                            continue;
                        }
                        window.read(
                            zone,
                            (off + lo) as u64,
                            &mut out[lo..hi],
                            (available - hi) as u64,
                            |buf, extra| {
                                let len = buf.len() + extra.len();
                                loads += 1;
                                bytes += len;
                                full += usize::from(len == target);
                                two += usize::from(len == 2 * MIB);
                                buf.fill(reader as u8);
                                extra.fill(reader as u8);
                                Ok(!extra.is_empty())
                            },
                        )?;
                        assert_eq!([out[lo], out[hi - 1]], [reader as u8; 2]);
                        let used: usize = window.streams.iter().map(|s| s.bytes.capacity()).sum();
                        peak = peak.max(used);
                    }
                    if i % 8 == 7 {
                        spans.push(bytes - *start);
                    }
                }
            }
            spans.sort_unstable();
            let p99 = spans[(spans.len() - 1) * 99 / 100];
            println!(
                "segmented readers={readers} loads={loads} target={full} 2MiB={two} read={} KiB peak={} KiB p99_span={} KiB",
                bytes >> 10,
                peak >> 10,
                p99 >> 10
            );
            assert!(peak <= BUDGET);
            assert!(bytes <= readers * ZONE + BUDGET);
            assert!(full > two);
            // Bound bursts as well as totals on this fixed request order.
            assert!(p99 <= BUDGET + readers * CHUNK);
        }
        Ok(())
    }

    #[test]
    #[ignore = "one full zone per reader with adjacent request swaps"]
    fn profile_reordered_windows() -> Result<()> {
        for (readers, mib) in [(1, 16), (2, 16), (4, 8), (8, 4)] {
            check_reordered(readers, ZONE, mib * MIB)?;
        }
        Ok(())
    }

    fn check_reordered(readers: usize, size: usize, target: usize) -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let (mut bytes, mut loads, mut peak) = (0, 0, 0);
        let mut full = vec![0; readers];
        for i in 0..size / CHUNK {
            for (reader, hits) in full.iter_mut().enumerate() {
                // Swap one pair in seven, staggered by reader. Some swaps
                // cross a refill boundary. No holes, seeks or repeated reads.
                let swap = (i / 2 + reader) % 7 == 0;
                let block = i ^ usize::from(swap);
                let pos = block * CHUNK;
                let zone = reader as u32 + 1;
                let ahead = (size - pos - CHUNK) as u64;
                let mark = |idx: usize| (idx + reader) as u8;
                window.read(zone, pos as u64, &mut out, ahead, |buf, extra| {
                    let len = buf.len() + extra.len();
                    bytes += len;
                    loads += 1;
                    if pos >= size / 2 && size - pos >= target && !extra.is_empty() {
                        assert_eq!(len, target, "zone {zone} at {pos}");
                        *hits += 1;
                    }
                    buf.fill(mark(block));
                    for (j, chunk) in extra.chunks_mut(CHUNK).enumerate() {
                        chunk.fill(mark(block + j + 1));
                    }
                    Ok(!extra.is_empty())
                })?;
                assert_eq!([out[0], out[CHUNK - 1]], [mark(block); 2]);
                let used: usize = window.streams.iter().map(|s| s.bytes.capacity()).sum();
                peak = peak.max(used);
            }
        }
        println!(
            "readers={readers} demand={} KiB read={} KiB loads={loads} peak={} KiB steady={} MiB fills={full:?}",
            (readers * size) >> 10,
            bytes >> 10,
            peak >> 10,
            target / MIB
        );
        assert!(peak <= 32 * MIB);
        assert!(full.iter().all(|&n| n >= size / 2 / target - 1));
        // Bound the demand-only misses as well as speculative reads.
        let ideal = readers * (1 + size / target);
        assert!(loads <= ideal + ideal / 4);
        assert!(bytes <= readers * size + readers * size / 100);
        Ok(())
    }

    #[test]
    fn changing_reader_order_does_not_reload_sequential_data() -> Result<()> {
        const SIZE: usize = 32 * MIB;
        for (count, per_stream) in [(1, 3), (2, 3), (4, 5), (8, 9)] {
            let (loads, bytes) = grouped_reads(count, SIZE, MIB, true)?;
            assert_eq!(bytes, count * SIZE);
            assert_eq!(loads, count * per_stream);
        }
        Ok(())
    }

    #[test]
    fn late_readers_do_not_repeatedly_displace_active_pairs() -> Result<()> {
        for (count, burst) in [(4, MIB), (8, MIB), (8, 6 * MIB)] {
            check_staggered_pairs(count, 32 * MIB, burst)?;
        }
        Ok(())
    }

    fn check_staggered_pairs(count: usize, size: usize, burst: usize) -> Result<()> {
        let (loads, bytes) = grouped_reads(count, size, burst, false)?;
        // One demand read per Zone, then full windows. The first pair can
        // use 16 MiB each before any others arrive. Allow at most one budget
        // of extra reads per downshift (16 -> 8 -> 4 MiB) in these traces.
        let ideal = size.div_ceil(ZONE) + size / WINDOW.min(BUDGET / count);
        let tiers = count.ilog2().saturating_sub(1) as usize;
        assert!(bytes <= count * size + tiers * BUDGET);
        assert!(loads <= count * (ideal + 2 * tiers));
        Ok(())
    }

    #[test]
    fn completed_zones_do_not_reduce_the_next_pair_of_windows() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let mut loads = 0;
        for pair in [[1, 2], [3, 4]] {
            for offset in (0..16 * MIB).step_by(CHUNK) {
                for zone in pair {
                    let ahead = (16 * MIB - offset - CHUNK) as u64;
                    window.read(zone, offset as u64, &mut out, ahead, |_, extra| {
                        loads += 1;
                        Ok(!extra.is_empty())
                    })?;
                }
            }
        }
        assert_eq!(loads, 8);
        Ok(())
    }

    #[test]
    fn a_split_request_does_not_double_count_both_readers() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let mut loads = Vec::new();
        for offset in (0..32 * MIB).step_by(CHUNK) {
            // A 124 KiB refill leaves a partial hit just before 16 MiB.
            let first = if offset == 0 { 4096 } else { CHUNK };
            for zone in [1, 2] {
                for (start, end) in [(0, first), (first, CHUNK)] {
                    if start == end {
                        continue;
                    }
                    let pos = offset + start;
                    let ahead = (32 * MIB - offset - end) as u64;
                    window.read(
                        zone,
                        pos as u64,
                        &mut out[start..end],
                        ahead,
                        |buf, extra| {
                            loads.push((pos, buf.len() + extra.len()));
                            Ok(!extra.is_empty())
                        },
                    )?;
                }
            }
        }
        assert_eq!(&loads[4..6], &[(16 * MIB - CHUNK, CHUNK); 2]);
        assert_eq!(&loads[6..], &[(16 * MIB, 16 * MIB); 2]);
        Ok(())
    }

    #[test]
    fn paired_requests_do_not_evict_every_other_reader() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let mut loads = 0;
        let mut bytes = 0;
        // Each of four readers issues two adjacent reads before the next
        // reader runs. Refill boundaries also fall inside these pairs.
        for pair in 0..40 {
            for reader in 0..4 {
                for block in [2 * pair, 2 * pair + 1] {
                    let offset = reader * 64 * MIB + block * CHUNK;
                    window.read(1, offset as u64, &mut out, u64::MAX, |buf, extra| {
                        loads += 1;
                        bytes += buf.len() + extra.len();
                        buf.fill(reader as u8);
                        extra.fill(reader as u8);
                        Ok(!extra.is_empty())
                    })?;
                    assert_eq!(out[0], reader as u8);
                }
            }
        }
        // Allow each reader to warm up twice and refill once.
        println!("paired readers: {loads} loads, {} KiB", bytes >> 10);
        assert!(loads <= 20, "{loads} loads, {} MiB", bytes / MIB);
        Ok(())
    }

    #[test]
    fn filling_a_whole_small_window_in_one_burst_does_not_imply_a_single_reader() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        for block in 0..2 {
            for zone in 1..=17 {
                window.read(
                    zone,
                    block * CHUNK as u64,
                    &mut out,
                    u64::MAX,
                    |_, extra| Ok(!extra.is_empty()),
                )?;
            }
        }
        let mut fills = Vec::new();
        for block in 2..=137 {
            window.read(
                1,
                block * CHUNK as u64,
                &mut out,
                u64::MAX,
                |requested, extra| {
                    fills.push((block, requested.len() + extra.len()));
                    Ok(true)
                },
            )?;
        }
        assert_eq!(fills[0], (9, MIB));
        assert_eq!(fills.last(), Some(&(137, 16 * MIB)));
        Ok(())
    }

    #[test]
    fn an_exact_demand_can_outgrow_the_smallest_tier_after_others_go_idle() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; MIB];
        for zone in 1..=17 {
            window.read(zone, 0, &mut out, u64::MAX, |_, _| Ok(false))?;
        }
        for (block, expected) in [(1, 0), (2, 15 * MIB)] {
            window.read(1, block * MIB as u64, &mut out, u64::MAX, |_, extra| {
                assert_eq!(extra.len(), expected);
                Ok(!extra.is_empty())
            })?;
        }
        Ok(())
    }

    #[test]
    fn a_stream_shrinks_and_recovers_when_competing_reads_stop() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = vec![0; CHUNK];
        let mut offset = 0;
        let mut peers = 2..;
        for (other_streams, limit) in [(0, CHUNK), (1, 16 * MIB), (8, 2 * MIB), (0, 16 * MIB)] {
            for zone in peers.by_ref().take(other_streams) {
                window.read(zone, 0, &mut out, 0, |_, _| Ok(false))?;
            }
            window.read(1, offset, &mut out, u64::MAX, |requested, extra| {
                assert_eq!(requested.len() + extra.len(), limit);
                Ok(!extra.is_empty())
            })?;
            assert!(window.streams.back().unwrap().bytes.capacity() <= limit);
            offset += limit as u64;
        }
        Ok(())
    }

    #[test]
    fn large_windows_share_the_device_budget_without_starving_interleaved_reads() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        // Fill several large windows, then interleave more independent streams.
        let large = (BUDGET / WINDOW) as u32;
        for (zones, blocks) in [(1..=large, 0..2), (large + 1..=large + 16, 0..3)] {
            for block in blocks {
                for zone in zones.clone() {
                    window.read(
                        zone,
                        block * 4096,
                        &mut out,
                        u64::MAX,
                        |requested, extra| {
                            assert!(block < 2, "lost prefetched bytes for zone {zone}");
                            requested.fill(zone as u8);
                            extra.fill(zone as u8);
                            Ok(!extra.is_empty())
                        },
                    )?;
                    assert_eq!(out, [zone as u8; 4096]);
                    let bytes: usize = window.streams.iter().map(|s| s.bytes.capacity()).sum();
                    assert!(bytes <= 32 << 20, "allocated {bytes} bytes");
                }
            }
        }
        Ok(())
    }
}
