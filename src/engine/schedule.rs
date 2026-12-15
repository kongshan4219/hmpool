//! Volatile hints only. Always select fresh staged records under the admission lock.
use super::*;
use std::ops::RangeInclusive;
use std::time::Instant;

const TURN_BYTES: usize = 64 * 1024 * 1024;

#[derive(Default)]
pub(super) struct FlushSchedule {
    target: Option<u64>,
    last_write: Option<Instant>,
    sweep: Option<RangeInclusive<u64>>,
    turn: Option<(u64, usize)>,
    closed: Option<u64>,
    preferred: bool,
}

impl FlushSchedule {
    pub(super) fn admitted(&mut self, bytes: u64, limit: u64) {
        self.last_write = Some(Instant::now());
        // Leave tiny quotas on pressure/timer flushing. Starting a burst before
        // even one batch can accumulate would force small physical writes.
        if limit >= 2 * BATCH_BYTES as u64 && bytes >= limit.div_ceil(2) {
            self.target = Some(limit / 4);
        } else if self.target == Some(0) {
            self.target = None;
        }
    }

    pub(super) fn running(&self) -> bool {
        self.target.is_some()
    }

    #[cfg(any(target_os = "linux", test))]
    pub(super) fn admitted_group(&mut self, bytes: u64, limit: u64, group: u64) {
        self.admitted(bytes, limit);
        // Concurrent large producers can consume the remaining headroom in
        // only a few commits. Start one batch above the usual low water,
        // provided at least four batches can remain for file selection.
        let batch = BATCH_BYTES as u64;
        let low = limit / 4;
        if group >= batch / 2 && low >= 4 * batch && bytes >= low + batch {
            self.target.get_or_insert(low);
        }
    }

    #[cfg(any(test, target_os = "linux"))]
    pub(super) fn note_closed(&mut self, inode: u64) {
        if self.turn.is_none_or(|(active, _)| active != inode) {
            self.closed = Some(inode);
        }
    }

    pub(super) fn timer(&mut self, interval: Duration) {
        // Under ongoing writes the timer still gives one batch a chance.
        // After an idle interval, finish the tail without sleeping per batch.
        if self.last_write.is_none_or(|t| t.elapsed() >= interval) {
            self.target.get_or_insert(0);
        }
    }

    pub(super) fn select(&mut self, store: &Store, limit: usize) -> Result<Vec<Pending>> {
        if let Some((inode, remaining)) = self.turn {
            let batch = store.pending_batch(limit.min(remaining), inode..=inode)?;
            if !batch.is_empty() {
                return Ok(batch);
            }
            self.turn = None;
        }
        // A recent last close may finish one stream sooner. Always interleave
        // a regular turn and leave its cursor untouched by the preference.
        if !self.preferred
            && let Some(inode) = self.closed.take()
        {
            let batch = store.pending_batch(limit, inode..=inode)?;
            if batch.iter().any(|p| p.data.len() > ALIGN as usize) {
                self.preferred = true;
                return Ok(batch);
            }
        }
        self.preferred = false;
        if let Some(range) = self.sweep.clone() {
            let batch = store.pending_batch(limit, range)?;
            if !batch.is_empty() {
                return Ok(batch);
            }
        }
        // Bound each sweep so a stream of newly created files cannot delay
        // wrapping back to a writer that already exhausted its turn.
        let Some(end) = store.last_pending_inode()? else {
            return Ok(Vec::new());
        };
        self.sweep = Some(0..=end);
        store.pending_batch(limit, 0..=end)
    }

    pub(super) fn published(&mut self, batch: &[Pending], store: &Store) -> Result<()> {
        let inode = batch.last().unwrap().inode;
        if !self.preferred
            && let Some(range) = &self.sweep
        {
            let end = *range.end();
            self.sweep = (inode < end).then(|| inode + 1..=end);
        }
        let remaining = self.turn.map_or(TURN_BYTES, |(_, bytes)| bytes)
            - batch.iter().map(|p| p.data.len()).sum::<usize>();
        // Retain the existing cross-file packing of single-block records.
        self.turn = (remaining > 0
            && remaining.is_multiple_of(ALIGN as usize)
            && batch.iter().any(|p| p.data.len() > ALIGN as usize))
        .then_some((inode, remaining));
        if let Some(target) = self.target
            && target > 0
            && store.space_usage(None, None)?.staged_bytes <= target
        {
            self.target = None;
        }
        Ok(())
    }
}

impl Engine {
    #[cfg(target_os = "linux")]
    pub(crate) fn note_closed(&self, inode: u64) {
        // A read-only close need not wait behind a metadata commit.
        if let Ok(mut state) = self.control.state.try_lock() {
            state.schedule.note_closed(inode);
        }
    }
}
