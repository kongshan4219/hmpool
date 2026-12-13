//! Each staged record, including remnants of cuts, reserves its own padded space.
//! Track the two totals in memory. The v1 staged table is the only recovery source.
use super::*;

#[cfg(test)]
std::thread_local! {
    pub(super) static FULL_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Default, Clone, Copy)]
pub(super) struct UsageDelta {
    pub(super) added: SpaceUsage,
    pub(super) removed: SpaceUsage,
}

#[derive(Default, Debug, Copy, Clone, Eq, PartialEq)]
pub struct SpaceUsage {
    /// Logical bytes charged to the cache, including an obsolete in-flight snapshot.
    pub staged_bytes: u64,
    /// Future physical bytes required, excluding an already-charged in-flight append
    /// only to the extent that publishing it will reduce the remaining append cost.
    pub reserved_bytes: u64,
}

const _: () = assert!((STAGING_CHUNK as u64).is_multiple_of(ALIGN));

impl SpaceUsage {
    pub(super) fn add_record(&mut self, length: u64) -> Result<()> {
        let padded = length
            .checked_next_multiple_of(ALIGN)
            .context("append padding overflow")?;
        self.reserved_bytes = self
            .reserved_bytes
            .checked_add(padded)
            .context("append reservation overflow")?;
        self.staged_bytes = self
            .staged_bytes
            .checked_add(length)
            .context("cache reservation overflow")?;
        Ok(())
    }

    fn apply(self, delta: UsageDelta) -> Result<Self> {
        let update = |total: u64, removed, added| {
            total
                .checked_sub(removed)
                .and_then(|n| n.checked_add(added))
                .ok_or(StorageError::CorruptMetadata)
        };
        Ok(Self {
            staged_bytes: update(
                self.staged_bytes,
                delta.removed.staged_bytes,
                delta.added.staged_bytes,
            )?,
            reserved_bytes: update(
                self.reserved_bytes,
                delta.removed.reserved_bytes,
                delta.added.reserved_bytes,
            )?,
        })
    }
}

impl Store {
    // Take the read snapshot under the same lock as publication of a new total.
    // The mutex never protects a projected write or any device I/O.
    fn usage_snapshot(&self) -> Result<(redb::ReadTransaction, SpaceUsage)> {
        let mut cache = self
            .usage
            .lock()
            .map_err(|_| StorageError::CorruptMetadata)?;
        let tx = self.begin_read()?;
        if let Some(total) = *cache {
            return Ok((tx, total));
        }
        let mut total = SpaceUsage::default();
        #[cfg(test)]
        FULL_SCANS.set(FULL_SCANS.get() + 1);
        for row in tx.open_table(STAGED)?.iter()? {
            total.add_record(row?.1.value().1.len() as u64)?;
        }
        *cache = Some(total);
        Ok((tx, total))
    }

    pub(super) fn commit_staged(&self, tx: WriteTransaction, delta: UsageDelta) -> Result<()> {
        let mut cache = self
            .usage
            .lock()
            .map_err(|_| StorageError::CorruptMetadata)?;
        let next = cache.take().map(|total| total.apply(delta)).transpose()?;
        // If sync fails the root may be uncertain. Never reuse either estimate.
        tx.commit().map_err(map_commit_err)?;
        *cache = next;
        Ok(())
    }

    /// Only a cut *inside* the still-publishable staged record can increase either
    /// charge. Returning None lets ordinary shrinks release even a legacy overcommit.
    pub(crate) fn shrink_usage(
        &self,
        inode: u64,
        eof: u64,
        batch: &[Pending],
    ) -> Result<Option<SpaceUsage>> {
        let Some(flight) = batch
            .iter()
            .rev()
            .find(|p| p.inode == inode && eof > p.offset)
        else {
            return Ok(None);
        };
        let (tx, total) = self.usage_snapshot()?;
        let staged = tx.open_table(STAGED)?;
        let Some(record) = staged.get((inode, flight.offset))? else {
            return Ok(None);
        };
        let (generation, bytes) = record.value();
        if eof - flight.offset >= bytes.len() as u64
            || generation != flight.generation
            || !bytes.starts_with(&flight.data)
        {
            return Ok(None);
        }

        total
            .project(&tx, Some((inode, eof, u64::MAX)), batch)
            .map(Some)
    }

    /// Project the committed staged view plus an optional write, without advancing any
    /// counters or holding a write transaction. The scheduler serializes projection with
    /// admission and supplies `flight` only when it accounts for that append separately.
    pub fn space_usage(
        &self,
        write: Option<(u64, u64, usize)>,
        flight: Option<&Pending>,
    ) -> Result<SpaceUsage> {
        self.batch_usage(write, flight.map_or(&[], std::slice::from_ref))
    }

    pub(crate) fn batch_usage(
        &self,
        write: Option<(u64, u64, usize)>,
        batch: &[Pending],
    ) -> Result<SpaceUsage> {
        let (tx, total) = self.usage_snapshot()?;
        let overwrite = if let Some((inode, start, len)) = write {
            let len = len as u64;
            let end = start.checked_add(len).ok_or(StorageError::FileTooLarge)?;
            let attr = load_inode(&tx.open_table(INODES)?, inode)?;
            attr.require_regular_file()?;
            // At or past EOF no existing record can be split. Avoid loading
            // the preceding value (up to 1 MiB) on every quota retry.
            (len != 0 && start < attr.size).then_some((inode, start, end))
        } else {
            None
        };
        let mut usage = total.project(&tx, overwrite, batch)?;
        if let Some((_, _, len)) = write {
            usage.add_record(len as u64)?;
        }
        Ok(usage)
    }
}

impl SpaceUsage {
    fn project(
        self,
        tx: &redb::ReadTransaction,
        overwrite: Option<(u64, u64, u64)>,
        batch: &[Pending],
    ) -> Result<SpaceUsage> {
        let staged = tx.open_table(STAGED)?;
        let mut delta = UsageDelta::default();
        // The immediate predecessor is the only possible overlap to the left.
        if let Some((inode, lo, hi)) = overwrite {
            let prev = staged.range((inode, 0)..(inode, lo))?.next_back();
            for row in prev
                .into_iter()
                .chain(staged.range((inode, lo)..(inode, hi))?)
            {
                let (key, value) = row?;
                let start = key.value().1;
                let length = value.value().1.len() as u64;
                let end = start
                    .checked_add(length)
                    .ok_or(StorageError::CorruptMetadata)?;
                if end > lo {
                    delta.removed.add_record(length)?;
                    delta.added.add_record(lo.saturating_sub(start))?;
                    delta.added.add_record(end.saturating_sub(hi))?;
                }
            }
        }
        // The provisional WP includes all members. Only still-publishable
        // prefixes reduce future reservations. A cut regenerates BOTH sides.
        for p in batch {
            let len = p.data.len() as u64;
            delta.added.staged_bytes = delta
                .added
                .staged_bytes
                .checked_add(len)
                .context("flight overflow")?;
            let Some(row) = staged.get((p.inode, p.offset))? else {
                continue;
            };
            let (generation, bytes) = row.value();
            let length = bytes.len() as u64;
            let end = p
                .offset
                .checked_add(length)
                .ok_or(StorageError::CorruptMetadata)?;
            if generation == p.generation
                && bytes.starts_with(&p.data)
                && !overwrite
                    .is_some_and(|(ino, lo, hi)| ino == p.inode && lo < end && p.offset < hi)
            {
                delta.removed.add_record(length)?;
                delta.added.add_record(length - len)?;
            }
        }
        self.apply(delta)
    }
}
