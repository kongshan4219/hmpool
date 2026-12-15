//! Online inspection of current logical mappings, one protected snapshot at a time.
use super::*;

#[derive(Debug, Default)]
pub struct ScrubReport {
    pub extents: u64,
    pub bytes: u64,
    pub staged_bytes: u64,
    pub damaged: u64,
    pub first_error: Option<String>,
    pub changed: bool,
}

impl Engine {
    /// Progress runs outside the readers guard and device lock. The caller
    /// may throttle or cancel without keeping old zone references alive.
    pub fn scrub(
        &self,
        mut progress: impl FnMut(&ScrubReport) -> Result<()>,
    ) -> Result<ScrubReport> {
        let mut report = ScrubReport::default();
        let store = &self.storage.store;
        let mut cursor = store.scrub_cursor()?;
        loop {
            let entry = {
                let _reader = self
                    .storage
                    .readers
                    .read()
                    .map_err(|_| anyhow!("读快照锁已中毒"))?;
                // Explicit device read bypasses speculative windows. GC must
                // wait for this snapshot before it may reset the source.
                store.scrub_next(&mut cursor, &|z, p, b| self.storage.device()?.read(z, p, b))?
            };
            let Some(entry) = entry else { break };
            report.extents += 1;
            report.bytes += entry.bytes;
            if entry.staged {
                report.staged_bytes += entry.bytes;
            }
            if let Some(damage) = entry.damage {
                report.damaged += 1;
                report.first_error.get_or_insert(damage);
            }
            progress(&report)?;
        }
        report.changed = store.current_tx_seq()? != cursor.sequence;
        Ok(report)
    }
}
