//! A durable GC round has exactly one zone that can be reset. Switch it in the same
//! transaction as every surviving mapping, never one extent at a time.
use super::*;

const JOURNAL: &str = "gc";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GcState {
    pub victim: u32,
    pub target: u32,
    pub published: bool,
}

impl GcState {
    pub fn reset_zone(self) -> u32 {
        if self.published {
            self.victim
        } else {
            self.target
        }
    }

    fn encode(self) -> [u8; 9] {
        let mut bytes = [0; 9];
        bytes[0] = if self.published { 2 } else { 1 };
        bytes[1..5].copy_from_slice(&self.victim.to_le_bytes());
        bytes[5..9].copy_from_slice(&self.target.to_le_bytes());
        bytes
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GcExtent {
    pub zone: u32,
    pub physical: u64,
    pub inode: u64,
    pub logical_offset: u64,
    pub length: u64,
    pub generation: u64,
}

fn data_zone(geom: ZoneGeometry, zone: u32) -> bool {
    (geom.first_data_zone..geom.zones).contains(&zone) && zone != geom.identity_zone
}

pub(super) fn load_state(
    sb: &impl ReadableTable<&'static str, &'static [u8]>,
    geom: ZoneGeometry,
) -> Result<Option<GcState>> {
    let Some(raw) = sb.get(JOURNAL)? else {
        return Ok(None);
    };
    let bytes = raw.value();
    if bytes.len() != 9 || !matches!(bytes[0], 1 | 2) {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            "GC 日志阶段或长度无效",
        ));
    }
    let victim = u32::from_le_bytes(bytes[1..5].try_into()?);
    let target = u32::from_le_bytes(bytes[5..9].try_into()?);
    if !data_zone(geom, victim) || !data_zone(geom, target) || victim == target {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            format!("GC 日志 Zone 对无效：{victim} -> {target}"),
        ));
    }
    Ok(Some(GcState {
        victim,
        target,
        published: bytes[0] == 2,
    }))
}

fn require_unreferenced(
    zone: u32,
    reverse: &impl ReadableTable<Location, (u64, u64, u64)>,
    valid: &impl ReadableTable<u32, u64>,
) -> Result<()> {
    if valid.get(zone)?.is_some()
        || reverse
            .range((zone, 0)..=(zone, u64::MAX))?
            .next()
            .transpose()?
            .is_some()
    {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            format!("GC 要求无引用的 Zone {zone} 仍有映射或有效字节计数"),
        ));
    }
    Ok(())
}

pub(super) fn checked_state(
    sb: &impl ReadableTable<&'static str, &'static [u8]>,
    geom: ZoneGeometry,
    reverse: &impl ReadableTable<Location, (u64, u64, u64)>,
    valid: &impl ReadableTable<u32, u64>,
) -> Result<Option<GcState>> {
    let state = load_state(sb, geom)?;
    if let Some(s) = state {
        require_unreferenced(s.reset_zone(), reverse, valid)?;
    }
    Ok(state)
}

fn recovery_state(
    sb: &impl ReadableTable<&'static str, &'static [u8]>,
    geom: ZoneGeometry,
    extents: &impl ReadableTable<FileKey, ExtentValue>,
    reverse: &impl ReadableTable<Location, (u64, u64, u64)>,
    valid: &impl ReadableTable<u32, u64>,
) -> Result<Option<GcState>> {
    let Some(state) = checked_state(sb, geom, reverse, valid)? else {
        return Ok(None);
    };
    let kept = if state.published {
        state.target
    } else {
        state.victim
    };
    visit_live(geom, kept, extents, reverse, valid, |_| {})?;

    // A reverse walk cannot find a forward-only reference to the zone about to be reset.
    // Each physical mapping must own a distinct reverse entry, so equal counts also
    // rule out dangling reverse entries. Staged extents have no physical location.
    let mut mapped = 0;
    for row in extents.iter()? {
        let (key, value) = row?;
        let (length, _, Some(location)) = value.value() else {
            continue;
        };
        let (inode, offset) = key.value();
        if reverse.get(location)?.map(|v| v.value()) != Some((inode, offset, length)) {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!(
                    "GC 恢复时 inode {inode} 偏移 {offset} 的映射与 Zone {} 偏移 {} 的反向索引不符",
                    location.0, location.1
                ),
            ));
        }
        mapped += 1;
    }
    if mapped != reverse.len()? {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            "GC 恢复时反向索引存在无对应正向映射的记录",
        ));
    }
    Ok(Some(state))
}

fn live_snapshot(
    geom: ZoneGeometry,
    zone: u32,
    extents: &impl ReadableTable<FileKey, ExtentValue>,
    reverse: &impl ReadableTable<Location, (u64, u64, u64)>,
    valid: &impl ReadableTable<u32, u64>,
) -> Result<Vec<GcExtent>> {
    let mut items = Vec::new();
    visit_live(geom, zone, extents, reverse, valid, |item| items.push(item))?;
    Ok(items)
}

fn visit_live(
    geom: ZoneGeometry,
    zone: u32,
    extents: &impl ReadableTable<FileKey, ExtentValue>,
    reverse: &impl ReadableTable<Location, (u64, u64, u64)>,
    valid: &impl ReadableTable<u32, u64>,
    mut visit: impl FnMut(GcExtent),
) -> Result<()> {
    ensure!(data_zone(geom, zone), "invalid data zone {zone}");
    let mut bytes = 0u64;
    let mut last_end = 0;
    for row in reverse.range((zone, 0)..=(zone, u64::MAX))? {
        let (key, val) = row?;
        let physical = key.value().1;
        let (inode, logical_offset, length) = val.value();
        let forward = extents.get((inode, logical_offset))?.map(|v| v.value());
        let Some((f_len, generation, Some(location))) = forward else {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                "GC 反向索引缺少对应物理映射",
            ));
        };
        let end = physical
            .checked_add(length)
            .ok_or(StorageError::CorruptMetadata)?;
        if f_len != length
            || length == 0
            || location != key.value()
            || logical_offset.checked_add(length).is_none()
            || physical < last_end
            || end > geom.zone_capacity
        {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("Zone {zone} 的 GC 索引不一致或区间越界"),
            ));
        }
        visit(GcExtent {
            zone,
            physical,
            inode,
            logical_offset,
            length,
            generation,
        });
        last_end = end;
        bytes += length; // Nonoverlapping, bounded by zone_capacity.
    }
    if valid.get(zone)?.map(|v| v.value()) != (bytes != 0).then_some(bytes) {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            format!("Zone {zone} 的 GC 快照与有效字节计数不符"),
        ));
    }
    Ok(())
}

fn advance(sb: &mut Table<'_, &str, &[u8]>) -> Result<()> {
    let mut counters = load_counters(sb)?;
    counters.next_tx_seq = counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;
    store_counters(sb, &counters)
}

pub(crate) struct GcSource {
    pub extent: GcExtent,
    pub checksum: Option<integrity::Expected>,
}

impl Store {
    /// Authorize crash recovery from one snapshot, including a full index check if a
    /// journal exists. The caller still excludes readers/appenders and verifies the reset.
    pub fn gc_state(&self) -> Result<Option<GcState>> {
        let tx = self.begin_read()?;
        recovery_state(
            &tx.open_table(SUPERBLOCK)?,
            self.binding.geometry,
            &tx.open_table(EXTENTS)?,
            &tx.open_table(REVERSE)?,
            &tx.open_table(VALID)?,
        )
    }

    /// Only for the sole appender immediately after its own atomic finish_gc. Recheck
    /// the published pair without scanning unrelated files on every online GC round.
    pub(crate) fn published_gc(&self, victim: u32, target: u32) -> Result<GcState> {
        let tx = self.begin_read()?;
        let round = checked_state(
            &tx.open_table(SUPERBLOCK)?,
            self.binding.geometry,
            &tx.open_table(REVERSE)?,
            &tx.open_table(VALID)?,
        )?;
        match round {
            Some(s) if s.published && s.victim == victim && s.target == target => Ok(s),
            _ => Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("已发布的 GC 日志与本轮 Zone 对 {victim} -> {target} 不符"),
            )),
        }
    }

    /// Logical live bytes; tight packing in a single target costs round_up(total, ALIGN).
    pub fn zone_valid_bytes(&self) -> Result<BTreeMap<u32, u64>> {
        let tx = self.begin_read()?;
        let table = tx.open_table(VALID)?;
        let mut bytes = BTreeMap::new();
        for row in table.iter()? {
            let (zone, count) = row?;
            bytes.insert(zone.value(), count.value());
        }
        Ok(bytes)
    }

    pub fn zone_live(&self, zone: u32) -> Result<Vec<GcExtent>> {
        let tx = self.begin_read()?;
        live_snapshot(
            self.binding.geometry,
            zone,
            &tx.open_table(EXTENTS)?,
            &tx.open_table(REVERSE)?,
            &tx.open_table(VALID)?,
        )
    }

    /// The sole appender has frozen both zones and checked the target's actual WP is zero.
    pub fn begin_gc(&self, victim: u32, target: u32) -> Result<Vec<GcExtent>> {
        Ok(self
            .gc_sources(victim, target)?
            .into_iter()
            .map(|s| s.extent)
            .collect())
    }

    pub(crate) fn gc_sources(&self, victim: u32, target: u32) -> Result<Vec<GcSource>> {
        let geom = self.binding.geometry;
        ensure!(
            data_zone(geom, victim) && data_zone(geom, target) && victim != target,
            "invalid GC zone pair {victim} -> {target}"
        );
        let tx = self.begin_write()?;
        let snapshot = {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            if load_state(&sb, geom)?.is_some() {
                return Err(StorageError::Busy.into());
            }
            let reverse = tx.open_table(REVERSE)?;
            let valid = tx.open_table(VALID)?;
            require_unreferenced(target, &reverse, &valid)?;
            let snapshot = live_snapshot(geom, victim, &tx.open_table(EXTENTS)?, &reverse, &valid)?;
            sb.insert(
                JOURNAL,
                GcState {
                    victim,
                    target,
                    published: false,
                }
                .encode()
                .as_slice(),
            )?;
            advance(&mut sb)?;
            // Capture the evidence before concurrent overwrite or unlink can change it.
            let sums = self.checksummed.then(|| tx.open_table(SUMS)).transpose()?;
            snapshot
                .into_iter()
                .map(|extent| {
                    let checksum = sums
                        .as_ref()
                        .map(|t| {
                            expected(
                                t,
                                (extent.inode, extent.logical_offset),
                                (
                                    extent.length,
                                    extent.generation,
                                    Some((victim, extent.physical)),
                                ),
                            )
                        })
                        .transpose()?;
                    Ok(GcSource { extent, checksum })
                })
                .collect::<Result<Vec<_>>>()?
        };
        tx.commit().map_err(map_commit_err)?;
        Ok(snapshot)
    }

    /// `copies` describes bytes already synced at their given target offsets. The caller
    /// may pack unaligned records together; only whole device appends need alignment.
    pub fn finish_gc(&self, victim: u32, target: u32, copies: &[(GcExtent, u64)]) -> Result<()> {
        let geom = self.binding.geometry;
        let state = GcState {
            victim,
            target,
            published: false,
        };
        let mut by_source = copies.to_vec();
        by_source.sort_unstable_by_key(|(old, _)| old.physical);
        let mut last_end = 0;
        let mut destinations = Vec::with_capacity(copies.len());
        for &(old, dest) in &by_source {
            let end = old
                .physical
                .checked_add(old.length)
                .context("GC source range overflow")?;
            let dest_end = dest
                .checked_add(old.length)
                .context("GC destination range overflow")?;
            ensure!(
                old.zone == victim
                    && old.length > 0
                    && old.physical >= last_end
                    && end <= geom.zone_capacity
                    && dest_end <= geom.zone_capacity,
                "invalid GC copy range"
            );
            last_end = end;
            destinations.push((dest, dest_end));
        }
        destinations.sort_unstable();
        ensure!(
            destinations.windows(2).all(|w| w[0].1 <= w[1].0),
            "overlapping GC destinations"
        );
        let tx = self.begin_write()?;
        {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            let mut maps = Mappings::open(&tx, self.checksummed)?;
            ensure!(
                checked_state(&sb, geom, &maps.reverse, &maps.valid)? == Some(state),
                "GC copy round mismatch"
            );
            let current = live_snapshot(geom, victim, &maps.extents, &maps.reverse, &maps.valid)?;
            for item in current {
                let index = by_source.partition_point(|(old, _)| old.physical <= item.physical);
                let &(old, dest) = by_source[..index].last().context("missing GC copy")?;
                let delta = item.physical - old.physical;
                ensure!(
                    item.inode == old.inode
                        && item.generation == old.generation
                        && old.logical_offset.checked_add(delta) == Some(item.logical_offset)
                        && item.physical + item.length <= old.physical + old.length,
                    "live GC mapping not covered by synced snapshot"
                );
                maps.remove_zone((victim, item.physical), item.length)?;
                maps.add_zone(
                    (item.inode, item.logical_offset),
                    (target, dest + delta),
                    item.length,
                    item.generation,
                )?;
            }
            require_unreferenced(victim, &maps.reverse, &maps.valid)?;
            sb.insert(
                JOURNAL,
                GcState {
                    published: true,
                    ..state
                }
                .encode()
                .as_slice(),
            )?;
            advance(&mut sb)?;
        }
        tx.commit().map_err(map_commit_err)
    }

    /// After resetting and re-reporting the indicated zone, compare and clear this round.
    pub fn clear_gc(&self, expected: GcState) -> Result<()> {
        let tx = self.begin_write()?;
        {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            ensure!(
                checked_state(
                    &sb,
                    self.binding.geometry,
                    &tx.open_table(REVERSE)?,
                    &tx.open_table(VALID)?
                )? == Some(expected),
                "GC reset round mismatch"
            );
            sb.remove(JOURNAL)?;
            advance(&mut sb)?;
        }
        tx.commit().map_err(map_commit_err)
    }
}
