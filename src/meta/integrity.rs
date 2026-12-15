//! Content integrity for redb schema 2. One packed row per live extent.
//! Checksums follow logical bytes across GC, never a reusable zone address.
use super::*;
pub(super) const VERSION: u32 = 2;
type Value = (u64, u64, &'static [u8]); // generation, length, packed CRC32C
pub(super) const SUMS: TableDefinition<FileKey, Value> = TableDefinition::new("data_crc32c");
pub(super) type Sums<'a> = Table<'a, FileKey, Value>;
pub(super) type Reader<'a> = dyn Fn(u32, u64, &mut [u8]) -> Result<()> + 'a;

const BLOCK: usize = ALIGN as usize;

fn portable(data: &[u8]) -> u32 {
    const LUT: [u32; 256] = {
        let mut table = [0u32; 256];
        let mut i = 0;
        while i < 256 {
            let mut v = i as u32;
            let mut j = 0;
            while j < 8 {
                v = (v >> 1) ^ if v & 1 == 1 { 0x82f63b78 } else { 0 };
                j += 1;
            }
            table[i] = v;
            i += 1;
        }
        table
    };
    !data
        .iter()
        .fold(!0u32, |c, b| (c >> 8) ^ LUT[((c as u8) ^ b) as usize])
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
fn hardware(data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    let mut words = data.chunks_exact(8);
    let mut crc = u32::MAX as u64;
    for word in &mut words {
        crc = _mm_crc32_u64(crc, u64::from_le_bytes(word.try_into().unwrap()));
    }
    !words
        .remainder()
        .iter()
        .fold(crc as u32, |c, b| _mm_crc32_u8(c, *b))
}

fn crc(data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("sse4.2") {
        // SAFETY: guarded by the runtime feature test above.
        return unsafe { hardware(data) };
    }
    portable(data)
}

pub(super) fn put(table: &mut Sums<'_>, key: FileKey, generation: u64, data: &[u8]) -> Result<()> {
    put_parts(table, key, generation, data, &[])
}

pub(super) fn put_parts(
    table: &mut Sums<'_>,
    key: FileKey,
    generation: u64,
    data: &[u8],
    tail: &[u8],
) -> Result<()> {
    let length = data.len() + tail.len();
    ensure!(
        length > 0
            && length <= STAGING_CHUNK
            && (tail.is_empty() || data.len().is_multiple_of(BLOCK)),
        StorageError::CorruptMetadata
    );
    let mut packed = Vec::with_capacity(4 * length.div_ceil(BLOCK));
    for block in data.chunks(BLOCK).chain(tail.chunks(BLOCK)) {
        packed.extend_from_slice(&crc(block).to_le_bytes());
    }
    ensure!(
        table
            .insert(key, (generation, length as u64, packed.as_slice()))?
            .is_none(),
        StorageError::CorruptMetadata
    );
    Ok(())
}

pub(crate) struct Expected {
    key: FileKey,
    length: u64,
    packed: Vec<u8>,
}

fn invalid(key: FileKey) -> anyhow::Error {
    err_with_kind(
        StorageError::CorruptMetadata,
        format!("文件校验记录缺失或不匹配 inode={} offset={}", key.0, key.1),
    )
}

pub(super) fn expected(
    table: &impl ReadableTable<FileKey, Value>,
    key: FileKey,
    (length, generation, _): ExtentValue,
) -> Result<Expected> {
    let row = table.get(key)?.ok_or_else(|| invalid(key))?;
    let (stored_gen, stored_len, bytes) = row.value();
    if stored_gen != generation
        || stored_len != length
        || length == 0
        || length > STAGING_CHUNK as u64
        || bytes.len() != 4 * length.div_ceil(ALIGN) as usize
    {
        return Err(invalid(key));
    }
    Ok(Expected {
        key,
        length,
        packed: bytes.to_vec(),
    })
}

impl Expected {
    pub(crate) fn verify(&self, skip: u64, bytes: &[u8]) -> Result<()> {
        let end = skip
            .checked_add(bytes.len() as u64)
            .context("校验范围溢出")?;
        ensure!(
            skip.is_multiple_of(ALIGN)
                && end <= self.length
                && (end == self.length || end.is_multiple_of(ALIGN)),
            StorageError::CorruptMetadata
        );
        for (i, data) in bytes.chunks(BLOCK).enumerate() {
            let at = 4 * (skip as usize / BLOCK + i);
            let want = u32::from_le_bytes(self.packed[at..at + 4].try_into()?);
            let got = crc(data);
            if got != want {
                return Err(err_with_kind(
                    StorageError::IoError,
                    format!(
                        "文件数据校验失败 inode={} offset={} len={} expected={want:08x} actual={got:08x}",
                        self.key.0,
                        self.key.1 + skip + (i * BLOCK) as u64,
                        data.len()
                    ),
                ));
            }
        }
        Ok(())
    }
}

// Expand only the two boundary sectors, within the same published extent.
// Interior aligned reads keep the original contiguous run and read-ahead.
pub(super) fn bounds(
    extents: &impl ReadableTable<FileKey, ExtentValue>,
    inode: u64,
    start: u64,
    end: u64,
) -> Result<(u64, u64)> {
    let range = extent_range(extents, inode, start, end)?;
    let from = range.start.1;
    let lo = start - (start - from) % ALIGN;
    let mut hi = end;
    if let Some((k, v)) = extents.range(range)?.next_back().transpose()? {
        let tail = k.value().1;
        let limit = tail.checked_add(v.value().0).context("extent overflow")?;
        let partial = (end - tail) % ALIGN;
        if end < limit && partial != 0 {
            hi = end.saturating_add(ALIGN - partial).min(limit);
        }
    }
    Ok((lo, hi))
}

// Call only with the original pair exclusively locked, before starting workers.
// One transaction publishes the table and the incompatibility marker together.
impl Store {
    pub(crate) fn baseline(&mut self, reader: &Reader<'_>) -> Result<u64> {
        use redb::ReadableTableMetadata;
        ensure!(!self.checksummed, "已启用文件校验，拒绝重新建立基线");
        let tx = self.begin_write()?;
        let mut count = 0;
        {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            ensure!(
                gc::load_state(&sb, self.binding.geometry)?.is_none(),
                "GC 尚未收尾，请先用原格式完成恢复"
            );
            let mut counters = load_counters(&sb)?;
            let extents = tx.open_table(EXTENTS)?;
            let staged = tx.open_table(STAGED)?;
            let reverse = tx.open_table(REVERSE)?;
            let inodes = tx.open_table(INODES)?;
            let mut sums = tx.open_table(SUMS)?;
            ensure!(
                sums.is_empty()? && extents.len()? == reverse.len()? + staged.len()?,
                StorageError::CorruptMetadata
            );
            let mut prior = None;
            let mut data = Vec::new();
            for entry in extents.iter()? {
                let (k, v) = entry?;
                let key = k.value();
                let (len, generation, location) = v.value();
                let attr = load_inode(&inodes, key.0)?;
                attr.require_regular_file()?;
                let end = key
                    .1
                    .checked_add(len)
                    .ok_or(StorageError::CorruptMetadata)?;
                ensure!(
                    prior.is_none_or(|prev| prev <= key)
                        && end <= attr.size
                        && len != 0
                        && len <= STAGING_CHUNK as u64
                        && generation <= counters.next_write_gen,
                    StorageError::CorruptMetadata
                );
                prior = Some((key.0, end));
                if let Some(pos) = location {
                    ensure!(
                        reverse
                            .get(pos)?
                            .is_some_and(|r| r.value() == (key.0, key.1, len)),
                        StorageError::CorruptMetadata
                    );
                    data.resize(len as usize, 0);
                    reader(pos.0, pos.1, &mut data)
                        .with_context(|| format!("基线读取 inode={} offset={}", key.0, key.1))?;
                    put(&mut sums, key, generation, &data)?;
                } else {
                    let st = staged.get(key)?.ok_or(StorageError::CorruptMetadata)?;
                    let (g, b) = st.value();
                    ensure!(
                        g == generation && b.len() as u64 == len,
                        StorageError::CorruptMetadata
                    );
                    put(&mut sums, key, generation, b)?;
                }
                count += 1;
            }
            counters.next_tx_seq = counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;
            store_counters(&mut sb, &counters)?;
            sb.insert(SUPERBLOCK_KEY_VERSION, VERSION.to_le_bytes().as_slice())?;
        }
        tx.commit().map_err(map_commit_err)?;
        self.checksummed = true;
        Ok(count)
    }
}

pub(crate) struct ScrubCursor {
    pub sequence: u64,
    next: FileKey,
    last: Option<FileKey>,
    data: Vec<u8>,
}

pub(crate) struct CheckedExtent {
    pub bytes: u64,
    pub staged: bool,
    pub damage: Option<String>,
}

impl Store {
    pub(crate) fn scrub_cursor(&self) -> Result<ScrubCursor> {
        use redb::ReadableTableMetadata;
        ensure!(
            self.checksummed,
            "旧实例没有历史校验和，请先离线核实并运行 enable-checksums"
        );
        let tx = self.begin_read()?;
        let extents = tx.open_table(EXTENTS)?;
        ensure!(
            extents.len()? == tx.open_table(SUMS)?.len()?,
            StorageError::CorruptMetadata
        );
        Ok(ScrubCursor {
            sequence: load_counters(&tx.open_table(SUPERBLOCK)?)?.next_tx_seq,
            next: (0, 0),
            last: extents.last()?.map(|(k, _)| k.value()),
            data: Vec::new(),
        })
    }

    pub(crate) fn scrub_next(
        &self,
        cursor: &mut ScrubCursor,
        reader: &Reader<'_>,
    ) -> Result<Option<CheckedExtent>> {
        let Some(last) = cursor.last else {
            return Ok(None);
        };
        if cursor.next > last {
            return Ok(None);
        }
        let tx = self.begin_read()?;
        let extents = tx.open_table(EXTENTS)?;
        let Some((k, v)) = extents.range(cursor.next..=last)?.next().transpose()? else {
            return Ok(None);
        };
        let key = k.value();
        let (len, generation, pos) = v.value();
        let check = expected(&tx.open_table(SUMS)?, key, v.value())?;
        let attr = load_inode(&tx.open_table(INODES)?, key.0)?;
        attr.require_regular_file()?;
        ensure!(
            key.1.checked_add(len).is_some_and(|end| end <= attr.size),
            StorageError::CorruptMetadata
        );
        let checked = if let Some((zone, physical)) = pos {
            ensure!(
                tx.open_table(REVERSE)?
                    .get((zone, physical))?
                    .is_some_and(|r| r.value() == (key.0, key.1, len)),
                StorageError::CorruptMetadata
            );
            cursor.data.resize(len as usize, 0);
            reader(zone, physical, &mut cursor.data).with_context(|| {
                format!(
                    "巡检读取失败 inode={} offset={} zone={zone} physical={physical}",
                    key.0, key.1
                )
            })?;
            check
                .verify(0, &cursor.data)
                .with_context(|| format!("zone={zone} physical={physical}"))
        } else {
            let staged = tx.open_table(STAGED)?;
            let row = staged.get(key)?.ok_or(StorageError::CorruptMetadata)?;
            let (g, b) = row.value();
            ensure!(
                g == generation && b.len() as u64 == len,
                StorageError::CorruptMetadata
            );
            check.verify(0, b).context("staged")
        };
        cursor.next = (key.0, key.1 + 1);
        Ok(Some(CheckedExtent {
            bytes: len,
            staged: pos.is_none(),
            damage: checked.err().map(|e| format!("{e:#}")),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(dir: &Path, v2: bool) -> Result<Store> {
        Store::create(
            &dir.join(DATABASE_FILE),
            &super::super::tests::test_identity(),
            0,
            0,
            Timestamp::now(),
            v2,
        )
    }

    #[test]
    fn migration_read_and_sync_failures_do_not_publish_partial_table() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let s = store(dir.path(), false)?;
        let inode = s.create_file("fixture")?;
        s.write(inode, 0, b"disk")?;
        s.commit_flush(&s.pending(4096)?.unwrap(), 1, 0)?;
        s.write(inode, 4, b"ssd")?;
        drop(s);
        let path = dir.path().join(DATABASE_FILE);
        let (backend, ctrl) = CrashStorageBackend::from_file(&path)?;
        let mut s = Store::open_with_backend_v1(backend)?;
        assert!(s.scrub_cursor().is_err());
        let seq = s.current_tx_seq()?;
        assert!(
            s.baseline(&|_, _, _| anyhow::bail!("read failure"))
                .is_err()
        );
        assert_eq!(s.current_tx_seq()?, seq);
        assert!(!s.checksummed());
        let read = |_: u32, _: u64, b: &mut [u8]| {
            b.copy_from_slice(b"disk");
            Ok(())
        };
        ctrl.inject_next_sync_error();
        assert!(s.baseline(&read).is_err());
        let cold = dir.path().join("cold");
        ctrl.export_durable_to_dir(&cold)?;
        let mut retry = Store::open_existing_v1(&cold.join(DATABASE_FILE))?;
        assert!(!retry.checksummed());
        assert_eq!(retry.read(inode, 0, 7, read)?, b"diskssd");
        assert_eq!(retry.baseline(&read)?, 2);
        assert_eq!(retry.read(inode, 0, 7, read)?, b"diskssd");
        Ok(())
    }

    #[test]
    fn damaged_staging_is_never_rehashed_or_sent_to_the_device() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let s = store(dir.path(), true)?;
        let inode = s.create_file("x")?;
        s.write(inode, 0, b"clean")?;
        let p = s.pending(4096)?.unwrap();
        let tx = s.begin_write()?;
        tx.open_table(STAGED)?
            .insert((inode, 0), (p.generation, &b"dirty"[..]))?;
        tx.commit()?;
        assert!(s.read(inode, 0, 1, super::super::tests::no_zone).is_err());
        assert!(s.pending(4096).is_err());
        assert!(s.write(inode, 2, b"X").is_err());
        assert!(s.truncate(inode, 2).is_err());
        assert!(!s.commit_flush(&p, 1, 0)?.0);
        Ok(())
    }

    #[test]
    fn missing_checksum_row_and_missing_table_fail_closed() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let s = store(dir.path(), true)?;
        let i = s.create_file("missing")?;
        s.write(i, 4000, b"xx")?;
        let tx = s.begin_write()?;
        tx.open_table(SUMS)?.remove((i, 4000))?;
        tx.commit()?;
        assert!(s.read(i, 0, 4002, super::super::tests::no_zone).is_err());
        assert!(s.scrub_cursor().is_err());
        let tx = s.begin_write()?;
        tx.delete_table(SUMS)?;
        tx.commit()?;
        drop(s);
        assert!(Store::open_readonly_v1(&dir.path().join(DATABASE_FILE)).is_err());
        Ok(())
    }

    #[test]
    fn speculative_probe_uses_exact_cursor_without_verifying_a_dummy_buffer() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let s = store(dir.path(), true)?;
        let i = s.create_file("probe")?;
        for n in 0..2 {
            s.write(i, n * ALIGN, &[9; BLOCK])?;
            s.commit_flush(&s.pending(BLOCK)?.unwrap(), 1, n * ALIGN)?;
        }
        let mut seen = Vec::new();
        s.probe_mapped(i, 3, |z, p, len| {
            seen.push((z, p, len));
            Ok(())
        })?;
        assert_eq!(seen, [(1, 3, 2 * ALIGN - 3)]);
        s.write(i, ALIGN, &[0; BLOCK])?;
        s.probe_mapped(i, ALIGN, |_, _, _| {
            anyhow::bail!("staged bytes were offered for prefetch")
        })?;
        assert!(s.read_mapped(i, 0, 1, |_, _, _, _| Ok(())).is_err());
        Ok(())
    }

    #[test]
    fn crc32c_vectors() {
        assert_eq!(crc(b"123456789"), 0xe3069283);
        for n in 0..=BLOCK {
            let data = &[0xa3; BLOCK][..n];
            assert_eq!(crc(data), portable(data));
        }
    }
}
