//! Custom `redb::StorageBackend` implementations:
//! 1. `ReadOnlyOverlayBackend`: strictly read-only file opener with in-memory copy-on-write overlay
//!    so probing and offline inspection never modify bytes on disk.
//! 2. `CrashStorageBackend`: dual-buffer (volatile + durable) backend with explicit sync barriers,
//!    deterministic sync gates, and single-shot EIO fault injection for power-loss recovery tests.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use redb::StorageBackend;

use crate::config::sync_dir;
use crate::error::{StorageError, err_with_kind};

const OVERLAY_PAGE: usize = 4096;

#[derive(Debug)]
struct OverlayState {
    file: File,
    base_len: u64,
    logical_len: u64,
    pages: BTreeMap<u64, [u8; OVERLAY_PAGE]>,
}

impl OverlayState {
    fn load_page(&mut self, page_index: u64) -> io::Result<[u8; OVERLAY_PAGE]> {
        if let Some(page) = self.pages.get(&page_index) {
            return Ok(*page);
        }
        let mut buf = [0u8; OVERLAY_PAGE];
        let page_start = page_index
            .checked_mul(OVERLAY_PAGE as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "page offset overflow"))?;
        if page_start < self.base_len {
            let avail = (self.base_len - page_start).min(OVERLAY_PAGE as u64) as usize;
            self.file.seek(SeekFrom::Start(page_start))?;
            self.file.read_exact(&mut buf[..avail])?;
        }
        Ok(buf)
    }
}

/// Strictly read-only file backend for redb inspection and pre-mount validation.
#[derive(Debug)]
pub(crate) struct ReadOnlyOverlayBackend {
    state: Mutex<OverlayState>,
}

impl ReadOnlyOverlayBackend {
    pub(crate) fn from_file(file: File, label: &str) -> Result<Self> {
        let len = file
            .metadata()
            .with_context(|| format!("读取元数据文件长度失败：{label}"))?
            .len();
        if len == 0 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("元数据文件为空：{label}"),
            ));
        }
        Ok(Self {
            state: Mutex::new(OverlayState {
                file,
                base_len: len,
                logical_len: len,
                pages: BTreeMap::new(),
            }),
        })
    }

    pub(crate) fn open(path: &Path) -> Result<Self> {
        let meta = fs::symlink_metadata(path).map_err(|err| {
            let kind = if err.kind() == io::ErrorKind::NotFound {
                StorageError::MissingMetadataFile
            } else {
                StorageError::IoError
            };
            anyhow::Error::new(kind)
                .context(format!("检查元数据文件 {} 失败：{err}", path.display()))
        })?;
        if !meta.is_file() {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("元数据路径不是普通文件：{}", path.display()),
            ));
        }
        if meta.len() == 0 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("元数据文件为空：{}", path.display()),
            ));
        }
        let file =
            File::open(path).with_context(|| format!("只读打开元数据文件 {}", path.display()))?;
        Self::from_file(file, &path.display().to_string())
    }
}

impl StorageBackend for ReadOnlyOverlayBackend {
    fn len(&self) -> io::Result<u64> {
        let state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("overlay lock poisoned"))?;
        Ok(state.logical_len)
    }

    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("overlay lock poisoned"))?;
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "read offset overflow"))?;
        if end > state.logical_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "read beyond end of storage",
            ));
        }
        let mut out = vec![0u8; len];
        let mut pos = offset;
        let mut written = 0usize;
        while written < len {
            let page_index = pos / OVERLAY_PAGE as u64;
            let in_page = (pos % OVERLAY_PAGE as u64) as usize;
            let take = (OVERLAY_PAGE - in_page).min(len - written);
            let page = state.load_page(page_index)?;
            out[written..written + take].copy_from_slice(&page[in_page..in_page + take]);
            pos += take as u64;
            written += take;
        }
        Ok(out)
    }

    fn set_len(&self, new_len: u64) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("overlay lock poisoned"))?;
        if new_len < state.logical_len {
            state.base_len = state.base_len.min(new_len);
            let keep_pages = new_len.div_ceil(OVERLAY_PAGE as u64);
            state.pages.retain(|&page_idx, _| page_idx < keep_pages);
            let tail = (new_len % OVERLAY_PAGE as u64) as usize;
            if tail != 0 {
                let last_idx = new_len / OVERLAY_PAGE as u64;
                if let Some(page) = state.pages.get_mut(&last_idx) {
                    page[tail..].fill(0);
                }
            }
        }
        state.logical_len = new_len;
        Ok(())
    }

    fn sync_data(&self, _eventual: bool) -> io::Result<()> {
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("overlay lock poisoned"))?;
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "write offset overflow"))?;
        if end > state.logical_len {
            state.logical_len = end;
        }
        let mut pos = offset;
        let mut read = 0usize;
        while read < data.len() {
            let page_index = pos / OVERLAY_PAGE as u64;
            let in_page = (pos % OVERLAY_PAGE as u64) as usize;
            let take = (OVERLAY_PAGE - in_page).min(data.len() - read);
            let mut page = state.load_page(page_index)?;
            page[in_page..in_page + take].copy_from_slice(&data[read..read + take]);
            state.pages.insert(page_index, page);
            pos += take as u64;
            read += take;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MetaSyncStage {
    /// Fires inside `sync_data` after all volatile pages have been written, before promoting them to durable.
    BeforeSync,
    /// Fires inside `sync_data` immediately after durable state has been updated, before returning to redb.
    AfterSync,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MetaSyncHit {
    pub stage: MetaSyncStage,
    pub sync_seq: u64,
    pub eventual: bool,
    pub volatile_len: usize,
    pub durable_len: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MetaGateResolution {
    Continue,
    FailIo,
}

struct MetaGate {
    armed_stage: Option<MetaSyncStage>,
    /// Optional exact 1-based sync ordinal (relative to current `sync_calls_seen`) on which to trigger.
    /// `None` means trigger on the very next matching `sync_data`.
    target_sync_call: Option<u64>,
    hit: Option<MetaSyncHit>,
    resolution: Option<MetaGateResolution>,
}

struct CrashMetaInner {
    durable: Vec<u8>,
    volatile: Vec<u8>,
    sync_calls_seen: u64,
    sync_success_count: u64,
    #[cfg(test)]
    written_bytes: u64,
    fail_next_sync_io: bool,
    fail_close: bool,
    gate: MetaGate,
}

/// Shared external controller for observing metadata sync barriers, injecting EIO,
/// arming/releasing gates, and exporting the strictly durable `metadata.redb` image.
#[derive(Clone)]
pub struct CrashMetaController {
    inner: Arc<Mutex<CrashMetaInner>>,
    condvar: Arc<Condvar>,
}

/// Dual-buffer redb `StorageBackend` that keeps writes in `volatile` until `sync_data`
/// promotes them to `durable`. Exporting `durable` discards all unsynced writes.
#[derive(Debug)]
pub struct CrashStorageBackend {
    inner: Arc<Mutex<CrashMetaInner>>,
    condvar: Arc<Condvar>,
}

impl std::fmt::Debug for CrashMetaInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CrashMetaInner")
            .field("durable_len", &self.durable.len())
            .field("volatile_len", &self.volatile.len())
            .field("sync_calls_seen", &self.sync_calls_seen)
            .field("sync_success_count", &self.sync_success_count)
            .finish()
    }
}

fn injected_io_error() -> io::Error {
    #[cfg(target_os = "linux")]
    {
        io::Error::from_raw_os_error(libc::EIO)
    }
    #[cfg(not(target_os = "linux"))]
    {
        io::Error::other("injected simulated metadata EIO")
    }
}

impl CrashStorageBackend {
    /// Loads an existing durable `metadata.redb` file into both durable and volatile buffers.
    pub fn from_file(db_path: &Path) -> Result<(Self, CrashMetaController)> {
        let bytes = fs::read(db_path)
            .with_context(|| format!("加载基准元数据文件 {} 失败", db_path.display()))?;
        Ok(Self::from_bytes(bytes))
    }

    pub fn from_bytes(initial: Vec<u8>) -> (Self, CrashMetaController) {
        let inner = Arc::new(Mutex::new(CrashMetaInner {
            durable: initial.clone(),
            volatile: initial,
            sync_calls_seen: 0,
            sync_success_count: 0,
            #[cfg(test)]
            written_bytes: 0,
            fail_next_sync_io: false,
            fail_close: false,
            gate: MetaGate {
                armed_stage: None,
                target_sync_call: None,
                hit: None,
                resolution: None,
            },
        }));
        let condvar = Arc::new(Condvar::new());
        (
            Self {
                inner: Arc::clone(&inner),
                condvar: Arc::clone(&condvar),
            },
            CrashMetaController { inner, condvar },
        )
    }

    pub(crate) fn close(self) -> Result<()> {
        if self
            .inner
            .lock()
            .map_err(|_| anyhow!("crash meta lock poisoned"))?
            .fail_close
        {
            return Err(err_with_kind(
                StorageError::IoError,
                "injected metadata close EIO",
            ));
        }
        Ok(())
    }

    fn pause_if_armed(
        &self,
        stage: MetaSyncStage,
        sync_seq: u64,
        eventual: bool,
    ) -> io::Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("crash meta lock poisoned"))?;
        let should_fire = guard.gate.armed_stage == Some(stage)
            && match guard.gate.target_sync_call {
                None => true,
                Some(target) => target == sync_seq,
            };
        if !should_fire {
            return Ok(());
        }
        guard.gate.hit = Some(MetaSyncHit {
            stage,
            sync_seq,
            eventual,
            volatile_len: guard.volatile.len(),
            durable_len: guard.durable.len(),
        });
        guard.gate.resolution = None;
        self.condvar.notify_all();
        while guard.gate.resolution.is_none() {
            guard = self
                .condvar
                .wait(guard)
                .map_err(|_| io::Error::other("crash meta lock poisoned"))?;
        }
        let resolution = guard.gate.resolution.take();
        guard.gate.hit = None;
        match resolution {
            Some(MetaGateResolution::Continue) | None => Ok(()),
            Some(MetaGateResolution::FailIo) => Err(injected_io_error()),
        }
    }
}

impl StorageBackend for CrashStorageBackend {
    fn len(&self) -> io::Result<u64> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("crash meta lock poisoned"))?;
        Ok(guard.volatile.len() as u64)
    }

    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("crash meta lock poisoned"))?;
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "read offset overflow"))?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "read end overflow"))?;
        if end > guard.volatile.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "read beyond volatile metadata length",
            ));
        }
        Ok(guard.volatile[start..end].to_vec())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("crash meta lock poisoned"))?;
        let new_len = usize::try_from(len)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "set_len overflow"))?;
        guard.volatile.resize(new_len, 0);
        Ok(())
    }

    fn sync_data(&self, eventual: bool) -> io::Result<()> {
        let (sync_seq, injected_fail) = {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| io::Error::other("crash meta lock poisoned"))?;
            guard.sync_calls_seen += 1;
            let seq = guard.sync_calls_seen;
            let fail = if guard.fail_next_sync_io {
                guard.fail_next_sync_io = false;
                true
            } else {
                false
            };
            (seq, fail)
        };

        if injected_fail {
            // Do NOT promote volatile to durable.
            return Err(injected_io_error());
        }

        // Gate before durable promotion: volatile has the uncommitted transaction pages.
        self.pause_if_armed(MetaSyncStage::BeforeSync, sync_seq, eventual)?;

        {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| io::Error::other("crash meta lock poisoned"))?;
            let snapshot = guard.volatile.clone();
            guard.durable = snapshot;
            guard.sync_success_count += 1;
        }

        // Gate after durable promotion: durable image has advanced, call not yet returned.
        self.pause_if_armed(MetaSyncStage::AfterSync, sync_seq, eventual)?;
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("crash meta lock poisoned"))?;
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "write offset overflow"))?;
        let end = start
            .checked_add(data.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "write end overflow"))?;
        if end > guard.volatile.len() {
            guard.volatile.resize(end, 0);
        }
        guard.volatile[start..end].copy_from_slice(data);
        #[cfg(test)]
        {
            guard.written_bytes += data.len() as u64;
        }
        Ok(())
    }
}

impl CrashMetaController {
    #[cfg(test)]
    pub(super) fn written_bytes(&self) -> u64 {
        self.inner.lock().unwrap().written_bytes
    }

    pub fn arm_sync_gate(&self, stage: MetaSyncStage) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.gate.armed_stage = Some(stage);
        guard.gate.target_sync_call = None;
        guard.gate.hit = None;
        guard.gate.resolution = None;
        self.condvar.notify_all();
    }

    /// Arms the gate for the `nth_from_now`-th upcoming `sync_data` call (1-based).
    pub fn arm_sync_gate_after_calls(&self, stage: MetaSyncStage, nth_from_now: u64) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let target = guard.sync_calls_seen.saturating_add(nth_from_now.max(1));
        guard.gate.armed_stage = Some(stage);
        guard.gate.target_sync_call = Some(target);
        guard.gate.hit = None;
        guard.gate.resolution = None;
        self.condvar.notify_all();
    }

    pub fn clear_gate(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.gate.armed_stage = None;
        guard.gate.target_sync_call = None;
        guard.gate.resolution = Some(MetaGateResolution::Continue);
        self.condvar.notify_all();
    }

    pub fn wait_for_gate_hit(&self, timeout: Duration) -> Result<MetaSyncHit> {
        let deadline = Instant::now() + timeout;
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| anyhow!("crash meta lock poisoned"))?;
        loop {
            if let Some(hit) = guard.gate.hit {
                return Ok(hit);
            }
            let now = Instant::now();
            if now >= deadline {
                anyhow::bail!("timed out waiting for metadata sync gate hit");
            }
            let (next, _) = self
                .condvar
                .wait_timeout(guard, deadline - now)
                .map_err(|_| anyhow!("crash meta lock poisoned"))?;
            guard = next;
        }
    }

    pub fn release_gate(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.gate.armed_stage = None;
        guard.gate.target_sync_call = None;
        guard.gate.resolution = Some(MetaGateResolution::Continue);
        self.condvar.notify_all();
    }

    pub fn release_gate_with_io_error(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.gate.armed_stage = None;
        guard.gate.target_sync_call = None;
        guard.gate.resolution = Some(MetaGateResolution::FailIo);
        self.condvar.notify_all();
    }

    /// Injects a single-shot EIO on the next `sync_data` call without promoting volatile pages.
    pub fn inject_next_sync_error(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.fail_next_sync_io = true;
    }

    /// Fail the consuming metadata close, after redb's last syncs have finished.
    pub fn inject_close_error(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .fail_close = true;
    }

    pub fn sync_success_count(&self) -> u64 {
        self.inner.lock().map(|g| g.sync_success_count).unwrap_or(0)
    }

    pub fn sync_calls_seen(&self) -> u64 {
        self.inner.lock().map(|g| g.sync_calls_seen).unwrap_or(0)
    }

    pub fn export_durable_bytes(&self) -> Vec<u8> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.durable.clone()
    }

    /// Writes **only** the strictly durable `metadata.redb` bytes and `metadata.lock` into a
    /// fresh cold metadata directory `dest`, discarding all unsynced volatile writes.
    pub fn export_durable_to_dir(&self, dest: &Path) -> Result<()> {
        let durable = self.export_durable_bytes();
        fs::create_dir_all(dest)
            .with_context(|| format!("create cold metadata dir {}", dest.display()))?;
        File::create_new(dest.join(super::METADATA_LOCK_FILE))
            .with_context(|| format!("create cold metadata lock in {}", dest.display()))?
            .sync_all()?;
        let db_path = dest.join(super::DATABASE_FILE);
        let mut f = File::create_new(&db_path)
            .with_context(|| format!("write cold metadata db {}", db_path.display()))?;
        f.write_all(&durable)?;
        f.sync_all()?;
        sync_dir(dest)?;
        Ok(())
    }
}
