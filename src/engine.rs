//! Single-disk storage engine coordinating Format v1 separated device & metadata directories,
//! dual exclusive locking, strict read-only pre-flight verification, pinned file descriptors,
//! durable foreground writes, and sequential background flushing.

use std::collections::VecDeque;
use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, ensure};
use uuid::Uuid;

use crate::config::{
    ensure_distinct_dirs, is_dir_empty, prepare_empty_dir_for_init, resolve_existing_dir, sync_dir,
    validate_init_target_pair,
};
use crate::error::{StorageError, err_with_kind};
use crate::meta::{
    CrashMetaController, CrashStorageBackend, DATABASE_FILE, METADATA_LOCK_FILE, Store,
    is_legacy_metadata_dir, probe_pair_binding,
};
use crate::zbd::{
    CrashDeviceController, CrashZoneDevice, DEVICE_LOCK_FILE, FileZbd, OnDiskIdentity, ZoneDevice,
    ZoneGeometry, is_legacy_device_dir,
};

pub use crate::error::storage_error;
pub use crate::meta::{
    BindingInfo, DirEntry, DirInspection, FileInspection, InodeAttr, InodeKind, MetaSyncHit,
    MetaSyncStage, Pending, ROOT_INODE, SetAttr, StagedSummary, StoreInspection, Timestamp,
    ZoneExtentRecord,
};
pub use crate::zbd::{DeviceGateHit, DeviceGateStage};

#[cfg(any(target_os = "linux", test))]
mod read;
mod schedule;
mod scrub;
pub use scrub::ScrubReport;
mod shutdown;
mod space;
use crate::zbd::ALIGN;
pub use shutdown::UnmountStage;
use shutdown::{DrainMode, FlushWorker};
use space::ZoneSpace;
#[cfg(any(target_os = "linux", test))]
pub(crate) use space::{AppendGroup, WriteProgress};

pub const DEFAULT_CACHE_LIMIT_BYTES: u64 = 64 * 1024 * 1024;
const BATCH_BYTES: usize = 4 * 1024 * 1024;
#[cfg(any(target_os = "linux", test))]
pub(crate) const MAX_GROUP_WRITES: usize = 16;
#[cfg(any(target_os = "linux", test))]
pub(crate) const MAX_GROUP_BYTES: usize = 4 * 1024 * 1024;
const FLUSH_INTERVAL: Duration = Duration::from_secs(1);

/// Optional observer/gate hooks on the background flush pipeline for deterministic
/// concurrency and crash-point acceptance testing.
pub trait EngineHooks: Send + Sync + 'static {
    /// Test-only observation under the admission lock. None means funded,
    /// otherwise report remaining cache bytes before this attempt.
    #[cfg(test)]
    fn on_append_check(&self, _writes: &[(u64, u64, &[u8])], _short: Option<u64>) {}
    /// Ordered observations for the controlled-unmount drain, outside the admission lock.
    fn on_unmount_stage(&self, _stage: UnmountStage) {}
    /// First observation of a quota miss, outside the admission lock.
    fn on_space_wait(&self) {}
    /// Final check before sleeping, under the admission lock. Observers must not block or reenter.
    fn on_space_queued(&self) {}
    fn on_gc_copied(&self, _victim: u32, _target: u32) {}
    fn on_gc_published(&self, _victim: u32, _target: u32) {}
    fn on_read_extent(&self, _zone: u32, _physical: u64) {}
    /// Per member, after reserving the entire batch and before `ZoneDevice::append_to`.
    fn on_flush_picked(&self, _pending: &Pending) {}
    /// Fired after `ZoneDevice::append_to` has synced data to the device and immediately before
    /// the batch transaction. Each member reports its own physical offset.
    fn on_flush_synced_before_commit(&self, _pending: &Pending, _zone: u32, _physical: u64) {}
    /// Fired for each member after the shared transaction, with its individual outcome.
    fn on_flush_committed(
        &self,
        _pending: &Pending,
        _zone: u32,
        _physical: u64,
        _committed: bool,
        _tx_seq: u64,
    ) {
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NoopEngineHooks;

impl EngineHooks for NoopEngineHooks {}

#[derive(Clone)]
pub struct EngineOptions {
    /// Maximum staged payload per instance, in bytes.
    pub cache_limit_bytes: u64,
    /// Pause automatic flush and GC. Writes exceeding currently available quota
    /// may wait until another operation releases space or the worker resumes.
    pub pause_background_flush: bool,
    /// Interval between automatic background flush attempts when not paused.
    pub flush_interval: Duration,
    /// Optional flush lifecycle hooks for tests.
    pub hooks: Arc<dyn EngineHooks>,
}

impl EngineOptions {
    fn validate(&self) -> Result<()> {
        ensure!(self.cache_limit_bytes > 0, "待刷缓存限额必须大于零");
        Ok(())
    }
}

impl fmt::Debug for EngineOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EngineOptions")
            .field("cache_limit_bytes", &self.cache_limit_bytes)
            .field("pause_background_flush", &self.pause_background_flush)
            .field("flush_interval", &self.flush_interval)
            .finish()
    }
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            cache_limit_bytes: DEFAULT_CACHE_LIMIT_BYTES,
            pause_background_flush: false,
            flush_interval: FLUSH_INTERVAL,
            hooks: Arc::new(NoopEngineHooks),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CapacityStats {
    pub zones: u32,
    pub data_zones: u32,
    pub zone_capacity: u64,
    pub total_capacity: u64,
    pub total_remaining: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FsyncReport {
    pub attr: InodeAttr,
    pub tx_seq: u64,
    pub background_flush_paused: bool,
    pub flush_append_count: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstanceInspection {
    pub identity: OnDiskIdentity,
    pub zones: u32,
    pub identity_zone: u32,
    pub first_data_zone: u32,
    pub zone_capacity: u64,
    pub zone_write_pointers: Vec<u64>,
    pub store: StoreInspection,
}

fn current_uid_gid() -> (u32, u32) {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: geteuid and getegid have no preconditions and cannot fail.
        unsafe { (libc::geteuid(), libc::getegid()) }
    }
    #[cfg(not(target_os = "linux"))]
    {
        (0, 0)
    }
}

/// Acquires an existing lock file without creating it. Distinguishes `WouldBlock` (`Busy`) from
/// unexpected OS lock failures (`IoError`). Returns `Ok(None)` when the lock file is missing so
/// subsequent format probing reports a precise missing/legacy diagnostic.
fn try_lock_existing(path: &Path, exclusive: bool, label: &str) -> Result<Option<File>> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(anyhow::Error::new(StorageError::IoError).context(format!(
                "检查 {label} 锁文件 {} 失败：{err}",
                path.display()
            )));
        }
    };
    if !meta.is_file() {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            format!("{label} 锁路径不是普通文件：{}", path.display()),
        ));
    }
    let file = if exclusive {
        OpenOptions::new().read(true).write(true).open(path)
    } else {
        File::open(path)
    }
    .with_context(|| format!("打开 {label} 锁文件 {}", path.display()))?;

    let lock_result = if exclusive {
        file.try_lock()
    } else {
        file.try_lock_shared()
    };
    match lock_result {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Err(err_with_kind(
            StorageError::Busy,
            format!(
                "{label} 已被另一实例占用（EBUSY），无法获取锁 {}",
                path.display()
            ),
        )),
        Err(TryLockError::Error(io_err)) => Err(err_with_kind(
            StorageError::IoError,
            format!(
                "获取 {label} 文件锁 {} 遇到底层系统错误：{io_err}",
                path.display()
            ),
        )),
    }
}

/// Keep lookup of the lock, database and directory barriers relative to the same directory.
struct MetadataDirectory {
    path: PathBuf,
    #[cfg(target_os = "linux")]
    _dir: File,
}

impl MetadataDirectory {
    fn open(path: &Path) -> Result<Self> {
        #[cfg(target_os = "linux")]
        {
            use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};
            let dir = File::options()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
                .open(path)
                .with_context(|| format!("固定元数据目录 {}", path.display()))?;
            Ok(Self {
                path: format!("/proc/self/fd/{}", dir.as_raw_fd()).into(),
                _dir: dir,
            })
        }
        #[cfg(not(target_os = "linux"))]
        Ok(Self {
            path: path.to_owned(),
        })
    }
}

struct PairHandles {
    ro_store: Store,
    /// Pinned file descriptor for `metadata.redb` (opened read-write when `exclusive == true`,
    /// read-only otherwise). Passed directly into `Store::open_preflighted_file` without
    /// re-opening by path so directory swaps can never redirect I/O to another database.
    pinned_db_file: File,
    db_label: String,
    device_lock: File,
    meta_lock: File,
}

// A pathname check and a later claim can see different by-id targets. Compare the
// session snapshot with the held descriptor before publishing or recovering a handoff.
#[cfg(target_os = "linux")]
fn verify_session_device_lock(lock: &File, expected_rdev: Option<u64>) -> Result<()> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let held = lock.metadata()?;
    let rdev = held.file_type().is_block_device().then(|| held.rdev());
    if rdev != expected_rdev {
        return Err(err_with_kind(
            StorageError::IdentityMismatch,
            "会话设备身份与已认领的设备不符",
        ));
    }
    Ok(())
}

/// Keep the file crash model on its own backend while sharing the Format v1 preflight.
fn lock_and_verify_existing_pair(
    device_path: &Path,
    metadata_dir: &Path,
    exclusive: bool,
) -> Result<(Box<dyn ZoneDevice + Sync>, PairHandles)> {
    #[cfg(target_os = "linux")]
    if crate::config::is_block_device(device_path) {
        let device_c = device_path.canonicalize()?;
        let meta_c = resolve_existing_dir(metadata_dir, "metadata")?;
        ensure_distinct_dirs(&device_c, "device", &meta_c, "metadata")?;
        let device = if exclusive {
            crate::zbd::LinuxZbd::open(device_path)?
        } else {
            crate::zbd::LinuxZbd::open_readonly(device_path)?
        };
        let handles = verify_metadata(&device, device.try_clone_lock()?, &meta_c, exclusive)?;
        return Ok((Box::new(device), handles));
    }
    let (device, handles) = lock_and_verify_file_pair(device_path, metadata_dir, exclusive)?;
    Ok((Box::new(device), handles))
}

fn lock_and_verify_file_pair(
    device_dir: &Path,
    metadata_dir: &Path,
    exclusive: bool,
) -> Result<(FileZbd, PairHandles)> {
    let device_c = resolve_existing_dir(device_dir, "device")?;
    let meta_c = resolve_existing_dir(metadata_dir, "metadata")?;

    // Prioritize legacy unversioned prototype detection BEFORE distinct-dir / empty-dir rejections
    // so passing an old single-directory prototype yields an explicit upgrade/rebuild diagnostic.
    if is_legacy_device_dir(&device_c) || is_legacy_metadata_dir(&meta_c) {
        return Err(err_with_kind(
            StorageError::LegacyUnversioned,
            "检测到旧版无版本原型实例（SMRZBD01 或无 superblock 的旧 metadata.redb），Format v1 不兼容旧原型，请重新初始化新实例",
        ));
    }

    ensure_distinct_dirs(&device_c, "device", &meta_c, "metadata")?;

    if is_dir_empty(&device_c)? {
        return Err(err_with_kind(
            StorageError::EmptyDirectory,
            format!("设备目录为空：{}", device_c.display()),
        ));
    }
    let device_lock = try_lock_existing(&device_c.join(DEVICE_LOCK_FILE), exclusive, "设备")?;
    // FileZbd verifies the identity header again from its pinned descriptor.
    let device = if exclusive {
        FileZbd::open(&device_c)?
    } else {
        FileZbd::open_readonly(&device_c)?
    };
    let device_lock = device_lock.ok_or_else(|| {
        err_with_kind(
            StorageError::MissingMetadataFile,
            format!(
                "设备目录缺少锁文件 {}",
                device_c.join(DEVICE_LOCK_FILE).display()
            ),
        )
    })?;
    let handles = verify_metadata(&device, device_lock, &meta_c, exclusive)?;
    Ok((device, handles))
}

fn verify_metadata(
    device: &dyn ZoneDevice,
    device_lock: File,
    meta_c: &Path,
    exclusive: bool,
) -> Result<PairHandles> {
    let db_label = meta_c.join(DATABASE_FILE).display().to_string();
    let pinned = MetadataDirectory::open(meta_c)?;
    let meta_c = &pinned.path;
    let meta_lock = try_lock_existing(&meta_c.join(METADATA_LOCK_FILE), exclusive, "元数据")?;
    let binding = probe_pair_binding(meta_c)?;
    binding.verify_matches_device(device.identity())?;
    let meta_lock = meta_lock.ok_or_else(|| {
        err_with_kind(
            StorageError::MissingMetadataFile,
            format!(
                "元数据目录缺少锁文件 {}",
                meta_c.join(METADATA_LOCK_FILE).display()
            ),
        )
    })?;

    // Pin `metadata.redb` once and run full read-only overlay verification against its clone.
    let db_path = meta_c.join(DATABASE_FILE);
    let pinned_db_file = if exclusive {
        OpenOptions::new().read(true).write(true).open(&db_path)
    } else {
        File::open(&db_path)
    }
    .with_context(|| format!("打开元数据文件 {}", db_path.display()))?;
    let verify_clone = pinned_db_file
        .try_clone()
        .with_context(|| format!("复制元数据文件句柄 {}", db_path.display()))?;
    let ro_store = Store::open_readonly_file_v1(verify_clone, &db_label)?;
    ro_store
        .binding()
        .verify_matches_device(device.identity())?;
    ro_store
        .validate_zone_tails(|zone, end| device.read(zone, end, &mut []))
        .context("Zone 写指针与已提交的区间不一致")?;

    // Validate recovery candidates on the overlay too: a bad orphan index must not
    // open redb read-write or be reported as a healthy pair by offline inspection.
    ro_store.orphan_ids()?;

    Ok(PairHandles {
        ro_store,
        pinned_db_file,
        db_label,
        device_lock,
        meta_lock,
    })
}

/// Read-only offline session holding both instance locks. Linux block claims also exclude inspectors.
pub struct OfflineInspector {
    store: Store,
    device: Box<dyn ZoneDevice + Sync>,
    _meta_lock: File,
    _device_lock: File,
}

impl fmt::Debug for OfflineInspector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OfflineInspector")
            .field("identity", self.device.identity())
            .finish()
    }
}

impl OfflineInspector {
    pub fn checksummed(&self) -> bool {
        self.store.checksummed()
    }

    pub fn open_pair(device_dir: &Path, metadata_dir: &Path) -> Result<Self> {
        let (device, verified) = lock_and_verify_existing_pair(device_dir, metadata_dir, false)?;
        drop(verified.pinned_db_file);
        Ok(Self {
            store: verified.ro_store,
            device,
            _meta_lock: verified.meta_lock,
            _device_lock: verified.device_lock,
        })
    }

    pub fn inspection(&self) -> Result<InstanceInspection> {
        let geom = self.device.geometry();
        Ok(InstanceInspection {
            identity: self.device.identity().clone(),
            zones: geom.zones,
            identity_zone: geom.identity_zone,
            first_data_zone: geom.first_data_zone,
            zone_capacity: geom.zone_capacity,
            zone_write_pointers: self.device.zone_write_pointers()?,
            store: self.store.inspect()?,
        })
    }

    pub fn visit_on_disk_only(
        &self,
        inode: u64,
        sink: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<u64> {
        self.store.visit_on_disk_only(
            inode,
            |zone, physical, out| self.device.read(zone, physical, out),
            sink,
        )
    }

    pub fn readlink(&self, inode: u64) -> Result<Vec<u8>> {
        self.store.readlink(inode)
    }

    pub fn read_on_disk_only(&self, inode: u64) -> Result<Vec<u8>> {
        self.store.read_on_disk_only(inode, |zone, physical, out| {
            self.device.read(zone, physical, out)
        })
    }
}

struct Storage {
    store: Store,
    readers: RwLock<()>,
    control: Arc<WorkerControl>,
    device: Mutex<Box<dyn ZoneDevice>>,
    identity: OnDiskIdentity,
    flush_append_count: AtomicU64,
    hooks: Arc<dyn EngineHooks>,
}

impl Storage {
    fn device(&self) -> Result<std::sync::MutexGuard<'_, Box<dyn ZoneDevice>>> {
        self.device.lock().map_err(|_| anyhow!("设备锁已中毒"))
    }

    fn drain(&self) -> Result<()> {
        while self.flush_one()? {}
        Ok(())
    }
}

struct WorkerState {
    shutdown: bool,
    fault: Option<(StorageError, String)>,
    epoch: u64,
    pressure: bool,
    schedule: schedule::FlushSchedule,
    reclaim: bool,
    space: ZoneSpace,
    flight: Option<Arc<[Pending]>>,
    background_paused: bool,
    flushing: bool,
    drain_requests: VecDeque<(DrainMode, mpsc::Sender<Result<()>>)>,
}

struct WorkerControl {
    state: Mutex<WorkerState>,
    condvar: Condvar,
    flush_interval: Duration,
    cache_limit: u64,
}

impl WorkerControl {
    fn changed(&self, state: &mut WorkerState) {
        state.epoch = state.epoch.wrapping_add(1);
        self.condvar.notify_all();
    }
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, WorkerState>> {
        self.state.lock().map_err(|_| anyhow!("刷盘控制锁已中毒"))
    }

    fn new(options: &EngineOptions, space: ZoneSpace) -> Self {
        Self {
            state: Mutex::new(WorkerState {
                shutdown: false,
                fault: None,
                epoch: 0,
                pressure: false,
                schedule: Default::default(),
                reclaim: false,
                flight: None,
                space,
                background_paused: options.pause_background_flush,
                flushing: false,
                drain_requests: VecDeque::new(),
            }),
            condvar: Condvar::new(),
            flush_interval: options.flush_interval.max(Duration::from_millis(1)),
            cache_limit: options.cache_limit_bytes,
        }
    }
}

/// One zoned device, one paired metadata directory and one background flush worker.
/// Holds both instance locks and pins the backend descriptors for its lifetime.
pub struct Engine {
    #[cfg(target_os = "linux")]
    mounted: std::sync::atomic::AtomicBool,
    // Drop order matters even for unverified shutdown: join before dropping backend files,
    // then release instance locks. Only close() reports all these results.
    #[cfg(any(target_os = "linux", test))]
    refills: Option<read::Refills>,
    worker: FlushWorker,
    storage: Arc<Storage>,
    control: Arc<WorkerControl>,
    meta_lock: File,
    device_lock: File,
}

const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Engine>();
    assert_send_sync::<OfflineInspector>();
};

impl fmt::Debug for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Engine")
            .field("identity", &self.storage.identity)
            .finish()
    }
}

// Disk locks protect independent Engine opens, not clones of the same Arc. Associate
// exactly one kernel page cache, lock domain and set of node references with an Engine.
#[cfg(target_os = "linux")]
pub(crate) struct MountedEngine(Arc<Engine>);

#[cfg(target_os = "linux")]
impl MountedEngine {
    pub(crate) fn claim(engine: Arc<Engine>) -> Result<Self> {
        if engine.mounted.swap(true, Ordering::AcqRel) {
            return Err(err_with_kind(StorageError::Busy, "该引擎已有 FUSE 会话"));
        }
        Ok(Self(engine))
    }
}

#[cfg(target_os = "linux")]
impl std::ops::Deref for MountedEngine {
    type Target = Engine;
    fn deref(&self) -> &Engine {
        &self.0
    }
}

#[cfg(target_os = "linux")]
impl Drop for MountedEngine {
    fn drop(&mut self) {
        self.0.mounted.store(false, Ordering::Release);
    }
}

impl Engine {
    /// Explicitly initializes a new Format v1 instance across separated `(device_dir, metadata_dir)`.
    /// Performs full side-effect-free validation (geometry, `device_id`, path non-overlap, empty
    /// targets) BEFORE creating any directory or file. Publishes valid metadata root strictly
    /// after syncing all parent/instance directory entries.
    pub fn create_pair(
        device_dir: &Path,
        metadata_dir: &Path,
        zones: u32,
        zone_capacity: u64,
        device_id: Option<&str>,
        options: EngineOptions,
    ) -> Result<Self> {
        options.validate()?;
        let geometry = ZoneGeometry::new_v1(zones, zone_capacity)?;
        let identity = Self::new_identity(geometry, device_id, "sim-zbd")?;

        // Side-effect-free pre-check of both paths before touching the filesystem.
        validate_init_target_pair(device_dir, metadata_dir)?;

        let device_c = prepare_empty_dir_for_init(device_dir, "device")?;
        let meta_c = prepare_empty_dir_for_init(metadata_dir, "metadata")?;
        ensure_distinct_dirs(&device_c, "device", &meta_c, "metadata")?;

        // Phase 1: lock, initialize, and durably sync the device directory (including Zone 0
        // identity header, directory sync, atomic rename publish of `zbd.geometry`, and final dir sync).
        let device_lock = File::create_new(device_c.join(DEVICE_LOCK_FILE))
            .with_context(|| format!("创建盘级锁 {}", device_c.display()))?;
        device_lock.try_lock().context("获取新盘独占锁失败")?;
        device_lock.sync_all()?;
        let device = FileZbd::create_with_identity(&device_c, identity)?;
        let pinned = MetadataDirectory::open(&meta_c)?;
        let meta_lock = Self::create_meta_lock(&pinned.path)?;
        Self::initialize_metadata(
            &pinned.path,
            Box::new(device),
            device_lock,
            meta_lock,
            options,
        )
    }

    /// Format a blank Linux zoned device using the geometry reported by its claimed fd.
    #[cfg(target_os = "linux")]
    pub fn create_block_pair(
        device_path: &Path,
        metadata_dir: &Path,
        device_id: Option<&str>,
        options: EngineOptions,
    ) -> Result<Self> {
        options.validate()?;
        let device_c = device_path.canonicalize()?;
        let meta_c = crate::config::precheck_init_dir(metadata_dir, "metadata")?;
        ensure_distinct_dirs(&device_c, "device", &meta_c, "metadata")?;
        // Claim through the configured name so udev cannot redirect a stale canonical node.
        let target = crate::zbd::LinuxZbd::prepare_format(device_path)?;
        let identity = Self::new_identity(target.geometry(), device_id, "linux-zbd")?;
        let meta_c = prepare_empty_dir_for_init(&meta_c, "metadata")?;
        let pinned = MetadataDirectory::open(&meta_c)?;
        let meta_lock = Self::create_meta_lock(&pinned.path)?;
        let device = target.format(identity)?;
        let device_lock = device.try_clone_lock()?;
        Self::initialize_metadata(
            &pinned.path,
            Box::new(device),
            device_lock,
            meta_lock,
            options,
        )
    }

    fn new_identity(
        geometry: ZoneGeometry,
        device_id: Option<&str>,
        backend: &str,
    ) -> Result<OnDiskIdentity> {
        let uuid = Uuid::new_v4();
        let resolved_device_id = match device_id {
            Some(id) => id.trim().to_owned(),
            None => format!("{backend}:{uuid}"),
        };
        let created_at_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        OnDiskIdentity::new_v1(uuid, geometry, created_at_secs, resolved_device_id)
    }

    fn create_meta_lock(meta_c: &Path) -> Result<File> {
        ensure!(is_dir_empty(meta_c)?, "元数据目录非空，拒绝初始化");
        let meta_lock = File::create_new(meta_c.join(METADATA_LOCK_FILE))
            .with_context(|| format!("创建元数据锁 {}", meta_c.display()))?;
        meta_lock.try_lock().context("获取新元数据独占锁失败")?;
        meta_lock.sync_all()?;
        Ok(meta_lock)
    }

    fn initialize_metadata(
        meta_c: &Path,
        device: Box<dyn ZoneDevice>,
        device_lock: File,
        meta_lock: File,
        options: EngineOptions,
    ) -> Result<Self> {
        let (uid, gid) = current_uid_gid();
        let store = Store::create(
            &meta_c.join(DATABASE_FILE),
            device.identity(),
            uid,
            gid,
            Timestamp::now(),
            true,
        )?;
        sync_dir(meta_c)?;

        Self::start(store, device, device_lock, meta_lock, options)
    }

    pub fn open_pair(device_dir: &Path, metadata_dir: &Path) -> Result<Self> {
        Self::open_pair_with_options(device_dir, metadata_dir, EngineOptions::default())
    }

    /// Opens an existing Format v1 `(device_dir, metadata_dir)` pair after strict read-only
    /// pre-flight validation, dual exclusive locking, and descriptor pinning.
    pub fn open_pair_with_options(
        device_dir: &Path,
        metadata_dir: &Path,
        options: EngineOptions,
    ) -> Result<Self> {
        options.validate()?;
        let (device, handles) = lock_and_verify_existing_pair(device_dir, metadata_dir, true)?;
        Self::open_verified(device, handles, options)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn reopen_for_handoff(
        device: &Path,
        metadata: &Path,
        uuid: Uuid,
        device_id: &str,
        expected_rdev: Option<u64>,
    ) -> Result<Self> {
        let (device, handles) = lock_and_verify_existing_pair(device, metadata, true)?;
        verify_session_device_lock(&handles.device_lock, expected_rdev)?;
        let identity = device.identity();
        ensure!(
            identity.instance_uuid == uuid && identity.device_id == device_id,
            "离线实例身份与会话记录不符"
        );
        Self::open_verified(device, handles, EngineOptions::default())
    }

    /// Trust this offline pair's present contents exactly once. Never start a
    /// worker, rewrite the identity zone, change file mappings or reset zones.
    pub fn enable_checksums(device_dir: &Path, metadata_dir: &Path, trust: Uuid) -> Result<u64> {
        let (device, mut verified) = lock_and_verify_existing_pair(device_dir, metadata_dir, true)?;
        ensure!(
            device.identity().instance_uuid == trust,
            "确认的 UUID 与实例不匹配"
        );
        ensure!(
            !verified.ro_store.checksummed(),
            "已启用文件校验，拒绝重建基线"
        );
        ensure!(verified.ro_store.gc_state()?.is_none(), "请先完成 GC 恢复");
        drop(verified.ro_store);
        verified.pinned_db_file.seek(SeekFrom::Start(0))?;
        let mut store = Store::open_preflighted_file(verified.pinned_db_file, &verified.db_label)?;
        store.binding().verify_matches_device(device.identity())?;
        let result = store.baseline(&|z, p, b| device.read(z, p, b));
        let closed = store.close();
        let n = result?;
        closed?;
        Ok(n)
    }

    fn open_verified(
        device: Box<dyn ZoneDevice>,
        mut verified: PairHandles,
        options: EngineOptions,
    ) -> Result<Self> {
        // Drop the read-only overlay clone before passing the pinned fd into redb's FileBackend.
        drop(verified.ro_store);
        verified.pinned_db_file.seek(SeekFrom::Start(0))?;
        let store = Store::open_preflighted_file(verified.pinned_db_file, &verified.db_label)?;
        store.binding().verify_matches_device(device.identity())?;
        Self::start(
            store,
            device,
            verified.device_lock,
            verified.meta_lock,
            options,
        )
    }

    /// Opens an existing Format v1 `(device_dir, metadata_dir)` pair inside a dual-buffer
    /// crash-test harness (both device and metadata track volatile vs durable state independently).
    pub fn open_crash_pair(
        device_dir: &Path,
        metadata_dir: &Path,
        options: EngineOptions,
    ) -> Result<(Self, CrashDeviceController, CrashMetaController)> {
        options.validate()?;
        let (device, mut verified) = lock_and_verify_file_pair(device_dir, metadata_dir, true)?;
        drop(verified.ro_store);
        let (crash_dev, dev_ctrl) = CrashZoneDevice::from_file_zbd(&device)?;
        let mut db_bytes = Vec::new();
        verified.pinned_db_file.seek(SeekFrom::Start(0))?;
        verified
            .pinned_db_file
            .read_to_end(&mut db_bytes)
            .with_context(|| format!("读取基准元数据 {}", verified.db_label))?;
        let (crash_meta, meta_ctrl) = CrashStorageBackend::from_bytes(db_bytes);
        let store = Store::open_with_close(crash_meta, CrashStorageBackend::close)?;
        store
            .binding()
            .verify_matches_device(crash_dev.identity())?;
        store
            .validate_zone_tails(|zone, end| crash_dev.read(zone, end, &mut []))
            .context("故障后端 Zone 写指针校验失败")?;
        let engine = Self::start(
            store,
            Box::new(crash_dev),
            verified.device_lock,
            verified.meta_lock,
            options,
        )?;
        Ok((engine, dev_ctrl, meta_ctrl))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn verify_session_device(&self, expected_rdev: Option<u64>) -> Result<()> {
        verify_session_device_lock(&self.device_lock, expected_rdev)
    }

    /// Check that the proposed control paths currently name this engine's two locks.
    /// Directory aliases are allowed; as at open, a lock entry itself must not be a symlink.
    #[cfg(target_os = "linux")]
    pub fn verify_control_paths(&self, device: &Path, metadata: &Path) -> Result<()> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};

        for (lock, root, name) in [
            (&self.device_lock, device, DEVICE_LOCK_FILE),
            (&self.meta_lock, metadata, METADATA_LOCK_FILE),
        ] {
            let held = lock.metadata().context("读取引擎已持有的锁文件身份")?;
            let (path, matches) = if held.file_type().is_block_device() {
                let named = std::fs::metadata(root)
                    .with_context(|| format!("检查控制路径中的块设备 {}", root.display()))?;
                (
                    root.to_owned(),
                    named.file_type().is_block_device() && named.rdev() == held.rdev(),
                )
            } else {
                let path = root.join(name);
                let named = std::fs::symlink_metadata(&path)
                    .with_context(|| format!("检查控制路径中的锁文件 {}", path.display()))?;
                (path, (held.dev(), held.ino()) == (named.dev(), named.ino()))
            };
            if !matches {
                return Err(err_with_kind(
                    StorageError::IdentityMismatch,
                    format!("控制路径中的锁文件 {} 与引擎持有的锁不符", path.display()),
                ));
            }
        }
        Ok(())
    }

    pub fn open_inspector_pair(device_dir: &Path, metadata_dir: &Path) -> Result<OfflineInspector> {
        OfflineInspector::open_pair(device_dir, metadata_dir)
    }

    pub fn inspect_readonly_pair(
        device_dir: &Path,
        metadata_dir: &Path,
    ) -> Result<InstanceInspection> {
        OfflineInspector::open_pair(device_dir, metadata_dir)?.inspection()
    }

    #[cfg(test)]
    pub(crate) fn start_for_test(store: Store, device: Box<dyn ZoneDevice>) -> Result<Self> {
        Self::start(
            store,
            device,
            tempfile::tempfile()?,
            tempfile::tempfile()?,
            EngineOptions::default(),
        )
    }

    fn start(
        store: Store,
        mut device: Box<dyn ZoneDevice>,
        device_lock: File,
        meta_lock: File,
        options: EngineOptions,
    ) -> Result<Self> {
        // Exclusive open has verified both media. No handle or dirty VMA from an
        // earlier FUSE session survives; reclaim its orphans before starting the flusher.
        store.recover_orphans()?;
        let space = ZoneSpace::recover(&store, &mut *device)?;
        let control = Arc::new(WorkerControl::new(&options, space));
        let identity = device.identity().clone();
        #[cfg(any(target_os = "linux", test))]
        let cache = device.read_cache();
        let storage = Arc::new(Storage {
            store,
            readers: RwLock::new(()),
            control: Arc::clone(&control),
            device: Mutex::new(device),
            identity,
            flush_append_count: AtomicU64::new(0),
            hooks: Arc::clone(&options.hooks),
        });
        #[cfg(any(target_os = "linux", test))]
        let refills = cache
            .map(|cache| read::Refills::start(Arc::clone(&storage), cache))
            .transpose()?;
        let worker_storage = Arc::clone(&storage);
        let worker_control = Arc::clone(&control);
        let worker = thread::Builder::new()
            .name("hmpool-flush".into())
            .spawn(move || Self::worker_loop(&worker_storage, &worker_control))?;
        Ok(Self {
            #[cfg(target_os = "linux")]
            mounted: false.into(),
            #[cfg(any(target_os = "linux", test))]
            refills,
            worker: FlushWorker::new(worker, control.clone()),
            storage,
            control,
            meta_lock,
            device_lock,
        })
    }

    fn worker_loop(storage: &Storage, control: &WorkerControl) {
        let mut state = control.state.lock().unwrap();
        let mut last_run = std::time::Instant::now();
        while !state.shutdown {
            let drain = state.drain_requests.pop_front();
            let auto = state.fault.is_none() && !state.background_paused;
            let remaining = control.flush_interval.saturating_sub(last_run.elapsed());
            if drain.is_none()
                && !(auto && (state.pressure || state.schedule.running() || remaining.is_zero()))
            {
                state = if auto {
                    control.condvar.wait_timeout(state, remaining).unwrap().0
                } else {
                    control.condvar.wait(state).unwrap()
                };
                continue;
            }
            if drain.is_none() && remaining.is_zero() {
                state.schedule.timer(control.flush_interval);
            }
            state.flushing = true;
            state.pressure = false;
            drop(state);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match &drain {
                Some((DrainMode::Unmount, _)) => storage.prepare_unmount(),
                Some((DrainMode::Flush, _)) => storage.drain(),
                None => storage.flush_one().map(|_| ()),
            }))
            .unwrap_or_else(|_| {
                Err(err_with_kind(
                    StorageError::IoError,
                    "刷盘线程异常中止，请重开实例",
                ))
            });
            state = control.state.lock().unwrap();
            state.flushing = false;
            if let Err(error) = &result {
                state.schedule = Default::default();
                state.flight = None;
                if !error.is::<space::AllocationFull>() && state.fault.is_none() {
                    state.latch(error);
                    // A short or failed append can consume part or all of the issued
                    // range. Keep the device report; only a verified reopen can retry.
                    if let Ok(wp) = storage
                        .device()
                        .and_then(|device| device.zone_write_pointers())
                    {
                        state.space.wp = wp;
                    }
                }
            }
            if let Some((_, reply)) = drain {
                let _ = reply.send(result);
            }
            control.changed(&mut state);
            last_run = std::time::Instant::now();
        }
    }

    fn space_change<T>(&self, op: impl FnOnce() -> Result<T>) -> Result<T> {
        let mut state = self.control.lock()?;
        let result = op();
        state.record_metadata_result(&result);
        self.control.changed(&mut state);
        result
    }

    pub fn identity(&self) -> &OnDiskIdentity {
        &self.storage.identity
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn write_epoch(&self) -> Result<u64> {
        Ok(self.control.lock()?.epoch)
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn wake_write_queue(&self) {
        if let Ok(mut state) = self.control.lock() {
            self.control.changed(&mut state);
        }
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn observed_space_wait(&self) {
        self.storage.hooks.on_space_wait();
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn wait_for_write_change(&self, epoch: u64) -> Result<()> {
        let mut state = self.control.lock()?;
        if state.epoch == epoch {
            self.storage.hooks.on_space_queued();
            while state.epoch == epoch {
                state = self
                    .control
                    .condvar
                    .wait(state)
                    .map_err(|_| anyhow!("空间等待锁已中毒"))?;
            }
        }
        Ok(())
    }

    pub fn current_tx_seq(&self) -> Result<u64> {
        self.storage.store.current_tx_seq()
    }

    pub fn pause_background_flush(&self) {
        let Ok(mut state) = self.control.state.lock() else {
            return;
        };
        state.background_paused = true;
        self.control.condvar.notify_all();
        while state.flushing {
            state = match self.control.condvar.wait(state) {
                Ok(guard) => guard,
                Err(_) => return,
            };
        }
    }

    pub fn resume_background_flush(&self) {
        if let Ok(mut state) = self.control.state.lock() {
            state.background_paused = false;
            self.control.condvar.notify_all();
        }
    }

    pub fn is_background_flush_paused(&self) -> bool {
        self.control
            .state
            .lock()
            .map(|state| state.background_paused)
            .unwrap_or(true)
    }

    pub fn flush_append_count(&self) -> u64 {
        self.storage.flush_append_count.load(Ordering::Acquire)
    }

    pub fn lookup(&self, name: &str) -> Result<Option<u64>> {
        self.storage.store.lookup(name)
    }

    pub fn lookup_in(&self, parent: u64, name: &str) -> Result<Option<InodeAttr>> {
        self.storage.store.lookup_in(parent, name)
    }

    pub fn lookup_in_bytes(&self, parent: u64, name: &[u8]) -> Result<Option<InodeAttr>> {
        self.storage.store.lookup_in_bytes(parent, name)
    }

    pub fn stat(&self, inode: u64) -> Result<Option<InodeAttr>> {
        self.storage.store.stat(inode)
    }

    pub fn link(&self, inode: u64, parent: u64, name: &[u8]) -> Result<InodeAttr> {
        self.space_change(|| self.storage.store.link(inode, parent, name))
    }

    pub fn symlink(
        &self,
        parent: u64,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        self.space_change(|| self.storage.store.symlink(parent, name, target, uid, gid))
    }

    pub fn readlink(&self, inode: u64) -> Result<Vec<u8>> {
        self.storage.store.readlink(inode)
    }

    pub fn remove_entry(&self, parent: u64, name: &[u8], directory: bool) -> Result<u64> {
        self.space_change(|| self.storage.store.remove_entry(parent, name, directory))
    }

    pub fn rename(
        &self,
        old_parent: u64,
        old: &[u8],
        new_parent: u64,
        new: &[u8],
        noreplace: bool,
    ) -> Result<Option<u64>> {
        self.space_change(|| {
            self.storage
                .store
                .rename(old_parent, old, new_parent, new, noreplace)
        })
    }

    pub fn reap_orphan(&self, inode: u64, forget: bool) -> Result<()> {
        self.space_change(|| self.storage.store.reap_orphan(inode, forget))
    }

    pub fn lookup_stat(&self, name: &str) -> Result<Option<InodeAttr>> {
        self.storage.store.lookup_stat(name)
    }

    pub fn list_dir(&self, parent: u64) -> Result<Vec<DirEntry>> {
        self.storage.store.list_dir(parent)
    }

    pub fn parent_of(&self, dir_inode: u64) -> Result<u64> {
        self.storage.store.parent_of(dir_inode)
    }

    pub fn list_files(&self) -> Result<Vec<(String, InodeAttr)>> {
        self.storage.store.list_files()
    }

    pub fn mkdir(
        &self,
        parent: u64,
        name: &str,
        mode: u16,
        uid: u32,
        gid: u32,
    ) -> Result<(InodeAttr, u64)> {
        self.mkdir_bytes(parent, name.as_bytes(), mode, uid, gid)
    }

    pub fn mkdir_bytes(
        &self,
        parent: u64,
        name: &[u8],
        mode: u16,
        uid: u32,
        gid: u32,
    ) -> Result<(InodeAttr, u64)> {
        self.space_change(|| {
            self.storage
                .store
                .mkdir_bytes(parent, name, mode, uid, gid, Timestamp::now())
        })
    }

    pub fn create_file(&self, name: &str) -> Result<u64> {
        let (uid, gid) = current_uid_gid();
        let (attr, _, _) =
            self.create_or_open_in(ROOT_INODE, name, 0o644, uid, gid, true, false)?;
        Ok(attr.inode)
    }

    pub fn create_or_open(
        &self,
        name: &str,
        exclusive: bool,
        truncate: bool,
    ) -> Result<(InodeAttr, bool)> {
        let (uid, gid) = current_uid_gid();
        let (attr, created, _) =
            self.create_or_open_in(ROOT_INODE, name, 0o644, uid, gid, exclusive, truncate)?;
        Ok((attr, created))
    }

    pub fn default_owner() -> (u32, u32) {
        current_uid_gid()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_or_open_in(
        &self,
        parent: u64,
        name: &str,
        mode: u16,
        uid: u32,
        gid: u32,
        exclusive: bool,
        truncate: bool,
    ) -> Result<(InodeAttr, bool, u64)> {
        self.create_or_open_in_bytes(parent, name.as_bytes(), mode, uid, gid, exclusive, truncate)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_or_open_in_bytes(
        &self,
        parent: u64,
        name: &[u8],
        mode: u16,
        uid: u32,
        gid: u32,
        exclusive: bool,
        truncate: bool,
    ) -> Result<(InodeAttr, bool, u64)> {
        self.space_change(|| {
            self.storage.store.create_or_open_in_bytes(
                parent,
                name,
                mode,
                uid,
                gid,
                exclusive,
                truncate,
                Timestamp::now(),
            )
        })
    }

    pub fn setattr(&self, inode: u64, changes: SetAttr) -> Result<(InodeAttr, u64)> {
        self.setattr_with_space(inode, changes)
    }

    pub fn read(&self, inode: u64, offset: u64, len: usize) -> Result<Vec<u8>> {
        let _reader = self
            .storage
            .readers
            .read()
            .map_err(|_| anyhow!("读快照锁已中毒"))?;
        self.storage
            .store
            .read_mapped(inode, offset, len, |zone, physical, out, ahead| {
                self.storage.hooks.on_read_extent(zone, physical);
                #[cfg(any(target_os = "linux", test))]
                if let Some(refills) = &self.refills {
                    return refills.read(
                        &self.storage,
                        (out.len() == len).then_some((inode, offset)),
                        zone,
                        physical,
                        out,
                        ahead,
                    );
                }
                self.storage
                    .device()?
                    .read_mapped(zone, physical, out, ahead)
            })
    }

    pub fn write(&self, inode: u64, offset: u64, data: &[u8]) -> Result<()> {
        self.write_stat(inode, offset, data).map(|_| ())
    }

    pub fn write_stat(&self, inode: u64, offset: u64, data: &[u8]) -> Result<(InodeAttr, u64)> {
        // This API has no short-count return. Preserve its single transaction;
        // stream larger requests through write_some, as the CLI and FUSE do.
        if data.len() as u64 > self.control.cache_limit {
            return Err(err_with_kind(
                StorageError::InvalidArgument,
                "单笔写入超过待刷缓存限额，请用 write_some 分段写入",
            ));
        }
        let (attr, seq, _) = self
            .admit(inode, offset, data, false, true)?
            .context("阻塞写入未提交")?;
        Ok((attr, seq))
    }

    pub fn truncate(&self, inode: u64, size: u64) -> Result<()> {
        self.truncate_stat(inode, size).map(|_| ())
    }

    pub fn truncate_stat(&self, inode: u64, size: u64) -> Result<(InodeAttr, u64)> {
        self.setattr(
            inode,
            SetAttr {
                size: Some(size),
                ..SetAttr::default()
            },
        )
    }

    /// Atomically reads the inode state and durable `tx_seq` within a single redb read
    /// transaction. Does not block on a paused background flusher.
    pub fn fsync(&self, inode: u64) -> Result<FsyncReport> {
        let Some((attr, tx_seq)) = self.storage.store.stat_with_tx_seq(inode)? else {
            return Err(err_with_kind(
                StorageError::NotFound,
                format!("unknown inode {inode}"),
            ));
        };
        self.control.lock()?.check_fault()?;
        Ok(FsyncReport {
            attr,
            tx_seq,
            background_flush_paused: self.is_background_flush_paused(),
            flush_append_count: self.flush_append_count(),
        })
    }

    pub fn staged_summary(&self) -> Result<StagedSummary> {
        self.storage.store.staged_summary()
    }

    pub fn zone_write_pointers(&self) -> Result<Vec<u64>> {
        self.storage.device()?.zone_write_pointers()
    }

    pub fn flush(&self) -> Result<()> {
        self.request_drain(DrainMode::Flush)
    }

    fn request_drain(&self, mode: DrainMode) -> Result<()> {
        let (reply, result) = mpsc::channel();
        {
            let mut state = self
                .control
                .state
                .lock()
                .map_err(|_| anyhow!("刷盘控制锁已中毒"))?;
            ensure!(!state.shutdown, "刷盘线程已关闭");
            state.drain_requests.push_back((mode, reply));
            self.control.condvar.notify_all();
        }
        result.recv().context("刷盘线程未返回结果")?
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn metadata_init_follows_held_directory_after_rename() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let ma = temp.path().join("meta");
        let moved = temp.path().join("moved");
        fs::create_dir(&ma)?;
        let pinned = MetadataDirectory::open(&ma)?;
        let _lock = Engine::create_meta_lock(&pinned.path)?;
        fs::rename(&ma, &moved)?;
        fs::create_dir(&ma)?;
        let identity = Engine::new_identity(ZoneGeometry::new_v1(3, ALIGN)?, None, "test")?;
        drop(Store::create_v1(
            &pinned.path.join(DATABASE_FILE),
            &identity,
            0,
            0,
            Timestamp::now(),
        )?);
        crate::meta::probe_metadata_dir(&moved)?.verify_matches_device(&identity)?;
        assert!(is_dir_empty(&ma)?);
        Ok(())
    }
}
