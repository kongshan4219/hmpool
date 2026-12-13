use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::config::{is_dir_empty, sync_dir};
use crate::error::{StorageError, err_with_kind};
use crate::zbd::identity::{
    DEVICE_LOCK_FILE, GEOMETRY_FILE, IDENTITY_HEADER_LEN, LEGACY_GEOMETRY_MAGIC,
    LEGACY_INSTANCE_LOCK_FILE, OnDiskIdentity, ZoneGeometry,
};
use crate::zbd::{WriteHeads, ZoneDevice, padded_record_len};

const GEOMETRY_TMP_FILE: &str = ".zbd.geometry.tmp";

fn regular_file_len(path: &Path) -> Result<u64> {
    let metadata = fs::symlink_metadata(path).map_err(|err| {
        let kind = if err.kind() == std::io::ErrorKind::NotFound {
            StorageError::MissingMetadataFile
        } else {
            StorageError::IoError
        };
        anyhow::Error::new(kind).context(format!("检查文件 {} 失败：{err}", path.display()))
    })?;
    if !metadata.is_file() {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            format!("预期普通文件：{}", path.display()),
        ));
    }
    Ok(metadata.len())
}

pub fn zone_path(root: &Path, zone: u32) -> PathBuf {
    root.join(format!("zone-{zone:08x}.bin"))
}

/// Fast read-only check whether `dir` is a legacy unversioned prototype directory (`SMRZBD01`).
pub fn is_legacy_device_dir(dir: &Path) -> bool {
    let geom_path = dir.join(GEOMETRY_FILE);
    if let Ok(mut f) = File::open(&geom_path) {
        let mut magic = [0u8; 8];
        if f.read_exact(&mut magic).is_ok() && &magic == LEGACY_GEOMETRY_MAGIC {
            return true;
        }
    }
    false
}

/// Strictly read-only probe of a simulated device directory `root`.
/// Distinguishes empty directories, legacy unversioned (`SMRZBD01`) instances,
/// unsupported versions, missing required files, and corrupted identity headers
/// without creating or modifying any files.
pub fn probe_device_dir(root: &Path) -> Result<OnDiskIdentity> {
    if is_dir_empty(root)? {
        return Err(err_with_kind(
            StorageError::EmptyDirectory,
            format!("设备目录为空：{}", root.display()),
        ));
    }

    let geom_path = root.join(GEOMETRY_FILE);
    if !geom_path.exists() {
        if root.join(LEGACY_INSTANCE_LOCK_FILE).exists() {
            return Err(err_with_kind(
                StorageError::LegacyUnversioned,
                format!(
                    "设备目录 {} 疑似旧版无版本原型实例（缺少 v1 几何清单但存在 instance.lock），请重建 Format v1 实例",
                    root.display()
                ),
            ));
        }
        return Err(err_with_kind(
            StorageError::MissingMetadataFile,
            format!("设备目录缺少几何清单 {}", geom_path.display()),
        ));
    }

    // Decode geometry first so legacy SMRZBD01 and unknown format versions are diagnosed cleanly.
    let geometry = ZoneGeometry::load_from_path(&geom_path)?;

    let lock_path = root.join(DEVICE_LOCK_FILE);
    if !lock_path.is_file() {
        return Err(err_with_kind(
            StorageError::MissingMetadataFile,
            format!("设备目录缺少盘级锁文件 {}", lock_path.display()),
        ));
    }

    let id_zone_path = zone_path(root, geometry.identity_zone);
    let id_len = regular_file_len(&id_zone_path).with_context(|| {
        format!(
            "读取盘上身份区 zone-{:08x}.bin 失败",
            geometry.identity_zone
        )
    })?;
    if id_len != IDENTITY_HEADER_LEN as u64 {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            format!(
                "盘上身份区 {} 长度为 {id_len} 字节（预期 {IDENTITY_HEADER_LEN} 字节），初始化可能未完成",
                id_zone_path.display()
            ),
        ));
    }
    let mut id_bytes = vec![0u8; IDENTITY_HEADER_LEN];
    File::open(&id_zone_path)
        .with_context(|| format!("打开盘上身份区 {}", id_zone_path.display()))?
        .read_exact(&mut id_bytes)
        .with_context(|| format!("读取盘上身份区 {}", id_zone_path.display()))?;
    let identity = OnDiskIdentity::decode(&id_bytes)?;
    if identity.geometry != geometry {
        return Err(err_with_kind(
            StorageError::IdentityMismatch,
            format!(
                "盘几何清单（{:?}）与盘上身份区几何（{:?}）不一致",
                geometry, identity.geometry
            ),
        ));
    }
    Ok(identity)
}

/// File-backed sequential zones (Format v1).
/// Zone `identity_zone` (0) permanently stores the 4 KiB `OnDiskIdentity` header and is sealed;
/// data appends are strictly allocated from `first_data_zone` (1) onward.
///
/// All zone file descriptors are opened once during `create_with_identity` or `open` and pinned
/// for the lifetime of the `FileZbd` handle so directory renames, mount changes, or path swaps
/// can never redirect I/O to a different disk object.
#[derive(Debug)]
pub struct FileZbd {
    root: PathBuf,
    identity: OnDiskIdentity,
    /// Pinned file descriptors for zones `0..zones`. Zone 0 is always opened read-only;
    /// data zones are opened read-write for live instances or read-only for `OfflineInspector`.
    zone_files: Vec<File>,
    heads: WriteHeads,
}

impl FileZbd {
    /// Initializes a brand-new Format v1 simulated device inside an existing empty directory.
    /// Ordering guarantees durability of all prerequisites before publishing `zbd.geometry`:
    /// 1. Create and sync every zone file (including Zone 0 identity header).
    /// 2. Sync the device directory so all zone file directory entries are durable.
    /// 3. Write and sync `.zbd.geometry.tmp`, atomically rename to `zbd.geometry`, and sync the directory again.
    pub fn create_with_identity(root: &Path, identity: OnDiskIdentity) -> Result<Self> {
        identity.geometry.validate()?;
        let root = root
            .canonicalize()
            .with_context(|| format!("resolve {}", root.display()))?;
        let geometry = identity.geometry;
        let id_header = identity.encode()?;

        let mut zone_files = Vec::with_capacity(geometry.zones as usize);
        for zone in 0..geometry.zones {
            let path = zone_path(&root, zone);
            let mut file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&path)
                .with_context(|| format!("initialize {}", path.display()))?;
            if zone == geometry.identity_zone {
                file.write_all(&id_header)
                    .with_context(|| format!("write identity zone {}", path.display()))?;
                file.sync_all()
                    .with_context(|| format!("sync identity zone {}", path.display()))?;
                drop(file);
                // Reopen Zone 0 read-only so it can never be written after sealing.
                let ro_id = File::open(&path).with_context(|| {
                    format!("reopen identity zone read-only {}", path.display())
                })?;
                zone_files.push(ro_id);
            } else {
                file.sync_all()
                    .with_context(|| format!("sync {}", path.display()))?;
                zone_files.push(file);
            }
        }

        // Sync directory so device.lock and all zone-*.bin entries are durable before publishing zbd.geometry.
        sync_dir(&root)?;

        let tmp_path = root.join(GEOMETRY_TMP_FILE);
        let geom_path = root.join(GEOMETRY_FILE);
        let mut manifest = File::create_new(&tmp_path)
            .with_context(|| format!("create {}", tmp_path.display()))?;
        manifest.write_all(&geometry.encode())?;
        manifest.sync_all()?;
        drop(manifest);
        fs::rename(&tmp_path, &geom_path).with_context(|| {
            format!(
                "publish geometry {} -> {}",
                tmp_path.display(),
                geom_path.display()
            )
        })?;
        sync_dir(&root)?;

        let mut wps = vec![0; geometry.zones as usize];
        wps[geometry.identity_zone as usize] = IDENTITY_HEADER_LEN as u64;
        Ok(Self {
            root,
            identity,
            zone_files,
            heads: WriteHeads::new(geometry, wps)?,
        })
    }

    /// Opens an existing Format v1 simulated device for read-write use, pinning every zone fd.
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_internal(root, true)
    }

    /// Opens an existing Format v1 simulated device strictly read-only, pinning every zone fd.
    pub fn open_readonly(root: &Path) -> Result<Self> {
        Self::open_internal(root, false)
    }

    fn open_internal(root: &Path, writable: bool) -> Result<Self> {
        let root = root
            .canonicalize()
            .with_context(|| format!("resolve {}", root.display()))?;
        let identity = probe_device_dir(&root)?;
        let geometry = identity.geometry;

        let mut zone_files = Vec::with_capacity(geometry.zones as usize);
        let mut wps = Vec::with_capacity(geometry.zones as usize);

        for zone in 0..geometry.zones {
            let path = zone_path(&root, zone);
            let meta = fs::symlink_metadata(&path).map_err(|err| {
                let kind = if err.kind() == std::io::ErrorKind::NotFound {
                    StorageError::MissingMetadataFile
                } else {
                    StorageError::IoError
                };
                anyhow::Error::new(kind)
                    .context(format!("检查 Zone 文件 {} 失败：{err}", path.display()))
            })?;
            if !meta.is_file() {
                return Err(err_with_kind(
                    StorageError::CorruptMetadata,
                    format!("Zone 路径不是普通文件：{}", path.display()),
                ));
            }
            let file = if writable && zone >= geometry.first_data_zone {
                OpenOptions::new().read(true).write(true).open(&path)
            } else {
                File::open(&path)
            }
            .with_context(|| format!("打开 Zone 文件 {}", path.display()))?;

            let len = file
                .metadata()
                .with_context(|| format!("读取 Zone {zone} 元数据失败"))?
                .len();
            if zone == geometry.identity_zone {
                // Re-verify identity header from the pinned fd itself to eliminate TOCTOU.
                if len != IDENTITY_HEADER_LEN as u64 {
                    return Err(err_with_kind(
                        StorageError::CorruptMetadata,
                        format!("盘上身份区长度异常：{len}"),
                    ));
                }
                let mut pinned_id_bytes = vec![0u8; IDENTITY_HEADER_LEN];
                (&file).seek(SeekFrom::Start(0))?;
                (&file).read_exact(&mut pinned_id_bytes)?;
                let pinned_id = OnDiskIdentity::decode(&pinned_id_bytes)?;
                if pinned_id != identity {
                    return Err(err_with_kind(
                        StorageError::IdentityMismatch,
                        "盘上身份区在打开期间发生变化",
                    ));
                }
            }
            wps.push(len);
            zone_files.push(file);
        }

        Ok(Self {
            root,
            identity,
            zone_files,
            heads: WriteHeads::new(geometry, wps)?,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Exports all zone raw byte contents from the pinned file descriptors for initializing
    /// crash-model test fixtures.
    pub fn snapshot_zone_bytes(&self) -> Result<Vec<Vec<u8>>> {
        let mut zones = Vec::with_capacity(self.zone_files.len());
        for (idx, file) in self.zone_files.iter().enumerate() {
            let mut buf = Vec::new();
            let mut handle = file;
            handle.seek(SeekFrom::Start(0))?;
            handle
                .read_to_end(&mut buf)
                .with_context(|| format!("读取 Zone {idx} 字节失败"))?;
            zones.push(buf);
        }
        Ok(zones)
    }

    fn verify_zone_wp(&self, zone: u32, expected: u64) -> Result<()> {
        let actual = self.pinned_zone_len(zone)?;
        if actual != expected {
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!(
                    "zone {zone} write pointer mismatch: reported {actual} bytes, expected {expected}"
                ),
            ));
        }
        Ok(())
    }

    fn pinned_zone_len(&self, zone: u32) -> Result<u64> {
        let file = self.zone_files.get(zone as usize).ok_or_else(|| {
            err_with_kind(
                StorageError::ZoneTailMismatch,
                format!("非法 Zone 编号 {zone}"),
            )
        })?;
        Ok(file
            .metadata()
            .with_context(|| format!("读取 Zone {zone} 长度失败"))?
            .len())
    }
}

impl ZoneDevice for FileZbd {
    fn identity(&self) -> &OnDiskIdentity {
        &self.identity
    }

    fn geometry(&self) -> ZoneGeometry {
        self.identity.geometry
    }

    fn capacity(&self) -> u64 {
        self.identity.geometry.zone_capacity
    }

    fn zone_count(&self) -> u32 {
        self.identity.geometry.zones
    }

    fn first_data_zone(&self) -> u32 {
        self.identity.geometry.first_data_zone
    }

    fn identity_zone(&self) -> u32 {
        self.identity.geometry.identity_zone
    }

    fn total_data_capacity(&self) -> u64 {
        u64::from(self.identity.geometry.data_zone_count()).saturating_mul(self.capacity())
    }

    fn total_remaining(&self) -> u64 {
        self.heads.total_remaining()
    }

    fn remaining(&self) -> u64 {
        self.heads.remaining()
    }

    fn zone_write_pointers(&self) -> Result<Vec<u64>> {
        let mut wps = Vec::with_capacity(self.zone_files.len());
        for zone in 0..self.identity.geometry.zones {
            wps.push(self.pinned_zone_len(zone)?);
        }
        Ok(wps)
    }

    fn append(&mut self, data: &[u8]) -> Result<(u32, u64)> {
        let zone = self
            .heads
            .next_zone(padded_record_len(data, self.capacity())?)?;
        Ok((zone, self.append_to(zone, data)?))
    }

    fn append_to(&mut self, zone: u32, data: &[u8]) -> Result<u64> {
        let (offset, end) = self
            .heads
            .append_range(zone, padded_record_len(data, self.capacity())?)?;
        self.verify_zone_wp(zone, offset)?;
        let file = &mut self.zone_files[zone as usize];
        file.set_len(end)
            .with_context(|| format!("reserve zone {zone} through byte {end}"))?;
        // Reservation already changed the physical tail, even if the subsequent write fails.
        self.heads.set(zone, end);
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)
            .with_context(|| format!("write zone {zone} at byte {offset}"))?;
        file.sync_data()
            .with_context(|| format!("sync zone {zone}"))?;
        Ok(offset)
    }

    fn reset_zone(&mut self, zone: u32) -> Result<()> {
        let expected = self.heads.data_wp(zone)?;
        self.verify_zone_wp(zone, expected)?;
        let file = &self.zone_files[zone as usize];
        file.set_len(0)
            .with_context(|| format!("reset zone {zone}"))?;
        self.heads.set(zone, 0);
        file.sync_all()
            .with_context(|| format!("sync reset of zone {zone}"))?;
        self.verify_zone_wp(zone, 0)
    }

    fn sync_all(&mut self) -> Result<()> {
        for zone in self.first_data_zone()..self.zone_count() {
            self.zone_files[zone as usize]
                .sync_all()
                .map_err(crate::error::storage_io_error)
                .with_context(|| format!("最终同步 Zone {zone}"))?;
        }
        Ok(())
    }

    fn close(self: Box<Self>) -> Result<()> {
        let mut result = Ok(());
        for (zone, file) in self.zone_files.into_iter().enumerate() {
            crate::error::collect_error(
                &mut result,
                crate::error::close_file(file).with_context(|| format!("close Zone {zone}")),
            );
        }
        result
    }

    fn read(&self, zone: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        if zone >= self.identity.geometry.zones {
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!(
                    "非法 Zone 编号 {zone}（总 Zone 数 {}）",
                    self.identity.geometry.zones
                ),
            ));
        }
        let end = offset
            .checked_add(u64::try_from(buf.len())?)
            .context("read range overflow")?;
        let actual_wp = self.pinned_zone_len(zone)?;
        if end > self.capacity() || end > actual_wp {
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!(
                    "Zone {zone} 物理尾部不足：需要末端 {end} 字节，实际写指针 {actual_wp} 字节，容量 {} 字节",
                    self.capacity()
                ),
            ));
        }
        if buf.is_empty() {
            return Ok(());
        }
        let mut handle = &self.zone_files[zone as usize];
        handle.seek(SeekFrom::Start(offset))?;
        handle
            .read_exact(buf)
            .with_context(|| format!("read zone {zone} at byte {offset}"))
    }
}
