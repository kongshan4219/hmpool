//! Metadata v1/v2 over redb: superblock binding, persistent inode attributes,
//! multi-level directory entries keyed by raw Linux filename bytes, 4 KiB-aligned variable-length
//! extents with monotonic write generations, conditional flush commit, read-only probing, and
//! dual-buffer crash backend.

mod backend;
#[cfg(test)]
pub(crate) static PROFILE_SYNCS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub mod crash;
mod gc;
mod integrity;
use integrity::{SUMS, expected};
#[cfg(test)]
mod gc_tests;
mod namespace;
mod reservation;
pub(crate) use gc::GcSource;
pub use gc::{GcExtent, GcState};
pub use reservation::SpaceUsage;
#[cfg(test)]
mod namespace_tests;

use std::collections::BTreeMap;
use std::fs::File;
use std::ops::Range;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use redb::{
    Builder, Database, Durability, ReadableTable, StorageBackend, Table, TableDefinition,
    TableError, WriteTransaction,
};
use uuid::Uuid;

use crate::config::{is_dir_empty, sync_dir};
use crate::error::{StorageError, classify_io_error, err_with_kind};
use crate::zbd::{ALIGN, FORMAT_VERSION_V1, OnDiskIdentity, READ_WINDOW_BYTES, ZoneGeometry};

use crash::ReadOnlyOverlayBackend;
pub use crash::{CrashMetaController, CrashStorageBackend, MetaSyncHit, MetaSyncStage};

pub const ROOT_INODE: u64 = 1;
pub const DATABASE_FILE: &str = "metadata.redb";
pub const METADATA_LOCK_FILE: &str = "metadata.lock";

const SUPERBLOCK_KEY_VERSION: &str = "format_version";
const SUPERBLOCK_KEY_BINDING: &str = "binding";
const SUPERBLOCK_KEY_COUNTERS: &str = "counters";

type FileKey = (u64, u64); // (inode, logical_offset)
type Location = (u32, u64); // (zone, physical_offset)
type ExtentValue = (u64, u64, Option<Location>); // (length, write_gen, location)

// Format v1 tables
const SUPERBLOCK: TableDefinition<&str, &[u8]> = TableDefinition::new("superblock");
const INODES: TableDefinition<u64, &[u8]> = TableDefinition::new("inodes");
// Directory entries use raw filename bytes (`&[u8]`) to natively support all legal Linux filenames.
const DIRENTS: TableDefinition<(u64, &[u8]), u64> = TableDefinition::new("dirents");
const EXTENTS: TableDefinition<FileKey, ExtentValue> = TableDefinition::new("extents");
const STAGED: TableDefinition<FileKey, (u64, &[u8])> = TableDefinition::new("staged");
const REVERSE: TableDefinition<Location, (u64, u64, u64)> = TableDefinition::new("zone_extents");
const VALID: TableDefinition<u32, u64> = TableDefinition::new("zone_valid_bytes");

// Legacy unversioned prototype tables (for detection only)
const LEGACY_NAMES: TableDefinition<&str, u64> = TableDefinition::new("names");
const LEGACY_FILES: TableDefinition<u64, (u64, u64)> = TableDefinition::new("files");

const STAGING_CHUNK: usize = 1024 * 1024;
// A full MiB plus the redb key and record headers needs a 2 MiB leaf.
// Leave a page of headroom and stage that aligned tail in the same transaction.
const STAGING_PREFIX: usize = STAGING_CHUNK - ALIGN as usize;
const STREAM_CHUNK: usize = 64 * 1024;
const OFFLINE_READ_BYTES: usize = 1024 * 1024;
// Bound the scan even when a fragmented file has many tiny adjacent slices.
const MAX_READ_EXTENTS: usize = 32;
const INODE_RECORD_LEN: usize = 87;
const COUNTERS_RECORD_LEN: usize = 24;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Timestamp {
    pub secs: i64,
    pub nanos: u32,
}

impl Timestamp {
    pub fn now() -> Self {
        Self::from_system_time(SystemTime::now())
    }

    pub fn from_system_time(t: SystemTime) -> Self {
        match t.duration_since(UNIX_EPOCH) {
            Ok(d) => Self {
                secs: d.as_secs().min(i64::MAX as u64) as i64,
                nanos: d.subsec_nanos(),
            },
            Err(err) => {
                let d = err.duration();
                let secs = d.as_secs().min(i64::MAX as u64) as i64;
                if d.subsec_nanos() == 0 {
                    Self {
                        secs: -secs,
                        nanos: 0,
                    }
                } else {
                    Self {
                        secs: -secs - 1,
                        nanos: 1_000_000_000 - d.subsec_nanos(),
                    }
                }
            }
        }
    }

    pub fn to_system_time(self) -> SystemTime {
        if self.secs >= 0 {
            UNIX_EPOCH + Duration::new(self.secs as u64, self.nanos)
        } else {
            let neg_secs = self.secs.unsigned_abs();
            let back = Duration::from_secs(neg_secs);
            let base = UNIX_EPOCH.checked_sub(back).unwrap_or(UNIX_EPOCH);
            base + Duration::from_nanos(u64::from(self.nanos))
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum InodeKind {
    RegularFile = 1,
    Directory = 2,
    Symlink = 3,
}

impl InodeKind {
    fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::RegularFile),
            2 => Ok(Self::Directory),
            3 => Ok(Self::Symlink),
            _ => Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("未知的 inode 类型码：{v}"),
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InodeAttr {
    pub inode: u64,
    pub kind: InodeKind,
    pub mode: u16,
    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,
    pub size: u64,
    pub generation: u64,
    pub atime: Timestamp,
    pub mtime: Timestamp,
    pub ctime: Timestamp,
    pub crtime: Timestamp,
    /// Parent directory inode for directories (root uses `ROOT_INODE`), enabling O(1) `..` lookup.
    pub parent_inode: u64,
}

impl InodeAttr {
    fn require_regular_file(&self) -> Result<()> {
        let kind = match self.kind {
            InodeKind::RegularFile => return Ok(()),
            InodeKind::Directory => StorageError::IsDirectory,
            InodeKind::Symlink => StorageError::InvalidArgument,
        };
        Err(err_with_kind(
            kind,
            format!("inode {} 不是普通文件", self.inode),
        ))
    }

    fn encode(&self) -> [u8; INODE_RECORD_LEN] {
        let mut buf = [0u8; INODE_RECORD_LEN];
        buf[0] = self.kind as u8;
        buf[1..3].copy_from_slice(&self.mode.to_le_bytes());
        buf[3..7].copy_from_slice(&self.uid.to_le_bytes());
        buf[7..11].copy_from_slice(&self.gid.to_le_bytes());
        buf[11..15].copy_from_slice(&self.nlink.to_le_bytes());
        buf[15..23].copy_from_slice(&self.size.to_le_bytes());
        buf[23..31].copy_from_slice(&self.generation.to_le_bytes());
        buf[31..39].copy_from_slice(&self.atime.secs.to_le_bytes());
        buf[39..43].copy_from_slice(&self.atime.nanos.to_le_bytes());
        buf[43..51].copy_from_slice(&self.mtime.secs.to_le_bytes());
        buf[51..55].copy_from_slice(&self.mtime.nanos.to_le_bytes());
        buf[55..63].copy_from_slice(&self.ctime.secs.to_le_bytes());
        buf[63..67].copy_from_slice(&self.ctime.nanos.to_le_bytes());
        buf[67..75].copy_from_slice(&self.crtime.secs.to_le_bytes());
        buf[75..79].copy_from_slice(&self.crtime.nanos.to_le_bytes());
        buf[79..87].copy_from_slice(&self.parent_inode.to_le_bytes());
        buf
    }

    fn decode(inode: u64, bytes: &[u8]) -> Result<Self> {
        if bytes.len() != INODE_RECORD_LEN {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!(
                    "inode {inode} 记录长度无效：{}（预期 {INODE_RECORD_LEN}）",
                    bytes.len()
                ),
            ));
        }
        let kind = InodeKind::from_u8(bytes[0])?;
        Ok(Self {
            inode,
            kind,
            mode: u16::from_le_bytes(bytes[1..3].try_into()?),
            uid: u32::from_le_bytes(bytes[3..7].try_into()?),
            gid: u32::from_le_bytes(bytes[7..11].try_into()?),
            nlink: u32::from_le_bytes(bytes[11..15].try_into()?),
            size: u64::from_le_bytes(bytes[15..23].try_into()?),
            generation: u64::from_le_bytes(bytes[23..31].try_into()?),
            atime: Timestamp {
                secs: i64::from_le_bytes(bytes[31..39].try_into()?),
                nanos: u32::from_le_bytes(bytes[39..43].try_into()?),
            },
            mtime: Timestamp {
                secs: i64::from_le_bytes(bytes[43..51].try_into()?),
                nanos: u32::from_le_bytes(bytes[51..55].try_into()?),
            },
            ctime: Timestamp {
                secs: i64::from_le_bytes(bytes[55..63].try_into()?),
                nanos: u32::from_le_bytes(bytes[63..67].try_into()?),
            },
            crtime: Timestamp {
                secs: i64::from_le_bytes(bytes[67..75].try_into()?),
                nanos: u32::from_le_bytes(bytes[75..79].try_into()?),
            },
            parent_inode: u64::from_le_bytes(bytes[79..87].try_into()?),
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SetAttr {
    pub size: Option<u64>,
    pub mode: Option<u16>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub atime: Option<Timestamp>,
    pub mtime: Option<Timestamp>,
    pub ctime: Option<Timestamp>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirEntry {
    pub inode: u64,
    pub kind: InodeKind,
    /// Raw Linux filename bytes (may be non-UTF-8).
    pub name: Vec<u8>,
    pub attr: InodeAttr,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BindingInfo {
    pub format_version: u32,
    pub instance_uuid: Uuid,
    pub geometry: ZoneGeometry,
    pub device_id: String,
}

impl BindingInfo {
    pub fn from_identity(identity: &OnDiskIdentity) -> Self {
        Self {
            format_version: identity.format_version,
            instance_uuid: identity.instance_uuid,
            geometry: identity.geometry,
            device_id: identity.device_id.clone(),
        }
    }

    pub fn verify_matches_device(&self, identity: &OnDiskIdentity) -> Result<()> {
        if self.format_version != identity.format_version {
            return Err(err_with_kind(
                StorageError::IdentityMismatch,
                format!(
                    "格式版本不匹配：元数据 v{}，盘端 v{}",
                    self.format_version, identity.format_version
                ),
            ));
        }
        if self.instance_uuid != identity.instance_uuid {
            return Err(err_with_kind(
                StorageError::IdentityMismatch,
                format!(
                    "实例 UUID 不匹配：元数据 {}，盘端 {}",
                    self.instance_uuid, identity.instance_uuid
                ),
            ));
        }
        if self.device_id != identity.device_id {
            return Err(err_with_kind(
                StorageError::IdentityMismatch,
                format!(
                    "设备稳定标识不匹配：元数据 \"{}\"，盘端 \"{}\"",
                    self.device_id, identity.device_id
                ),
            ));
        }
        if self.geometry != identity.geometry {
            return Err(err_with_kind(
                StorageError::IdentityMismatch,
                format!(
                    "盘几何不匹配：元数据 {:?}，盘端 {:?}",
                    self.geometry, identity.geometry
                ),
            ));
        }
        Ok(())
    }

    fn encode(&self) -> Vec<u8> {
        let id_bytes = self.device_id.as_bytes();
        let mut out = Vec::with_capacity(4 + 16 + 4 + 4 + 4 + 4 + 8 + 2 + id_bytes.len());
        out.extend_from_slice(&self.format_version.to_le_bytes());
        out.extend_from_slice(self.instance_uuid.as_bytes());
        out.extend_from_slice(&self.geometry.zones.to_le_bytes());
        out.extend_from_slice(&self.geometry.identity_zone.to_le_bytes());
        out.extend_from_slice(&self.geometry.first_data_zone.to_le_bytes());
        out.extend_from_slice(&self.geometry.align_bytes.to_le_bytes());
        out.extend_from_slice(&self.geometry.zone_capacity.to_le_bytes());
        out.extend_from_slice(&(id_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(id_bytes);
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        const FIXED_PREFIX: usize = 4 + 16 + 4 + 4 + 4 + 4 + 8 + 2;
        if bytes.len() < FIXED_PREFIX {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("superblock binding 长度不足：{} 字节", bytes.len()),
            ));
        }
        let format_version = u32::from_le_bytes(bytes[0..4].try_into()?);
        if format_version != FORMAT_VERSION_V1 {
            return Err(err_with_kind(
                StorageError::UnsupportedVersion,
                format!(
                    "不支持的元数据绑定格式版本 v{format_version}（当前仅支持 v{FORMAT_VERSION_V1}）"
                ),
            ));
        }
        let uuid_bytes: [u8; 16] = bytes[4..20].try_into()?;
        let instance_uuid = Uuid::from_bytes(uuid_bytes);
        let zones = u32::from_le_bytes(bytes[20..24].try_into()?);
        let identity_zone = u32::from_le_bytes(bytes[24..28].try_into()?);
        let first_data_zone = u32::from_le_bytes(bytes[28..32].try_into()?);
        let align_bytes = u32::from_le_bytes(bytes[32..36].try_into()?);
        let zone_capacity = u64::from_le_bytes(bytes[36..44].try_into()?);
        let id_len = u16::from_le_bytes(bytes[44..46].try_into()?) as usize;
        if id_len == 0 || bytes.len() != FIXED_PREFIX + id_len {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!(
                    "superblock binding 长度与 device_id_len 不一致：总长 {}，预期 {}",
                    bytes.len(),
                    FIXED_PREFIX + id_len
                ),
            ));
        }
        let device_id = std::str::from_utf8(&bytes[FIXED_PREFIX..])
            .map_err(|_| {
                err_with_kind(
                    StorageError::CorruptMetadata,
                    "superblock binding 中的 device_id 不是有效 UTF-8",
                )
            })?
            .to_owned();
        let geometry = ZoneGeometry {
            format_version,
            zones,
            zone_capacity,
            identity_zone,
            first_data_zone,
            align_bytes,
        };
        geometry.validate()?;
        Ok(Self {
            format_version,
            instance_uuid,
            geometry,
            device_id,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Counters {
    next_inode: u64,
    next_tx_seq: u64,
    next_write_gen: u64,
}

impl Counters {
    fn encode(&self) -> [u8; COUNTERS_RECORD_LEN] {
        let mut buf = [0u8; COUNTERS_RECORD_LEN];
        buf[0..8].copy_from_slice(&self.next_inode.to_le_bytes());
        buf[8..16].copy_from_slice(&self.next_tx_seq.to_le_bytes());
        buf[16..24].copy_from_slice(&self.next_write_gen.to_le_bytes());
        buf
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != COUNTERS_RECORD_LEN {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("superblock counters 长度无效：{}", bytes.len()),
            ));
        }
        Ok(Self {
            next_inode: u64::from_le_bytes(bytes[0..8].try_into()?),
            next_tx_seq: u64::from_le_bytes(bytes[8..16].try_into()?),
            next_write_gen: u64::from_le_bytes(bytes[16..24].try_into()?),
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StagedSummary {
    pub extents: usize,
    pub bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileInspection {
    pub path: String,
    pub attr: InodeAttr,
    pub staged_extents: usize,
    pub staged_bytes: u64,
    pub zone_extents: usize,
    pub zone_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirInspection {
    pub path: String,
    pub attr: InodeAttr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ZoneExtentRecord {
    pub zone: u32,
    pub physical_offset: u64,
    pub inode: u64,
    pub logical_offset: u64,
    pub length: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoreInspection {
    pub binding: BindingInfo,
    pub tx_seq: u64,
    pub write_gen: u64,
    pub directories: Vec<DirInspection>,
    pub files: Vec<FileInspection>,
    pub staged: StagedSummary,
    pub zone_valid_bytes: BTreeMap<u32, u64>,
    pub zone_extents: Vec<ZoneExtentRecord>,
}

/// A staged slice selected for sequential flush into a data zone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pending {
    pub inode: u64,
    pub offset: u64,
    pub generation: u64,
    pub data: Vec<u8>,
}

fn map_commit_err(err: redb::CommitError) -> anyhow::Error {
    match err {
        redb::CommitError::Storage(redb::StorageError::Io(io_err)) => {
            let kind = classify_io_error(&io_err);
            anyhow::Error::new(kind).context(format!("redb 持久提交 I/O 失败：{io_err}"))
        }
        redb::CommitError::Storage(redb::StorageError::PreviousIo) => {
            anyhow::Error::new(StorageError::IoError)
                .context("redb 先前发生过 I/O 错误，需关闭并重新打开实例以恢复")
        }
        other => {
            anyhow::Error::new(StorageError::IoError).context(format!("redb 持久提交失败：{other}"))
        }
    }
}

fn map_tx_err(err: redb::TransactionError) -> anyhow::Error {
    match err {
        redb::TransactionError::Storage(redb::StorageError::Io(io_err)) => {
            let kind = classify_io_error(&io_err);
            anyhow::Error::new(kind).context(format!("redb 事务存储 I/O 失败：{io_err}"))
        }
        redb::TransactionError::Storage(redb::StorageError::PreviousIo) => {
            anyhow::Error::new(StorageError::IoError)
                .context("redb 先前发生过 I/O 错误，需关闭并重新打开实例以恢复")
        }
        other => {
            anyhow::Error::new(StorageError::IoError).context(format!("redb 事务错误：{other}"))
        }
    }
}

fn map_db_open_err(err: redb::DatabaseError, label: &str) -> anyhow::Error {
    match err {
        redb::DatabaseError::Storage(redb::StorageError::Corrupted(msg)) => err_with_kind(
            StorageError::CorruptMetadata,
            format!("元数据数据库损坏 {label}：{msg}"),
        ),
        redb::DatabaseError::Storage(redb::StorageError::Io(io_err)) => {
            let kind = classify_io_error(&io_err);
            anyhow::Error::new(kind).context(format!("打开元数据数据库 {label} I/O 失败：{io_err}"))
        }
        other => err_with_kind(
            StorageError::CorruptMetadata,
            format!("打开元数据数据库 {label} 失败：{other}"),
        ),
    }
}

fn validate_entry_name_bytes(name: &[u8]) -> Result<()> {
    if name.is_empty() || name == b"." || name == b".." || name.contains(&b'/') || name.contains(&0)
    {
        return Err(err_with_kind(
            StorageError::InvalidName,
            format!("非法的目录项名称：{}", format_name_display(name)),
        ));
    }
    Ok(())
}

// M2 did not cap dirent keys. Check length only when publishing a name, not when
// addressing an existing entry (lookup, open, removal, or the source of a rename).
fn validate_new_entry_name_len(name: &[u8]) -> Result<()> {
    if name.len() > 255 {
        return Err(StorageError::NameTooLong.into());
    }
    Ok(())
}

fn format_name_display(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_owned(),
        Err(_) => {
            let mut out = String::new();
            for &b in bytes {
                if b.is_ascii_graphic() || b == b' ' {
                    out.push(b as char);
                } else {
                    use std::fmt::Write as _;
                    let _ = write!(&mut out, "\\x{b:02x}");
                }
            }
            out
        }
    }
}

fn validate_header(db: &Database) -> Result<(BindingInfo, bool)> {
    let tx = db.begin_read().map_err(|err| {
        err_with_kind(
            StorageError::CorruptMetadata,
            format!("无法开启元数据读事务：{err}"),
        )
    })?;
    let sb = match tx.open_table(SUPERBLOCK) {
        Ok(table) => table,
        Err(TableError::TableDoesNotExist(_)) => {
            if tx.open_table(LEGACY_NAMES).is_ok() || tx.open_table(LEGACY_FILES).is_ok() {
                return Err(err_with_kind(
                    StorageError::LegacyUnversioned,
                    "检测到旧版无版本原型元数据（无 superblock，含旧 names/files 表），Format v1 不兼容旧原型，请重新初始化新实例",
                ));
            }
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                "元数据数据库缺少 superblock 表，初始化可能未完成",
            ));
        }
        Err(err) => {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("打开 superblock 表失败：{err}"),
            ));
        }
    };

    let version_bytes = sb.get(SUPERBLOCK_KEY_VERSION)?.ok_or_else(|| {
        err_with_kind(
            StorageError::CorruptMetadata,
            "superblock 缺少 format_version 键",
        )
    })?;
    if version_bytes.value().len() != 4 {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            "superblock format_version 字段长度无效",
        ));
    }
    let version = u32::from_le_bytes(version_bytes.value().try_into()?);
    let checksummed = match version {
        FORMAT_VERSION_V1 => false,
        integrity::VERSION => true,
        _ => {
            return Err(err_with_kind(
                StorageError::UnsupportedVersion,
                format!("不支持的元数据格式版本 v{version}"),
            ));
        }
    };
    match tx.open_table(SUMS) {
        Ok(_) if checksummed => (),
        Err(TableError::TableDoesNotExist(_)) if !checksummed => (),
        _ => {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                "校验表与元数据版本不一致",
            ));
        }
    }

    let binding_bytes = sb.get(SUPERBLOCK_KEY_BINDING)?.ok_or_else(|| {
        err_with_kind(StorageError::CorruptMetadata, "superblock 缺少 binding 键")
    })?;
    let binding = BindingInfo::decode(binding_bytes.value())?;

    let counters_bytes = sb.get(SUPERBLOCK_KEY_COUNTERS)?.ok_or_else(|| {
        err_with_kind(StorageError::CorruptMetadata, "superblock 缺少 counters 键")
    })?;
    let counters = Counters::decode(counters_bytes.value())?;
    if counters.next_inode <= ROOT_INODE {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            format!(
                "superblock counters.next_inode 无效：{}",
                counters.next_inode
            ),
        ));
    }

    let inodes = tx.open_table(INODES).map_err(|err| {
        err_with_kind(
            StorageError::CorruptMetadata,
            format!("缺少或损坏的 inodes 表：{err}"),
        )
    })?;
    let root_raw = inodes.get(ROOT_INODE)?.ok_or_else(|| {
        err_with_kind(StorageError::CorruptMetadata, "inodes 表缺少根目录 inode 1")
    })?;
    let root_attr = InodeAttr::decode(ROOT_INODE, root_raw.value())?;
    if root_attr.kind != InodeKind::Directory {
        return Err(err_with_kind(
            StorageError::CorruptMetadata,
            "根目录 inode 1 的类型不是目录",
        ));
    }

    tx.open_table(DIRENTS).map_err(|err| {
        err_with_kind(
            StorageError::CorruptMetadata,
            format!("缺少或损坏的 dirents 表：{err}"),
        )
    })?;
    tx.open_table(EXTENTS).map_err(|err| {
        err_with_kind(
            StorageError::CorruptMetadata,
            format!("缺少或损坏的 extents 表：{err}"),
        )
    })?;
    tx.open_table(STAGED).map_err(|err| {
        err_with_kind(
            StorageError::CorruptMetadata,
            format!("缺少或损坏的 staged 表：{err}"),
        )
    })?;
    let reverse = tx.open_table(REVERSE).map_err(|err| {
        err_with_kind(
            StorageError::CorruptMetadata,
            format!("缺少或损坏的 zone_extents 表：{err}"),
        )
    })?;
    let valid = tx.open_table(VALID).map_err(|err| {
        err_with_kind(
            StorageError::CorruptMetadata,
            format!("缺少或损坏的 zone_valid_bytes 表：{err}"),
        )
    })?;

    gc::checked_state(&sb, binding.geometry, &reverse, &valid)?;
    Ok((binding, checksummed))
}

/// Fast read-only probe checking whether `dir` contains a legacy unversioned `metadata.redb`.
pub fn is_legacy_metadata_dir(dir: &Path) -> bool {
    let db_path = dir.join(DATABASE_FILE);
    let Ok(backend) = ReadOnlyOverlayBackend::open(&db_path) else {
        return false;
    };
    let Ok(db) = Builder::new().create_with_backend(backend) else {
        return false;
    };
    matches!(
        validate_header(&db)
            .err()
            .and_then(|e| crate::error::storage_error(&e)),
        Some(StorageError::LegacyUnversioned)
    )
}

/// Strictly read-only pre-flight probe of a metadata directory `dir`.
/// Never creates or mutates any file in `dir`.
pub fn probe_metadata_dir(dir: &Path) -> Result<BindingInfo> {
    let store = probe_directory(dir)?;
    store.gc_state()?;
    Ok(store.binding)
}

/// Pair opening performs the full index walk on the pinned descriptor below the locks.
pub(crate) fn probe_pair_binding(dir: &Path) -> Result<BindingInfo> {
    Ok(probe_directory(dir)?.binding)
}

fn probe_directory(dir: &Path) -> Result<Store> {
    if is_dir_empty(dir)? {
        return Err(err_with_kind(
            StorageError::EmptyDirectory,
            format!(
                "元数据目录为空（可能是承载存储未挂载露出空目录）：{}",
                dir.display()
            ),
        ));
    }

    let db_path = dir.join(DATABASE_FILE);
    if !db_path.exists() {
        return Err(err_with_kind(
            StorageError::MissingMetadataFile,
            format!("元数据目录缺少数据库文件 {}", db_path.display()),
        ));
    }

    let store = Store::open_overlay(
        ReadOnlyOverlayBackend::open(&db_path)?,
        &db_path.display().to_string(),
    )?;

    let lock_path = dir.join(METADATA_LOCK_FILE);
    if !lock_path.is_file() {
        return Err(err_with_kind(
            StorageError::MissingMetadataFile,
            format!("元数据目录缺少锁文件 {}", lock_path.display()),
        ));
    }

    Ok(store)
}

pub struct Store {
    checksummed: bool,
    db: Database,
    binding: BindingInfo,
    usage: std::sync::Mutex<Option<SpaceUsage>>,
    // None only for read-only overlay inspection.
    backend: Option<backend::BackendGuard>,
}

impl Store {
    /// Creates a brand-new Format v1 metadata database in `db_path` with crash-safe ordering:
    /// 1. Create the empty redb container file (WITHOUT any `superblock` table yet, so any crash
    ///    prior to step 3 is cleanly rejected as an incomplete initialization).
    /// 2. Sync the containing metadata directory so `metadata.lock` and `metadata.redb` directory
    ///    entries are durable on disk before publishing a valid Format v1 root.
    /// 3. Commit the Format v1 `superblock`, tables, and root inode `1` in one `Durability::Immediate`
    ///    transaction so the valid root is published strictly AFTER its parent directory entries.
    pub fn create_v1(
        db_path: &Path,
        identity: &OnDiskIdentity,
        root_uid: u32,
        root_gid: u32,
        now: Timestamp,
    ) -> Result<Self> {
        Self::create(db_path, identity, root_uid, root_gid, now, false)
    }

    pub(crate) fn create(
        db_path: &Path,
        identity: &OnDiskIdentity,
        root_uid: u32,
        root_gid: u32,
        now: Timestamp,
        checksummed: bool,
    ) -> Result<Self> {
        let binding = BindingInfo::from_identity(identity);
        let file = File::create_new(db_path)
            .with_context(|| format!("独占新建元数据文件 {}", db_path.display()))?;
        let (db, guard) = backend::open_file(file, &db_path.display().to_string())?;
        let parent = db_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        // Directory barrier MUST complete before the valid superblock transaction is committed.
        sync_dir(parent)?;
        Self::initialize_schema(&db, &binding, root_uid, root_gid, now, checksummed)?;
        Ok(Self {
            db,
            binding,
            checksummed,
            usage: Default::default(),
            backend: Some(guard),
        })
    }

    fn initialize_schema(
        db: &Database,
        binding: &BindingInfo,
        root_uid: u32,
        root_gid: u32,
        now: Timestamp,
        checksummed: bool,
    ) -> Result<()> {
        let mut tx = db.begin_write().map_err(map_tx_err)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            sb.insert(
                SUPERBLOCK_KEY_VERSION,
                (if checksummed {
                    integrity::VERSION
                } else {
                    FORMAT_VERSION_V1
                })
                .to_le_bytes()
                .as_slice(),
            )?;
            let binding_bytes = binding.encode();
            sb.insert(SUPERBLOCK_KEY_BINDING, binding_bytes.as_slice())?;
            let counters = Counters {
                next_inode: ROOT_INODE + 1,
                next_tx_seq: 1,
                next_write_gen: 0,
            };
            let counters_bytes = counters.encode();
            sb.insert(SUPERBLOCK_KEY_COUNTERS, counters_bytes.as_slice())?;

            let mut inodes = tx.open_table(INODES)?;
            let root = InodeAttr {
                inode: ROOT_INODE,
                kind: InodeKind::Directory,
                mode: 0o755,
                uid: root_uid,
                gid: root_gid,
                nlink: 2,
                size: 0,
                generation: 0,
                atime: now,
                mtime: now,
                ctime: now,
                crtime: now,
                parent_inode: ROOT_INODE,
            };
            let root_bytes = root.encode();
            inodes.insert(ROOT_INODE, root_bytes.as_slice())?;

            tx.open_table(DIRENTS)?;
            tx.open_table(EXTENTS)?;
            tx.open_table(STAGED)?;
            tx.open_table(REVERSE)?;
            tx.open_table(VALID)?;
            if checksummed {
                tx.open_table(SUMS)?;
            }
        }
        tx.commit().map_err(map_commit_err)?;
        Ok(())
    }

    /// Opens an existing v1 or v2 metadata database read-write directly from a pinned `File` descriptor
    /// (zero path re-lookup after pre-flight validation).
    pub fn open_existing_file_v1(file: File, label: &str) -> Result<Self> {
        Self::open_preflighted_file(file, label)?.check_gc_indexes()
    }

    /// The engine holds both locks and already checked the pinned file's read-only overlay.
    /// ZoneSpace::recover will recheck the indexes after orphan cleanup, before RESET.
    pub(crate) fn open_preflighted_file(file: File, label: &str) -> Result<Self> {
        if file.metadata()?.len() == 0 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("元数据文件为空：{label}"),
            ));
        }
        let (db, guard) = backend::open_file(file, label)?;
        let (binding, checksummed) = validate_header(&db)?;
        Ok(Self {
            db,
            binding,
            checksummed,
            usage: Default::default(),
            backend: Some(guard),
        })
    }

    /// Opens an existing v1 or v2 metadata database read-write by path (convenience wrapper).
    pub fn open_existing_v1(db_path: &Path) -> Result<Self> {
        let file = File::options().read(true).write(true).open(db_path)?;
        Self::open_existing_file_v1(file, &db_path.display().to_string())
    }

    /// Opens an existing v1 or v2 metadata database strictly read-only from a pinned `File` descriptor.
    pub fn open_readonly_file_v1(file: File, label: &str) -> Result<Self> {
        Self::open_overlay(ReadOnlyOverlayBackend::from_file(file, label)?, label)?
            .check_gc_indexes()
    }

    /// Opens an existing v1 or v2 metadata database strictly read-only via `ReadOnlyOverlayBackend`.
    pub fn open_readonly_v1(db_path: &Path) -> Result<Self> {
        Self::open_overlay(
            ReadOnlyOverlayBackend::open(db_path)?,
            &db_path.display().to_string(),
        )?
        .check_gc_indexes()
    }

    fn open_overlay(backend: ReadOnlyOverlayBackend, label: &str) -> Result<Self> {
        let db = Builder::new()
            .create_with_backend(backend)
            .map_err(|err| map_db_open_err(err, label))?;
        let (binding, checksummed) = validate_header(&db)?;
        Ok(Self {
            db,
            binding,
            checksummed,
            usage: Default::default(),
            backend: None,
        })
    }

    /// Opens an existing v1 or v2 metadata database backed by a custom `StorageBackend`
    /// (such as `CrashStorageBackend` for dual-medium power-loss testing).
    pub fn open_with_backend_v1<B: StorageBackend + 'static>(backend: B) -> Result<Self> {
        Self::open_with_close(backend, |_| Ok(()))?.check_gc_indexes()
    }

    fn check_gc_indexes(self) -> Result<Self> {
        self.gc_state()?;
        Ok(self)
    }

    /// Same preflight and recovery ordering as open_preflighted_file for the crash backend.
    pub(crate) fn open_with_close<B: StorageBackend>(
        backend: B,
        close: fn(B) -> Result<()>,
    ) -> Result<Self> {
        let (db, guard) = backend::open(backend, DATABASE_FILE, close)?;
        let (binding, checksummed) = validate_header(&db)?;
        Ok(Self {
            db,
            binding,
            checksummed,
            usage: Default::default(),
            backend: Some(guard),
        })
    }

    pub(crate) fn check_errors(&self) -> Result<()> {
        self.backend.as_ref().map_or(Ok(()), |guard| guard.check())
    }

    pub(crate) fn close(self) -> Result<()> {
        drop(self.db);
        self.backend.context("元数据后端不是可写实例")?.close()
    }

    /// Commit even on a clean disk: this final immediate transaction observes both the
    /// empty staged table and the completed GC journal after the data device barrier.
    pub(crate) fn persist_drained(&self) -> Result<()> {
        let tx = self.begin_write()?;
        ensure!(
            tx.open_table(STAGED)?.first()?.is_none(),
            "排空后仍有待刷记录"
        );
        ensure!(
            gc::load_state(&tx.open_table(SUPERBLOCK)?, self.binding.geometry)?.is_none(),
            "排空后仍有未完成的 GC"
        );
        tx.commit().map_err(map_commit_err)
    }

    pub fn checksummed(&self) -> bool {
        self.checksummed
    }

    pub fn binding(&self) -> &BindingInfo {
        &self.binding
    }

    fn begin_read(&self) -> Result<redb::ReadTransaction> {
        self.db.begin_read().map_err(map_tx_err)
    }

    fn begin_write(&self) -> Result<WriteTransaction> {
        let mut tx = self.db.begin_write().map_err(map_tx_err)?;
        tx.set_durability(Durability::Immediate);
        Ok(tx)
    }

    pub fn current_tx_seq(&self) -> Result<u64> {
        let tx = self.begin_read()?;
        let sb = tx.open_table(SUPERBLOCK)?;
        Ok(load_counters(&sb)?.next_tx_seq)
    }

    /// Atomically reads `(InodeAttr, current_tx_seq)` within a single redb read transaction
    /// so `fsync` reports always pair an exact inode snapshot with its corresponding `tx_seq`.
    pub fn stat_with_tx_seq(&self, inode: u64) -> Result<Option<(InodeAttr, u64)>> {
        let tx = self.begin_read()?;
        let sb = tx.open_table(SUPERBLOCK)?;
        let tx_seq = load_counters(&sb)?.next_tx_seq;
        let inodes = tx.open_table(INODES)?;
        match inodes.get(inode)? {
            Some(raw) => Ok(Some((InodeAttr::decode(inode, raw.value())?, tx_seq))),
            None => Ok(None),
        }
    }

    /// O(zones) tail validation: verifies no committed extent targets the reserved identity zone
    /// or out-of-range zones (`< first_data_zone` or `>= zones`), verifies every zone with reverse
    /// extents has a matching positive `zone_valid_bytes` counter, and verifies each data zone's
    /// highest physical extent end does not exceed its actual physical write pointer or capacity.
    pub fn validate_zone_tails(
        &self,
        mut validate: impl FnMut(u32, u64) -> Result<()>,
    ) -> Result<()> {
        let tx = self.begin_read()?;
        let reverse = tx.open_table(REVERSE)?;
        let valid = tx.open_table(VALID)?;
        let geom = self.binding.geometry;

        // 1. No reverse extent below `first_data_zone` (including identity_zone 0).
        if let Some(bad) = reverse
            .range((0u32, 0u64)..(geom.first_data_zone, 0u64))?
            .next()
            .transpose()?
        {
            let (zone, physical) = bad.0.value();
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!(
                    "元数据存在指向保留身份区或非法区域 Zone {zone}（偏移 {physical}）的已提交区间"
                ),
            ));
        }

        // 2. No reverse extent at or beyond `geom.zones`.
        if let Some(bad) = reverse
            .range((geom.zones, 0u64)..=(u32::MAX, u64::MAX))?
            .next()
            .transpose()?
        {
            let (zone, physical) = bad.0.value();
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!(
                    "元数据反向索引包含越界 Zone {zone}（总 Zone 数 {}，偏移 {physical}）",
                    geom.zones
                ),
            ));
        }

        // 3. Every `zone_valid_bytes` entry must point to a valid data zone with matching reverse tail.
        for entry in valid.iter()? {
            let (zone_g, bytes_g) = entry?;
            let zone = zone_g.value();
            let valid_bytes = bytes_g.value();
            if zone < geom.first_data_zone || zone >= geom.zones || zone == geom.identity_zone {
                return Err(err_with_kind(
                    StorageError::ZoneTailMismatch,
                    format!("zone_valid_bytes 包含非法 Zone 编号 {zone}"),
                ));
            }
            if valid_bytes == 0 {
                return Err(err_with_kind(
                    StorageError::CorruptMetadata,
                    format!("zone_valid_bytes 中存在零值条目：Zone {zone}"),
                ));
            }
            let Some((location, value)) = reverse
                .range((zone, 0)..=(zone, u64::MAX))?
                .next_back()
                .transpose()?
            else {
                return Err(err_with_kind(
                    StorageError::CorruptMetadata,
                    format!("Zone {zone} 在 zone_valid_bytes 中有记录，但缺少反向区间条目"),
                ));
            };
            let physical = location.value().1;
            let len = value.value().2;
            let end = physical.checked_add(len).ok_or_else(|| {
                err_with_kind(
                    StorageError::CorruptMetadata,
                    format!("Zone {zone} 物理末端溢出"),
                )
            })?;
            if valid_bytes > end {
                return Err(err_with_kind(
                    StorageError::CorruptMetadata,
                    format!("Zone {zone} 有效字节 {valid_bytes} 超过已提交的最大物理末端 {end}"),
                ));
            }
            validate(zone, end)
                .with_context(|| format!("Zone {zone} 已提交映射需要物理末端 {end} 字节"))?;
        }

        // 4. Every data zone that has reverse extents MUST also have a positive `zone_valid_bytes` entry.
        for zone in geom.first_data_zone..geom.zones {
            if let Some((location, value)) = reverse
                .range((zone, 0)..=(zone, u64::MAX))?
                .next_back()
                .transpose()?
            {
                let valid_count = valid.get(zone)?.map(|v| v.value()).unwrap_or(0);
                if valid_count == 0 {
                    return Err(err_with_kind(
                        StorageError::CorruptMetadata,
                        format!("Zone {zone} 存在反向区间记录，但缺失有效的 zone_valid_bytes 计数"),
                    ));
                }
                let end = location
                    .value()
                    .1
                    .checked_add(value.value().2)
                    .ok_or_else(|| {
                        err_with_kind(
                            StorageError::CorruptMetadata,
                            format!("Zone {zone} 物理末端溢出"),
                        )
                    })?;
                validate(zone, end)
                    .with_context(|| format!("Zone {zone} 反向索引需要物理末端 {end} 字节"))?;
            }
        }
        Ok(())
    }

    pub fn lookup_in_bytes(&self, parent: u64, name: &[u8]) -> Result<Option<InodeAttr>> {
        validate_entry_name_bytes(name)?;
        let tx = self.begin_read()?;
        let inodes = tx.open_table(INODES)?;
        let parent_attr = load_inode(&inodes, parent)?;
        if parent_attr.kind != InodeKind::Directory {
            return Err(err_with_kind(
                StorageError::NotDirectory,
                format!("inode {parent} 不是目录"),
            ));
        }
        let dirents = tx.open_table(DIRENTS)?;
        let Some(child) = dirents.get((parent, name))?.map(|v| v.value()) else {
            return Ok(None);
        };
        Ok(Some(load_inode(&inodes, child)?))
    }

    pub fn lookup_in(&self, parent: u64, name: &str) -> Result<Option<InodeAttr>> {
        self.lookup_in_bytes(parent, name.as_bytes())
    }

    pub fn lookup(&self, name: &str) -> Result<Option<u64>> {
        Ok(self.lookup_in(ROOT_INODE, name)?.map(|attr| attr.inode))
    }

    pub fn lookup_stat(&self, name: &str) -> Result<Option<InodeAttr>> {
        self.lookup_in(ROOT_INODE, name)
    }

    pub fn stat(&self, inode: u64) -> Result<Option<InodeAttr>> {
        let tx = self.begin_read()?;
        let inodes = tx.open_table(INODES)?;
        match inodes.get(inode)? {
            Some(raw) => Ok(Some(InodeAttr::decode(inode, raw.value())?)),
            None => Ok(None),
        }
    }

    /// O(children in `parent`) range query over `DIRENTS`.
    pub fn list_dir(&self, parent: u64) -> Result<Vec<DirEntry>> {
        let tx = self.begin_read()?;
        let inodes = tx.open_table(INODES)?;
        let parent_attr = load_inode(&inodes, parent)?;
        if parent_attr.kind != InodeKind::Directory {
            return Err(err_with_kind(
                StorageError::NotDirectory,
                format!("inode {parent} 不是目录"),
            ));
        }
        let dirents = tx.open_table(DIRENTS)?;
        let mut entries = Vec::new();
        let next_parent = parent.saturating_add(1);
        let range = if next_parent > parent {
            dirents.range((parent, &[][..])..(next_parent, &[][..]))?
        } else {
            dirents.range((parent, &[][..])..)?
        };
        for item in range {
            let (key, val) = item?;
            let (dir_ino, name) = key.value();
            if dir_ino != parent {
                break;
            }
            let child_ino = val.value();
            let attr = load_inode(&inodes, child_ino)?;
            entries.push(DirEntry {
                inode: child_ino,
                kind: attr.kind,
                name: name.to_vec(),
                attr,
            });
        }
        Ok(entries)
    }

    /// O(1) parent inode lookup from the persisted `InodeAttr`.
    pub fn parent_of(&self, dir_inode: u64) -> Result<u64> {
        if dir_inode == ROOT_INODE {
            return Ok(ROOT_INODE);
        }
        let tx = self.begin_read()?;
        let inodes = tx.open_table(INODES)?;
        let attr = load_inode(&inodes, dir_inode)?;
        Ok(if attr.parent_inode == 0 {
            ROOT_INODE
        } else {
            attr.parent_inode
        })
    }

    pub fn list_files(&self) -> Result<Vec<(String, InodeAttr)>> {
        Ok(self
            .list_dir(ROOT_INODE)?
            .into_iter()
            .filter(|e| e.kind == InodeKind::RegularFile)
            .map(|e| (format_name_display(&e.name), e.attr))
            .collect())
    }

    /// Creates a new subdirectory under `parent` in a single durable transaction.
    /// Respects Linux parent SGID inheritance (`0o2000` -> inherit parent gid + SGID bit).
    pub fn mkdir_bytes(
        &self,
        parent: u64,
        name: &[u8],
        mode: u16,
        uid: u32,
        gid: u32,
        now: Timestamp,
    ) -> Result<(InodeAttr, u64)> {
        validate_entry_name_bytes(name)?;
        let tx = self.begin_write()?;
        let (attr, tx_seq) = {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            let mut counters = load_counters(&sb)?;
            let mut inodes = tx.open_table(INODES)?;
            let mut dirents = tx.open_table(DIRENTS)?;

            let mut parent_attr = namespace::live_parent(&inodes, parent)?;
            if dirents.get((parent, name))?.is_some() {
                return Err(err_with_kind(
                    StorageError::AlreadyExists,
                    format!("目录项已存在：{}", format_name_display(name)),
                ));
            }
            validate_new_entry_name_len(name)?;

            let inode = counters.next_inode;
            counters.next_inode = counters
                .next_inode
                .checked_add(1)
                .context("inode 空间已耗尽")?;
            counters.next_tx_seq = counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;

            let (effective_gid, effective_mode) = if (parent_attr.mode & 0o2000) != 0 {
                (parent_attr.gid, (mode & 0o7777) | 0o2000)
            } else {
                (gid, mode & 0o7777)
            };

            let dir_attr = InodeAttr {
                inode,
                kind: InodeKind::Directory,
                mode: effective_mode,
                uid,
                gid: effective_gid,
                nlink: 2,
                size: 0,
                generation: 0,
                atime: now,
                mtime: now,
                ctime: now,
                crtime: now,
                parent_inode: parent,
            };
            parent_attr.nlink = parent_attr
                .nlink
                .checked_add(1)
                .ok_or(StorageError::TooManyLinks)?;
            parent_attr.mtime = now;
            parent_attr.ctime = now;

            store_inode(&mut inodes, &dir_attr)?;
            store_inode(&mut inodes, &parent_attr)?;
            dirents.insert((parent, name), inode)?;
            store_counters(&mut sb, &counters)?;
            (dir_attr, counters.next_tx_seq)
        };
        tx.commit().map_err(map_commit_err)?;
        Ok((attr, tx_seq))
    }

    pub fn mkdir(
        &self,
        parent: u64,
        name: &str,
        mode: u16,
        uid: u32,
        gid: u32,
        now: Timestamp,
    ) -> Result<(InodeAttr, u64)> {
        self.mkdir_bytes(parent, name.as_bytes(), mode, uid, gid, now)
    }

    pub fn create_file(&self, name: &str) -> Result<u64> {
        let (attr, _, _) =
            self.create_or_open_in(ROOT_INODE, name, 0o644, 0, 0, true, false, Timestamp::now())?;
        Ok(attr.inode)
    }

    pub fn create_or_open(
        &self,
        name: &str,
        exclusive: bool,
        truncate: bool,
    ) -> Result<(InodeAttr, bool)> {
        let (attr, created, _) = self.create_or_open_in(
            ROOT_INODE,
            name,
            0o644,
            0,
            0,
            exclusive,
            truncate,
            Timestamp::now(),
        )?;
        Ok((attr, created))
    }

    /// Atomically creates a new regular file in `parent` (with raw Linux filename bytes)
    /// or opens an existing regular file. Respects Linux parent SGID gid inheritance.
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
        now: Timestamp,
    ) -> Result<(InodeAttr, bool, u64)> {
        validate_entry_name_bytes(name)?;
        let tx = self.begin_write()?;
        let mut delta = reservation::UsageDelta::default();
        let (attr, created, tx_seq) = {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            let mut counters = load_counters(&sb)?;
            let mut inodes = tx.open_table(INODES)?;
            let mut dirents = tx.open_table(DIRENTS)?;

            let mut parent_attr = namespace::live_parent(&inodes, parent)?;

            if let Some(existing_ino) = dirents.get((parent, name))?.map(|v| v.value()) {
                if exclusive {
                    return Err(err_with_kind(
                        StorageError::AlreadyExists,
                        format!("文件已存在：{}", format_name_display(name)),
                    ));
                }
                let mut existing = load_inode(&inodes, existing_ino)?;
                existing.require_regular_file()?;
                if truncate && existing.size > 0 {
                    counters.next_write_gen = counters
                        .next_write_gen
                        .checked_add(1)
                        .context("write_gen 溢出")?;
                    counters.next_tx_seq =
                        counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;
                    let new_gen = counters.next_write_gen;
                    let mut maps = Mappings::open(&tx, self.checksummed)?;
                    maps.cut(existing_ino, 0, existing.size, new_gen)?;
                    delta = maps.delta;
                    existing.size = 0;
                    existing.generation = new_gen;
                    existing.mtime = now;
                    existing.ctime = now;
                    store_inode(&mut inodes, &existing)?;
                    store_counters(&mut sb, &counters)?;
                }
                (existing, false, counters.next_tx_seq)
            } else {
                validate_new_entry_name_len(name)?;
                let inode = counters.next_inode;
                counters.next_inode = counters
                    .next_inode
                    .checked_add(1)
                    .context("inode 空间已耗尽")?;
                counters.next_tx_seq =
                    counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;

                let effective_gid = if (parent_attr.mode & 0o2000) != 0 {
                    parent_attr.gid
                } else {
                    gid
                };

                let file_attr = InodeAttr {
                    inode,
                    kind: InodeKind::RegularFile,
                    mode: mode & 0o7777,
                    uid,
                    gid: effective_gid,
                    nlink: 1,
                    size: 0,
                    generation: 0,
                    atime: now,
                    mtime: now,
                    ctime: now,
                    crtime: now,
                    parent_inode: parent,
                };
                parent_attr.mtime = now;
                parent_attr.ctime = now;
                store_inode(&mut inodes, &file_attr)?;
                store_inode(&mut inodes, &parent_attr)?;
                dirents.insert((parent, name), inode)?;
                store_counters(&mut sb, &counters)?;
                (file_attr, true, counters.next_tx_seq)
            }
        };
        self.commit_staged(tx, delta)?;
        Ok((attr, created, tx_seq))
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
        now: Timestamp,
    ) -> Result<(InodeAttr, bool, u64)> {
        self.create_or_open_in_bytes(
            parent,
            name.as_bytes(),
            mode,
            uid,
            gid,
            exclusive,
            truncate,
            now,
        )
    }

    /// Atomically updates persisted inode attributes (`mode`, `uid`, `gid`, `size`, timestamps).
    pub fn setattr(
        &self,
        inode: u64,
        changes: SetAttr,
        now: Timestamp,
    ) -> Result<(InodeAttr, u64)> {
        self.setattr_with_reader(inode, changes, now, None)
    }
    pub(crate) fn setattr_with_reader(
        &self,
        inode: u64,
        changes: SetAttr,
        now: Timestamp,
        reader: Option<&integrity::Reader<'_>>,
    ) -> Result<(InodeAttr, u64)> {
        let tx = self.begin_write()?;
        let mut delta = reservation::UsageDelta::default();
        let (attr, tx_seq) = {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            let mut counters = load_counters(&sb)?;
            let mut inodes = tx.open_table(INODES)?;
            let mut attr = load_inode(&inodes, inode)?;
            let mut mutated = false;

            if let Some(new_size) = changes.size {
                attr.require_regular_file()?;
                if new_size != attr.size {
                    counters.next_write_gen = counters
                        .next_write_gen
                        .checked_add(1)
                        .context("write_gen 溢出")?;
                    let new_gen = counters.next_write_gen;
                    if new_size < attr.size {
                        let mut maps = Mappings::open(&tx, self.checksummed)?;
                        maps.cut_with_reader(inode, new_size, attr.size, new_gen, reader)?;
                        delta = maps.delta;
                    }
                    attr.size = new_size;
                    attr.generation = new_gen;
                    attr.mtime = now;
                    attr.ctime = now;
                    mutated = true;
                }
            }
            if let Some(mode) = changes.mode {
                attr.mode = mode & 0o7777;
                attr.ctime = now;
                mutated = true;
            }
            if let Some(uid) = changes.uid {
                attr.uid = uid;
                attr.ctime = now;
                mutated = true;
            }
            if let Some(gid) = changes.gid {
                attr.gid = gid;
                attr.ctime = now;
                mutated = true;
            }
            if let Some(atime) = changes.atime {
                attr.atime = atime;
                mutated = true;
            }
            if let Some(mtime) = changes.mtime {
                attr.mtime = mtime;
                mutated = true;
            }
            if let Some(ctime) = changes.ctime {
                attr.ctime = ctime;
                mutated = true;
            }

            if mutated {
                counters.next_tx_seq =
                    counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;
                store_inode(&mut inodes, &attr)?;
                store_counters(&mut sb, &counters)?;
            }
            (attr, counters.next_tx_seq)
        };
        self.commit_staged(tx, delta)?;
        Ok((attr, tx_seq))
    }

    pub fn write(&self, inode: u64, offset: u64, data: &[u8]) -> Result<()> {
        self.write_with_stat(inode, offset, data, Timestamp::now())?;
        Ok(())
    }

    /// Commits a foreground write durably in a single transaction, advancing both the global
    /// monotonic `write_gen` and `tx_seq`.
    pub fn write_with_stat(
        &self,
        inode: u64,
        offset: u64,
        data: &[u8],
        now: Timestamp,
    ) -> Result<(InodeAttr, u64)> {
        Ok(self.write_group(&[(inode, offset, data)], now)?[0])
    }

    // Only the admission controller can submit more than one write. Give
    // each request its own logical sequence, but share the durable barrier.
    pub(crate) fn write_group(
        &self,
        writes: &[(u64, u64, &[u8])],
        now: Timestamp,
    ) -> Result<Vec<(InodeAttr, u64)>> {
        self.write_group_with_reader(writes, now, None)
    }
    pub(crate) fn write_group_with_reader(
        &self,
        writes: &[(u64, u64, &[u8])],
        now: Timestamp,
        reader: Option<&integrity::Reader<'_>>,
    ) -> Result<Vec<(InodeAttr, u64)>> {
        let mut results = Vec::with_capacity(writes.len());
        let tx = self.begin_write()?;
        let delta = {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            let mut counters = load_counters(&sb)?;
            let mut inodes = tx.open_table(INODES)?;
            let mut maps = Mappings::open(&tx, self.checksummed)?;
            for &(inode, offset, data) in writes {
                let end = offset.checked_add(data.len() as u64).ok_or_else(|| {
                    err_with_kind(
                        StorageError::FileTooLarge,
                        "write exceeds file offset space",
                    )
                })?;
                let mut attr = load_inode(&inodes, inode)?;
                attr.require_regular_file()?;
                if data.is_empty() {
                    ensure!(writes.len() == 1, "empty group member");
                    return Ok(vec![(attr, counters.next_tx_seq)]);
                }
                counters.next_write_gen = counters
                    .next_write_gen
                    .checked_add(1)
                    .context("write_gen 溢出")?;
                counters.next_tx_seq =
                    counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;
                let new_gen = counters.next_write_gen;
                maps.cut_with_reader(inode, offset, end, new_gen, reader)?;
                let mut start = offset;
                for mut bytes in data.chunks(STAGING_CHUNK) {
                    // Keep short final chunks intact: a non-aligned tail
                    // would otherwise need a separate device append.
                    if bytes.len() == STAGING_CHUNK {
                        let (prefix, tail) = bytes.split_at(STAGING_PREFIX);
                        maps.add_staged((inode, start), new_gen, prefix)?;
                        start += prefix.len() as u64;
                        bytes = tail;
                    }
                    maps.add_staged((inode, start), new_gen, bytes)?;
                    start += bytes.len() as u64;
                }
                attr.size = attr.size.max(end);
                attr.generation = new_gen;
                attr.mtime = now;
                attr.ctime = now;
                store_inode(&mut inodes, &attr)?;
                results.push((attr, counters.next_tx_seq));
            }
            store_counters(&mut sb, &counters)?;
            maps.delta
        };
        self.commit_staged(tx, delta)?;
        Ok(results)
    }

    pub fn truncate(&self, inode: u64, size: u64) -> Result<()> {
        self.truncate_with_stat(inode, size, Timestamp::now())?;
        Ok(())
    }

    pub fn truncate_with_stat(
        &self,
        inode: u64,
        size: u64,
        now: Timestamp,
    ) -> Result<(InodeAttr, u64)> {
        self.setattr(
            inode,
            SetAttr {
                size: Some(size),
                ..SetAttr::default()
            },
            now,
        )
    }

    pub fn staged_summary(&self) -> Result<StagedSummary> {
        let tx = self.begin_read()?;
        let staged = tx.open_table(STAGED)?;
        let mut summary = StagedSummary::default();
        for entry in staged.iter()? {
            let (_, value) = entry?;
            let (_, bytes) = value.value();
            summary.extents += 1;
            summary.bytes = summary
                .bytes
                .checked_add(bytes.len() as u64)
                .context("staged byte count overflow")?;
        }
        Ok(summary)
    }

    pub fn inspect(&self) -> Result<StoreInspection> {
        let tx = self.begin_read()?;
        let sb = tx.open_table(SUPERBLOCK)?;
        let counters = load_counters(&sb)?;
        let inodes_table = tx.open_table(INODES)?;
        let dirents_table = tx.open_table(DIRENTS)?;
        let extents_table = tx.open_table(EXTENTS)?;
        let staged_table = tx.open_table(STAGED)?;
        let reverse_table = tx.open_table(REVERSE)?;
        let valid_table = tx.open_table(VALID)?;

        let mut children_map: BTreeMap<u64, Vec<(String, u64)>> = BTreeMap::new();
        for item in dirents_table.iter()? {
            let (k, v) = item?;
            let (parent, name) = k.value();
            children_map
                .entry(parent)
                .or_default()
                .push((format_name_display(name), v.value()));
        }

        let mut directories = Vec::new();
        let mut files = Vec::new();
        let root_attr = load_inode(&inodes_table, ROOT_INODE)?;
        directories.push(DirInspection {
            path: "/".to_string(),
            attr: root_attr,
        });

        let mut stack: Vec<(u64, String)> = vec![(ROOT_INODE, String::new())];
        while let Some((dir_ino, prefix)) = stack.pop() {
            if let Some(children) = children_map.get(&dir_ino) {
                let mut subdirs = Vec::new();
                for (name, child_ino) in children {
                    let attr = load_inode(&inodes_table, *child_ino)?;
                    let rel_path = if prefix.is_empty() {
                        name.clone()
                    } else {
                        format!("{prefix}/{name}")
                    };
                    match attr.kind {
                        InodeKind::Directory => {
                            directories.push(DirInspection {
                                path: rel_path.clone(),
                                attr,
                            });
                            subdirs.push((*child_ino, rel_path));
                        }
                        InodeKind::RegularFile | InodeKind::Symlink => {
                            let mut staged_extents = 0usize;
                            let mut staged_bytes = 0u64;
                            let mut zone_extents = 0usize;
                            let mut zone_bytes = 0u64;
                            for ext in
                                extents_table.range((*child_ino, 0)..=(*child_ino, u64::MAX))?
                            {
                                let (_, value) = ext?;
                                let (length, _gen, location) = value.value();
                                if location.is_some() {
                                    zone_extents += 1;
                                    zone_bytes += length;
                                } else {
                                    staged_extents += 1;
                                    staged_bytes += length;
                                }
                            }
                            files.push(FileInspection {
                                path: rel_path,
                                attr,
                                staged_extents,
                                staged_bytes,
                                zone_extents,
                                zone_bytes,
                            });
                        }
                    }
                }
                for sub in subdirs.into_iter().rev() {
                    stack.push(sub);
                }
            }
        }
        files.sort_by(|a, b| a.path.cmp(&b.path));
        directories.sort_by(|a, b| a.path.cmp(&b.path));

        let mut staged = StagedSummary::default();
        for entry in staged_table.iter()? {
            let (_, value) = entry?;
            staged.extents += 1;
            staged.bytes += value.value().1.len() as u64;
        }

        let mut zone_valid_bytes = BTreeMap::new();
        for entry in valid_table.iter()? {
            let (zone, bytes) = entry?;
            zone_valid_bytes.insert(zone.value(), bytes.value());
        }

        let mut zone_extents = Vec::new();
        for entry in reverse_table.iter()? {
            let (location, value) = entry?;
            let (zone, physical_offset) = location.value();
            let (inode, logical_offset, length) = value.value();
            zone_extents.push(ZoneExtentRecord {
                zone,
                physical_offset,
                inode,
                logical_offset,
                length,
            });
        }

        Ok(StoreInspection {
            binding: self.binding.clone(),
            tx_seq: counters.next_tx_seq,
            write_gen: counters.next_write_gen,
            directories,
            files,
            staged,
            zone_valid_bytes,
            zone_extents,
        })
    }

    pub fn visit_on_disk_only(
        &self,
        inode: u64,
        mut read_zone: impl FnMut(u32, u64, &mut [u8]) -> Result<()>,
        mut sink: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<u64> {
        let tx = self.begin_read()?;
        let attr = load_inode(&tx.open_table(INODES)?, inode)?;
        attr.require_regular_file()?;
        let extents = tx.open_table(EXTENTS)?;
        let sums = self.checksummed.then(|| tx.open_table(SUMS)).transpose()?;
        static ZEROES: [u8; STREAM_CHUNK] = [0; STREAM_CHUNK];
        let mut buf = Vec::new();
        let mut cursor = 0u64;

        let emit_zeroes =
            |mut count: u64, sink: &mut dyn FnMut(&[u8]) -> Result<()>| -> Result<()> {
                while count > 0 {
                    let take = count.min(STREAM_CHUNK as u64) as usize;
                    sink(&ZEROES[..take])?;
                    count -= take as u64;
                }
                Ok(())
            };

        for entry in extents.range((inode, 0)..=(inode, u64::MAX))? {
            let (key, extent) = entry?;
            let (_, start) = key.value();
            let (length, _gen, location) = extent.value();
            let Some((zone, physical)) = location else {
                anyhow::bail!("inode {inode} 仍有待刷区间（逻辑偏移 {start}，长度 {length} 字节）");
            };
            ensure!(
                zone >= self.binding.geometry.first_data_zone && zone < self.binding.geometry.zones,
                "zone extent references invalid or reserved zone {zone}"
            );
            ensure!(
                start >= cursor
                    && start
                        .checked_add(length)
                        .is_some_and(|end| end <= attr.size),
                "zone extent out of bounds or overlapping for inode {inode}"
            );
            if start > cursor {
                emit_zeroes(start - cursor, &mut sink)?;
            }
            let mut done = 0u64;
            while done < length {
                // Amortize the backend's real WP check without growing sink chunks.
                let take = (length - done).min(OFFLINE_READ_BYTES as u64) as usize;
                if buf.len() < take {
                    buf.try_reserve_exact(take - buf.len())?;
                    buf.resize(take, 0);
                }
                read_zone(zone, physical + done, &mut buf[..take])?;
                if let Some(s) = &sums {
                    expected(s, key.value(), extent.value())?.verify(done, &buf[..take])?;
                }
                for chunk in buf[..take].chunks(STREAM_CHUNK) {
                    sink(chunk)?;
                }
                done += take as u64;
            }
            cursor = start + length;
        }
        if cursor < attr.size {
            emit_zeroes(attr.size - cursor, &mut sink)?;
        }
        Ok(attr.size)
    }

    pub fn read_on_disk_only(
        &self,
        inode: u64,
        read_zone: impl FnMut(u32, u64, &mut [u8]) -> Result<()>,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.visit_on_disk_only(inode, read_zone, |chunk| {
            out.try_reserve(chunk.len())?;
            out.extend_from_slice(chunk);
            Ok(())
        })?;
        Ok(out)
    }

    pub fn read(
        &self,
        inode: u64,
        offset: u64,
        len: usize,
        mut read_zone: impl FnMut(u32, u64, &mut [u8]) -> Result<()>,
    ) -> Result<Vec<u8>> {
        self.read_mapped(inode, offset, len, |zone, physical, out, _| {
            read_zone(zone, physical, out)
        })
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn probe_mapped(
        &self,
        inode: u64,
        logical: u64,
        mut refill: impl FnMut(u32, u64, u64) -> Result<()>,
    ) -> Result<()> {
        let tx = self.begin_read()?;
        let attr = load_inode(&tx.open_table(INODES)?, inode)?;
        attr.require_regular_file()?;
        if logical >= attr.size {
            return Ok(());
        }
        visit_runs(
            &tx.open_table(EXTENTS)?,
            inode,
            logical..logical + 1,
            attr.size,
            |key, (_, _, pos), _, ahead| {
                if let Some((z, p)) = pos {
                    refill(z, p + (logical - key.1), ahead + 1)?;
                }
                Ok(())
            },
        )
    }

    /// The callback receives a demanded range and the length of its optional
    /// contiguous suffix. Both are resolved in this one read transaction.
    pub(crate) fn read_mapped(
        &self,
        inode: u64,
        offset: u64,
        len: usize,
        mut read_zone: impl FnMut(u32, u64, &mut [u8], u64) -> Result<()>,
    ) -> Result<Vec<u8>> {
        let tx = self.begin_read()?;
        let attr = load_inode(&tx.open_table(INODES)?, inode)?;
        attr.require_regular_file()?;
        let end = offset.saturating_add(len as u64).min(attr.size);
        if offset >= end {
            return Ok(Vec::new());
        }
        let requested = offset..end;
        let extents = tx.open_table(EXTENTS)?;
        let sums = self.checksummed.then(|| tx.open_table(SUMS)).transpose()?;
        let (offset, end) = if sums.is_some() {
            integrity::bounds(&extents, inode, offset, end)?
        } else {
            (offset, end)
        };
        ensure!(end <= attr.size, StorageError::CorruptMetadata);
        let n = usize::try_from(end - offset)?;
        let mut out = Vec::new();
        out.try_reserve_exact(n)?;
        out.resize(n, 0);
        let staged = tx.open_table(STAGED)?;
        visit_runs(
            &extents,
            inode,
            offset..end,
            attr.size,
            |key, (length, write_gen, location), part, ahead| {
                let lo = part.start;
                let hi = part.end;
                let skip = lo - key.1;
                let dest = &mut out[(lo - offset) as usize..(hi - offset) as usize];
                if let Some((zone, physical)) = location {
                    read_zone(zone, physical + skip, dest, ahead)?;
                } else {
                    let value = staged.get(key)?.context("missing staged extent")?;
                    let (generation, bytes) = value.value();
                    ensure!(
                        generation == write_gen && bytes.len() as u64 == length,
                        StorageError::CorruptMetadata
                    );
                    let skip = skip as usize;
                    dest.copy_from_slice(&bytes[skip..skip + dest.len()]);
                }

                Ok(())
            },
        )?;
        if let Some(sums) = sums {
            for row in extents.range(extent_range(&extents, inode, offset, end)?)? {
                let (k, v) = row?;
                let key = k.value();
                let lo = key.1.max(offset);
                let hi = key
                    .1
                    .checked_add(v.value().0)
                    .context("extent overflow")?
                    .min(end);
                expected(&sums, key, v.value())?.verify(
                    lo - key.1,
                    &out[(lo - offset) as usize..(hi - offset) as usize],
                )?;
            }
            let skip = (requested.start - offset) as usize;
            let len = (requested.end - requested.start) as usize;
            if skip != 0 {
                out.copy_within(skip..skip + len, 0);
            }
            out.truncate(len);
        }
        Ok(out)
    }

    pub fn pending(&self, limit: usize) -> Result<Option<Pending>> {
        Ok(self.select_pending(limit, 1, 0..=u64::MAX)?.pop())
    }

    pub(crate) fn last_pending_inode(&self) -> Result<Option<u64>> {
        let tx = self.begin_read()?;
        let staged = tx.open_table(STAGED)?;
        Ok(staged
            .iter()?
            .next_back()
            .transpose()?
            .map(|(k, _)| k.value().0))
    }

    /// Keep the transaction bounded even for scattered 4 KiB updates.
    pub(crate) fn pending_batch(
        &self,
        limit: usize,
        inodes: std::ops::RangeInclusive<u64>,
    ) -> Result<Vec<Pending>> {
        self.select_pending(limit, 256, inodes)
    }

    fn select_pending(
        &self,
        mut left: usize,
        max_records: usize,
        inodes: std::ops::RangeInclusive<u64>,
    ) -> Result<Vec<Pending>> {
        let mut batch = Vec::new();
        if left == 0 {
            return Ok(batch);
        }
        let tx = self.begin_read()?;
        let staged = tx.open_table(STAGED)?;
        let sums = self.checksummed.then(|| tx.open_table(SUMS)).transpose()?;
        let mut single_blocks_only = true;
        for row in staged
            .range((*inodes.start(), 0)..=(*inodes.end(), u64::MAX))?
            .take(max_records)
        {
            let (key, value) = row?;
            let (inode, offset) = key.value();
            let (generation, bytes) = value.value();
            let take = bytes.len().min(left);
            ensure!(take > 0, "empty staged record");
            // Never introduce internal padding. A short tail retains its own
            // aligned reservation and the original single-record append.
            let aligned = (take as u64).is_multiple_of(ALIGN);
            // Mixing large streams fragments subsequent reads. Only let a
            // batch of single-block records cross inode boundaries.
            single_blocks_only &= bytes.len() as u64 == ALIGN;
            if let Some(first) = batch.first()
                && (!aligned || (first.inode != inode && !single_blocks_only))
            {
                break;
            }
            if let Some(s) = &sums {
                expected(s, key.value(), (bytes.len() as u64, generation, None))?
                    .verify(0, bytes)?;
            }
            batch.push(Pending {
                inode,
                offset,
                generation,
                data: bytes[..take].to_vec(),
            });
            left -= take;
            if left == 0 || !aligned {
                break;
            }
        }
        Ok(batch)
    }

    pub fn commit_flush(&self, pending: &Pending, zone: u32, physical: u64) -> Result<(bool, u64)> {
        let (published, seq) = self.commit_batch(std::slice::from_ref(pending), zone, physical)?;
        Ok((published[0], seq))
    }

    pub(crate) fn commit_batch(
        &self,
        batch: &[Pending],
        zone: u32,
        mut physical: u64,
    ) -> Result<(Vec<bool>, u64)> {
        let geom = self.binding.geometry;
        ensure!(
            zone >= geom.first_data_zone && zone < geom.zones && zone != geom.identity_zone,
            "refusing to commit flush into reserved or invalid zone {zone}"
        );
        ensure!(
            physical.is_multiple_of(ALIGN),
            "physical flush offset {physical} must be {ALIGN}-byte aligned"
        );
        let tx = self.begin_write()?;
        let (committed, tx_seq, delta) = {
            let mut sb = tx.open_table(SUPERBLOCK)?;
            let mut counters = load_counters(&sb)?;
            if gc::load_state(&sb, geom)?.is_some_and(|s| zone == s.victim || zone == s.target) {
                return Err(err_with_kind(
                    StorageError::Busy,
                    format!("Zone {zone} 正在 GC"),
                ));
            }
            let inodes = tx.open_table(INODES)?;
            let mut maps = Mappings::open(&tx, self.checksummed)?;
            let mut published = Vec::with_capacity(batch.len());
            let mut records = batch.iter().peekable();
            while let Some(p) = records.next() {
                let live = inodes.get(p.inode)?.is_some() && maps.matches_pending(p)?;
                published.push(live);
                let mut length = p.data.len() as u64;
                if live {
                    // Restore the original read window only when both snapshots
                    // are still current and adjacent in this physical append.
                    let mut extra: &[u8] = &[];
                    if p.data.len() == STAGING_PREFIX
                        && let Some(tail) = records.peek()
                        && tail.data.len() as u64 == ALIGN
                        && tail.inode == p.inode
                        && tail.generation == p.generation
                        && tail.offset == p.offset + length
                        && maps.matches_pending(tail)?
                    {
                        length += ALIGN;
                        extra = &tail.data;
                        records.next();
                        published.push(true);
                    }
                    maps.cut(p.inode, p.offset, p.offset + length, p.generation)?;
                    maps.add_zone((p.inode, p.offset), (zone, physical), length, p.generation)?;
                    if let Some(sums) = &mut maps.sums {
                        // matches_pending checked byte equality and cut validated
                        // both records. No second full payload buffer is needed.
                        integrity::put_parts(
                            sums,
                            (p.inode, p.offset),
                            p.generation,
                            &p.data,
                            extra,
                        )?;
                    }
                }
                // A stale member still occupies its original physical slot.
                physical = physical
                    .checked_add(length)
                    .context("batch offset overflow")?;
            }
            if !published.contains(&true) {
                return Ok((published, counters.next_tx_seq));
            }
            counters.next_tx_seq = counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;
            store_counters(&mut sb, &counters)?;
            (published, counters.next_tx_seq, maps.delta)
        };
        self.commit_staged(tx, delta)?;
        Ok((committed, tx_seq))
    }
}

struct Mappings<'tx> {
    sums: Option<integrity::Sums<'tx>>,
    delta: reservation::UsageDelta,
    extents: Table<'tx, FileKey, ExtentValue>,
    staged: Table<'tx, FileKey, (u64, &'static [u8])>,
    reverse: Table<'tx, Location, (u64, u64, u64)>,
    valid: Table<'tx, u32, u64>,
}

impl<'tx> Mappings<'tx> {
    fn matches_pending(&self, p: &Pending) -> Result<bool> {
        let key = (p.inode, p.offset);
        let Some(row) = self.staged.get(key)? else {
            return Ok(false);
        };
        let (generation, bytes) = row.value();
        Ok(!p.data.is_empty()
            && generation == p.generation
            && bytes.starts_with(&p.data)
            && self
                .extents
                .get(key)?
                .is_some_and(|ext| ext.value() == (bytes.len() as u64, generation, None)))
    }

    fn open(tx: &'tx WriteTransaction, checked: bool) -> Result<Self> {
        Ok(Self {
            sums: checked.then(|| tx.open_table(SUMS)).transpose()?,
            delta: reservation::UsageDelta::default(),
            extents: tx.open_table(EXTENTS)?,
            staged: tx.open_table(STAGED)?,
            reverse: tx.open_table(REVERSE)?,
            valid: tx.open_table(VALID)?,
        })
    }

    fn add_staged(&mut self, key: FileKey, generation: u64, bytes: &[u8]) -> Result<()> {
        ensure!(
            self.staged.insert(key, (generation, bytes))?.is_none(),
            "duplicate staged extent"
        );
        if let Some(s) = &mut self.sums {
            integrity::put(s, key, generation, bytes)?;
        }
        self.delta.added.add_record(bytes.len() as u64)?;
        self.extents
            .insert(key, (bytes.len() as u64, generation, None))?;
        Ok(())
    }

    fn add_zone(
        &mut self,
        key: FileKey,
        location: Location,
        length: u64,
        generation: u64,
    ) -> Result<()> {
        let (zone, physical) = location;
        let end = physical
            .checked_add(length)
            .context("zone extent exceeds physical offset space")?;
        if let Some((other, extent)) = self
            .reverse
            .range((zone, 0)..(zone, end))?
            .next_back()
            .transpose()?
        {
            ensure!(
                other.value().1 + extent.value().2 <= physical,
                "overlapping live extent in zone {zone}"
            );
        }
        self.extents
            .insert(key, (length, generation, Some(location)))?;
        self.reverse.insert(location, (key.0, key.1, length))?;
        let valid = self.valid.get(zone)?.map_or(0, |v| v.value());
        self.valid.insert(
            zone,
            valid
                .checked_add(length)
                .context("zone byte count overflow")?,
        )?;
        Ok(())
    }

    fn remove_zone(&mut self, location: Location, length: u64) -> Result<()> {
        let zone = location.0;
        self.reverse
            .remove(location)?
            .context("missing reverse extent")?;
        let valid = self
            .valid
            .get(zone)?
            .context("missing zone byte count")?
            .value();
        let remaining = valid
            .checked_sub(length)
            .context("invalid zone byte count")?;
        if remaining == 0 {
            self.valid.remove(zone)?;
        } else {
            self.valid.insert(zone, remaining)?;
        }
        Ok(())
    }

    fn cut(&mut self, inode: u64, start: u64, end: u64, remnant_staged_gen: u64) -> Result<()> {
        self.cut_with_reader(inode, start, end, remnant_staged_gen, None)
    }
    fn cut_with_reader(
        &mut self,
        inode: u64,
        start: u64,
        end: u64,
        remnant_staged_gen: u64,
        reader: Option<&integrity::Reader<'_>>,
    ) -> Result<()> {
        let range = extent_range(&self.extents, inode, start, end)?;
        let mut removed = Vec::new();
        for entry in self.extents.range(range)? {
            let (key, extent) = entry?;
            removed.push((key.value(), extent.value()));
        }
        for (key, (length, old_gen, location)) in removed {
            let old_start = key.1;
            let old_end = old_start + length;
            let left = start.saturating_sub(old_start);
            let right = old_end.saturating_sub(end);
            if let Some(s) = &mut self.sums {
                let check = expected(s, key, (length, old_gen, location))?;
                s.remove(key)?;
                match location {
                    Some((zone, physical)) if left > 0 || right > 0 => {
                        // The redb writer excludes GC publication while we read
                        // this live mapping. Validate before signing remnants.
                        let mut data = vec![0; length as usize];
                        reader.context("切分已校验的盘映射需要引擎读取原数据")?(
                            zone, physical, &mut data,
                        )?;
                        check.verify(0, &data)?;
                        if left > 0 {
                            integrity::put(s, key, old_gen, &data[..left as usize])?;
                        }
                        if right > 0 {
                            integrity::put(
                                s,
                                (inode, end),
                                old_gen,
                                &data[(length - right) as usize..],
                            )?;
                        }
                    }
                    None => {
                        let old = self.staged.get(key)?.context("missing staged extent")?;
                        let (generation, data) = old.value();
                        ensure!(
                            generation == old_gen && data.len() as u64 == length,
                            StorageError::CorruptMetadata
                        );
                        check.verify(0, data)?;
                    }
                    _ => (),
                }
            }
            self.extents.remove(key)?;
            if let Some((zone, physical)) = location {
                self.remove_zone((zone, physical), length)?;
                if left > 0 {
                    self.add_zone(key, (zone, physical), left, old_gen)?;
                }
                if right > 0 {
                    self.add_zone(
                        (inode, end),
                        (zone, physical + (end - old_start)),
                        right,
                        old_gen,
                    )?;
                }
            } else {
                let (prefix, suffix) = {
                    let value = self.staged.remove(key)?.context("missing staged extent")?;
                    let (_, bytes) = value.value();
                    self.delta.removed.add_record(bytes.len() as u64)?;
                    (
                        (left > 0).then(|| bytes[..left as usize].to_vec()),
                        (right > 0).then(|| bytes[(end - old_start) as usize..].to_vec()),
                    )
                };
                if let Some(bytes) = prefix {
                    self.add_staged(key, remnant_staged_gen, &bytes)?;
                }
                if let Some(bytes) = suffix {
                    self.add_staged((inode, end), remnant_staged_gen, &bytes)?;
                }
            }
        }
        Ok(())
    }
}

fn load_counters(sb: &impl ReadableTable<&'static str, &'static [u8]>) -> Result<Counters> {
    let raw = sb
        .get(SUPERBLOCK_KEY_COUNTERS)?
        .ok_or_else(|| err_with_kind(StorageError::CorruptMetadata, "superblock 缺少 counters"))?;
    Counters::decode(raw.value())
}

fn store_counters(sb: &mut Table<'_, &str, &[u8]>, counters: &Counters) -> Result<()> {
    let bytes = counters.encode();
    sb.insert(SUPERBLOCK_KEY_COUNTERS, bytes.as_slice())?;
    Ok(())
}

fn load_inode(inodes: &impl ReadableTable<u64, &'static [u8]>, inode: u64) -> Result<InodeAttr> {
    let raw = inodes
        .get(inode)?
        .ok_or_else(|| err_with_kind(StorageError::NotFound, format!("unknown inode {inode}")))?;
    InodeAttr::decode(inode, raw.value())
}

fn store_inode(inodes: &mut Table<'_, u64, &[u8]>, attr: &InodeAttr) -> Result<()> {
    let bytes = attr.encode();
    inodes.insert(attr.inode, bytes.as_slice())?;
    Ok(())
}

// Resolve demand and contiguous look-ahead together. Only the caller
// consumes bytes; speculative probes resolve locations, never dummy reads.
fn visit_runs(
    extents: &impl ReadableTable<FileKey, ExtentValue>,
    inode: u64,
    demand: Range<u64>,
    size: u64,
    mut visit: impl FnMut(FileKey, ExtentValue, Range<u64>, u64) -> Result<()>,
) -> Result<()> {
    let Range { start: offset, end } = demand;
    let scan_end = end.saturating_add(READ_WINDOW_BYTES as u64).min(size);
    let range = extent_range(extents, inode, offset, scan_end)?;
    let mut rows = extents.range(range)?.peekable();
    while let Some(entry) = rows.next() {
        let (key, extent) = entry?;
        let (_, start) = key.value();
        if start >= end {
            break;
        }
        let (length, _, location) = extent.value();
        let lo = start.max(offset);
        let mut run_end = start
            .checked_add(length)
            .ok_or(StorageError::CorruptMetadata)?;
        let limit = lo.saturating_add(READ_WINDOW_BYTES as u64).min(size);
        if let Some((zone, physical)) = location {
            for _ in 1..MAX_READ_EXTENTS {
                if run_end >= limit {
                    break;
                }
                // Leave a non-neighbor (or a demand error) for the outer loop.
                let Some(Ok((next_key, next))) = rows.peek() else {
                    break;
                };
                if next_key.value() != (inode, run_end) {
                    break;
                }
                let (len, _, Some((next_zone, next_pos))) = next.value() else {
                    break;
                };
                // Never consume a row if part of its demanded bytes would
                // have to be served by the next callback.
                if zone != next_zone
                    || physical.checked_add(run_end - start) != Some(next_pos)
                    || (end > limit && len > limit - run_end)
                {
                    break;
                }
                run_end = run_end.saturating_add(len).min(limit);
                rows.next();
            }
        }
        let hi = run_end.min(end);

        visit(
            key.value(),
            extent.value(),
            lo..hi,
            run_end.min(limit).saturating_sub(hi),
        )?;
        if hi == end {
            break;
        }
    }

    Ok(())
}

fn extent_range(
    extents: &impl ReadableTable<FileKey, ExtentValue>,
    inode: u64,
    start: u64,
    end: u64,
) -> Result<Range<FileKey>> {
    let mut from = start;
    if let Some((key, extent)) = extents
        .range((inode, 0)..(inode, start))?
        .next_back()
        .transpose()?
    {
        let (_, prev_start) = key.value();
        if prev_start
            .checked_add(extent.value().0)
            .ok_or(StorageError::CorruptMetadata)?
            > start
        {
            from = prev_start;
        }
    }
    Ok((inode, from)..(inode, end))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::storage_error;
    use std::fs;
    use tempfile::tempdir;

    pub(super) fn test_identity() -> OnDiskIdentity {
        let geom = ZoneGeometry::new_v1(4, 64 * 1024).unwrap();
        let uuid = Uuid::new_v4();
        OnDiskIdentity::new_v1(uuid, geom, 1_700_000_000, format!("sim-zbd:{uuid}")).unwrap()
    }

    pub(super) fn no_zone(_: u32, _: u64, _: &mut [u8]) -> Result<()> {
        anyhow::bail!("unexpected zone read")
    }

    #[test]
    fn mib_staging_avoids_double_writes_and_recovers_as_one_transaction() -> Result<()> {
        const MIB: usize = 1 << 20;
        let dir = tempdir()?;
        let path = dir.path().join(DATABASE_FILE);
        let mut id = test_identity();
        id.geometry = ZoneGeometry::new_v1(4, 2 * MIB as u64)?;
        let store = Store::create_v1(&path, &id, 0, 0, Timestamp::now())?;
        let inode = store.create_file("file")?;
        drop(store);

        let (backend, ctrl) = CrashStorageBackend::from_file(&path)?;
        let store = Store::open_with_backend_v1(backend)?;
        let before = store.inspect()?;
        let syncs = ctrl.sync_success_count();
        let start = ctrl.written_bytes();
        let mut data = vec![0x55; MIB];
        data[MIB - 4096..].fill(0xaa);
        store.write(inode, 0, &data)?;
        let written = ctrl.written_bytes() - start;
        // Allow room for redb metadata, but never a 2 MiB leaf for the payload.
        assert!(written < 1280 * 1024, "redb wrote {written} bytes");
        assert_eq!(ctrl.sync_success_count() - syncs, 1);
        let (recovered, _) = CrashStorageBackend::from_bytes(ctrl.export_durable_bytes());
        let cold = Store::open_with_backend_v1(recovered)?;
        let after = cold.inspect()?;
        assert_eq!(after.tx_seq, before.tx_seq + 1);
        assert_eq!(after.write_gen, before.write_gen + 1);
        assert_eq!(cold.read(inode, 0, MIB, no_zone)?, data);
        let usage = cold.space_usage(None, None)?;
        assert_eq!(usage.staged_bytes, MIB as u64);
        assert_eq!(usage.reserved_bytes, MIB as u64);
        let batch = cold.pending_batch(MIB, inode..=inode)?;
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].data.len(), MIB - 4096);
        assert_eq!(batch[1].data.len(), 4096);
        assert!(batch.iter().all(|p| p.generation == after.write_gen));
        assert_eq!(cold.commit_batch(&batch, 1, 0)?.0, [true, true]);
        assert_eq!(cold.inspect()?.zone_extents.len(), 1);
        assert_eq!(cold.space_usage(None, None)?, SpaceUsage::default());
        Ok(())
    }

    #[test]
    fn mib_staging_never_publishes_an_overwritten_tail() -> Result<()> {
        const MIB: usize = 1 << 20;
        let dir = tempdir()?;
        let mut id = test_identity();
        id.geometry = ZoneGeometry::new_v1(4, 2 * MIB as u64)?;
        let store = Store::create_v1(&dir.path().join(DATABASE_FILE), &id, 0, 0, Timestamp::now())?;
        let inode = store.create_file("file")?;
        store.write(inode, 0, &vec![1; MIB])?;
        let batch = store.pending_batch(MIB, inode..=inode)?;
        let tail = (MIB - 4096) as u64;
        store.write(inode, tail, &[2; 4096])?;
        assert_eq!(store.commit_batch(&batch, 1, 0)?.0, [true, false]);
        assert_eq!(store.inspect()?.zone_valid_bytes[&1], tail);
        assert_eq!(store.read(inode, tail, 4096, no_zone)?, [2; 4096]);
        Ok(())
    }

    #[test]
    fn offline_stream_reads_a_mib_extent_once_and_preserves_holes_and_tail() -> Result<()> {
        let dir = tempdir()?;
        let mut id = test_identity();
        const MIB: usize = 1 << 20;
        id.geometry = ZoneGeometry::new_v1(4, 2 * MIB as u64)?;
        let store = Store::create_v1(&dir.path().join(DATABASE_FILE), &id, 0, 0, Timestamp::now())?;
        let inode = store.create_file("file")?;
        let data = vec![0x55; MIB + 17];
        store.write(inode, 5, &data)?;
        for offset in [0, MIB as u64] {
            let batch = store.pending_batch(MIB, inode..=inode)?;
            assert!(!batch.is_empty());
            assert!(store.commit_batch(&batch, 1, offset)?.0.iter().all(|&v| v));
        }
        store.truncate(inode, 5 + data.len() as u64 + 3)?;
        let mut requests = vec![];
        let mut actual = vec![];
        let size = store.visit_on_disk_only(
            inode,
            |zone, offset, buf| {
                requests.push((zone, offset, buf.len()));
                buf.copy_from_slice(&data[offset as usize..][..buf.len()]);
                Ok(())
            },
            |chunk| {
                assert!(chunk.len() <= 64 * 1024);
                actual.extend_from_slice(chunk);
                Ok(())
            },
        )?;
        assert_eq!(size, actual.len() as u64);
        assert_eq!(actual, [&[0; 5][..], &data, &[0; 3]].concat());
        assert_eq!(requests, [(1, 0, MIB), (1, MIB as u64, 17)]);
        Ok(())
    }

    #[test]
    fn mapped_reads_join_only_logical_and_physical_neighbors_in_one_zone() -> Result<()> {
        let dir = tempdir()?;
        let store = Store::create_v1(
            &dir.path().join(DATABASE_FILE),
            &test_identity(),
            0,
            0,
            Timestamp::now(),
        )?;
        let inode = store.create_file("runs")?;
        // A logical hole, a physical gap, a zone change and a staged overwrite.
        for (block, zone, physical) in [
            (0, 1, 0),
            (1, 1, 1),
            (3, 1, 2),
            (4, 1, 4),
            (5, 2, 5),
            (6, 2, 6),
        ] {
            store.write(inode, block * ALIGN, &[1; 4096])?;
            store.commit_flush(&store.pending(4096)?.unwrap(), zone, physical * ALIGN)?;
        }
        store.write(inode, 6 * ALIGN + 5, b"xy")?;
        store.truncate(inode, 6 * ALIGN + 10)?;
        let mut calls = Vec::new();
        let mut read = |zone, off, buf: &mut [u8], ahead| {
            calls.push((zone, off, buf.len(), ahead));
            buf.fill(zone as u8);
            Ok(())
        };
        store.read_mapped(inode, 3, 1, &mut read)?;
        store.read_mapped(inode, 3 * ALIGN, 1, &mut read)?;
        store.read_mapped(inode, 4 * ALIGN, 1, &mut read)?;
        store.read_mapped(inode, 5 * ALIGN, 1, &mut read)?;
        let got = store.read_mapped(inode, 3, 7 * ALIGN as usize, &mut read)?;
        assert_eq!(
            calls,
            [
                (1, 3, 1, 2 * ALIGN - 4),
                (1, 2 * ALIGN, 1, ALIGN - 1),
                (1, 4 * ALIGN, 1, ALIGN - 1),
                (2, 5 * ALIGN, 1, ALIGN + 4),
                (1, 3, 8189, 0),
                (1, 2 * ALIGN, 4096, 0),
                (1, 4 * ALIGN, 4096, 0),
                (2, 5 * ALIGN, 4101, 0),
                (2, 6 * ALIGN + 7, 3, 0),
            ]
        );
        assert_eq!(&got[8189..8189 + 4096], &[0; 4096]);
        assert_eq!(&got[got.len() - 5..], &[b'x', b'y', 2, 2, 2]);
        Ok(())
    }

    #[test]
    fn read_ahead_stops_before_staged_bytes_and_truncated_eof() -> Result<()> {
        let dir = tempdir()?;
        let store = Store::create_v1(
            &dir.path().join(DATABASE_FILE),
            &test_identity(),
            0,
            0,
            Timestamp::now(),
        )?;
        let inode = store.create_file("mixed")?;
        store.write(inode, 0, b"abcdefghijklmnop")?;
        assert!(store.commit_flush(&store.pending(16)?.unwrap(), 1, 0)?.0);
        store.write(inode, 5, b"XY")?;
        store.truncate(inode, 13)?;
        let mut requests = vec![];
        let mut read = |zone, off, buf: &mut [u8], ahead| {
            requests.push((zone, off, buf.len(), ahead));
            buf.copy_from_slice(&b"abcdefghijklmnop"[off as usize..][..buf.len()]);
            Ok(())
        };
        assert_eq!(store.read_mapped(inode, 1, 2, &mut read)?, b"bc");
        assert_eq!(store.read_mapped(inode, 4, 5, &mut read)?, b"eXYhi");
        assert_eq!(store.read_mapped(inode, 11, 8, &mut read)?, b"lm");
        assert_eq!(
            requests,
            [(1, 1, 2, 2), (1, 4, 1, 0), (1, 7, 2, 4), (1, 11, 2, 0)]
        );
        Ok(())
    }

    #[test]
    fn create_v1_refuses_existing_database_without_changing_its_binding() -> Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join(DATABASE_FILE);
        let first = test_identity();
        drop(Store::create_v1(&path, &first, 0, 0, Timestamp::now())?);
        let before = fs::read(&path)?;
        assert!(Store::create_v1(&path, &test_identity(), 0, 0, Timestamp::now()).is_err());
        assert_eq!(fs::read(&path)?, before);
        Ok(())
    }

    #[test]
    fn mkdir_create_setattr_sgid_non_utf8_and_reopen_persist() -> Result<()> {
        let dir = tempdir()?;
        let id = test_identity();
        let db_path = dir.path().join(DATABASE_FILE);
        fs::File::create_new(dir.path().join(METADATA_LOCK_FILE))?;
        let store = Store::create_v1(
            &db_path,
            &id,
            1000,
            1000,
            Timestamp {
                secs: 100,
                nanos: 5,
            },
        )?;

        // Create SGID directory and verify gid + SGID inheritance for child dir and file.
        let (sub_dir, tx1) = store.mkdir(
            ROOT_INODE,
            "newdir",
            0o2750,
            1000,
            2000,
            Timestamp {
                secs: 101,
                nanos: 0,
            },
        )?;
        assert_eq!(sub_dir.kind, InodeKind::Directory);
        assert_eq!(sub_dir.mode, 0o2750);
        assert_eq!(sub_dir.gid, 2000);
        assert_eq!(store.parent_of(sub_dir.inode)?, ROOT_INODE);

        let (nested_dir, _) = store.mkdir(
            sub_dir.inode,
            "child",
            0o755,
            1000,
            1000,
            Timestamp {
                secs: 101,
                nanos: 5,
            },
        )?;
        assert_eq!(nested_dir.gid, 2000);
        assert_eq!(nested_dir.mode, 0o2755);
        assert_eq!(store.parent_of(nested_dir.inode)?, sub_dir.inode);

        // Non-UTF-8 raw Linux filename bytes work natively in Format v1 dirents.
        let raw_name = b"raw-\xff\xfe.bin";
        let (file_attr, created, tx2) = store.create_or_open_in_bytes(
            sub_dir.inode,
            raw_name,
            0o644,
            1000,
            1000,
            true,
            false,
            Timestamp {
                secs: 102,
                nanos: 0,
            },
        )?;
        assert!(created);
        assert_eq!(file_attr.gid, 2000);
        assert!(tx2 > tx1);

        let (after_write, tx3) = store.write_with_stat(
            file_attr.inode,
            0,
            b"hello world",
            Timestamp {
                secs: 103,
                nanos: 0,
            },
        )?;
        assert_eq!(after_write.size, 11);
        assert!(tx3 > tx2);

        let (after_chmod, tx4) = store.setattr(
            file_attr.inode,
            SetAttr {
                mode: Some(0o640),
                ..SetAttr::default()
            },
            Timestamp {
                secs: 104,
                nanos: 0,
            },
        )?;
        assert_eq!(after_chmod.mode, 0o640);
        assert!(tx4 > tx3);
        let (atomic_stat, atomic_tx) = store.stat_with_tx_seq(file_attr.inode)?.unwrap();
        assert_eq!(atomic_stat, after_chmod);
        assert_eq!(atomic_tx, tx4);
        drop(store);

        let binding = probe_metadata_dir(dir.path())?;
        assert_eq!(binding.instance_uuid, id.instance_uuid);
        let ro = Store::open_readonly_v1(&db_path)?;
        let looked_dir = ro.lookup_in(ROOT_INODE, "newdir")?.unwrap();
        assert_eq!(looked_dir.mode, 0o2750);
        let looked_file = ro.lookup_in_bytes(looked_dir.inode, raw_name)?.unwrap();
        assert_eq!(looked_file.mode, 0o640);
        assert_eq!(looked_file.size, 11);
        assert_eq!(ro.read(looked_file.inode, 0, 32, no_zone)?, b"hello world");
        Ok(())
    }

    #[test]
    fn stale_flushes_cannot_restore_overwritten_or_truncated_data_even_on_prefix_match()
    -> Result<()> {
        let dir = tempdir()?;
        let id = test_identity();
        let db_path = dir.path().join(DATABASE_FILE);
        let store = Store::create_v1(&db_path, &id, 0, 0, Timestamp::now())?;
        let inode = store.create_file("data.bin")?;

        store.write(inode, 0, b"abcdefgh")?;
        let stale_full = store.pending(16)?.unwrap();
        let stale_prefix = store.pending(4)?.unwrap();

        store.write(inode, 4, b"WXYZ")?;
        assert!(!store.commit_flush(&stale_full, 1, 0)?.0);
        assert!(!store.commit_flush(&stale_prefix, 1, 4096)?.0);
        assert_eq!(store.read(inode, 0, 16, no_zone)?, b"abcdWXYZ");

        let fresh = store.pending(4)?.unwrap();
        store.truncate(inode, 2)?;
        assert!(!store.commit_flush(&fresh, 1, 8192)?.0);
        assert_eq!(store.read(inode, 0, 16, no_zone)?, b"ab");
        Ok(())
    }

    #[test]
    fn validate_zone_tails_rejects_out_of_range_reverse_and_missing_valid_bytes() -> Result<()> {
        let dir = tempdir()?;
        let id = test_identity(); // 4 zones: 0 identity, 1..=3 data
        let db_path = dir.path().join(DATABASE_FILE);
        {
            let store = Store::create_v1(&db_path, &id, 0, 0, Timestamp::now())?;
            let inode = store.create_file("f")?;
            store.write(inode, 0, b"abc")?;
            let p = store.pending(16)?.unwrap();
            assert!(store.commit_flush(&p, 1, 0)?.0);
        }

        // Case 1: orphan reverse entry missing `zone_valid_bytes` entry -> CorruptMetadata.
        {
            let db = Database::open(&db_path)?;
            let tx = db.begin_write()?;
            {
                let mut valid = tx.open_table(VALID)?;
                valid.remove(1)?;
            }
            tx.commit()?;
        }
        let ro = Store::open_readonly_v1(&db_path)?;
        assert_eq!(
            storage_error(&ro.validate_zone_tails(|_, _| Ok(())).unwrap_err()),
            Some(StorageError::CorruptMetadata)
        );
        drop(ro);

        // Capacity admission relies on this counter being bounded by the physical tail.
        {
            let db = Database::open(&db_path)?;
            let tx = db.begin_write()?;
            tx.open_table(VALID)?.insert(1, u64::MAX)?;
            tx.commit()?;
        }
        let ro = Store::open_readonly_v1(&db_path)?;
        assert_eq!(
            storage_error(&ro.validate_zone_tails(|_, _| Ok(())).unwrap_err()),
            Some(StorageError::CorruptMetadata)
        );
        drop(ro);

        // Case 2: out-of-range zone >= zones in reverse table -> ZoneTailMismatch.
        {
            let db = Database::open(&db_path)?;
            let tx = db.begin_write()?;
            {
                let mut valid = tx.open_table(VALID)?;
                valid.insert(1, 3)?;
                let mut rev = tx.open_table(REVERSE)?;
                rev.insert((99, 0), (2, 0, 3))?;
            }
            tx.commit()?;
        }
        let ro = Store::open_readonly_v1(&db_path)?;
        assert_eq!(
            storage_error(&ro.validate_zone_tails(|_, _| Ok(())).unwrap_err()),
            Some(StorageError::ZoneTailMismatch)
        );
        Ok(())
    }

    #[test]
    fn probe_distinguishes_legacy_unversioned_and_unknown_format_version_readonly() -> Result<()> {
        let legacy_dir = tempdir()?;
        let legacy_db_path = legacy_dir.path().join(DATABASE_FILE);
        {
            let db = Database::create(&legacy_db_path)?;
            let tx = db.begin_write()?;
            {
                let mut names = tx.open_table(LEGACY_NAMES)?;
                let mut files = tx.open_table(LEGACY_FILES)?;
                names.insert("old.bin", 2)?;
                files.insert(2, (0, 0))?;
            }
            tx.commit()?;
        }
        let before = fs::read(&legacy_db_path)?;
        assert_eq!(
            storage_error(&probe_metadata_dir(legacy_dir.path()).unwrap_err()),
            Some(StorageError::LegacyUnversioned)
        );
        assert_eq!(fs::read(&legacy_db_path)?, before);

        let future_dir = tempdir()?;
        let future_db_path = future_dir.path().join(DATABASE_FILE);
        fs::File::create_new(future_dir.path().join(METADATA_LOCK_FILE))?;
        {
            let db = Database::create(&future_db_path)?;
            let tx = db.begin_write()?;
            {
                let mut sb = tx.open_table(SUPERBLOCK)?;
                sb.insert(SUPERBLOCK_KEY_VERSION, 99u32.to_le_bytes().as_slice())?;
            }
            tx.commit()?;
        }
        let before_future = fs::read(&future_db_path)?;
        assert_eq!(
            storage_error(&probe_metadata_dir(future_dir.path()).unwrap_err()),
            Some(StorageError::UnsupportedVersion)
        );
        assert_eq!(fs::read(&future_db_path)?, before_future);
        Ok(())
    }

    #[test]
    fn crash_backend_preserves_durable_root_across_sync_eio_and_allows_retry() -> Result<()> {
        let dir = tempdir()?;
        let cold = tempdir()?;
        let id = test_identity();
        let db_path = dir.path().join(DATABASE_FILE);
        fs::File::create_new(dir.path().join(METADATA_LOCK_FILE))?;
        let inode = {
            let store = Store::create_v1(&db_path, &id, 0, 0, Timestamp::now())?;
            let inode = store.create_file("doc.bin")?;
            store.write(inode, 0, b"baseline")?;
            inode
        };

        let (backend, ctrl) = CrashStorageBackend::from_file(&db_path)?;
        let store = Store::open_with_backend_v1(backend)?;

        ctrl.inject_next_sync_error();
        let err = store.write(inode, 0, b"FAILED!!").unwrap_err();
        assert_eq!(storage_error(&err), Some(StorageError::IoError));

        let cold_err_dir = cold.path().join("after-eio");
        ctrl.export_durable_to_dir(&cold_err_dir)?;
        let reopened_err = Store::open_readonly_v1(&cold_err_dir.join(DATABASE_FILE))?;
        assert_eq!(reopened_err.read(inode, 0, 32, no_zone)?, b"baseline");
        drop(reopened_err);

        assert_eq!(
            storage_error(&store.write(inode, 0, b"still-latched").unwrap_err()),
            Some(StorageError::IoError)
        );
        drop(store);

        let (retry_backend, retry_ctrl) =
            CrashStorageBackend::from_file(&cold_err_dir.join(DATABASE_FILE))?;
        let retry_store = Store::open_with_backend_v1(retry_backend)?;
        assert_eq!(retry_store.read(inode, 0, 32, no_zone)?, b"baseline");
        retry_store.write(inode, 0, b"recovered")?;
        let cold_ok_dir = cold.path().join("after-retry");
        retry_ctrl.export_durable_to_dir(&cold_ok_dir)?;
        let reopened_ok = Store::open_readonly_v1(&cold_ok_dir.join(DATABASE_FILE))?;
        assert_eq!(reopened_ok.read(inode, 0, 32, no_zone)?, b"recovered");
        Ok(())
    }
}
