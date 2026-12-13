//! Format v1 on-disk geometry manifest (`SMRZBD02`) and 4 KiB identity header (`HMPOOLID`).

use std::fmt;
use std::fs::{self, File};
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result};
use uuid::Uuid;

use crate::checksum::Sha256;
use crate::error::{StorageError, err_with_kind};

pub const FORMAT_VERSION_V1: u32 = 1;
pub const ALIGN: u64 = 4096;
pub const ALIGN_U32: u32 = 4096;
pub const IDENTITY_ZONE_DEFAULT: u32 = 0;
pub const FIRST_DATA_ZONE_DEFAULT: u32 = 1;

pub const GEOMETRY_FILE: &str = "zbd.geometry";
pub const DEVICE_LOCK_FILE: &str = "device.lock";
pub const LEGACY_INSTANCE_LOCK_FILE: &str = "instance.lock";

pub const LEGACY_GEOMETRY_MAGIC: &[u8; 8] = b"SMRZBD01";
pub const GEOMETRY_MAGIC_V1: &[u8; 8] = b"SMRZBD02";
pub const GEOMETRY_LEN_V1: usize = 48;

pub const IDENTITY_MAGIC: &[u8; 8] = b"HMPOOLID";
pub const IDENTITY_HEADER_LEN: usize = 4096;
pub const MAX_DEVICE_ID_BYTES: usize = 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ZoneGeometry {
    pub format_version: u32,
    pub zones: u32,
    pub zone_capacity: u64,
    pub identity_zone: u32,
    pub first_data_zone: u32,
    pub align_bytes: u32,
}

impl ZoneGeometry {
    pub fn new_v1(zones: u32, zone_capacity: u64) -> Result<Self> {
        if zones < 2 {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                format!(
                    "Format v1 至少需要 2 个 Zone（Zone 0 保留为身份区，Zone 1 起为数据区），当前 zones={zones}"
                ),
            ));
        }
        if zone_capacity == 0 || !zone_capacity.is_multiple_of(ALIGN) {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                format!(
                    "单 Zone 容量必须是 {ALIGN} 字节的正整数倍，当前 zone_capacity={zone_capacity}"
                ),
            ));
        }
        if zone_capacity < IDENTITY_HEADER_LEN as u64 {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                format!("单 Zone 容量不能小于盘上身份头大小 {IDENTITY_HEADER_LEN} 字节"),
            ));
        }
        if u64::from(zones).checked_mul(zone_capacity).is_none() {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                format!("总物理容量超出 u64 范围：zones={zones} × zone_capacity={zone_capacity}"),
            ));
        }
        Ok(Self {
            format_version: FORMAT_VERSION_V1,
            zones,
            zone_capacity,
            identity_zone: IDENTITY_ZONE_DEFAULT,
            first_data_zone: FIRST_DATA_ZONE_DEFAULT,
            align_bytes: ALIGN_U32,
        })
    }

    pub fn validate(&self) -> Result<()> {
        if self.format_version != FORMAT_VERSION_V1 {
            return Err(err_with_kind(
                StorageError::UnsupportedVersion,
                format!(
                    "不支持的盘几何格式版本 format_version={}（当前支持 v{FORMAT_VERSION_V1}）",
                    self.format_version
                ),
            ));
        }
        if self.align_bytes != ALIGN_U32 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!(
                    "无效的对齐粒度 align_bytes={}（预期 {ALIGN_U32}）",
                    self.align_bytes
                ),
            ));
        }
        if self.zones < 2
            || self.identity_zone != IDENTITY_ZONE_DEFAULT
            || self.first_data_zone != FIRST_DATA_ZONE_DEFAULT
            || self.first_data_zone >= self.zones
            || self.zone_capacity == 0
            || !self
                .zone_capacity
                .is_multiple_of(u64::from(self.align_bytes))
            || u64::from(self.zones)
                .checked_mul(self.zone_capacity)
                .is_none()
        {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("无效的盘几何参数：{self:?}"),
            ));
        }
        Ok(())
    }

    pub fn data_zone_count(&self) -> u32 {
        self.zones.saturating_sub(self.first_data_zone)
    }

    pub fn encode(&self) -> [u8; GEOMETRY_LEN_V1] {
        let mut buf = [0u8; GEOMETRY_LEN_V1];
        buf[0..8].copy_from_slice(GEOMETRY_MAGIC_V1);
        buf[8..12].copy_from_slice(&self.format_version.to_le_bytes());
        buf[12..16].copy_from_slice(&self.zones.to_le_bytes());
        buf[16..24].copy_from_slice(&self.zone_capacity.to_le_bytes());
        buf[24..28].copy_from_slice(&self.identity_zone.to_le_bytes());
        buf[28..32].copy_from_slice(&self.first_data_zone.to_le_bytes());
        buf[32..36].copy_from_slice(&self.align_bytes.to_le_bytes());
        // 36..40 reserved = 0
        let digest = Sha256::digest(&buf[0..40]);
        buf[40..48].copy_from_slice(&digest[0..8]);
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() >= 8 && &bytes[0..8] == LEGACY_GEOMETRY_MAGIC {
            return Err(err_with_kind(
                StorageError::LegacyUnversioned,
                "检测到旧版无版本原型盘几何清单（SMRZBD01），首版 Format v1 不兼容旧原型，请重新初始化新实例",
            ));
        }
        if bytes.len() < 12 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!(
                    "盘几何清单长度过短（{} 字节），可能初始化未完成或已损坏",
                    bytes.len()
                ),
            ));
        }
        if &bytes[0..8] != GEOMETRY_MAGIC_V1 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                "未知或损坏的盘几何清单魔数",
            ));
        }
        let version = u32::from_le_bytes(bytes[8..12].try_into()?);
        if version != FORMAT_VERSION_V1 {
            return Err(err_with_kind(
                StorageError::UnsupportedVersion,
                format!("不支持的盘几何格式版本 v{version}（当前仅支持 v{FORMAT_VERSION_V1}）"),
            ));
        }
        if bytes.len() != GEOMETRY_LEN_V1 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!(
                    "盘几何清单长度无效：实际 {} 字节，预期 {GEOMETRY_LEN_V1} 字节",
                    bytes.len()
                ),
            ));
        }
        let expected = Sha256::digest(&bytes[0..40]);
        if bytes[40..48] != expected[0..8] {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                "盘几何清单校验和不匹配，文件可能已损坏",
            ));
        }
        let reserved = u32::from_le_bytes(bytes[36..40].try_into()?);
        if reserved != 0 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("盘几何清单保留字段非零：{reserved}"),
            ));
        }
        let geom = Self {
            format_version: version,
            zones: u32::from_le_bytes(bytes[12..16].try_into()?),
            zone_capacity: u64::from_le_bytes(bytes[16..24].try_into()?),
            identity_zone: u32::from_le_bytes(bytes[24..28].try_into()?),
            first_data_zone: u32::from_le_bytes(bytes[28..32].try_into()?),
            align_bytes: u32::from_le_bytes(bytes[32..36].try_into()?),
        };
        geom.validate()?;
        Ok(geom)
    }

    pub fn load_from_path(path: &Path) -> Result<Self> {
        let meta = fs::symlink_metadata(path).map_err(|err| {
            let kind = if err.kind() == std::io::ErrorKind::NotFound {
                StorageError::MissingMetadataFile
            } else {
                StorageError::IoError
            };
            anyhow::Error::new(kind)
                .context(format!("读取盘几何清单 {} 失败：{err}", path.display()))
        })?;
        if !meta.is_file() {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("盘几何清单不是普通文件：{}", path.display()),
            ));
        }
        let mut bytes = Vec::new();
        File::open(path)
            .with_context(|| format!("打开盘几何清单 {}", path.display()))?
            .read_to_end(&mut bytes)
            .with_context(|| format!("读取盘几何清单 {}", path.display()))?;
        Self::decode(&bytes)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OnDiskIdentity {
    pub format_version: u32,
    pub instance_uuid: Uuid,
    pub geometry: ZoneGeometry,
    pub created_at_secs: u64,
    pub device_id: String,
}

impl fmt::Display for OnDiskIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "uuid={} device_id={} zones={} zone_capacity={} identity_zone={} first_data_zone={}",
            self.instance_uuid,
            self.device_id,
            self.geometry.zones,
            self.geometry.zone_capacity,
            self.geometry.identity_zone,
            self.geometry.first_data_zone
        )
    }
}

impl OnDiskIdentity {
    pub fn new_v1(
        instance_uuid: Uuid,
        geometry: ZoneGeometry,
        created_at_secs: u64,
        device_id: String,
    ) -> Result<Self> {
        geometry.validate()?;
        if device_id.trim().is_empty() {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                "device_id 不能为空",
            ));
        }
        if device_id.len() > MAX_DEVICE_ID_BYTES {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                format!(
                    "device_id 长度 {} 超过上限 {MAX_DEVICE_ID_BYTES} 字节",
                    device_id.len()
                ),
            ));
        }
        if device_id.contains('\0') {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                "device_id 不能包含 NUL 字节",
            ));
        }
        Ok(Self {
            format_version: FORMAT_VERSION_V1,
            instance_uuid,
            geometry,
            created_at_secs,
            device_id,
        })
    }

    pub fn encode(&self) -> Result<[u8; IDENTITY_HEADER_LEN]> {
        self.geometry.validate()?;
        if self.device_id.len() > MAX_DEVICE_ID_BYTES {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                "device_id 超过 256 字节上限",
            ));
        }
        let mut buf = [0u8; IDENTITY_HEADER_LEN];
        buf[0..8].copy_from_slice(IDENTITY_MAGIC);
        buf[8..12].copy_from_slice(&self.format_version.to_le_bytes());
        buf[12..16].copy_from_slice(&(IDENTITY_HEADER_LEN as u32).to_le_bytes());
        buf[16..32].copy_from_slice(self.instance_uuid.as_bytes());
        buf[32..36].copy_from_slice(&self.geometry.zones.to_le_bytes());
        buf[36..40].copy_from_slice(&self.geometry.identity_zone.to_le_bytes());
        buf[40..44].copy_from_slice(&self.geometry.first_data_zone.to_le_bytes());
        buf[44..48].copy_from_slice(&self.geometry.align_bytes.to_le_bytes());
        buf[48..56].copy_from_slice(&self.geometry.zone_capacity.to_le_bytes());
        buf[56..64].copy_from_slice(&self.created_at_secs.to_le_bytes());
        let id_bytes = self.device_id.as_bytes();
        buf[64..66].copy_from_slice(&(id_bytes.len() as u16).to_le_bytes());
        buf[66..66 + id_bytes.len()].copy_from_slice(id_bytes);
        let digest = Sha256::digest(&buf[0..IDENTITY_HEADER_LEN - 32]);
        buf[IDENTITY_HEADER_LEN - 32..IDENTITY_HEADER_LEN].copy_from_slice(&digest);
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 16 {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!(
                    "盘上身份区长度不足（{} 字节），初始化可能未完成或数据已损坏",
                    bytes.len()
                ),
            ));
        }
        if &bytes[0..8] != IDENTITY_MAGIC {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                "盘上身份区魔数无效，未检测到已同步的 HMPOOLID 身份头",
            ));
        }
        let version = u32::from_le_bytes(bytes[8..12].try_into()?);
        if version != FORMAT_VERSION_V1 {
            return Err(err_with_kind(
                StorageError::UnsupportedVersion,
                format!("不支持的盘上身份区格式版本 v{version}（当前仅支持 v{FORMAT_VERSION_V1}）"),
            ));
        }
        let header_len = u32::from_le_bytes(bytes[12..16].try_into()?) as usize;
        if header_len != IDENTITY_HEADER_LEN || bytes.len() != IDENTITY_HEADER_LEN {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!(
                    "盘上身份头长度不符：头声明 {header_len}，实际 {}，预期 {IDENTITY_HEADER_LEN}",
                    bytes.len()
                ),
            ));
        }
        let expected_sha = Sha256::digest(&bytes[0..IDENTITY_HEADER_LEN - 32]);
        if bytes[IDENTITY_HEADER_LEN - 32..IDENTITY_HEADER_LEN] != expected_sha {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                "盘上身份区 SHA-256 校验失败，可能初始化中断或介质损坏",
            ));
        }
        let uuid_bytes: [u8; 16] = bytes[16..32].try_into()?;
        let instance_uuid = Uuid::from_bytes(uuid_bytes);
        if instance_uuid.get_version() != Some(uuid::Version::Random) {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("盘上身份区 instance_uuid 非有效 UUID v4：{instance_uuid}"),
            ));
        }
        let zones = u32::from_le_bytes(bytes[32..36].try_into()?);
        let identity_zone = u32::from_le_bytes(bytes[36..40].try_into()?);
        let first_data_zone = u32::from_le_bytes(bytes[40..44].try_into()?);
        let align_bytes = u32::from_le_bytes(bytes[44..48].try_into()?);
        let zone_capacity = u64::from_le_bytes(bytes[48..56].try_into()?);
        let created_at_secs = u64::from_le_bytes(bytes[56..64].try_into()?);
        let device_id_len = u16::from_le_bytes(bytes[64..66].try_into()?) as usize;
        if device_id_len == 0 || device_id_len > MAX_DEVICE_ID_BYTES {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                format!("盘上身份区 device_id_len 无效：{device_id_len}"),
            ));
        }
        if bytes[66 + device_id_len..IDENTITY_HEADER_LEN - 32]
            .iter()
            .any(|&b| b != 0)
        {
            return Err(err_with_kind(
                StorageError::CorruptMetadata,
                "盘上身份区保留或填充区域包含非零字节",
            ));
        }
        let device_id = std::str::from_utf8(&bytes[66..66 + device_id_len])
            .map_err(|_| {
                err_with_kind(
                    StorageError::CorruptMetadata,
                    "盘上身份区 device_id 不是有效 UTF-8",
                )
            })?
            .to_owned();
        let geometry = ZoneGeometry {
            format_version: version,
            zones,
            zone_capacity,
            identity_zone,
            first_data_zone,
            align_bytes,
        };
        geometry.validate()?;
        Ok(Self {
            format_version: version,
            instance_uuid,
            geometry,
            created_at_secs,
            device_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::storage_error;

    #[test]
    fn geometry_roundtrip_and_version_diagnostics() -> Result<()> {
        let geom = ZoneGeometry::new_v1(4, 64 * 1024)?;
        let encoded = geom.encode();
        assert_eq!(ZoneGeometry::decode(&encoded)?, geom);

        // Legacy SMRZBD01 detected cleanly.
        let mut legacy = [0u8; 32];
        legacy[0..8].copy_from_slice(LEGACY_GEOMETRY_MAGIC);
        assert_eq!(
            storage_error(&ZoneGeometry::decode(&legacy).unwrap_err()),
            Some(StorageError::LegacyUnversioned)
        );

        // Unknown format version detected cleanly.
        let mut future = encoded;
        future[8..12].copy_from_slice(&2u32.to_le_bytes());
        assert_eq!(
            storage_error(&ZoneGeometry::decode(&future).unwrap_err()),
            Some(StorageError::UnsupportedVersion)
        );

        // Bit flip caught by checksum.
        let mut corrupted = encoded;
        corrupted[16] ^= 0x01;
        assert_eq!(
            storage_error(&ZoneGeometry::decode(&corrupted).unwrap_err()),
            Some(StorageError::CorruptMetadata)
        );
        Ok(())
    }

    #[test]
    fn identity_header_roundtrip_and_corruption_checks() -> Result<()> {
        let geom = ZoneGeometry::new_v1(6, 16 * 1024)?;
        let uuid = Uuid::new_v4();
        let id = OnDiskIdentity::new_v1(uuid, geom, 1_700_000_000, "sim-zbd:disk-a".into())?;
        let raw = id.encode()?;
        assert_eq!(raw.len(), IDENTITY_HEADER_LEN);
        assert_eq!(OnDiskIdentity::decode(&raw)?, id);

        let mut bad_ver = raw;
        bad_ver[8..12].copy_from_slice(&9u32.to_le_bytes());
        assert_eq!(
            storage_error(&OnDiskIdentity::decode(&bad_ver).unwrap_err()),
            Some(StorageError::UnsupportedVersion)
        );

        let mut flipped = raw;
        flipped[20] ^= 0x80;
        assert_eq!(
            storage_error(&OnDiskIdentity::decode(&flipped).unwrap_err()),
            Some(StorageError::CorruptMetadata)
        );
        Ok(())
    }
}
