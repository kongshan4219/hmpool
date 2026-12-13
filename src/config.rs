//! Frozen TOML configuration (config_version = 1) and path validation for single-disk instances.

use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};

use crate::error::{StorageError, err_with_kind};

pub const CONFIG_VERSION: u32 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PoolConfig {
    #[serde(default)]
    pub config_version: Option<u32>,
    #[serde(default)]
    pub disks: Vec<DiskConfig>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DiskConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub device: String,
    pub metadata: String,
    pub mount: String,
}

impl DiskConfig {
    pub fn display_label(&self) -> String {
        self.name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("mount={}", self.mount.trim()))
    }

    pub fn device_path(&self) -> Result<PathBuf> {
        validate_non_empty_path(&self.device, "device")
    }

    pub fn metadata_path(&self) -> Result<PathBuf> {
        validate_non_empty_path(&self.metadata, "metadata")
    }

    pub fn mount_path(&self) -> Result<PathBuf> {
        validate_non_empty_path(&self.mount, "mount")
    }
}

/// Lexically normalizes a path (resolving `.` and collapsing redundant separators; using
/// `fs::canonicalize` when the path exists) so duplicate config targets and overlapping
/// init targets are compared consistently even before creation.
pub fn normalize_path_identity(path: &Path) -> Result<PathBuf> {
    if let Ok(canonical) = fs::canonicalize(path) {
        return Ok(canonical);
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("读取当前工作目录失败")?
            .join(path)
    };
    let mut remaining_links = 40;
    normalize_prospective(&abs, &mut remaining_links)
}

// Follow links even if their target is about to be created by init. Merely
// canonicalizing the deepest existing directory would miss a dangling mount alias to MA.
fn normalize_prospective(abs: &Path, remaining_links: &mut usize) -> Result<PathBuf> {
    let mut out = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => continue,
            Component::ParentDir => {
                out.pop();
                continue;
            }
            Component::Prefix(_) => {
                out.push(comp.as_os_str());
                continue;
            }
            other => out.push(other.as_os_str()),
        }
        if let Ok(canonical) = fs::canonicalize(&out) {
            out = canonical;
        } else if out.is_symlink() {
            if *remaining_links == 0 {
                return Err(err_with_kind(
                    StorageError::InvalidPath,
                    format!("符号链接层数过多：{}", abs.display()),
                ));
            }
            let target = fs::read_link(&out)?;
            out.pop();
            *remaining_links -= 1;
            out = normalize_prospective(&out.join(target), remaining_links)?;
        }
    }
    Ok(out)
}

impl PoolConfig {
    pub fn load(path: &Path) -> Result<Self> {
        validate_non_empty_path_ref(path, "config")?;
        let text = fs::read_to_string(path).map_err(|err| {
            let kind = if err.kind() == io::ErrorKind::NotFound {
                StorageError::MissingPath
            } else {
                StorageError::IoError
            };
            anyhow::Error::new(kind).context(format!("读取配置文件 {} 失败：{err}", path.display()))
        })?;
        Self::parse_toml(&text).with_context(|| format!("解析配置文件 {} 失败", path.display()))
    }

    pub fn parse_toml(text: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(text).map_err(|err| {
            err_with_kind(
                StorageError::InvalidPath,
                format!("配置文件 TOML 语法或字段无效：{err}"),
            )
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn to_toml_string(&self) -> Result<String> {
        self.validate()?;
        toml::to_string_pretty(self).context("序列化配置 TOML 失败")
    }

    pub fn validate(&self) -> Result<()> {
        match self.config_version {
            Some(CONFIG_VERSION) => {}
            Some(other) => {
                return Err(err_with_kind(
                    StorageError::UnsupportedVersion,
                    format!(
                        "不支持的配置版本 config_version={other}，当前仅支持 config_version={CONFIG_VERSION}"
                    ),
                ));
            }
            None => {
                return Err(err_with_kind(
                    StorageError::UnsupportedVersion,
                    format!(
                        "配置文件缺少必填字段 config_version（当前仅支持 config_version={CONFIG_VERSION}）"
                    ),
                ));
            }
        }
        if self.disks.is_empty() {
            return Err(err_with_kind(
                StorageError::InvalidPath,
                "配置文件必须至少包含一条 [[disks]] 记录",
            ));
        }
        let mut seen_names = HashSet::new();
        let mut seen_mounts = HashSet::new();
        for (idx, disk) in self.disks.iter().enumerate() {
            if let Some(name) = &disk.name {
                let trimmed = name.trim();
                if trimmed.is_empty() {
                    return Err(err_with_kind(
                        StorageError::InvalidPath,
                        format!("disks[{idx}].name 不能为空白字符串"),
                    ));
                }
                if !seen_names.insert(trimmed.to_owned()) {
                    return Err(err_with_kind(
                        StorageError::InvalidPath,
                        format!("配置文件中存在重复的磁盘名 name=\"{trimmed}\""),
                    ));
                }
            }
            validate_non_empty_path(&disk.device, &format!("disks[{idx}].device"))?;
            validate_non_empty_path(&disk.metadata, &format!("disks[{idx}].metadata"))?;
            let mount_path = validate_non_empty_path(&disk.mount, &format!("disks[{idx}].mount"))?;
            let mount_identity = normalize_path_identity(&mount_path)?;
            if !seen_mounts.insert(mount_identity) {
                return Err(err_with_kind(
                    StorageError::InvalidPath,
                    format!(
                        "配置文件中存在重复的挂载目录 mount=\"{}\"",
                        disk.mount.trim()
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Selects a single disk entry from the configuration.
    /// - When `selector` is `None`, succeeds only if exactly one disk is configured.
    /// - When `selector` is `Some(key)`, matches by trimmed `name` first, then by normalized `mount` path.
    pub fn select_disk(&self, selector: Option<&str>) -> Result<&DiskConfig> {
        self.validate()?;
        match selector {
            None => {
                if self.disks.len() == 1 {
                    Ok(&self.disks[0])
                } else {
                    Err(err_with_kind(
                        StorageError::InvalidPath,
                        format!(
                            "配置文件包含 {} 条 [[disks]] 记录，请通过 --disk 指定目标盘名称或挂载路径",
                            self.disks.len()
                        ),
                    ))
                }
            }
            Some(key) => {
                let key = key.trim();
                if key.is_empty() {
                    return Err(err_with_kind(
                        StorageError::InvalidPath,
                        "--disk 不能为空白",
                    ));
                }
                if let Some(found) = self
                    .disks
                    .iter()
                    .find(|d| d.name.as_deref().map(str::trim) == Some(key))
                {
                    return Ok(found);
                }
                if let Some(found) = self.disks.iter().find(|d| d.mount.trim() == key) {
                    return Ok(found);
                }
                if let Ok(key_norm) = normalize_path_identity(Path::new(key))
                    && let Some(found) = self.disks.iter().find(|d| {
                        normalize_path_identity(Path::new(d.mount.trim()))
                            .map(|p| p == key_norm)
                            .unwrap_or(false)
                    })
                {
                    return Ok(found);
                }
                Err(err_with_kind(
                    StorageError::MissingPath,
                    format!("配置文件中未找到匹配 --disk \"{key}\" 的记录"),
                ))
            }
        }
    }

    /// Check the selected prospective layout without requiring or creating any directory.
    pub fn check_init_layout(&self, disk: &DiskConfig) -> Result<()> {
        let device = normalize_path_identity(&disk.device_path()?)?;
        let metadata = normalize_path_identity(&disk.metadata_path()?)?;
        let mount = normalize_path_identity(&disk.mount_path()?)?;
        ensure_three_distinct_dirs(&device, &metadata, &mount)?;
        #[cfg(target_os = "linux")]
        isolated_control_directory(
            self.all_protected_paths()
                .iter()
                .chain([&device, &metadata, &mount]),
        )?;
        Ok(())
    }

    /// Existing storage and mount paths across the whole pool, including Linux block nodes.
    pub fn all_protected_paths(&self) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        for disk in &self.disks {
            for raw in [&disk.device, &disk.metadata, &disk.mount] {
                let p = Path::new(raw.trim());
                if !p.as_os_str().is_empty()
                    && let Ok(c) = fs::canonicalize(p)
                    && (c.is_dir() || is_block_device(&c))
                {
                    paths.push(c);
                }
            }
        }
        paths
    }

    pub fn all_protected_dirs(&self) -> Vec<PathBuf> {
        self.all_protected_paths()
            .into_iter()
            .filter(|p| p.is_dir())
            .collect()
    }
}

/// Backend discriminator, not path validation: missing/inaccessible paths keep their usual diagnostics.
/// `metadata` follows stable `/dev/disk/by-id` symlinks without opening the device.
pub fn is_block_device(path: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::FileTypeExt;
        fs::metadata(path).is_ok_and(|m| m.file_type().is_block_device())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        false
    }
}

/// A missing Linux device name is not a request to create a simulated disk. Do not
/// reserve the whole /dev tree: e.g. /dev/shm/sim is a legitimate simulation directory.
#[cfg(target_os = "linux")]
pub fn reject_missing_device_node(path: &Path) -> Result<()> {
    if let Err(err) = fs::symlink_metadata(path)
        && err.kind() == io::ErrorKind::NotFound
    {
        let candidate = normalize_path_identity(path)?;
        let dev = Path::new("/dev");
        let by_id = normalize_path_identity(&dev.join("disk/by-id"))?;
        if candidate.parent() == Some(dev) || candidate.starts_with(by_id) {
            return Err(err_with_kind(
                StorageError::MissingPath,
                format!(
                    "设备节点不存在，拒绝创建模拟盘目录 {}：{err}",
                    path.display()
                ),
            ));
        }
    }
    Ok(())
}

/// Mount compares canonical paths for isolation. Only simulated directories use that
/// snapshot for subsequent opens; a block claim must resolve the configured name afresh.
#[derive(Debug)]
pub struct MountDevicePaths {
    pub canonical: PathBuf,
    pub access: PathBuf,
}

pub fn resolve_existing_device(path: &Path) -> Result<MountDevicePaths> {
    if is_block_device(path) {
        Ok(MountDevicePaths {
            canonical: fs::canonicalize(path)
                .with_context(|| format!("解析块设备 {}", path.display()))?,
            access: std::path::absolute(path)?,
        })
    } else {
        let canonical = resolve_existing_dir(path, "device")?;
        Ok(MountDevicePaths {
            access: canonical.clone(),
            canonical,
        })
    }
}

#[cfg(target_os = "linux")]
pub fn control_directory() -> PathBuf {
    let uid = unsafe { libc::geteuid() };
    PathBuf::from(format!("/tmp/hmpool-control-{uid}"))
}

/// Check canonical (or prospective normalized) instance paths without creating the registry.
#[cfg(target_os = "linux")]
pub fn isolated_control_directory(
    paths: impl IntoIterator<Item = impl AsRef<Path>>,
) -> Result<PathBuf> {
    let root = normalize_path_identity(&control_directory())?;
    for path in paths {
        ensure_distinct_dirs(path.as_ref(), "实例路径", &root, "控制目录")?;
    }
    Ok(root)
}

pub fn validate_non_empty_path(raw: &str, label: &str) -> Result<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(err_with_kind(
            StorageError::InvalidPath,
            format!("{label} 路径不能为空"),
        ));
    }
    if trimmed.contains('\0') {
        return Err(err_with_kind(
            StorageError::InvalidPath,
            format!("{label} 路径包含非法 NUL 字节"),
        ));
    }
    Ok(PathBuf::from(trimmed))
}

pub fn validate_non_empty_path_ref(path: &Path, label: &str) -> Result<()> {
    if path.as_os_str().is_empty() {
        return Err(err_with_kind(
            StorageError::InvalidPath,
            format!("{label} 路径不能为空"),
        ));
    }
    if let Some(s) = path.to_str()
        && s.trim().is_empty()
    {
        return Err(err_with_kind(
            StorageError::InvalidPath,
            format!("{label} 路径不能为空白"),
        ));
    }
    Ok(())
}

/// Resolves an existing directory path (following symlinks) without creating or mutating anything.
/// Distinguishes empty path, dangling symlink, missing path (ENOENT), and non-directory targets.
pub fn resolve_existing_dir(path: &Path, label: &str) -> Result<PathBuf> {
    validate_non_empty_path_ref(path, label)?;
    let sym = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) => {
            let kind = if err.kind() == io::ErrorKind::NotFound {
                StorageError::MissingPath
            } else {
                StorageError::IoError
            };
            return Err(anyhow::Error::new(kind).context(format!(
                "{label} 路径不存在或不可访问 {}：{err}",
                path.display()
            )));
        }
    };
    let is_symlink = sym.file_type().is_symlink();
    let canonical = match fs::canonicalize(path) {
        Ok(p) => p,
        Err(err) => {
            let kind = if err.kind() == io::ErrorKind::NotFound {
                StorageError::MissingPath
            } else {
                StorageError::IoError
            };
            let detail = if is_symlink {
                format!(
                    "{label} 为悬空符号链接 {}（目标缺失）：{err}",
                    path.display()
                )
            } else {
                format!("{label} 无法解析 {}：{err}", path.display())
            };
            return Err(anyhow::Error::new(kind).context(detail));
        }
    };
    let meta = fs::metadata(&canonical)
        .with_context(|| format!("检查 {label} 目录属性失败：{}", canonical.display()))?;
    if !meta.is_dir() {
        return Err(err_with_kind(
            StorageError::NotDirectory,
            format!("{label} 不是目录：{}", path.display()),
        ));
    }
    Ok(canonical)
}

/// Ensures two normalized/canonicalized storage paths do not coincide or contain one another.
pub fn ensure_distinct_dirs(a: &Path, label_a: &str, b: &Path, label_b: &str) -> Result<()> {
    if a == b || a.starts_with(b) || b.starts_with(a) {
        return Err(err_with_kind(
            StorageError::InvalidPath,
            format!(
                "{label_a}（{}）与 {label_b}（{}）必须是彼此独立且互不包含的路径",
                a.display(),
                b.display()
            ),
        ));
    }
    Ok(())
}

/// Ensures `device`, `metadata`, and `mount` are pairwise distinct and non-nested.
pub fn ensure_three_distinct_dirs(device: &Path, metadata: &Path, mount: &Path) -> Result<()> {
    ensure_distinct_dirs(device, "device", metadata, "metadata")?;
    ensure_distinct_dirs(device, "device", mount, "mount")?;
    ensure_distinct_dirs(metadata, "metadata", mount, "mount")?;
    Ok(())
}

/// Checks whether an existing directory is completely empty without modifying it.
pub fn is_dir_empty(dir: &Path) -> Result<bool> {
    let mut entries =
        fs::read_dir(dir).with_context(|| format!("读取目录 {} 失败", dir.display()))?;
    Ok(entries.next().transpose()?.is_none())
}

/// Synchronizes directory entries on Unix platforms so newly created files/subdirs are durable across power loss.
pub fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        fs::File::open(dir)
            .with_context(|| format!("打开目录以同步 {}", dir.display()))?
            .sync_all()
            .with_context(|| format!("同步目录 {}", dir.display()))?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

/// Validates a single target directory for `init` strictly without creating or mutating anything.
/// Returns its normalized identity path for overlap checking prior to creation.
pub fn precheck_init_dir(path: &Path, label: &str) -> Result<PathBuf> {
    validate_non_empty_path_ref(path, label)?;
    match fs::symlink_metadata(path) {
        Ok(sym) => {
            if sym.file_type().is_symlink() {
                let target = fs::canonicalize(path).map_err(|err| {
                    err_with_kind(
                        StorageError::MissingPath,
                        format!("{label} 为悬空符号链接 {}：{err}", path.display()),
                    )
                })?;
                if !target.is_dir() {
                    return Err(err_with_kind(
                        StorageError::NotDirectory,
                        format!("{label} 符号链接目标不是目录：{}", path.display()),
                    ));
                }
                if !is_dir_empty(&target)? {
                    return Err(err_with_kind(
                        StorageError::AlreadyExists,
                        format!("{label} 目录非空，拒绝覆盖初始化：{}", path.display()),
                    ));
                }
                Ok(target)
            } else if sym.is_dir() {
                let canonical = fs::canonicalize(path)
                    .with_context(|| format!("解析目录 {}", path.display()))?;
                if !is_dir_empty(&canonical)? {
                    return Err(err_with_kind(
                        StorageError::AlreadyExists,
                        format!("{label} 目录非空，拒绝覆盖初始化：{}", path.display()),
                    ));
                }
                Ok(canonical)
            } else {
                Err(err_with_kind(
                    StorageError::NotDirectory,
                    format!("{label} 已存在且不是目录：{}", path.display()),
                ))
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            // Verify parent directory exists so init won't create one side and fail on the other.
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let canonical_parent = resolve_existing_dir(parent, &format!("{label} 父目录"))?;
            let name = path.file_name().ok_or_else(|| {
                err_with_kind(
                    StorageError::InvalidPath,
                    format!("{label} 路径缺少有效目录名：{}", path.display()),
                )
            })?;
            Ok(canonical_parent.join(name))
        }
        Err(err) => Err(anyhow::Error::new(StorageError::IoError)
            .context(format!("检查 {label} 路径 {} 失败：{err}", path.display()))),
    }
}

/// Side-effect-free pre-check of both `device` and `metadata` target paths before `init` creates
/// any directory on disk. Rejects non-empty dirs, missing parents, and identical/nested paths.
pub fn validate_init_target_pair(device: &Path, metadata: &Path) -> Result<()> {
    let dev_norm = precheck_init_dir(device, "device")?;
    let meta_norm = precheck_init_dir(metadata, "metadata")?;
    ensure_distinct_dirs(&dev_norm, "device", &meta_norm, "metadata")?;
    Ok(())
}

/// Prepares a target directory for `init`: creates it if missing and **durably syncs its parent
/// directory** (propagating any error, including for single-component relative paths whose parent
/// is `.`). Call `validate_init_target_pair` first so invalid parameters leave zero directories behind.
pub fn prepare_empty_dir_for_init(path: &Path, label: &str) -> Result<PathBuf> {
    let _ = precheck_init_dir(path, label)?;
    match fs::symlink_metadata(path) {
        Ok(_) => {
            fs::canonicalize(path).map_err(|e| anyhow!("解析目录 {} 失败：{e}", path.display()))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            fs::create_dir(path)
                .with_context(|| format!("创建新的 {label} 目录 {}", path.display()))?;
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            sync_dir(parent)?;
            let canonical = fs::canonicalize(path)
                .map_err(|e| anyhow!("解析新建目录 {} 失败：{e}", path.display()))?;
            sync_dir(&canonical)?;
            Ok(canonical)
        }
        Err(err) => Err(anyhow::Error::new(StorageError::IoError)
            .context(format!("检查 {label} 路径 {} 失败：{err}", path.display()))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::storage_error;
    use tempfile::tempdir;

    #[test]
    fn parses_valid_v1_config_and_selects_disks() -> Result<()> {
        let toml_text = r#"
config_version = 1

[[disks]]
name = "disk-a"
device = "/var/hmpool/da"
metadata = "/var/hmpool/ma"
mount = "/mnt/a"

[[disks]]
name = "disk-b"
device = "/var/hmpool/db"
metadata = "/var/hmpool/mb"
mount = "/mnt/b"
"#;
        let cfg = PoolConfig::parse_toml(toml_text)?;
        assert_eq!(cfg.disks.len(), 2);
        assert!(cfg.select_disk(None).is_err());
        assert_eq!(cfg.select_disk(Some("disk-a"))?.device, "/var/hmpool/da");
        assert_eq!(cfg.select_disk(Some("/mnt/b"))?.metadata, "/var/hmpool/mb");
        assert_eq!(
            storage_error(&cfg.select_disk(Some("missing")).unwrap_err()),
            Some(StorageError::MissingPath)
        );
        Ok(())
    }

    #[test]
    fn rejects_empty_paths_missing_version_duplicate_names_and_mount_aliases() -> Result<()> {
        let empty_meta = r#"
config_version = 1
[[disks]]
device = "/a"
metadata = "   "
mount = "/m"
"#;
        assert_eq!(
            storage_error(&PoolConfig::parse_toml(empty_meta).unwrap_err()),
            Some(StorageError::InvalidPath)
        );

        let missing_ver = r#"
[[disks]]
device = "/a"
metadata = "/b"
mount = "/m"
"#;
        assert_eq!(
            storage_error(&PoolConfig::parse_toml(missing_ver).unwrap_err()),
            Some(StorageError::UnsupportedVersion)
        );

        let bad_ver = r#"
config_version = 99
[[disks]]
device = "/a"
metadata = "/b"
mount = "/m"
"#;
        assert_eq!(
            storage_error(&PoolConfig::parse_toml(bad_ver).unwrap_err()),
            Some(StorageError::UnsupportedVersion)
        );

        let tmp = tempdir()?;
        let mnt = tmp.path().join("mnt");
        fs::create_dir(&mnt)?;
        let alias_mount = format!(
            "config_version = 1\n[[disks]]\nname = \"a\"\ndevice = \"{}\"\nmetadata = \"{}\"\nmount = \"{}\"\n[[disks]]\nname = \"b\"\ndevice = \"{}\"\nmetadata = \"{}\"\nmount = \"{}\"\n",
            tmp.path()
                .join("da")
                .display()
                .to_string()
                .replace('\\', "/"),
            tmp.path()
                .join("ma")
                .display()
                .to_string()
                .replace('\\', "/"),
            mnt.display().to_string().replace('\\', "/"),
            tmp.path()
                .join("db")
                .display()
                .to_string()
                .replace('\\', "/"),
            tmp.path()
                .join("mb")
                .display()
                .to_string()
                .replace('\\', "/"),
            format!("{}/.", mnt.display()).replace('\\', "/"),
        );
        assert_eq!(
            storage_error(&PoolConfig::parse_toml(&alias_mount).unwrap_err()),
            Some(StorageError::InvalidPath)
        );
        Ok(())
    }

    #[test]
    fn validate_init_target_pair_rejects_nested_paths_without_creating_directories() -> Result<()> {
        let tmp = tempdir()?;
        let da = tmp.path().join("da");
        fs::create_dir(&da)?;
        let nested_ma = da.join("ma");
        assert_eq!(
            storage_error(&validate_init_target_pair(&da, &nested_ma).unwrap_err()),
            Some(StorageError::InvalidPath)
        );
        // Must leave `da` completely untouched and empty.
        assert!(!nested_ma.exists());
        assert!(is_dir_empty(&da)?);
        Ok(())
    }

    #[test]
    fn non_block_targets_preserve_directory_diagnostics() -> Result<()> {
        let tmp = tempdir()?;
        let missing = tmp.path().join("absent");
        let file = tmp.path().join("regular");
        fs::write(&file, [])?;
        for path in [tmp.path(), &missing, &file] {
            assert!(!is_block_device(path));
        }
        assert_eq!(
            resolve_existing_device(tmp.path())?.canonical,
            tmp.path().canonicalize()?
        );
        assert_eq!(
            storage_error(&resolve_existing_device(&missing).unwrap_err()),
            Some(StorageError::MissingPath)
        );
        assert_eq!(
            storage_error(&resolve_existing_device(&file).unwrap_err()),
            Some(StorageError::NotDirectory)
        );
        #[cfg(target_os = "linux")]
        {
            let dangling = tmp.path().join("dangling");
            std::os::unix::fs::symlink(missing, &dangling)?;
            assert!(!is_block_device(&dangling));
            assert!(
                resolve_existing_device(&dangling)
                    .unwrap_err()
                    .to_string()
                    .contains("悬空符号链接")
            );
        }
        Ok(())
    }

    #[test]
    fn resolves_dirs_and_rejects_nested_or_nonempty_init_dirs() -> Result<()> {
        let tmp = tempdir()?;
        let da = tmp.path().join("da");
        let ma = tmp.path().join("ma");
        validate_init_target_pair(&da, &ma)?;
        let da_c = prepare_empty_dir_for_init(&da, "device")?;
        let ma_c = prepare_empty_dir_for_init(&ma, "metadata")?;
        ensure_distinct_dirs(&da_c, "device", &ma_c, "metadata")?;
        assert!(is_dir_empty(&da_c)?);

        let nested = da_c.join("sub");
        fs::create_dir(&nested)?;
        assert_eq!(
            storage_error(&ensure_distinct_dirs(&da_c, "device", &nested, "metadata").unwrap_err()),
            Some(StorageError::InvalidPath)
        );
        assert_eq!(
            storage_error(&prepare_empty_dir_for_init(&da, "device").unwrap_err()),
            Some(StorageError::AlreadyExists)
        );
        assert_eq!(
            storage_error(&resolve_existing_dir(&tmp.path().join("nope"), "metadata").unwrap_err()),
            Some(StorageError::MissingPath)
        );
        Ok(())
    }
}
