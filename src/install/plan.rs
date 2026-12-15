use super::discovery::Candidate;
use anyhow::{Context, Result, ensure};
use hmpool::config::{self, DiskConfig, PoolConfig};
use hmpool::zbd::InstallRegion;
use std::path::{Component, Path, PathBuf};
use std::{fs, io};

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Mode {
    Preview,
    New,
    Adopt,
    Force,
}

impl Mode {
    pub fn confirmation(self) -> Result<&'static str> {
        match self {
            Self::Preview => anyhow::bail!("只读预览不能执行安装"),
            Self::New => Ok("INIT"),
            Self::Adopt => Ok("ADOPT"),
            Self::Force => Ok("ERASE-ALL"),
        }
    }

    fn describe(self, region: InstallRegion) -> String {
        let (cnv, seq) = (region.conventional, region.geometry.zones);
        let action = if self == Self::Force {
            format!("危险！将清空整盘，操作不可撤销。清零 {cnv} 个常规区，重置 {seq} 个顺序区")
        } else {
            format!("保留 {cnv} 个常规区，拟映射 {seq} 个顺序区")
        };
        format!("{action}，单区可写 {}", size(region.geometry.zone_capacity))
    }
}

#[derive(Debug)]
pub(super) struct Settings {
    pub name: String,
    pub metadata: String,
    pub mount: String,
    pub cache_mib: u64,
    pub user: String,
    pub autostart: bool,
}

pub(super) fn check_name(name: &str) -> Result<()> {
    ensure!(
        name.len() <= 64
            && name.starts_with(|c: char| c.is_ascii_alphanumeric())
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-')),
        "实例名限 1–64 个英文字母、数字、_ 或 -，以字母或数字开头"
    );
    Ok(())
}

pub(super) fn cache_bytes(mib: u64) -> Result<u64> {
    mib.checked_mul(1024 * 1024)
        .filter(|&n| n > 0)
        .context("缓存须为正整数 MiB，换算字节不能溢出")
}

/// Unlike init, a preview may include several directories yet to be created.
pub(super) fn directory(raw: &str, label: &str) -> Result<PathBuf> {
    target_dir(raw, label, false)
}

pub(super) fn target_dir(raw: &str, label: &str, existing: bool) -> Result<PathBuf> {
    let path = Path::new(raw);
    ensure!(
        raw.trim() == raw
            && !raw.chars().any(char::is_control)
            && path.is_absolute()
            && !path.components().any(|c| c == Component::ParentDir),
        "{label}须为无首尾空白、不含 .. 和控制字符的绝对路径"
    );
    if existing {
        let dir = config::resolve_existing_dir(path, label)?;
        ensure!(
            dir.join("metadata.redb").is_file(),
            "接管须指定原 metadata.redb 所在目录"
        );
        return Ok(dir);
    }
    for ancestor in path.ancestors() {
        match fs::symlink_metadata(ancestor) {
            Ok(_) if ancestor == path => return config::precheck_init_dir(path, label),
            Ok(_) => {
                let root = config::resolve_existing_dir(ancestor, label)?;
                return Ok(root.join(path.strip_prefix(ancestor)?));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        }
    }
    anyhow::bail!("找不到{label}的父目录")
}

pub(super) fn size(bytes: u64) -> String {
    for (unit, scale) in [("TiB", 1u64 << 40), ("GiB", 1 << 30), ("MiB", 1 << 20)] {
        if bytes >= scale {
            if bytes.is_multiple_of(scale) {
                return format!("{} {unit}", bytes / scale);
            }
            return format!("{:.3} {unit}", bytes as f64 / scale as f64);
        }
    }
    format!("{bytes} B")
}

impl Settings {
    pub fn preview(
        &self,
        disk: &Candidate,
        region: InstallRegion,
        mounts: &[PathBuf],
        mode: Mode,
    ) -> Result<String> {
        let adopt = mode == Mode::Adopt;
        check_name(&self.name)?;
        ensure!(
            !self.user.is_empty()
                && !self
                    .user
                    .chars()
                    .any(|c| c.is_control() || c.is_whitespace()),
            "无效运行用户"
        );
        let cache = cache_bytes(self.cache_mib)?;
        let metadata = target_dir(&self.metadata, "元数据目录", adopt)?;
        let mount = directory(&self.mount, "挂载目录")?;
        ensure!(!mounts.contains(&mount), "挂载目录已被占用");
        config::ensure_distinct_dirs(&metadata, "元数据目录", &mount, "挂载目录")?;
        let cfg = PoolConfig {
            config_version: Some(config::CONFIG_VERSION),
            disks: vec![DiskConfig {
                name: Some(self.name.clone()),
                device: format!("/dev/mapper/hmpool-{}", self.name),
                metadata: self.metadata.clone(),
                mount: self.mount.clone(),
            }],
        };
        cfg.check_init_layout(&cfg.disks[0])?;
        let bytes =
            u64::from(region.geometry.data_zone_count() - 1) * region.geometry.zone_capacity;
        ensure!(
            disk.sectors == region.start_sector + region.len_sectors,
            "设备大小已变化，请重新选盘"
        );
        let creation_note = |dirs: &str| {
            format!(
                "# 确认安装后，向导会自动创建{dirs}，并将所有者设为 {}。\n",
                self.user
            )
        };
        let directory_note = match (metadata.try_exists()?, mount.try_exists()?) {
            (false, false) => creation_note("元数据目录和挂载目录"),
            (false, true) => creation_note("元数据目录"),
            (true, false) => creation_note("挂载目录"),
            (true, true) => String::new(),
        };
        Ok(format!(
            "# hmpool {}预览 · 未执行安装\n\
             # 数据盘  {}  /dev/{}  {}\n\
             # {}\n\
             # 映射起点 {}，长度 {}（单位为 512 字节扇区）\n\
             # 前台容量 {}（{} 字节，已扣除身份区和一个 GC 工作区）\n\
             # 运行用户 {}，开机自启 {}，待刷上限 {} MiB（{} 字节）\n\
             {directory_note}\n{}",
            match mode {
                Mode::Force => "强制初始化",
                Mode::Adopt => "接管",
                _ => "新实例",
            },
            disk.by_id.display(),
            disk.node,
            disk.model,
            mode.describe(region),
            region.start_sector,
            region.len_sectors,
            size(bytes),
            bytes,
            self.user,
            if self.autostart { "是" } else { "否" },
            self.cache_mib,
            cache,
            cfg.to_toml_string()?,
        ))
    }
}

#[derive(Debug)]
pub(super) struct Selection {
    pub disk: usize,
    pub region: InstallRegion,
    pub settings: Settings,
    pub text: String,
}

pub(super) fn wizard(
    disks: &[Candidate],
    mode: Mode,
    mut choose: impl FnMut(&[String]) -> Result<Option<usize>>,
    mut inspect: impl FnMut(&Candidate) -> Result<InstallRegion>,
    settings: impl FnOnce() -> Result<Option<(Settings, Vec<PathBuf>)>>,
) -> Result<Option<Selection>> {
    let mut labels: Vec<_> = disks
        .iter()
        .map(|d| {
            format!(
                "/dev/{}  {}  {}  {}",
                d.node,
                d.model,
                size(d.sectors.saturating_mul(512)),
                d.by_id.display()
            )
        })
        .collect();
    labels.push("退出".into());
    while let Some(index) = choose(&labels)? {
        let Some(disk) = disks.get(index) else { break };
        let region = match inspect(disk) {
            Ok(region) => region,
            Err(e) => {
                eprintln!("拒绝使用该盘  {e:#}");
                if disks.len() == 1 {
                    anyhow::bail!("没有通过预检的候选硬盘");
                }
                continue;
            }
        };
        eprintln!("{}", mode.describe(region));
        let Some((s, paths)) = settings()? else { break };
        let text = s.preview(disk, region, &paths, mode)?;
        ensure!(inspect(disk)? == region, "硬盘状态发生变化，请重新开始");
        return Ok(Some(Selection {
            disk: index,
            region,
            settings: s,
            text,
        }));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hmpool::{config::PoolConfig, zbd::ZoneGeometry};
    use std::{fs, path::Path};

    #[test]
    fn sizes_use_binary_units_for_disk_and_metadata_choices() {
        assert_eq!(size(42 << 30), "42 GiB");
        assert_eq!(size(256 << 20), "256 MiB");
        assert_eq!(size(13_859_322_593_280), "12.605 TiB");
    }

    fn example(root: &Path) -> (Settings, Candidate, InstallRegion) {
        let settings = Settings {
            name: "disk1".into(),
            metadata: root.join("RAID 空间/meta").display().to_string(),
            mount: root.join("data").display().to_string(),
            cache_mib: 64,
            user: "alice".into(),
            autostart: true,
        };
        let disk = Candidate {
            node: "sdb".into(),
            by_id: "/dev/disk/by-id/wwn-test".into(),
            dev: "8:16".into(),
            diskseq: Some(12),
            model: "Demo".into(),
            sectors: 6144,
        };
        let region = InstallRegion {
            conventional: 2,
            start_sector: 2048,
            len_sectors: 4096,
            geometry: ZoneGeometry::new_v1(4, 512 * 1024).unwrap(),
        };
        (settings, disk, region)
    }

    #[test]
    fn selection_and_cancel_only_probe_the_requested_device() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (s, disk, region) = example(dir.path());
        let mut other = example(dir.path()).1;
        other.node = "other".into();
        let disks = [other, disk];
        for choice in [None, Some(2)] {
            assert!(
                wizard(
                    &disks,
                    Mode::Preview,
                    |_| Ok(choice),
                    |_| panic!("unexpected probe"),
                    || panic!("unexpected prompt")
                )?
                .is_none()
            );
        }
        let mut probes = 0;
        let mut inspect = |d: &Candidate| {
            assert_eq!(d, &disks[1]);
            probes += 1;
            Ok(region)
        };
        assert!(
            wizard(
                &disks,
                Mode::Preview,
                |_| Ok(Some(1)),
                &mut inspect,
                || Ok(None)
            )?
            .is_none()
        );
        let text = wizard(
            &disks,
            Mode::Preview,
            |_| Ok(Some(1)),
            &mut inspect,
            || Ok(Some((s, vec![]))),
        )?
        .unwrap();
        assert!(text.text.contains("wwn-test"));
        assert_eq!(text.disk, 1);
        assert_eq!(text.region, region);
        assert_eq!(text.settings.name, "disk1");
        assert_eq!(probes, 3);
        assert_eq!(dir.path().read_dir()?.count(), 0);
        Ok(())
    }

    #[test]
    fn changed_disk_cannot_publish_a_stale_preview() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (s, disk, mut region) = example(dir.path());
        let result = wizard(
            &[disk],
            Mode::New,
            |_| Ok(Some(0)),
            |_| {
                let before = region;
                region.conventional += 1;
                Ok(before)
            },
            || Ok(Some((s, vec![]))),
        );
        assert!(result.unwrap_err().to_string().contains("变化"));
        Ok(())
    }

    #[test]
    fn preview_round_trips_v1_without_creating_anything() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (s, disk, r) = example(dir.path());
        let preview = s.preview(&disk, r, &[], Mode::New)?;
        let config = PoolConfig::parse_toml(&preview)?;
        let entry = config.select_disk(None)?;
        assert_eq!(entry.device, "/dev/mapper/hmpool-disk1");
        assert_eq!(entry.metadata, s.metadata);
        assert_eq!(entry.mount, s.mount);
        for value in [
            "wwn-test",
            "2048",
            "4096",
            "1048576",
            "67108864",
            "alice",
            "开机自启",
            "未执行",
        ] {
            assert!(preview.contains(value), "{preview}");
        }
        assert_eq!(dir.path().read_dir()?.count(), 0);
        Ok(())
    }

    #[test]
    fn only_force_uses_the_destructive_confirmation() -> Result<()> {
        assert!(Mode::Preview.confirmation().is_err());
        assert_eq!(Mode::New.confirmation()?, "INIT");
        assert_eq!(Mode::Adopt.confirmation()?, "ADOPT");
        assert_eq!(Mode::Force.confirmation()?, "ERASE-ALL");
        Ok(())
    }

    #[test]
    fn force_preview_warns_about_the_whole_disk_and_rejects_existing_metadata() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (s, disk, r) = example(dir.path());
        let preview = s.preview(&disk, r, &[], Mode::Force)?;
        for word in [
            "强制初始化",
            "清空整盘",
            "清零 2 个常规区",
            "重置 4 个顺序区",
            "不可撤销",
        ] {
            assert!(preview.contains(word), "{preview}");
        }
        assert!(!preview.contains("保留 2 个常规区"));
        PoolConfig::parse_toml(&preview)?;
        assert_eq!(dir.path().read_dir()?.count(), 0);
        fs::create_dir_all(&s.metadata)?;
        let db = Path::new(&s.metadata).join("metadata.redb");
        fs::write(&db, "old")?;
        assert!(s.preview(&disk, r, &[], Mode::Force).is_err());
        assert!(s.preview(&disk, r, &[], Mode::Adopt)?.contains("接管"));
        assert_eq!(fs::read(db)?, b"old");
        Ok(())
    }

    #[test]
    fn preview_explains_automatic_creation_only_for_missing_directories() -> Result<()> {
        for (has_meta, has_mount, expected) in [
            (false, false, Some("元数据目录和挂载目录")),
            (true, false, Some("挂载目录")),
            (false, true, Some("元数据目录")),
            (true, true, None),
        ] {
            let dir = tempfile::tempdir()?;
            let (s, disk, r) = example(dir.path());
            if has_meta {
                fs::create_dir_all(&s.metadata)?;
            }
            if has_mount {
                fs::create_dir(&s.mount)?;
            }
            let preview = s.preview(&disk, r, &[], Mode::New)?;
            let mut notes = preview.lines().filter(|line| line.contains("自动创建"));
            let expected = expected
                .map(|dirs| format!("# 确认安装后，向导会自动创建{dirs}，并将所有者设为 alice。"));
            assert_eq!(notes.next(), expected.as_deref(), "{preview}");
            assert_eq!(notes.next(), None);
            assert_eq!(Path::new(&s.metadata).try_exists()?, has_meta);
            assert_eq!(Path::new(&s.mount).try_exists()?, has_mount);
        }
        Ok(())
    }

    #[test]
    fn invalid_settings_cannot_produce_a_preview() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (mut s, disk, r) = example(dir.path());
        for i in 0..7 {
            let (mut bad, _, _) = example(dir.path());
            match i {
                0 => bad.name = "../oops".into(),
                1 => bad.cache_mib = u64::MAX,
                2 => bad.mount = format!("{}/child", s.metadata),
                3 => bad.user = "u\nadmin".into(),
                4 => bad.metadata = "relative".into(),
                5 => bad.cache_mib = 0,
                _ => bad.mount = s.metadata.clone(),
            }
            assert!(bad.preview(&disk, r, &[], Mode::New).is_err(), "case {i}");
        }
        let mount = Path::new(&s.mount);
        fs::create_dir(mount)?;
        assert!(
            s.preview(&disk, r, &[mount.canonicalize()?], Mode::New)
                .is_err()
        );
        let existing = mount.join(".hidden");
        fs::write(&existing, "untouched")?;
        assert!(s.preview(&disk, r, &[], Mode::New).is_err());
        std::mem::swap(&mut s.metadata, &mut s.mount);
        assert!(s.preview(&disk, r, &[], Mode::New).is_err());
        assert_eq!(fs::read_to_string(existing)?, "untouched");
        Ok(())
    }
}
