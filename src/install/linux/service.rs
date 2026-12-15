//! Systemd lifecycle. This module can only open an existing identity.
use super::super::managed::{BIN, Instance};
use super::{account, host, mount_table};
use anyhow::{Context, Result, ensure};
use hmpool::{config, engine::Engine, zbd::LinuxZbd};
use std::fs::{self, File, Permissions};
use std::os::unix::{
    fs::{FileTypeExt, MetadataExt, PermissionsExt},
    process::CommandExt,
};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

pub(super) fn command(program: &str, args: &[&str]) -> Result<String> {
    let o = Command::new(program)
        .args(args)
        .output()
        .with_context(|| format!("无法运行 {program}"))?;
    ensure!(
        o.status.success(),
        "{program} {args:?} 失败（{}） {}",
        o.status,
        String::from_utf8_lossy(&o.stderr).trim()
    );
    Ok(String::from_utf8(o.stdout)?.trim().to_string())
}

fn number(path: &str) -> Result<String> {
    let m = fs::metadata(path)?;
    ensure!(m.file_type().is_block_device(), "不是块设备 {path}");
    Ok(format!(
        "{}:{}",
        libc::major(m.rdev()),
        libc::minor(m.rdev())
    ))
}

const DM: &str = "/usr/sbin/dmsetup";

impl Instance {
    pub(super) fn verify_map(&self) -> Result<()> {
        let raw = number(&self.managed.by_id)?;
        let mapped = number(&self.disks[0].device)?;
        let sys = Path::new("/sys/dev/block").join(mapped);
        let uuid = fs::read_to_string(sys.join("dm/uuid"))?;
        let name = fs::read_to_string(sys.join("dm/name"))?;
        ensure!(
            name.trim() == format!("hmpool-{}", self.name()),
            "映射名不匹配"
        );
        self.check_map(&raw, &command(DM, &["table", name.trim()])?, &uuid)
    }

    pub(super) fn create_map(&self) -> Result<()> {
        let b = &self.managed;
        let raw = number(&b.by_id)?;
        let sys = Path::new("/sys/dev/block").join(&raw);
        ensure!(
            fs::read_dir(sys.join("holders"))?.next().is_none()
                && !mount_table()?.iter().any(|m| m.dev == raw),
            "源盘已被占用"
        );
        command(
            DM,
            &[
                "create",
                &format!("hmpool-{}", self.name()),
                "--uuid",
                &b.map_uuid,
                "--table",
                &self.table(&raw),
            ],
        )?;
        self.verify_map()
    }

    pub(super) fn remove_map(&self) -> Result<()> {
        if Path::new(&self.disks[0].device).try_exists()? {
            self.verify_map()?;
            command(DM, &["remove", &format!("hmpool-{}", self.name())])?;
        }
        Ok(())
    }

    pub(super) fn grant_map(&self) -> Result<()> {
        let b = &self.managed;
        ensure!(account(&b.user)?.0 == b.uid, "运行用户 UID 已变化");
        let path = &self.disks[0].device;
        let f = File::open(path)?;
        self.verify_map()?;
        ensure!(
            f.metadata()?.rdev() == fs::metadata(path)?.rdev(),
            "映射设备号发生变化"
        );
        // Only the verified DM node, never the original disk or a caller-supplied directory.
        f.set_permissions(Permissions::from_mode(0o600))?;
        std::os::unix::fs::fchown(&f, Some(b.uid), None)?;
        Ok(())
    }

    pub(super) fn pair_id(&self) -> Result<String> {
        self.verify_map()?;
        self.pair_id_user()
    }
    fn pair_id_user(&self) -> Result<String> {
        let d = &self.disks[0];
        Ok(
            Engine::inspect_readonly_pair(Path::new(&d.device), Path::new(&d.metadata))?
                .identity
                .instance_uuid
                .to_string(),
        )
    }

    fn prepare(&self) -> Result<()> {
        host::root()?;
        let d = &self.disks[0];
        let b = &self.managed;
        ensure!(
            !mount_table()?.iter().any(|m| m.path == Path::new(&d.mount))
                && config::is_dir_empty(Path::new(&d.mount))?,
            "挂载目录已占用"
        );
        if !Path::new(&d.device).try_exists()? {
            let (r, id) = LinuxZbd::inspect_existing(Path::new(&b.by_id), &number(&b.by_id)?)?;
            ensure!(
                (r.start_sector, r.len_sectors) == (b.offset, b.length)
                    && id.instance_uuid.to_string() == b.instance_uuid,
                "原盘身份或映射范围不匹配"
            );
            self.create_map()?;
        }
        ensure!(self.pair_id()? == b.instance_uuid, "配套实例 UUID 已变化");
        self.grant_map()
    }
}

pub fn service(action: &str, name: &str) -> Result<()> {
    let instance = host::load(name)?;
    let b = &instance.managed;
    let d = &instance.disks[0];
    if action == "prepare" {
        return instance.prepare();
    }
    // SAFETY: geteuid has no arguments or preconditions.
    ensure!(unsafe { libc::geteuid() } == b.uid, "运行用户不符");
    let cfg = host::config_path(name);
    let ready = format!("/run/hmpool-{name}/ready");
    let mounted = || -> Result<bool> {
        Ok(mount_table()?
            .iter()
            .any(|m| m.path == Path::new(&d.mount) && m.source.starts_with("hmpool:")))
    };
    match action {
        "mount" => {
            ensure!(
                !Path::new(&ready).try_exists()? && config::is_dir_empty(Path::new(&d.mount))?,
                "就绪文件残留或挂载目录非空"
            );
            ensure!(
                instance.pair_id_user()? == b.instance_uuid,
                "挂载前身份已变化"
            );
            Err(Command::new(BIN)
                .args([
                    "mount",
                    "--config",
                    &cfg,
                    "--cache-limit-bytes",
                    &b.cache_bytes.to_string(),
                    "--ready-file",
                    &ready,
                ])
                .exec()
                .into())
        }
        "ready" => {
            for _ in 0..1800 {
                if Path::new(&ready).try_exists()? {
                    let text = fs::read_to_string(&ready)?;
                    ensure!(
                        text.lines()
                            .any(|line| line == format!("instance_uuid={}", b.instance_uuid))
                            && mounted()?,
                        "就绪身份或挂载不符"
                    );
                    return Ok(());
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            anyhow::bail!("等候 FUSE 就绪超时")
        }
        "stop" => {
            ensure!(mounted()?, "未找到受管挂载，无法确认排空");
            Err(Command::new(BIN)
                .args(["unmount", &d.mount, "--config", &cfg, "--timeout", "180"])
                .exec()
                .into())
        }
        _ => anyhow::bail!("未知服务操作"),
    }
}
