//! Root-only installation and changes to managed instances. Data paths are never removed.
use super::super::{
    discovery::Candidate,
    managed::{BIN, Binding, Instance},
    plan::{self, Selection},
    post_reset,
    progress::Progress,
};
use super::{Source, account, confirm, service::command};
use crate::Manage;
use anyhow::{Context, Result, ensure};
use hmpool::{
    checksum::Sha256,
    config::{self, PoolConfig},
};
use std::fs::{self, File, OpenOptions, Permissions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::time::Instant;
use uuid::Uuid;

const ETC: &str = "/etc/hmpool";
const HASH: &str = "/etc/hmpool/managed.sha256";
const SYSTEMCTL: &str = "/usr/bin/systemctl";

pub(super) fn root() -> Result<()> {
    // SAFETY: geteuid has no arguments or preconditions.
    ensure!(
        unsafe { libc::geteuid() } == 0,
        "请使用 sudo 运行安装或管理操作"
    );
    Ok(())
}

fn trusted(path: &str, dir: bool) -> Result<()> {
    let m = fs::symlink_metadata(path)?;
    ensure!(
        m.uid() == 0 && m.mode() & 0o022 == 0 && if dir { m.is_dir() } else { m.is_file() },
        "拒绝使用不受信任的系统路径 {path}"
    );
    Ok(())
}

pub(super) fn lock() -> Result<File> {
    root()?;
    if !Path::new(ETC).try_exists()? {
        fs::create_dir(ETC)?;
        fs::set_permissions(ETC, Permissions::from_mode(0o755))?;
    }
    trusted(ETC, true)?;
    let lock = File::open(ETC)?;
    lock.try_lock().context("其他安装或管理操作正在运行")?;
    Ok(lock)
}

pub(super) fn config_path(name: &str) -> String {
    format!("{ETC}/{name}.toml")
}
fn unit_name(name: &str) -> String {
    format!("hmpool@{name}.service")
}
fn unit_path(name: &str) -> String {
    format!("/etc/systemd/system/{}", unit_name(name))
}

pub(super) fn load(name: &str) -> Result<Instance> {
    plan::check_name(name)?;
    trusted(ETC, true)?;
    let path = config_path(name);
    trusted(&path, false)?;
    let i: Instance = toml::from_str(&fs::read_to_string(path)?)?;
    i.validate(name)?;
    Ok(i)
}

fn all() -> Result<Vec<Instance>> {
    if !Path::new(ETC).try_exists()? {
        return Ok(vec![]);
    }
    trusted(ETC, true)?;
    let mut instances = Vec::new();
    for e in fs::read_dir(ETC)? {
        let p = e?.path();
        if p.extension().is_some_and(|ext| ext == "toml") {
            let name = p
                .file_stem()
                .and_then(|v| v.to_str())
                .context("无效托管文件名")?;
            instances.push(load(name)?);
        }
    }
    instances.sort_by(|a, b| a.name().cmp(b.name()));
    Ok(instances)
}

fn publish(path: &str, data: &[u8], mode: u32, replace: bool) -> Result<()> {
    let dir = Path::new(path).parent().context("无父目录")?;
    let tmp = dir.join(format!(".hmpool-{}", Uuid::new_v4()));
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&tmp)?;
    let result = (|| -> Result<()> {
        f.write_all(data)?;
        f.set_permissions(Permissions::from_mode(mode))?;
        f.sync_all()?;
        if replace {
            fs::rename(&tmp, path)?
        } else {
            fs::hard_link(&tmp, path)?;
            fs::remove_file(&tmp)?;
        }
        config::sync_dir(dir)
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result.with_context(|| format!("发布 {path}"))
}

fn digest(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn installed() -> Result<Vec<u8>> {
    trusted(BIN, false)?;
    trusted(HASH, false)?;
    let bytes = fs::read(BIN)?;
    ensure!(
        fs::read_to_string(HASH)? == digest(&bytes),
        "系统程序与托管摘要不符，拒绝替换或删除"
    );
    Ok(bytes)
}

fn binary(data: &[u8], replace: bool) -> Result<()> {
    trusted("/usr/local/bin", true)?;
    publish(BIN, data, 0o755, replace)?;
    publish(HASH, digest(data).as_bytes(), 0o644, replace)?;
    if Path::new("/usr/sbin/restorecon").exists() {
        command("/usr/sbin/restorecon", &[BIN])?;
    }
    Ok(())
}

fn reload() -> Result<()> {
    command(SYSTEMCTL, &["daemon-reload"])?;
    Ok(())
}
fn property(name: &str, key: &str) -> Result<String> {
    command(
        SYSTEMCTL,
        &["show", "--property", key, "--value", &unit_name(name)],
    )
}

fn checked_unit(i: &Instance) -> Result<()> {
    let path = unit_path(i.name());
    trusted(&path, false)?;
    ensure!(
        fs::read_to_string(&path)? == i.unit() && property(i.name(), "FragmentPath")? == path,
        "服务单元已变更，拒绝自动操作"
    );
    Ok(())
}

fn system(i: &Instance, action: &str) -> Result<()> {
    checked_unit(i)?;
    let name = i.name();
    command(SYSTEMCTL, &[action, &unit_name(name)])?;
    if action == "stop" {
        ensure!(
            property(name, "ActiveState")? == "inactive"
                && property(name, "Result")? == "success"
                && !super::mount_table()?
                    .iter()
                    .any(|m| m.path == Path::new(&i.disks[0].mount)),
            "未确认受控卸载，保留实例和映射"
        );
    }
    if action == "start" {
        ensure!(property(name, "ActiveState")? == "active", "启动未就绪");
    }
    Ok(())
}

fn create_dir(path: &str, uid: u32) -> Result<()> {
    let path = Path::new(path);
    let mut todo = Vec::new();
    for p in path.ancestors() {
        if p.try_exists()? {
            break;
        }
        todo.push(p);
    }
    for p in todo.into_iter().rev() {
        let parent = p.parent().context("不能创建根目录")?;
        ensure!(parent.canonicalize()? == parent, "目录已变化");
        fs::create_dir(p)?;
        let fd = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(p)?;
        ensure!(
            fd.metadata()?.uid() == 0 && p.canonicalize()? == p,
            "新目录发生变化"
        );
        if p == path {
            fd.set_permissions(Permissions::from_mode(0o700))?;
            std::os::unix::fs::fchown(&fd, Some(uid), None)?;
        } else {
            fd.set_permissions(Permissions::from_mode(0o755))?;
        }
        fd.sync_all()?;
        config::sync_dir(parent)?;
    }
    Ok(())
}

fn check_conflicts(i: &Instance, others: &[Instance]) -> Result<()> {
    for old in others {
        i.independent_of(old)?;
        ensure!(
            fs::metadata(&old.managed.by_id)?.rdev() != fs::metadata(&i.managed.by_id)?.rdev(),
            "原盘已被 {} 使用",
            old.name()
        );
    }
    Ok(())
}

pub(super) fn install(disk: &Candidate, sel: Selection, source: Source) -> Result<()> {
    let (existing, reset) = match source {
        Source::Blank => (None, None),
        Source::Existing(id) => (Some(id), None),
        Source::Reset(reset) => (None, Some(reset)),
    };
    let s = sel.settings;
    let name = &s.name;
    let uid = account(&s.user)?.0;
    let cfg = PoolConfig::parse_toml(&sel.text)?;
    let mut i = Instance {
        config_version: config::CONFIG_VERSION,
        disks: cfg.disks,
        managed: Binding {
            by_id: disk.by_id.display().to_string(),
            offset: sel.region.start_sector,
            length: sel.region.len_sectors,
            instance_uuid: existing.clone().unwrap_or_default(),
            map_uuid: format!("hmpool-{}", Uuid::new_v4()),
            user: s.user.clone(),
            uid,
            cache_bytes: plan::cache_bytes(s.cache_mib)?,
        },
    };
    let fstab = std::process::Command::new("/usr/bin/findmnt")
        .args([
            "--fstab",
            "--evaluate",
            "--noheadings",
            "--source",
            &i.managed.by_id,
        ])
        .output()?;
    ensure!(
        fstab.status.code() == Some(1) && fstab.stdout.is_empty() && fstab.stderr.is_empty(),
        "请先排除 /etc/fstab 中原盘的挂载项，避免开机冲突"
    );
    ensure!(
        Path::new("/dev/fuse").try_exists()? && Path::new("/usr/sbin/runuser").try_exists()?,
        "安装需要 /dev/fuse 和 runuser"
    );
    let others = all()?;
    check_conflicts(&i, &others)?;
    ensure!(
        !Path::new(&unit_path(name)).try_exists()? && property(name, "LoadState")? == "not-found",
        "已有同名服务"
    );
    let data = fs::read("/proc/self/exe")?;
    let new_bin = !Path::new(BIN).try_exists()?;
    if new_bin {
        ensure!(
            others.is_empty() && !Path::new(HASH).try_exists()?,
            "托管程序缺失，拒绝覆盖"
        );
    } else {
        ensure!(installed()? == data, "请先用新版程序执行 manage upgrade");
    }
    for p in [&s.metadata, &s.mount] {
        let real = config::normalize_path_identity(Path::new(p))?;
        ensure!(
            real == Path::new(p),
            "安装请直接使用实际路径 {}",
            real.display()
        );
        for reserved in [ETC, "/usr/local/bin", "/etc/systemd", "/run"] {
            config::ensure_distinct_dirs(&real, "实例目录", Path::new(reserved), "托管目录")?;
        }
    }
    if existing.is_none() {
        create_dir(&s.metadata, uid)?;
    }
    create_dir(&s.mount, uid)?;
    let mut mapped = false;
    let mut config_created = false;
    let mut unit_created = false;
    let mut installed_here = false;
    let mut preparing_disk = false;
    let result = (|| -> Result<()> {
        if new_bin {
            binary(&data, false)?;
            installed_here = true;
        }
        if let Some(reset) = reset {
            // The host lock, service, fstab, metadata and path checks must all precede erasure.
            super::check_candidate(disk)?;
            for (path, label) in [(&s.metadata, "元数据目录"), (&s.mount, "挂载目录")] {
                let path = Path::new(path);
                ensure!(
                    config::precheck_init_dir(path, label)? == path && path.is_dir(),
                    "{label}已变化，取消强制初始化"
                );
            }
            let mut progress = Progress::new(std::io::stderr(), sel.region.conventional > 0);
            let started = Instant::now();
            preparing_disk = true;
            reset
                .restore_blank_with_progress(|stage, done, total| {
                    progress.update(stage, done, total, started.elapsed());
                })
                .inspect_err(|_| {
                    let _ = writeln!(std::io::stderr());
                })
                .context("整盘清理或校验中断，已停止安装。原数据可能已丢失，清理操作无法回滚")?;
            progress.installing();
            let checking = Instant::now();
            post_reset::verify_blank(
                || {
                    let (region, state) = super::inspect(disk, plan::Mode::New)?;
                    ensure!(
                        region == sel.region && state == Source::Blank,
                        "清盘后硬盘布局已变化"
                    );
                    super::check_candidate(disk)
                },
                || checking.elapsed(),
                std::thread::sleep,
            )?;
            preparing_disk = false;
            eprintln!("整盘已通过空白盘检查，开始安装新实例。");
        }
        let m = fs::metadata(&disk.by_id)?;
        ensure!(
            format!("{}:{}", libc::major(m.rdev()), libc::minor(m.rdev())) == disk.dev,
            "选中设备号发生变化"
        );
        i.create_map()?;
        mapped = true;
        if let Some(id) = existing {
            ensure!(i.pair_id()? == id, "原盘与元数据不匹配，拒绝接管");
            i.grant_map()?;
        } else {
            i.grant_map()?;
            i.verify_map()?;
            command(
                "/usr/sbin/runuser",
                &[
                    "-u",
                    &s.user,
                    "--",
                    BIN,
                    "init",
                    "--device",
                    &i.disks[0].device,
                    "--metadata",
                    &s.metadata,
                    "--device-id",
                    &format!("hmpool-{name}"),
                ],
            )?;
            i.managed.instance_uuid = i.pair_id()?;
        }
        i.validate(name)?;
        publish(
            &config_path(name),
            toml::to_string_pretty(&i)?.as_bytes(),
            0o644,
            false,
        )?;
        config_created = true;
        publish(&unit_path(name), i.unit().as_bytes(), 0o644, false)?;
        unit_created = true;
        reload()?;
        system(&i, "start")?;
        if s.autostart {
            system(&i, "enable")?;
        }
        println!(
            "已挂载 {}  UUID {}  {}",
            name, i.managed.instance_uuid, s.mount
        );
        Ok(())
    })();
    if let Err(e) = result {
        if unit_created {
            anyhow::bail!(
                "{e:#}。已保留配置与服务，请核查 journalctl -u {} 后执行 manage start {name}，不要重新初始化",
                unit_name(name)
            );
        }
        if config_created {
            fs::remove_file(config_path(name))?;
        }
        if mapped {
            i.remove_map().context("安装中断，清理本次映射失败")?;
        }
        if installed_here && installed()? == data {
            fs::remove_file(BIN)?;
            fs::remove_file(HASH)?;
        }
        if preparing_disk {
            return Err(e);
        }
        return Err(e.context("安装中断。请保留当前盘面和目录，若已完成新实例初始化，请选择接管"));
    }
    Ok(())
}

fn upgrade(instances: &[Instance]) -> Result<()> {
    ensure!(!instances.is_empty(), "没有可升级的实例");
    let old = installed()?;
    let new = fs::read("/proc/self/exe")?;
    if old == new {
        println!("已安装相同程序");
        return Ok(());
    }
    eprintln!(
        "升级全部 {} 个实例，停止并恢复正在运行的服务。新摘要 {}",
        instances.len(),
        digest(&new)
    );
    confirm("UPGRADE", "ALL")?;
    let mut running = Vec::new();
    for i in instances {
        checked_unit(i)?;
        match property(i.name(), "ActiveState")?.as_str() {
            "active" => running.push(i),
            "inactive" => (),
            _ => anyhow::bail!("{} 服务状态异常，拒绝升级", i.name()),
        }
    }
    super::super::managed::upgrade_running(
        &running,
        |i, action| system(i, action),
        |switch| binary(if switch { &new } else { &old }, true),
    )?;
    println!("升级完成，已恢复 {} 个运行中的实例", running.len());
    Ok(())
}

fn uninstall(i: &Instance) -> Result<()> {
    let name = i.name();
    checked_unit(i)?;
    installed()?;
    eprintln!(
        "注销 {name}  UUID {}。保留硬盘、元数据及挂载目录。",
        i.managed.instance_uuid
    );
    confirm("UNINSTALL", name)?;
    let last = all()?.len() == 1;
    system(i, "stop")?;
    if Path::new(&i.disks[0].device).try_exists()? {
        ensure!(i.pair_id()? == i.managed.instance_uuid, "卸载前身份不符");
        i.remove_map()?;
    }
    system(i, "disable")?;
    fs::remove_file(unit_path(name))?;
    fs::remove_file(config_path(name))?;
    reload()?;
    if last {
        installed()?;
        fs::remove_file(BIN)?;
        fs::remove_file(HASH)?;
    }
    println!("已注销 {name}，保留原盘和 {}", i.disks[0].metadata);
    Ok(())
}

pub fn manage(action: Manage) -> Result<()> {
    if matches!(action, Manage::List) {
        let list = all()?;
        if list.is_empty() {
            println!("没有托管实例");
        }
        for i in list {
            let name = i.name();
            println!(
                "{name}  {}  {}  {}  {}  {} MiB  {}  {}  {}",
                property(name, "ActiveState")?,
                property(name, "UnitFileState")?,
                i.managed.by_id,
                i.managed.instance_uuid,
                i.managed.cache_bytes / 1048576,
                i.managed.user,
                i.disks[0].metadata,
                i.disks[0].mount
            );
        }
        return Ok(());
    }
    let _lock = lock()?;
    match action {
        Manage::List => unreachable!(),
        Manage::Start { name } => system(&load(&name)?, "start"),
        Manage::Stop { name } => system(&load(&name)?, "stop"),
        Manage::Enable { name } => system(&load(&name)?, "enable"),
        Manage::Disable { name } => system(&load(&name)?, "disable"),
        Manage::Upgrade => upgrade(&all()?),
        Manage::Uninstall { name } => uninstall(&load(&name)?),
    }
}
