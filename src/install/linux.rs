//! Linux installation wizard. All mutations are behind an explicit typed confirmation.
mod host;
mod service;
use super::discovery::{self, Candidate, Mount};
use super::plan::{self, Mode, Settings};
use anyhow::{Context, Result, ensure};
use dialoguer::{Input, Select};
use hmpool::zbd::{InstallRegion, LinuxZbd, WholeDiskReset};
pub use host::manage;
pub use service::service;
use std::io::{self, IsTerminal};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

const SYS: &str = "/sys/block";
const IDS: &str = "/dev/disk/by-id";

fn mount_table() -> Result<Vec<Mount>> {
    discovery::mounts(&fs::read_to_string("/proc/self/mountinfo")?)
}

fn inventory() -> Result<Vec<Candidate>> {
    let mounts = mount_table()?;
    let mut disks = vec![];
    for entry in fs::read_dir(SYS)? {
        let sys = entry?.path();
        match discovery::candidate(&sys, Path::new(IDS)) {
            Ok(None) => continue,
            Err(err) => eprintln!("跳过 {}  {err:#}", sys.display()),
            Ok(Some(d)) if mounts.iter().any(|m| m.dev == d.dev) => {
                eprintln!("跳过 /dev/{}  已挂载", d.node)
            }
            Ok(Some(d)) => disks.push(d),
        }
    }
    disks.sort_by(|a, b| a.by_id.cmp(&b.by_id));
    ensure!(
        !disks.is_empty(),
        "没有可供预检的 HM-SMR 整盘，请核对设备、权限和占用情况"
    );
    Ok(disks)
}

#[derive(PartialEq)]
enum Source {
    Blank,
    Existing(String),
    Reset(WholeDiskReset),
}

fn check_candidate(disk: &Candidate) -> Result<()> {
    let sys = Path::new(SYS).join(&disk.node);
    ensure!(
        discovery::candidate(&sys, Path::new(IDS))?.as_ref() == Some(disk)
            && !mount_table()?.iter().any(|m| m.dev == disk.dev),
        "设备身份或状态发生变化，请重新选盘"
    );
    Ok(())
}

fn inspect(disk: &Candidate, mode: Mode) -> Result<(InstallRegion, Source)> {
    check_candidate(disk)?;
    if mode == Mode::Adopt {
        let (r, id) = LinuxZbd::inspect_existing(&disk.by_id, &disk.dev)?;
        return Ok((r, Source::Existing(id.instance_uuid.to_string())));
    }
    // Low-level, uncached signature detection. Do not trust a cached negative result.
    let probe = Command::new("/usr/sbin/blkid")
        .args(["-p", "-c", "/dev/null", "-o", "export", "--"])
        .arg(&disk.by_id)
        .output()
        .context("无法运行 /usr/sbin/blkid 探测签名")?;
    if mode == Mode::Force {
        discovery::check_reset_probe(probe.status.code(), &probe.stdout, &probe.stderr)?;
        let reset = WholeDiskReset::inspect(&disk.by_id, &disk.dev)?;
        return Ok((reset.region(), Source::Reset(reset)));
    }
    discovery::check_signatures(probe.status.code(), &probe.stdout, &probe.stderr)?;
    Ok((
        LinuxZbd::inspect_install(&disk.by_id, &disk.dev)?,
        Source::Blank,
    ))
}

fn select(prompt: &str, items: &[impl std::fmt::Display]) -> Result<Option<usize>> {
    Ok(Select::new()
        .with_prompt(prompt)
        .items(items)
        .default(0)
        .max_length(10)
        .interact_opt()?)
}

fn input(prompt: &str, default: String, check: impl Fn(&str) -> Result<()>) -> Result<String> {
    let mut question = Input::<String>::new().with_prompt(prompt);
    if !default.is_empty() {
        question = question.default(default);
    }
    Ok(question
        .validate_with(|s: &String| check(s))
        .interact_text()?)
}

fn check_instance(name: &str) -> Result<()> {
    plan::check_name(name)?;
    for path in [
        format!("/dev/mapper/hmpool-{name}"),
        format!("/etc/hmpool/{name}.toml"),
    ] {
        match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
            Ok(_) => anyhow::bail!("{path} 已存在，请另选实例名"),
        }
    }
    Ok(())
}

fn available(path: &Path) -> Result<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let mut out = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: path is NUL-terminated and out is writable for one statvfs.
    if unsafe { libc::statvfs(path.as_ptr(), out.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: statvfs succeeded and initialized out.
    let stats = unsafe { out.assume_init() };
    Ok((u128::from(stats.f_bavail) * u128::from(stats.f_frsize)).try_into()?)
}

fn metadata_base(mounts: &[Mount]) -> Result<Option<PathBuf>> {
    let mut paths = Vec::new();
    let mut labels = Vec::new();
    for m in mounts {
        if m.writable
            && m.source.starts_with("/dev/")
            && m.path.is_dir()
            && !m.path.starts_with("/boot")
            && !m.path.starts_with("/dev")
            && !m.source.chars().any(char::is_control)
            && !m.path.to_string_lossy().chars().any(char::is_control)
            && !paths.contains(&m.path)
        {
            paths.push(m.path.clone());
            let free = available(&m.path)
                .map(plan::size)
                .unwrap_or_else(|_| "未知".into());
            labels.push(format!("{}  ({})  可用 {free}", m.path.display(), m.source));
        }
    }
    labels.push("自定义路径（可使用已挂载的 RAID 目录）".to_owned());
    let Some(i) = select("选择元数据所在文件系统", &labels)? else {
        return Ok(None);
    };
    let base = match paths.get(i) {
        Some(p) if p != Path::new("/") => p.join("hmpool"),
        _ => PathBuf::from("/var/lib/hmpool"),
    };
    Ok(Some(base))
}

fn settings(mounts: &[Mount], adopt: bool) -> Result<Option<Settings>> {
    let name = input("实例名称", "disk1".into(), check_instance)?;
    let Some(base) = metadata_base(mounts)? else {
        return Ok(None);
    };
    let metadata = input(
        "元数据目录",
        base.join(&name).join("meta").display().to_string(),
        |path| {
            let target = plan::target_dir(path, "元数据目录", adopt)?;
            discovery::storage(mounts, &target)?;
            Ok(())
        },
    )?;
    let mount = input("挂载目录", format!("/mnt/hmpool/{name}"), |path| {
        let target = plan::directory(path, "挂载目录")?;
        discovery::storage(mounts, &target)?;
        ensure!(!mounts.iter().any(|m| m.path == target), "挂载目录已被占用");
        hmpool::config::ensure_distinct_dirs(
            &plan::target_dir(&metadata, "元数据目录", adopt)?,
            "元数据目录",
            &target,
            "挂载目录",
        )
    })?;
    let Some(index) = select(
        "SSD 待刷上限（所有文件共享）",
        &[
            "64 MiB（推荐）",
            "128 MiB",
            "256 MiB",
            "512 MiB",
            "1 GiB",
            "自定义",
        ],
    )?
    else {
        return Ok(None);
    };
    let cache_mib = if index < 5 {
        64 << index
    } else {
        input("待刷上限（MiB）", "64".into(), |s| {
            plan::cache_bytes(s.parse()?).map(drop)
        })?
        .parse()?
    };
    let default_user = env::var("SUDO_USER")
        .or_else(|_| env::var("USER"))
        .unwrap_or_default();
    let user = input("运行用户", default_user, |s| account(s).map(drop))?;
    let Some(start) = select("计划开机自动挂载", &["是", "否"])? else {
        return Ok(None);
    };
    Ok(Some(Settings {
        name,
        metadata,
        mount,
        cache_mib,
        user,
        autostart: start == 0,
    }))
}

fn account(name: &str) -> Result<(u32, Vec<u32>)> {
    ensure!(
        !name.is_empty() && !name.chars().any(|c| c.is_control() || c.is_whitespace()),
        "无效用户名"
    );
    let id = |flag: &str| -> Result<String> {
        let out = Command::new("/usr/bin/id")
            .args([flag, "--", name])
            .output()?;
        ensure!(out.status.success(), "找不到运行用户 {name}");
        Ok(String::from_utf8(out.stdout)?)
    };
    let uid = id("-u")?.trim().parse()?;
    let groups = id("-G")?
        .split_whitespace()
        .map(str::parse)
        .collect::<Result<_, _>>()?;
    Ok((uid, groups))
}

fn check_access(s: &Settings, before: &[Mount], mounts: &[Mount], adopt: bool) -> Result<()> {
    let (uid, groups) = account(&s.user)?;
    for (path, label) in [(&s.metadata, "元数据目录"), (&s.mount, "挂载目录")] {
        let target = plan::target_dir(path, label, adopt && label == "元数据目录")?;
        ensure!(
            discovery::storage(before, &target)? == discovery::storage(mounts, &target)?,
            "{label}所在挂载发生变化，请重新选择"
        );
        hmpool::config::ensure_distinct_dirs(
            &target,
            label,
            &PathBuf::from(format!("/tmp/hmpool-control-{uid}")),
            "运行用户控制目录",
        )?;
        for parent in target.ancestors() {
            if !parent.try_exists()? || uid == 0 {
                continue;
            }
            let meta = fs::metadata(parent)?;
            let shift = if meta.uid() == uid {
                6
            } else if groups.contains(&meta.gid()) {
                3
            } else {
                0
            };
            let needed = if parent == target { 7 } else { 1 };
            ensure!(
                (meta.mode() >> shift) & needed == needed,
                "{} 对 {} 的目录权限不足，请核对所有者和权限位",
                s.user,
                parent.display()
            );
        }
    }
    Ok(())
}

fn terminal() -> Result<()> {
    ensure!(
        io::stdin().is_terminal() && io::stderr().is_terminal(),
        "请在交互终端中运行 hmpool"
    );
    Ok(())
}

fn confirm(action: &str, token: &str) -> Result<()> {
    terminal()?;
    let expected = format!("{action} {token}");
    let text = Input::<String>::new()
        .with_prompt(format!("请输入 {expected} 确认，其他输入取消"))
        .allow_empty(true)
        .interact_text()?;
    ensure!(text == expected, "已取消，未执行");
    Ok(())
}

pub fn run(preview: bool) -> Result<()> {
    terminal()?;
    eprintln!("hmpool · 安装向导\n↑↓ 选择，回车确认，菜单中按 Esc 退出。");
    let mode = if preview {
        Mode::Preview
    } else {
        match select(
            "请选择操作",
            &[
                "只读预览新盘",
                "安装空白盘",
                "接管已有离线实例",
                "强制初始化（清空整盘，所有数据将丢失）",
                "退出",
            ],
        )? {
            Some(0) => Mode::Preview,
            Some(1) => Mode::New,
            Some(2) => Mode::Adopt,
            Some(3) => Mode::Force,
            _ => return Ok(()),
        }
    };
    if mode != Mode::Preview {
        host::root()?;
    }
    let adopt = mode == Mode::Adopt;
    let disks = inventory()?;
    let mut source = None;
    let mut before = vec![];
    let selected = plan::wizard(
        &disks,
        mode,
        |labels| select("选择 HM-SMR 硬盘", labels),
        |disk| {
            let (region, current) = inspect(disk, mode)?;
            if let Some(previous) = &source {
                ensure!(previous == &current, "设备、盘面或实例身份已变化");
            }
            source = Some(current);
            Ok(region)
        },
        || {
            before = mount_table()?;
            let Some(s) = settings(&before, adopt)? else {
                return Ok(None);
            };
            check_instance(&s.name)?;
            let mounts = mount_table()?;
            check_access(&s, &before, &mounts, adopt)?;
            Ok(Some((s, mounts.into_iter().map(|m| m.path).collect())))
        },
    )?;
    let Some(sel) = selected else {
        eprintln!("已取消，未作更改。");
        return Ok(());
    };
    println!("{}", sel.text);
    if mode == Mode::Preview {
        return Ok(());
    }
    let disk = &disks[sel.disk];
    let source = source.context("缺少设备预检结果")?;
    match &source {
        Source::Existing(id) => eprintln!("接管原实例 {id}，仅允许使用最新配套元数据。"),
        Source::Blank => {
            eprintln!("将向第一块顺序区写入新身份并创建元数据。不会自动清盘或重置已用区。")
        }
        Source::Reset(_) => {
            eprintln!(
                "危险！将永久清空 {} 上的全部数据，包括原文件系统和实例身份。",
                disk.by_id.display()
            );
            eprintln!("外部元数据不会删除，但无法再恢复原实例。清盘通过空白盘检查后将创建新实例。");
        }
    }
    eprintln!("将安装系统程序和服务，立即挂载。");
    confirm(
        mode.confirmation()?,
        disk.by_id
            .file_name()
            .unwrap()
            .to_str()
            .context("设备标识不是 UTF-8")?,
    )?;
    let _lock = host::lock()?;
    check_instance(&sel.settings.name)?;
    let mounts = mount_table()?;
    check_access(&sel.settings, &before, &mounts, adopt)?;
    ensure!(
        sel.settings.preview(
            disk,
            sel.region,
            &mounts.into_iter().map(|m| m.path).collect::<Vec<_>>(),
            mode
        )? == sel.text,
        "配置已变化"
    );
    let (region, current) = inspect(disk, mode)?;
    ensure!(
        region == sel.region && current == source,
        "设备、盘面或实例身份已变化"
    );
    host::install(disk, sel, current)
}
