use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Parser, Subcommand};
use hmpool::{
    checksum::Sha256,
    config::{DiskConfig, PoolConfig, validate_non_empty_path_ref},
    engine::{DEFAULT_CACHE_LIMIT_BYTES, Engine, EngineOptions, InodeKind, ROOT_INODE},
    zbd,
};
#[cfg(target_os = "linux")]
use hmpool::{
    config::{
        MountDevicePaths, ensure_distinct_dirs, is_block_device, isolated_control_directory,
        resolve_existing_device, resolve_existing_dir,
    },
    fuse::{self, FileEventLogger, FuseHooks, MountConfig, NoopHooks},
};
use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::sync::Arc;

#[cfg(any(target_os = "linux", test))]
mod install;

const IO_CHUNK: usize = 1024 * 1024;
const DEFAULT_ZONES: u32 = 8;
const DEFAULT_ZONE_MIB: u32 = 64;

#[derive(Parser)]
#[command(
    version,
    about = "hmpool：单盘 HM-SMR 分区文件系统与模拟工具（盘端 v1，元数据 v1/v2）"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Args, Debug)]
struct PairTarget {
    /// 配置文件路径（TOML config_version = 1）
    #[arg(long, conflicts_with_all = ["device", "metadata"])]
    config: Option<PathBuf>,
    /// 配置文件包含多盘时按名称或挂载路径选择目标盘
    #[arg(long, requires = "config")]
    disk: Option<String>,
    /// 模拟盘目录或 Linux 分区块设备路径（与 --metadata 搭配使用）
    #[arg(long, requires = "metadata")]
    device: Option<PathBuf>,
    /// 独立元数据目录路径（与 --device 搭配使用）
    #[arg(long, requires = "device")]
    metadata: Option<PathBuf>,
}

impl PairTarget {
    fn resolve(&self) -> Result<(PathBuf, PathBuf)> {
        self.resolve_checked(|_, _| Ok(()))
    }

    fn resolve_checked(
        &self,
        check: impl FnOnce(&PoolConfig, &DiskConfig) -> Result<()>,
    ) -> Result<(PathBuf, PathBuf)> {
        if let Some(cfg_path) = &self.config {
            let cfg = PoolConfig::load(cfg_path)?;
            let disk = cfg.select_disk(self.disk.as_deref())?;
            check(&cfg, disk)?;
            return Ok((disk.device_path()?, disk.metadata_path()?));
        }
        match (&self.device, &self.metadata) {
            (Some(dev), Some(meta)) => {
                validate_non_empty_path_ref(dev, "device")?;
                validate_non_empty_path_ref(meta, "metadata")?;
                Ok((dev.clone(), meta.clone()))
            }
            _ => bail!(
                "必须提供 --config <文件> 或同时提供 --device <盘路径> --metadata <元数据目录>"
            ),
        }
    }
}

#[derive(Args, Debug)]
struct MountTarget {
    /// 配置文件路径（TOML config_version = 1）
    #[arg(long, conflicts_with_all = ["device", "metadata", "mount"])]
    config: Option<PathBuf>,
    /// 配置文件包含多盘时按名称或挂载路径选择目标盘
    #[arg(long, requires = "config")]
    disk: Option<String>,
    /// 模拟盘目录或 Linux 分区块设备路径（与 --metadata、--mount 搭配使用）
    #[arg(long, requires_all = ["metadata", "mount"])]
    device: Option<PathBuf>,
    /// 独立元数据目录路径（与 --device、--mount 搭配使用）
    #[arg(long, requires_all = ["device", "mount"])]
    metadata: Option<PathBuf>,
    /// Linux FUSE 挂载目录路径（与 --device、--metadata 搭配使用）
    #[arg(long, requires_all = ["device", "metadata"])]
    mount: Option<PathBuf>,
}

impl MountTarget {
    #[cfg(target_os = "linux")]
    fn resolve(&self) -> Result<(PathBuf, PathBuf, PathBuf, Vec<PathBuf>)> {
        if let Some(cfg_path) = &self.config {
            let cfg = PoolConfig::load(cfg_path)?;
            let extra_protected = cfg.all_protected_paths();
            let disk = cfg.select_disk(self.disk.as_deref())?;
            return Ok((
                disk.device_path()?,
                disk.metadata_path()?,
                disk.mount_path()?,
                extra_protected,
            ));
        }
        match (&self.device, &self.metadata, &self.mount) {
            (Some(dev), Some(meta), Some(mnt)) => {
                validate_non_empty_path_ref(dev, "device")?;
                validate_non_empty_path_ref(meta, "metadata")?;
                validate_non_empty_path_ref(mnt, "mount")?;
                Ok((dev.clone(), meta.clone(), mnt.clone(), Vec::new()))
            }
            _ => bail!(
                "必须提供 --config <文件> 或同时提供 --device <盘路径> --metadata <元数据目录> --mount <挂载点>"
            ),
        }
    }
}

#[derive(Args)]
struct SimGeometry {
    /// 仅模拟盘：总 Zone 数（默认 8，最少 2；要写入数据建议至少 3）
    #[arg(long)]
    zones: Option<u32>,
    /// 仅模拟盘：单 Zone 容量（MiB，默认 64），与 --zone-bytes 互斥
    #[arg(long, conflicts_with = "zone_bytes")]
    zone_mib: Option<u32>,
    /// 仅模拟盘：单 Zone 容量（字节，须为 4096 的正整数倍），与 --zone-mib 互斥
    #[arg(long)]
    zone_bytes: Option<u64>,
}

impl SimGeometry {
    fn initialize(self, device: &Path, metadata: &Path, device_id: Option<&str>) -> Result<Engine> {
        let options = EngineOptions::default();
        #[cfg(target_os = "linux")]
        {
            if is_block_device(device) {
                ensure!(
                    self.zones.is_none() && self.zone_mib.is_none() && self.zone_bytes.is_none(),
                    "块设备几何由设备报告，不接受 --zones、--zone-mib 或 --zone-bytes"
                );
                return Engine::create_block_pair(device, metadata, device_id, options);
            }
            hmpool::config::reject_missing_device_node(device)?;
        }
        let capacity = self
            .zone_bytes
            .unwrap_or_else(|| u64::from(self.zone_mib.unwrap_or(DEFAULT_ZONE_MIB)) * 1024 * 1024);
        Engine::create_pair(
            device,
            metadata,
            self.zones.unwrap_or(DEFAULT_ZONES),
            capacity,
            device_id,
            options,
        )
    }
}

#[derive(Subcommand)]
enum Manage {
    /// 查看所有托管实例
    List,
    /// 挂载一个已有实例
    Start { name: String },
    /// 受控卸载一个实例
    Stop { name: String },
    /// 启用开机自启
    Enable { name: String },
    /// 取消开机自启
    Disable { name: String },
    /// 使用当前运行的新版程序升级所有托管实例，保留启停状态
    Upgrade,
    /// 注销指定实例，保留硬盘、元数据和挂载目录
    Uninstall { name: String },
}

#[derive(Subcommand)]
enum Command {
    /// Linux 交互式安装向导，支持只读预览、新盘安装、接管离线实例和强制初始化（清空整盘）
    Install {
        /// 仅预览新盘配置，不初始化、不写配置、不挂载
        #[arg(long)]
        preview: bool,
    },
    /// 管理已安装的单盘实例（Linux）
    Manage {
        #[command(subcommand)]
        action: Manage,
    },
    #[cfg(target_os = "linux")]
    #[command(hide = true)]
    Service { action: String, name: String },
    /// 初始化盘端 v1、带文件校验的元数据 v2 实例（Linux 块设备采用设备报告几何；Zone 0 为身份区）
    Init {
        #[command(flatten)]
        target: PairTarget,
        #[command(flatten)]
        geometry: SimGeometry,
        /// 可选：写入双端身份头的稳定设备标识
        #[arg(long)]
        device_id: Option<String>,
    },
    /// 在 Linux 上只读预检并以已有实例方式挂载为单盘 FUSE 目录（绝不隐式初始化）
    Mount {
        #[command(flatten)]
        target: MountTarget,
        /// 本次挂载的待刷数据限额（逻辑字节，须大于 0；含已失效的在途数据）
        #[arg(
            long,
            value_name = "BYTES",
            default_value_t = DEFAULT_CACHE_LIMIT_BYTES,
            value_parser = clap::value_parser!(u64).range(1..)
        )]
        cache_limit_bytes: u64,
        /// 启动时暂停后台自动刷盘，保留待刷字节在元数据目录中
        #[arg(long)]
        pause_flush: bool,
        /// 显式允许其他本机用户按文件 mode 访问（默认仅挂载者可用）
        #[arg(long)]
        allow_other: bool,
        /// FUSE 工作线程数
        #[arg(long, default_value_t = 4)]
        threads: usize,
        /// 可选：将 FUSE_INIT、OPEN、WRITE、TRUNCATE、FSYNC 等事件写入日志
        #[arg(long)]
        event_log: Option<PathBuf>,
        /// 可选：挂载并完成 FUSE_INIT 握手后原子写入就绪文件
        #[arg(long)]
        ready_file: Option<PathBuf>,
    },
    /// 排空单盘、卸载并确认后端已关闭，成功后可搬盘
    Unmount {
        /// 目标挂载目录路径
        mountpoint: PathBuf,
        /// 可选：配置文件路径，用于按挂载点核对运行态与实例配置
        #[arg(long)]
        config: Option<PathBuf>,
        /// 等待排空与收尾确认的超时时间（秒）
        #[arg(long, default_value_t = 30)]
        timeout: u64,
    },
    /// 在线巡检已挂载实例的文件数据，仅读取，不修复
    Scrub {
        mountpoint: PathBuf,
        /// 每秒巡检的逻辑数据量上限（MiB）
        #[arg(long,default_value_t=32,value_parser=clap::value_parser!(u32).range(1..=1024))]
        rate_mib: u32,
    },
    /// 离线为旧实例建立校验基线，成功后旧版程序无法打开
    EnableChecksums {
        #[command(flatten)]
        target: PairTarget,
        /// 输入该实例的 UUID，确认信任当前内容（无法发现既有损坏）
        #[arg(long)]
        trust_current_data: uuid::Uuid,
    },
    /// 离线只读核对实例的身份绑定、格式版本、待刷状态与 Zone 写指针
    Inspect {
        #[command(flatten)]
        target: PairTarget,
        /// 要求待刷区间归零，并绕过待刷表仅从 Zone 数据拼接校验每个文件的 SHA-256
        #[arg(long)]
        verify_on_disk: bool,
    },
    /// 从本地文件写入指定逻辑路径和偏移；保留写入区间之外的数据
    Write {
        #[command(flatten)]
        target: PairTarget,
        name: String,
        input: PathBuf,
        #[arg(long, default_value_t = 0)]
        offset: u64,
    },
    /// 将逻辑文件读至标准输出或新文件
    Read {
        #[command(flatten)]
        target: PairTarget,
        name: String,
        #[arg(long, default_value_t = 0)]
        offset: u64,
        #[arg(long)]
        length: Option<u64>,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// 调整逻辑文件长度；扩展区读作零
    Truncate {
        #[command(flatten)]
        target: PairTarget,
        name: String,
        size: u64,
    },
    /// 将待刷 SSD 区间顺序追加到设备并提交映射
    Flush {
        #[command(flatten)]
        target: PairTarget,
    },
    /// 只读报告 Linux 分区块设备的 Zone 几何和写指针
    Report { device: PathBuf },
}

fn split_rel_path(path: &str) -> Result<Vec<&str>> {
    let trimmed = path.trim_start_matches('/');
    ensure!(!trimmed.is_empty(), "文件路径不能为空");
    let parts: Vec<&str> = trimmed.split('/').collect();
    for part in &parts {
        ensure!(
            !part.is_empty() && *part != "." && *part != "..",
            "非法逻辑路径：{path}"
        );
    }
    Ok(parts)
}

fn lookup_path(engine: &Engine, rel_path: &str) -> Result<u64> {
    let parts = split_rel_path(rel_path)?;
    let mut cur = ROOT_INODE;
    for part in parts {
        let attr = engine
            .lookup_in(cur, part)?
            .with_context(|| format!("路径不存在：{rel_path}"))?;
        cur = attr.inode;
    }
    Ok(cur)
}

fn resolve_or_create_file(engine: &Engine, rel_path: &str) -> Result<u64> {
    let (uid, gid) = Engine::default_owner();
    let parts = split_rel_path(rel_path)?;
    let (&file_name, dirs) = parts.split_last().context("文件路径不能为空")?;
    let mut parent = ROOT_INODE;
    for dir_name in dirs {
        match engine.lookup_in(parent, dir_name)? {
            Some(attr) => {
                ensure!(
                    attr.kind == InodeKind::Directory,
                    "路径组件不是目录：{dir_name}"
                );
                parent = attr.inode;
            }
            None => {
                let (dir_attr, _) = engine.mkdir(parent, dir_name, 0o755, uid, gid)?;
                parent = dir_attr.inode;
            }
        }
    }
    let (attr, _, _) =
        engine.create_or_open_in(parent, file_name, 0o644, uid, gid, false, false)?;
    Ok(attr.inode)
}

fn write_file(engine: &Engine, name: &str, path: &Path, mut offset: u64) -> Result<()> {
    let mut source =
        File::open(path).with_context(|| format!("打开输入文件 {}", path.display()))?;
    let inode = resolve_or_create_file(engine, name)?;
    let mut buffer = vec![0; IO_CHUNK];
    loop {
        let count = source.read(&mut buffer)?;
        if count == 0 {
            return Ok(());
        }
        let mut consumed = 0;
        while consumed < count {
            let (_, _, n) = engine.write_some(inode, offset, &buffer[consumed..count], false)?;
            consumed += n;
            offset += n as u64;
        }
    }
}

fn read_file(
    engine: &Engine,
    inode: u64,
    mut offset: u64,
    length: Option<u64>,
    mut sink: impl Write,
) -> Result<()> {
    let mut left = length.unwrap_or(u64::MAX - offset);
    while left > 0 {
        let count = left.min(IO_CHUNK as u64).min(u64::MAX - offset) as usize;
        if count == 0 {
            break;
        }
        let data = engine.read(inode, offset, count)?;
        if data.is_empty() {
            break;
        }
        sink.write_all(&data)?;
        offset += data.len() as u64;
        left -= data.len() as u64;
    }
    sink.flush()?;
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Install { preview } => {
            #[cfg(target_os = "linux")]
            install::run(preview)?;
            #[cfg(not(target_os = "linux"))]
            {
                let _ = preview;
                bail!("安装向导仅支持 Linux");
            }
        }
        Command::Manage { action } => {
            #[cfg(target_os = "linux")]
            install::manage(action)?;
            #[cfg(not(target_os = "linux"))]
            {
                let _ = action;
                bail!("实例管理仅支持 Linux");
            }
        }
        #[cfg(target_os = "linux")]
        Command::Service { action, name } => install::service(&action, &name)?,
        Command::Init {
            target,
            geometry,
            device_id,
        } => {
            let (device_dir, meta_dir) = target.resolve_checked(PoolConfig::check_init_layout)?;
            let engine = geometry.initialize(&device_dir, &meta_dir, device_id.as_deref())?;
            let id = engine.identity();
            println!(
                "已初始化 Format v{} 实例 metadata_version=2 checksums=crc32c\n  uuid={}\n  device_id={}\n  device={}\n  metadata={}\n  zones={} (identity_zone={}, first_data_zone={}) zone_capacity={}",
                id.format_version,
                id.instance_uuid,
                id.device_id,
                device_dir.display(),
                meta_dir.display(),
                id.geometry.zones,
                id.geometry.identity_zone,
                id.geometry.first_data_zone,
                id.geometry.zone_capacity,
            );
        }
        Command::Mount {
            target,
            cache_limit_bytes,
            pause_flush,
            allow_other,
            threads,
            event_log,
            ready_file,
        } => {
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (
                    target,
                    cache_limit_bytes,
                    pause_flush,
                    allow_other,
                    threads,
                    event_log,
                    ready_file,
                );
                bail!("FUSE 挂载仅支持 Linux，当前平台不支持 mount 命令");
            }
            #[cfg(target_os = "linux")]
            {
                // Validate ALL CLI arguments, mountpoint independence, and auxiliary output
                // isolation BEFORE opening `metadata.redb` read-write or starting any worker thread.
                ensure!(threads >= 1, "FUSE 工作线程数必须大于等于 1");
                let (device_dir, meta_dir, mountpoint, extra_protected) = target.resolve()?;
                let mount_c = resolve_existing_dir(&mountpoint, "mount")?;

                let MountDevicePaths {
                    canonical: device_c,
                    access: device,
                } = resolve_existing_device(&device_dir)?;
                let meta_c = resolve_existing_dir(&meta_dir, "metadata")?;
                // A single directory may be a legacy prototype; let the engine diagnose it.
                if device_c != meta_c {
                    ensure_distinct_dirs(&device_c, "device", &meta_c, "metadata")?;
                }
                ensure_distinct_dirs(&device_c, "device", &mount_c, "mount")?;
                ensure_distinct_dirs(&meta_c, "metadata", &mount_c, "mount")?;

                let mut protected_owned = extra_protected;
                protected_owned.extend([mount_c.clone(), device_c.clone(), meta_c.clone()]);
                protected_owned.sort_unstable();
                protected_owned.dedup();
                let control_root = isolated_control_directory(&protected_owned)?;
                protected_owned.push(control_root);
                let protected_refs: Vec<&Path> =
                    protected_owned.iter().map(PathBuf::as_path).collect();

                if let (Some(ev), Some(rf)) = (&event_log, &ready_file) {
                    fuse::ensure_distinct_auxiliary_files(ev, "--event-log", rf, "--ready-file")?;
                }
                if let Some(path) = &ready_file {
                    fuse::ensure_path_outside_dirs(path, &protected_refs, "--ready-file")?;
                }
                if let Some(path) = &event_log {
                    FileEventLogger::validate_outside(path, &protected_refs)?;
                }

                let options = EngineOptions {
                    cache_limit_bytes,
                    pause_background_flush: pause_flush,
                    ..EngineOptions::default()
                };
                let engine = Arc::new(Engine::open_pair_with_options(&device, &meta_c, options)?);

                let hooks: Arc<dyn FuseHooks> = match &event_log {
                    Some(path) => Arc::new(FileEventLogger::create_outside(path, &protected_refs)?),
                    None => Arc::new(NoopHooks),
                };
                let cfg = MountConfig {
                    fs_name: format!("hmpool:{}", engine.identity().device_id),
                    threads,
                    allow_other,
                };
                fuse::run_controlled_mount(
                    engine,
                    &mount_c,
                    &cfg,
                    hooks,
                    ready_file.as_deref(),
                    &device,
                    &meta_c,
                )?;
            }
        }
        Command::Unmount {
            mountpoint,
            config,
            timeout,
        } => {
            #[cfg(target_os = "linux")]
            {
                validate_non_empty_path_ref(&mountpoint, "mountpoint")?;
                let cfg = config.as_deref().map(PoolConfig::load).transpose()?;
                let uuid = fuse::unmount(
                    &mountpoint,
                    cfg.as_ref(),
                    std::time::Duration::from_secs(timeout),
                )?;
                println!("实例 {uuid} 已卸载并完成收尾，可搬走数据盘及配套元数据");
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (mountpoint, config, timeout);
                bail!("受控卸载仅支持 Linux");
            }
        }
        Command::Scrub {
            mountpoint,
            rate_mib,
        } => {
            validate_non_empty_path_ref(&mountpoint, "mountpoint")?;
            #[cfg(target_os = "linux")]
            fuse::scrub(&mountpoint, rate_mib)?;
            #[cfg(not(target_os = "linux"))]
            {
                let _ = rate_mib;
                bail!("在线巡检仅支持 Linux");
            }
        }
        Command::EnableChecksums {
            target,
            trust_current_data,
        } => {
            let (d, m) = target.resolve()?;
            let n = Engine::enable_checksums(&d, &m, trust_current_data)?;
            println!("uuid={trust_current_data} metadata_version=2 checksums=crc32c extents={n}");
        }
        Command::Inspect {
            target,
            verify_on_disk,
        } => {
            let (device_dir, meta_dir) = target.resolve()?;
            let inspector = Engine::open_inspector_pair(&device_dir, &meta_dir)?;
            let report = inspector.inspection()?;
            println!(
                "format_version={} uuid={} device_id={}",
                report.identity.format_version,
                report.identity.instance_uuid,
                report.identity.device_id
            );
            println!(
                "{}",
                if inspector.checksummed() {
                    "metadata_version=2 checksums=crc32c"
                } else {
                    "metadata_version=1 checksums=none"
                }
            );
            println!(
                "zones={} identity_zone={} first_data_zone={} zone_capacity={} tx_seq={} write_gen={}",
                report.zones,
                report.identity_zone,
                report.first_data_zone,
                report.zone_capacity,
                report.store.tx_seq,
                report.store.write_gen,
            );
            for (zone, wp) in report.zone_write_pointers.iter().enumerate() {
                let valid = report
                    .store
                    .zone_valid_bytes
                    .get(&(zone as u32))
                    .copied()
                    .unwrap_or(0);
                let role = if zone as u32 == report.identity_zone {
                    "identity"
                } else {
                    "data"
                };
                println!("zone={zone} role={role} wp={wp} valid_bytes={valid}");
            }
            println!(
                "staged_extents={} staged_bytes={}",
                report.store.staged.extents, report.store.staged.bytes
            );
            for dir in &report.store.directories {
                println!(
                    "dir path={} inode={} mode={:04o} uid={} gid={} nlink={}",
                    dir.path,
                    dir.attr.inode,
                    dir.attr.mode,
                    dir.attr.uid,
                    dir.attr.gid,
                    dir.attr.nlink
                );
            }
            if verify_on_disk {
                ensure!(
                    report.store.staged.extents == 0 && report.store.staged.bytes == 0,
                    "仍有 {} 个待刷区间（{} 字节），未满足纯盘落盘判据",
                    report.store.staged.extents,
                    report.store.staged.bytes
                );
            }
            for file in &report.store.files {
                if file.attr.kind == InodeKind::Symlink {
                    // A link stores a byte string in metadata, not file content in a Zone.
                    let target = inspector.readlink(file.attr.inode)?;
                    println!(
                        "symlink path={} inode={} nlink={} target={}",
                        file.path,
                        file.attr.inode,
                        file.attr.nlink,
                        target.escape_ascii()
                    );
                    continue;
                }
                if verify_on_disk {
                    let mut hasher = Sha256::new();
                    let bytes = inspector.visit_on_disk_only(file.attr.inode, |chunk| {
                        hasher.update(chunk);
                        Ok(())
                    })?;
                    ensure!(
                        bytes == file.attr.size,
                        "文件 {} 纯盘读回长度 {} 与元数据长度 {} 不符",
                        file.path,
                        bytes,
                        file.attr.size
                    );
                    let digest = hasher.finalize_hex();
                    println!(
                        "file path={} inode={} mode={:04o} size={} gen={} staged_extents={} staged_bytes={} zone_extents={} zone_bytes={} on_disk_sha256={digest}",
                        file.path,
                        file.attr.inode,
                        file.attr.mode,
                        file.attr.size,
                        file.attr.generation,
                        file.staged_extents,
                        file.staged_bytes,
                        file.zone_extents,
                        file.zone_bytes,
                    );
                } else {
                    println!(
                        "file path={} inode={} mode={:04o} size={} gen={} staged_extents={} staged_bytes={} zone_extents={} zone_bytes={}",
                        file.path,
                        file.attr.inode,
                        file.attr.mode,
                        file.attr.size,
                        file.attr.generation,
                        file.staged_extents,
                        file.staged_bytes,
                        file.zone_extents,
                        file.zone_bytes,
                    );
                }
            }
            for ext in &report.store.zone_extents {
                println!(
                    "extent zone={} physical={} inode={} logical={} length={}",
                    ext.zone, ext.physical_offset, ext.inode, ext.logical_offset, ext.length
                );
            }
        }
        Command::Write {
            target,
            name,
            input,
            offset,
        } => {
            let (device_dir, meta_dir) = target.resolve()?;
            let engine = Engine::open_pair(&device_dir, &meta_dir)?;
            write_file(&engine, &name, &input, offset)?;
        }
        Command::Read {
            target,
            name,
            offset,
            length,
            output,
        } => {
            let (device_dir, meta_dir) = target.resolve()?;
            let engine = Engine::open_pair(&device_dir, &meta_dir)?;
            let inode = lookup_path(&engine, &name)?;
            match output {
                Some(path) => {
                    let sink = BufWriter::new(
                        File::create_new(&path)
                            .with_context(|| format!("创建输出文件 {}", path.display()))?,
                    );
                    read_file(&engine, inode, offset, length, sink)?;
                }
                None => read_file(&engine, inode, offset, length, io::stdout().lock())?,
            }
        }
        Command::Truncate { target, name, size } => {
            let (device_dir, meta_dir) = target.resolve()?;
            let engine = Engine::open_pair(&device_dir, &meta_dir)?;
            let inode = lookup_path(&engine, &name)?;
            engine.truncate(inode, size)?;
        }
        Command::Flush { target } => {
            let (device_dir, meta_dir) = target.resolve()?;
            let engine = Engine::open_pair(&device_dir, &meta_dir)?;
            engine.flush()?;
        }
        Command::Report { device } => {
            let zones = zbd::report(&device)?;
            println!("设备 {} 共报告 {} 个 Zone", device.display(), zones.len());
            for (index, zone) in zones.iter().enumerate() {
                println!(
                    "zone={index} start_sector={} len_sectors={} capacity_sectors={} wp_sector={} type={} condition={}",
                    zone.start_sector,
                    zone.len_sectors,
                    zone.capacity_sectors,
                    zone.wp_sector,
                    zone.zone_type,
                    zone.condition
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::error::ErrorKind;

    #[test]
    fn cache_limit_is_positive_and_mount_only() {
        for (args, expected) in [
            (&[][..], DEFAULT_CACHE_LIMIT_BYTES),
            (&["--cache-limit-bytes", "1"][..], 1),
        ] {
            let cli = Cli::try_parse_from(["hmpool", "mount"].iter().chain(args)).unwrap();
            let Command::Mount {
                cache_limit_bytes, ..
            } = cli.command
            else {
                unreachable!()
            };
            assert_eq!(cache_limit_bytes, expected);
        }
        for (subcommand, value, reason) in [
            ("mount", "0", ErrorKind::ValueValidation),
            ("init", "1", ErrorKind::UnknownArgument),
            ("flush", "1", ErrorKind::UnknownArgument),
        ] {
            let result = Cli::try_parse_from(["hmpool", subcommand, "--cache-limit-bytes", value]);
            assert!(matches!(result, Err(err) if err.kind() == reason));
        }
    }
}
