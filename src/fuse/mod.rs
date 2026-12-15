//! Single-disk Linux FUSE session over a Format v1 `Engine`.
//!
//! Linux-specific FUSE dependencies are isolated under `#[cfg(target_os = "linux")]`;
//! other platforms expose the shared configuration and event types and report an
//! explicit unsupported error when attempting to mount.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};

use crate::config::normalize_path_identity;
use crate::engine::{Engine, StagedSummary};

#[cfg(target_os = "linux")]
mod control;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(any(target_os = "linux", test))]
mod scrub;
#[cfg(any(target_os = "linux", test))]
mod writes;
#[cfg(target_os = "linux")]
pub use control::{control_directory, scrub, unmount};

#[cfg(target_os = "linux")]
pub use linux::{BackgroundMount, MountedSession, mount_session, spawn_session};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MountConfig {
    pub fs_name: String,
    pub threads: usize,
    /// Opt in to kernel mode-bit checks for clients other than the mounting user.
    pub allow_other: bool,
}

impl Default for MountConfig {
    fn default() -> Self {
        Self {
            fs_name: "hmpool".to_string(),
            threads: 4,
            allow_other: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InitEvent {
    pub abi_major: u32,
    pub abi_minor: u32,
    pub kernel_capabilities: u64,
    pub negotiated_flags: u64,
    pub negotiated_from_handshake: bool,
    pub writeback_cache: bool,
    pub no_open_support: bool,
    pub no_opendir_support: bool,
    pub max_write: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OpenEvent {
    pub inode: u64,
    pub fh: u64,
    pub open_flags: i32,
    pub fopen_flags: u32,
    pub direct_io: bool,
    pub created: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriteEvent {
    pub inode: u64,
    pub fh: u64,
    pub offset: u64,
    pub len: usize,
    pub size: u64,
    pub generation: u64,
    pub tx_seq: u64,
    pub staged: Option<StagedSummary>,
    pub write_flags: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TruncateEvent {
    pub inode: u64,
    pub size: u64,
    pub generation: u64,
    pub tx_seq: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FsyncEvent {
    pub inode: u64,
    pub fh: u64,
    pub datasync: bool,
    pub size: u64,
    pub generation: u64,
    pub tx_seq: u64,
    pub staged: Option<StagedSummary>,
    pub background_flush_paused: bool,
    pub flush_append_count: u64,
}

/// Optional observer/gate hooks for tracing FUSE lifecycle events and enforcing
/// deterministic ordering in acceptance tests.
pub trait FuseHooks: Send + Sync + 'static {
    /// Whether `WriteEvent::staged` should be populated via a read transaction on each write.
    /// Defaults to `false` so hot write paths avoid extra metadata scans when untraced.
    fn collect_staged_on_write(&self) -> bool {
        false
    }
    /// Whether `FsyncEvent::staged` should be populated via a read transaction on each fsync.
    /// Defaults to `false` so ordinary `fsync` remains O(1) without scanning other files.
    fn collect_staged_on_fsync(&self) -> bool {
        false
    }
    /// Called on the control thread at the named unmount barrier.
    fn on_unmount_phase(&self, _phase: &'static str) -> Result<()> {
        Ok(())
    }
    fn on_init(&self, _event: &InitEvent) {}
    fn on_open(&self, _event: &OpenEvent) {}
    /// Called immediately after `Engine::write_stat` commits durably to redb and
    /// immediately before sending the FUSE_WRITE reply back to the kernel.
    fn on_write_committed(&self, _event: &WriteEvent) {}
    fn on_write_replied(&self, _event: &WriteEvent) {}
    fn on_truncate(&self, _event: &TruncateEvent) {}
    fn on_fsync(&self, _event: &FsyncEvent) {}
    fn on_read(&self, _inode: u64, _offset: u64, _len: usize) {}
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NoopHooks;

impl FuseHooks for NoopHooks {}

#[cfg(unix)]
fn shares_protected_inode(target: &fs::Metadata, protected_paths: &[&Path]) -> Result<bool> {
    let same = |m: &fs::Metadata| (m.dev(), m.ino()) == (target.dev(), target.ino());
    for path in protected_paths {
        let meta = match fs::metadata(path) {
            Ok(meta) => meta,
            // The control directory need not exist yet during CLI preflight.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e).with_context(|| format!("检查受保护路径 {}", path.display())),
        };
        if same(&meta) {
            return Ok(true);
        }
        // A block node is an endpoint, not a directory of simulated Zone files.
        if meta.is_dir() {
            for entry in fs::read_dir(path)? {
                match entry?.metadata() {
                    Ok(m) if same(&m) => return Ok(true),
                    Ok(_) => (),
                    // Concurrent registry publication may have already renamed a temp file.
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                    Err(e) => return Err(e.into()),
                }
            }
        }
    }
    Ok(false)
}

/// Ensures two auxiliary output files (e.g., `--event-log` and `--ready-file`) do not point
/// to the same path or underlying file inode.
pub fn ensure_distinct_auxiliary_files(
    a: &Path,
    label_a: &str,
    b: &Path,
    label_b: &str,
) -> Result<()> {
    let norm_a = normalize_path_identity(a)?;
    let norm_b = normalize_path_identity(b)?;
    ensure!(
        norm_a != norm_b,
        "{label_a} ({}) 与 {label_b} ({}) 不能指向同一路径",
        a.display(),
        b.display()
    );
    #[cfg(unix)]
    if let (Ok(ma), Ok(mb)) = (fs::metadata(a), fs::metadata(b)) {
        ensure!(
            (ma.dev(), ma.ino()) != (mb.dev(), mb.ino()),
            "{label_a} ({}) 与 {label_b} ({}) 不能硬链接到同一底层文件",
            a.display(),
            b.display()
        );
    }
    Ok(())
}

/// Ensures a file output path (such as `--event-log` or `--ready-file`) is a valid file path
/// outside protected storage paths (block nodes, simulation/metadata directories and mounts).
/// Check both names and inodes before opening an engine or writing an auxiliary output.
pub fn ensure_path_outside_dirs(
    target: &Path,
    protected_paths: &[&Path],
    label: &str,
) -> Result<()> {
    let file_name = target
        .file_name()
        .with_context(|| format!("{label} 必须是有效的文件路径：{}", target.display()))?;
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let canonical_parent = fs::canonicalize(parent)
        .with_context(|| format!("{label} 的父目录不存在或不可解析：{}", parent.display()))?;
    ensure!(
        canonical_parent.is_dir(),
        "{label} 的父路径不是目录：{}",
        parent.display()
    );

    let mut candidates: Vec<PathBuf> = vec![canonical_parent.join(file_name)];
    match fs::metadata(target) {
        Ok(meta) => {
            ensure!(
                meta.is_file(),
                "{label} 必须指向普通文件：{}",
                target.display()
            );
            candidates.push(fs::canonicalize(target)?);
            #[cfg(unix)]
            ensure!(
                !shares_protected_inode(&meta, protected_paths)?,
                "{label} ({}) 与受保护文件共享同一 inode，拒绝覆写",
                target.display()
            );
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound && target.is_symlink() => {
            let link_target = fs::read_link(target)
                .with_context(|| format!("读取 {label} 符号链接失败：{}", target.display()))?;
            let resolved_link = if link_target.is_absolute() {
                link_target
            } else {
                canonical_parent.join(link_target)
            };
            if let Some(link_name) = resolved_link.file_name() {
                let link_parent = resolved_link
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."));
                let canonical_link_parent = fs::canonicalize(link_parent).with_context(|| {
                    format!(
                        "{label} 符号链接目标的父目录不可解析：{}",
                        resolved_link.display()
                    )
                })?;
                candidates.push(canonical_link_parent.join(link_name));
            } else {
                bail!("{label} 指向非法路径：{}", target.display());
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
        Err(err) => {
            return Err(err).with_context(|| format!("检查 {label} 路径 {}", target.display()));
        }
    }

    for path in protected_paths {
        let protected = normalize_path_identity(path)?;
        for candidate in &candidates {
            ensure!(
                !candidate.starts_with(&protected),
                "{label} ({}) 不能占用受保护路径 {} 或其子路径",
                target.display(),
                protected.display()
            );
        }
    }

    Ok(())
}

/// Appends structured, flushed event lines to a file for CLI tracing.
pub struct FileEventLogger {
    file: Mutex<File>,
}

impl FileEventLogger {
    pub fn create(path: &Path) -> Result<Self> {
        Self::create_outside(path, &[])
    }

    /// Validate before opening a writable engine. The Linux logger opens the final name with O_NOFOLLOW.
    pub fn validate_outside(path: &Path, protected_paths: &[&Path]) -> Result<()> {
        ensure_path_outside_dirs(path, protected_paths, "--event-log")?;
        #[cfg(target_os = "linux")]
        ensure!(
            !path.is_symlink(),
            "--event-log 不接受符号链接：{}",
            path.display()
        );
        Ok(())
    }

    /// Opens or creates the event log safely without truncating before inode verification.
    /// On Linux/Unix, uses `O_NOFOLLOW` so symlinks cannot redirect truncation after pre-checks,
    /// and verifies the opened file descriptor does not share an inode with any protected file
    /// before calling `set_len(0)`.
    pub fn create_outside(path: &Path, protected_paths: &[&Path]) -> Result<Self> {
        Self::validate_outside(path, protected_paths)?;
        let mut opts = OpenOptions::new();
        opts.create(true).write(true);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = opts
            .open(path)
            .with_context(|| format!("打开事件日志 {}", path.display()))?;
        #[cfg(unix)]
        {
            let opened_meta = file
                .metadata()
                .with_context(|| format!("读取事件日志属性 {}", path.display()))?;
            ensure!(
                opened_meta.is_file(),
                "--event-log ({}) 必须是普通文件",
                path.display()
            );
            ensure!(
                !shares_protected_inode(&opened_meta, protected_paths)?,
                "--event-log ({}) 与受保护目录中的文件共享同一 inode，拒绝截断",
                path.display()
            );
        }
        file.set_len(0)
            .with_context(|| format!("初始化事件日志 {}", path.display()))?;
        Ok(Self {
            file: Mutex::new(file),
        })
    }

    fn record(&self, line: &str) {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        if let Ok(mut file) = self.file.lock() {
            let _ = writeln!(file, "{}.{:09} {line}", ts.as_secs(), ts.subsec_nanos());
            let _ = file.flush();
        }
    }
}

impl FuseHooks for FileEventLogger {
    fn collect_staged_on_write(&self) -> bool {
        true
    }

    fn collect_staged_on_fsync(&self) -> bool {
        true
    }

    fn on_unmount_phase(&self, phase: &'static str) -> Result<()> {
        self.record(&format!("UNMOUNT phase={phase}"));
        Ok(())
    }

    fn on_init(&self, e: &InitEvent) {
        self.record(&format!(
            "FUSE_INIT abi={}.{} kernel_caps={:#x} negotiated={:#x} from_handshake={} writeback_cache={} no_open_support={} no_opendir_support={} max_write={}",
            e.abi_major,
            e.abi_minor,
            e.kernel_capabilities,
            e.negotiated_flags,
            u8::from(e.negotiated_from_handshake),
            u8::from(e.writeback_cache),
            u8::from(e.no_open_support),
            u8::from(e.no_opendir_support),
            e.max_write
        ));
    }

    fn on_open(&self, e: &OpenEvent) {
        self.record(&format!(
            "FUSE_OPEN inode={} fh={} open_flags={:#x} fopen_flags={:#x} direct_io={} created={}",
            e.inode,
            e.fh,
            e.open_flags,
            e.fopen_flags,
            u8::from(e.direct_io),
            u8::from(e.created)
        ));
    }

    fn on_write_committed(&self, e: &WriteEvent) {
        let staged = e.staged.unwrap_or_default();
        self.record(&format!(
            "FUSE_WRITE_COMMITTED inode={} fh={} offset={} len={} size={} gen={} tx_seq={} staged_extents={} staged_bytes={} write_flags={:#x}",
            e.inode,
            e.fh,
            e.offset,
            e.len,
            e.size,
            e.generation,
            e.tx_seq,
            staged.extents,
            staged.bytes,
            e.write_flags
        ));
    }

    fn on_write_replied(&self, e: &WriteEvent) {
        self.record(&format!(
            "FUSE_WRITE_REPLIED inode={} fh={} offset={} len={} size={} gen={} tx_seq={}",
            e.inode, e.fh, e.offset, e.len, e.size, e.generation, e.tx_seq
        ));
    }

    fn on_truncate(&self, e: &TruncateEvent) {
        self.record(&format!(
            "FUSE_TRUNCATE inode={} size={} gen={} tx_seq={}",
            e.inode, e.size, e.generation, e.tx_seq
        ));
    }

    fn on_fsync(&self, e: &FsyncEvent) {
        let staged = e.staged.unwrap_or_default();
        self.record(&format!(
            "FUSE_FSYNC inode={} fh={} datasync={} size={} gen={} tx_seq={} staged_extents={} staged_bytes={} background_flush_paused={} flush_append_count={}",
            e.inode,
            e.fh,
            u8::from(e.datasync),
            e.size,
            e.generation,
            e.tx_seq,
            staged.extents,
            staged.bytes,
            u8::from(e.background_flush_paused),
            e.flush_append_count
        ));
    }

    fn on_read(&self, inode: u64, offset: u64, len: usize) {
        self.record(&format!(
            "FUSE_READ inode={inode} offset={offset} len={len}"
        ));
    }
}

/// Run a paired mount with an external control endpoint and checked offline handoff.
#[cfg(target_os = "linux")]
pub fn run_controlled_mount(
    engine: Arc<Engine>,
    mountpoint: &Path,
    config: &MountConfig,
    hooks: Arc<dyn FuseHooks>,
    ready_file: Option<&Path>,
    device: &Path,
    metadata: &Path,
) -> Result<()> {
    if let Some(ready) = ready_file {
        ensure_path_outside_dirs(
            ready,
            &[mountpoint, device, metadata, &control_directory()],
            "--ready-file",
        )?;
    }
    let server =
        control::ControlServer::reserve(mountpoint, device, metadata, &engine, hooks.clone())?;
    linux::run_controlled_mount(engine, mountpoint, config, hooks, ready_file, server)
}

/// Mounts `engine` at `mountpoint` and runs the FUSE session until unmounted.
pub fn run_mount(
    engine: Arc<Engine>,
    mountpoint: &Path,
    config: &MountConfig,
    hooks: Arc<dyn FuseHooks>,
    ready_file: Option<&Path>,
) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        linux::run_mount(engine, mountpoint, config, hooks, ready_file)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (engine, config, hooks, ready_file);
        anyhow::bail!("FUSE 挂载仅支持 Linux，无法挂载 {}", mountpoint.display())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn event_logger_writes_structured_lines() -> Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("events.log");
        let logger = FileEventLogger::create(&path)?;
        logger.on_init(&InitEvent {
            abi_major: 7,
            abi_minor: 40,
            kernel_capabilities: 0xffff,
            negotiated_flags: 0x09,
            negotiated_from_handshake: true,
            writeback_cache: false,
            no_open_support: false,
            no_opendir_support: false,
            max_write: 1024 * 1024,
        });
        let content = std::fs::read_to_string(&path)?;
        assert!(content.contains("FUSE_INIT abi=7.40"));
        assert!(content.contains("from_handshake=1"));
        assert!(content.contains("writeback_cache=0"));
        Ok(())
    }

    #[test]
    fn path_isolation_rejects_protected_dirs_and_same_aux_paths() -> Result<()> {
        let dir = tempdir()?;
        let da = dir.path().join("da");
        let ma = dir.path().join("ma");
        let mnt = dir.path().join("mnt");
        let outside = dir.path().join("outside.log");
        let ready = dir.path().join("ready.txt");
        fs::create_dir(&da)?;
        fs::create_dir(&ma)?;
        fs::create_dir(&mnt)?;

        ensure_path_outside_dirs(&outside, &[&da, &ma, &mnt], "--event-log")?;
        ensure_distinct_auxiliary_files(&outside, "--event-log", &ready, "--ready-file")?;
        assert!(
            ensure_distinct_auxiliary_files(&outside, "--event-log", &outside, "--ready-file")
                .is_err()
        );
        assert!(
            ensure_path_outside_dirs(&ma.join("metadata.redb"), &[&da, &ma, &mnt], "--event-log")
                .is_err()
        );
        assert!(
            ensure_path_outside_dirs(
                &da.join("zone-00000000.bin"),
                &[&da, &ma, &mnt],
                "--event-log"
            )
            .is_err()
        );
        assert!(
            ensure_path_outside_dirs(&mnt.join("ready.txt"), &[&da, &ma, &mnt], "--ready-file")
                .is_err()
        );

        #[cfg(unix)]
        {
            let db = ma.join("metadata.redb");
            fs::write(&db, b"precious-db")?;
            let hardlink = dir.path().join("evil-hardlink.log");
            fs::hard_link(&db, &hardlink)?;
            assert!(
                FileEventLogger::create_outside(&hardlink, &[&da, &ma, &mnt]).is_err(),
                "external hard link to protected metadata.redb must be rejected"
            );
            assert_eq!(fs::read(&db)?, b"precious-db");
        }
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn non_linux_mount_returns_clear_error() -> Result<()> {
        use crate::engine::EngineOptions;
        let dir = tempdir()?;
        let da = dir.path().join("da");
        let ma = dir.path().join("ma");
        let mnt = dir.path().join("mnt");
        std::fs::create_dir(&mnt)?;
        let engine = Arc::new(Engine::create_pair(
            &da,
            &ma,
            2,
            4096,
            None,
            EngineOptions::default(),
        )?);
        let err = run_mount(
            engine,
            &mnt,
            &MountConfig::default(),
            Arc::new(NoopHooks),
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("Linux"));
        Ok(())
    }
}
