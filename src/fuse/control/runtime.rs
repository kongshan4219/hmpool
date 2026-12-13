//! Private, per-mount-namespace session records survive the loss of the client socket.
use super::*;
use crate::checksum::Sha256;
use serde::{Deserialize, Serialize};
use std::ffi::OsStr;
use std::fs::{DirBuilder, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Phase {
    Serving,
    Detaching,
    Detached,
    Closing,
    Closed,
    CloseFailed,
    Unconfirmed,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Location {
    path: Vec<u8>,
    dev: u64,
    ino: u64,
    // Distinct block-special inodes can name the same Linux device. Older (file-backend)
    // records omit this field; their directory identity remains st_dev + st_ino.
    pub(super) block_rdev: Option<u64>,
}

impl Location {
    pub(super) fn capture(path: &Path) -> Result<Self> {
        let canonical = path.canonicalize()?;
        let stat = fs::metadata(&canonical)?;
        let block_rdev = stat.file_type().is_block_device().then(|| stat.rdev());
        // Recovery resolves a block by its configured name, even when the caller
        // used a relative by-id alias. Directory records keep their fixed target.
        let path = if block_rdev.is_some() {
            std::path::absolute(path)?
        } else {
            canonical
        };
        Ok(Self {
            path: path.as_os_str().as_bytes().to_vec(),
            dev: stat.dev(),
            ino: stat.ino(),
            block_rdev,
        })
    }

    pub(super) fn path(&self) -> &Path {
        Path::new(OsStr::from_bytes(&self.path))
    }

    pub(super) fn matches(&self, path: &Path) -> Result<bool> {
        let stat = fs::metadata(path)?;
        if let Some(rdev) = self.block_rdev {
            Ok(stat.file_type().is_block_device() && stat.rdev() == rdev)
        } else {
            Ok((stat.dev(), stat.ino()) == (self.dev, self.ino))
        }
    }

    pub(super) fn same_device(&self, other: &Location) -> bool {
        self == other || (self.block_rdev.is_some() && self.block_rdev == other.block_rdev)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Record {
    pub(super) generation: String,
    pub(super) uuid: String,
    pub(super) device_id: String,
    pub(super) mount: Location,
    pub(super) device: Location,
    pub(super) metadata: Location,
    pub(super) mount_id: u64,
    pub(super) underlay_id: u64,
    pub(super) phase: Phase,
    pub(super) detail: String,
}

impl Record {
    pub(super) fn attached(&self) -> Result<bool> {
        Ok(mount_id(self.mount.path())? == self.mount_id)
    }

    pub(super) fn check_detached(&self) -> Result<()> {
        let current = open_mountpoint(self.mount.path())?;
        let stat = current.metadata()?;
        ensure!(
            fd_mount_id(&current)? == self.underlay_id
                && (stat.dev(), stat.ino()) == (self.mount.dev, self.mount.ino),
            "原挂载点已被替换，无法确认原会话摘载结果"
        );
        Ok(())
    }

    pub(super) fn check_config(&self, target: &Path, config: Option<&PoolConfig>) -> Result<()> {
        ensure!(target == self.mount.path(), "控制会话的挂载路径不匹配");
        if let Some(cfg) = config {
            let disk = cfg
                .disks
                .iter()
                .find(|d| {
                    d.mount_path()
                        .and_then(|p| Ok(p.canonicalize()?))
                        .is_ok_and(|p| p == target)
                })
                .context("配置文件没有该挂载目录")?;
            ensure!(
                self.device.matches(&disk.device_path()?)?
                    && self.metadata.matches(&disk.metadata_path()?)?,
                "配置与运行会话的盘或元数据目录身份不匹配"
            );
        }
        Ok(())
    }
}

pub(super) fn open_mountpoint(path: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(path)?)
}

pub(super) fn mount_id(path: &Path) -> Result<u64> {
    fd_mount_id(&open_mountpoint(path)?)
}

pub(in crate::fuse) fn fd_mount_id(file: &File) -> Result<u64> {
    // Prefer a boot-unique ID when the kernel provides it (Linux 6.8+).
    let mut stat: libc::statx = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::statx(
            file.as_raw_fd(),
            c"".as_ptr(),
            libc::AT_EMPTY_PATH,
            libc::STATX_MNT_ID_UNIQUE,
            &mut stat,
        )
    };
    if rc == 0 && stat.stx_mask & libc::STATX_MNT_ID_UNIQUE != 0 {
        return Ok(stat.stx_mnt_id);
    }
    let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd()))?;
    Ok(info
        .lines()
        .find_map(|s| s.strip_prefix("mnt_id:"))
        .context("系统缺少挂载 ID")?
        .trim()
        .parse()?)
}

pub(super) enum SessionLock {
    Request,
    Owner,
}

pub(super) struct Registry {
    root: PathBuf,
    prefix: PathBuf,
    lock_offset: i64,
}

fn check_regular_if_present(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => ensure!(meta.is_file(), "控制路径不是普通文件：{}", path.display()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => (),
        Err(err) => return Err(err.into()),
    }
    Ok(())
}

impl Registry {
    pub(super) fn at(path: &Path, create: bool) -> Result<Self> {
        // A fixed base also works for a shell with a different TMPDIR or XDG_RUNTIME_DIR.
        let uid = unsafe { libc::geteuid() };
        let root = control_directory();
        if create
            && let Err(e) = DirBuilder::new().mode(0o700).create(&root)
            && e.kind() != io::ErrorKind::AlreadyExists
        {
            return Err(e.into());
        }
        let stat = fs::symlink_metadata(&root).context("找不到受控挂载会话目录")?;
        ensure!(
            stat.is_dir() && stat.uid() == uid && stat.mode() & 0o077 == 0,
            "控制会话目录的类型、属主或权限不符"
        );
        let ns = fs::metadata("/proc/self/ns/mnt")?;
        let mut key = Sha256::new();
        key.update(&fs::read("/proc/sys/kernel/random/boot_id")?);
        key.update(&ns.dev().to_le_bytes());
        key.update(&ns.ino().to_le_bytes());
        key.update(path.as_os_str().as_bytes());
        let digest = key.finalize();
        let prefix = root.join(
            digest
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
        );
        // Two adjacent OFD byte-range locks per key. Keeping one lock file avoids
        // leaving per-mount lock files or racing unlink against a concurrent open.
        let lock_offset = i64::from_le_bytes(digest[..8].try_into().unwrap()) & (i64::MAX - 1);
        Ok(Self {
            root,
            prefix,
            lock_offset,
        })
    }

    pub(super) fn lock(&self, lock: SessionLock) -> Result<File> {
        let path = self.root.join("registry.lock");
        check_regular_if_present(&path)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        ensure!(file.metadata()?.is_file(), "控制锁不是普通文件");
        let mut range: libc::flock = unsafe { std::mem::zeroed() };
        range.l_type = libc::F_WRLCK as _;
        range.l_whence = libc::SEEK_SET as _;
        range.l_start = self.lock_offset + lock as i64;
        range.l_len = 1;
        // The kernel releases this nonblocking lock on last close, including SIGKILL.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &range) } == -1 {
            let err = io::Error::last_os_error();
            if matches!(err.raw_os_error(), Some(libc::EACCES | libc::EAGAIN)) {
                return Err(err).context("EBUSY: 此挂载目录已有会话或控制请求");
            }
            return Err(err).context("获取运行态会话锁");
        }
        Ok(file)
    }

    pub(super) fn socket(&self, generation: &str) -> PathBuf {
        self.root.join(format!("{generation}.sock"))
    }

    pub(super) fn read_optional(&self) -> Result<Option<Record>> {
        let path = self.prefix.with_extension("toml");
        check_regular_if_present(&path)?;
        let mut file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
        {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).context("读取受控会话记录"),
        };
        ensure!(file.metadata()?.is_file(), "受控会话记录不是普通文件");
        let mut data = String::new();
        file.read_to_string(&mut data)?;
        let record: Record = toml::from_str(&data).context("受控会话记录无效")?;
        Uuid::parse_str(&record.generation).context("无效的会话代次")?;
        Ok(Some(record))
    }

    pub(super) fn read(&self) -> Result<Record> {
        self.read_optional()?
            .context("找不到目标挂载的受控会话记录")
    }

    pub(super) fn save(&self, record: &Record) -> Result<()> {
        let data = toml::to_string(record)?;
        let dest = self.prefix.with_extension("toml");
        check_regular_if_present(&dest)?;
        // Never follow/truncate an existing entry (in particular a symlink to a block node).
        let tmp = self.root.join(format!("{}.tmp", Uuid::new_v4()));
        let mut f = File::create_new(&tmp)?;
        let res = f
            .write_all(data.as_bytes())
            .and_then(|()| fs::rename(&tmp, dest));
        if res.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        Ok(res?)
    }

    pub(super) fn remove(&self) -> Result<()> {
        fs::remove_file(self.prefix.with_extension("toml"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn record_io_does_not_follow_control_file_aliases() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let registry = Registry {
            root: tmp.path().into(),
            prefix: tmp.path().join("record"),
            lock_offset: 0,
        };
        let location = || Location::capture(tmp.path());
        let record = Record {
            uuid: Uuid::new_v4().to_string(),
            device_id: "sim".into(),
            mount: location()?,
            device: location()?,
            metadata: location()?,
            generation: Uuid::new_v4().to_string(),
            mount_id: 1,
            underlay_id: 0,
            phase: Phase::Serving,
            detail: String::new(),
        };
        let sentinel = tmp.path().join("sentinel");
        fs::write(&sentinel, b"unchanged")?;
        symlink(&sentinel, registry.prefix.with_extension("tmp"))?;
        registry.save(&record)?;
        assert_eq!(registry.read()?.generation, record.generation);
        assert_eq!(fs::read(&sentinel)?, b"unchanged");
        registry.remove()?;
        symlink(&sentinel, registry.prefix.with_extension("toml"))?;
        assert!(registry.save(&record).is_err());
        assert!(registry.read_optional().is_err());
        Ok(())
    }

    #[test]
    #[ignore = "需要 HMPOOL_TEST_INERT_BLOCK 指向 b 0 0 专用夹具，仅 stat"]
    fn control_alias_verifies_block_device_number_not_devtmpfs_inode() -> Result<()> {
        let node =
            PathBuf::from(std::env::var_os("HMPOOL_TEST_INERT_BLOCK").expect("缺少专用块节点夹具"));
        let tmp = tempfile::tempdir()?;
        let by_id = tmp.path().join("by-id");
        symlink(&node, &by_id)?;
        let current = Location::capture(&by_id)?;
        assert_eq!(current.block_rdev, Some(0));
        // The serialized locator for handoff must follow the configured name, not
        // keep certifying the old node after the name has moved or disappeared.
        let saved: Location = toml::from_str(&toml::to_string(&current)?)?;
        fs::remove_file(&by_id)?;
        symlink(tmp.path(), &by_id)?;
        assert!(!saved.matches(saved.path())?);
        let directory = Location::capture(&by_id)?;
        fs::remove_file(&by_id)?;
        assert!(directory.matches(directory.path())?);
        // A control record for another mknod of this same dev_t has a different inode.
        let mut alias = Location {
            path: b"/by-alias".to_vec(),
            dev: 0,
            ino: 0,
            block_rdev: Some(0),
        };
        assert!(alias.same_device(&current) && alias.matches(&node)?);
        alias.block_rdev = Some(1);
        assert!(!alias.same_device(&current) && !alias.matches(&node)?);
        Ok(())
    }
}
