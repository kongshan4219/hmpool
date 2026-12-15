//! Whole-disk reset is never part of format, startup, adoption or recovery.
use super::{LinuxZbd, ZoneOp, direct, manage, report_all, sync};
use crate::zbd::reset::{Medium, Snapshot};
use crate::zbd::{InstallRegion, ResetStage, ZoneInfo};
use anyhow::{Context, Result, ensure};
use std::fs::{self, File};
use std::path::{Path, PathBuf};

/// A read-only preview bound to a single Linux disk incarnation.
#[derive(PartialEq)]
pub struct WholeDiskReset {
    path: PathBuf,
    dev: String,
    diskseq: u64,
    before: Snapshot,
}

impl WholeDiskReset {
    pub fn inspect(path: &Path, dev: &str) -> Result<Self> {
        let (disk, diskseq) = Disk::open(path, dev, false)?;
        Ok(Self {
            path: path.to_owned(),
            dev: dev.to_owned(),
            diskseq,
            before: disk.snapshot()?,
        })
    }

    pub fn region(&self) -> InstallRegion {
        self.before.region
    }

    /// Irreversible. Call only after confirming the whole disk and checking host conflicts.
    pub fn restore_blank(self) -> Result<()> {
        self.restore_blank_with_progress(|_, _, _| {})
    }

    /// Same destructive operation, reporting (stage, completed, total) in bytes or zones.
    /// A stage reaches its total only after all required syncs and checks succeed.
    pub fn restore_blank_with_progress(
        self,
        progress: impl FnMut(ResetStage, u64, u64),
    ) -> Result<()> {
        let (mut disk, diskseq) = Disk::open(&self.path, &self.dev, true)?;
        ensure!(diskseq == self.diskseq, "硬盘已重新连接，请重新选择");
        self.before.restore_blank(&mut disk, progress)
    }
}

struct Disk {
    file: File,
    logical: u32,
}

impl Disk {
    fn open(path: &Path, dev: &str, writable: bool) -> Result<(Self, u64)> {
        let (file, logical) = LinuxZbd::claim_source(path, dev, writable)?;
        let sys = Path::new("/sys/dev/block").join(dev);
        ensure!(
            !sys.join("partition").try_exists()?
                && fs::read_dir(sys.join("holders"))?.next().is_none()
                && fs::read_dir(sys.join("slaves"))?.next().is_none(),
            "强制初始化仅支持未占用的独立整盘"
        );
        for entry in fs::read_dir(&sys)? {
            let entry = entry?;
            ensure!(
                !entry.file_type()?.is_dir() || !entry.path().join("partition").try_exists()?,
                "硬盘存在分区，拒绝强制初始化"
            );
        }
        let seq = fs::read_to_string(sys.join("diskseq")).context("无法核对内核磁盘序号")?;
        Ok((Self { file, logical }, seq.trim().parse()?))
    }
}

impl Medium for Disk {
    fn snapshot(&self) -> Result<Snapshot> {
        Snapshot::capture(report_all(&self.file)?, self.logical, |offset, data| {
            direct::read_bytes(&self.file, offset, data, self.logical.into())
        })
    }

    fn zero_prefix(&mut self, bytes: u64, report: &mut dyn FnMut(u64)) -> Result<()> {
        // Zone boundaries are 4 KiB aligned. Never pad into the sequential suffix.
        const ZEROS: &[u8; 1024 * 1024] = &[0; 1024 * 1024];
        let mut offset = 0;
        while offset < bytes {
            let n = (bytes - offset).min(ZEROS.len() as u64) as usize;
            direct::write_record(&self.file, offset, &ZEROS[..n])?;
            offset += n as u64;
            report(offset);
        }
        Ok(())
    }

    fn check_prefix(&self, bytes: u64, report: &mut dyn FnMut(u64)) -> Result<()> {
        direct::check_zero_with_progress(&self.file, bytes, report)
            .context("常规区清零后读回校验失败")
    }

    fn reset(&mut self, zone: ZoneInfo) -> Result<()> {
        manage(&self.file, zone, ZoneOp::Reset)
    }

    fn sync(&mut self) -> Result<()> {
        sync(&self.file)
    }
}
