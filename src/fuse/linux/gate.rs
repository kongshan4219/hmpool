//! Per-connection admission. Never hold the admission lock across a FUSE reply,
//! an engine transaction, a quota wait, or a syscall on the mounted filesystem.
use super::*;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::PathBuf;
use std::sync::{Condvar, MutexGuard, Weak};
use std::time::Instant;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Starting,
    Open,
    Closing,
    Sealed,
    RecoveryRequired,
}

struct State {
    phase: Phase,
    active: usize,
    writebacks: usize,
    handles: usize,
    error: Option<String>,
    // Single-use permission for OPENDIR(root) from the exact Linux task in open(2).
    observer_tid: Option<u32>,
    observer_seen: bool,
}

pub(super) struct Ingress {
    state: Mutex<State>,
    changed: Condvar,
}

pub(super) struct Permit {
    gate: Arc<Ingress>,
    // Dropping a deferred kernel write without a successful reply is also an error.
    writeback: bool,
    pub(super) unfinished_writeback: bool,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self.gate.lock();
        if self.unfinished_writeback {
            state.error.get_or_insert_with(|| {
                "EIO: FUSE 内核写回失败或未应答，须从可靠来源恢复数据".into()
            });
        }
        if self.writeback {
            state.writebacks -= 1;
        }
        state.active -= 1;
        self.gate.changed.notify_all();
    }
}

impl Ingress {
    pub(super) fn new(controlled: bool) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                phase: if controlled {
                    Phase::Starting
                } else {
                    Phase::Open
                },
                active: 0,
                writebacks: 0,
                handles: 0,
                error: None,
                observer_tid: None,
                observer_seen: false,
            }),
            changed: Condvar::new(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn permit(self: &Arc<Self>, state: &mut State, writeback: bool) -> Permit {
        state.active += 1;
        if writeback {
            state.writebacks += 1;
        }
        Permit {
            gate: self.clone(),
            writeback,
            unfinished_writeback: writeback,
        }
    }

    pub(super) fn admit(self: &Arc<Self>, writeback: bool) -> FuseResult<Permit> {
        let mut s = self.lock();
        if s.phase == Phase::Open
            || (writeback && matches!(s.phase, Phase::Closing | Phase::RecoveryRequired))
        {
            Ok(self.permit(&mut s, writeback))
        } else {
            if writeback {
                s.error
                    .get_or_insert_with(|| "FUSE 排空边界外收到内核写回".into());
            }
            Err(Errno::EROFS)
        }
    }

    pub(super) fn opendir(self: &Arc<Self>, inode: u64, tid: u32) -> FuseResult<(Permit, bool)> {
        let mut s = self.lock();
        let observer = inode == crate::engine::ROOT_INODE && s.observer_tid == Some(tid);
        if observer {
            s.observer_tid = None;
            s.observer_seen = true;
        } else if s.phase != Phase::Open {
            return Err(Errno::EROFS);
        }
        Ok((self.permit(&mut s, false), observer))
    }

    // RELEASE/FORGET always consume references. Once sealed, orphan reclamation
    // belongs exclusively to prepare_unmount/close (including late FORGET).
    pub(super) fn cleanup(self: &Arc<Self>) -> Option<Permit> {
        let mut s = self.lock();
        (s.phase != Phase::Sealed).then(|| self.permit(&mut s, false))
    }

    pub(super) fn opened(&self) {
        self.lock().handles += 1;
        self.changed.notify_all();
    }
    pub(super) fn released(&self) {
        self.lock().handles -= 1;
        self.changed.notify_all();
    }
    pub(super) fn latch(&self, error: String) {
        self.lock().error.get_or_insert(error);
        self.changed.notify_all();
    }
    pub(super) fn check(&self) -> Result<()> {
        if let Some(err) = &self.lock().error {
            anyhow::bail!("{err}");
        }
        Ok(())
    }

    fn wait_idle(&self, deadline: Instant, seal: bool) -> Result<()> {
        let mut s = self.lock();
        let mut busy_until = None;
        loop {
            ensure!(s.phase == Phase::Closing, "FUSE 门禁阶段不匹配");
            if let Some(err) = &s.error {
                anyhow::bail!("{err}");
            }
            // Linux queues final RELEASE asynchronously after the last WRITE reply.
            // Give it a brief chance to arrive; elapsed time is NEVER proof of release.
            let mut remaining = deadline
                .checked_duration_since(Instant::now())
                .context("等待 FUSE 在途请求超时")?;
            if s.handles != 0 && s.writebacks == 0 {
                let until =
                    busy_until.get_or_insert_with(|| Instant::now() + Duration::from_millis(100));
                let left = until.saturating_duration_since(Instant::now());
                ensure!(
                    !left.is_zero(),
                    "EBUSY: 仍有 {} 个应用句柄（含映射引用）",
                    s.handles
                );
                remaining = remaining.min(left);
            } else {
                busy_until = None;
            }
            if s.active == 0 && s.handles == 0 {
                if seal {
                    s.phase = Phase::Sealed;
                }
                return Ok(());
            }
            (s, _) = self
                .changed
                .wait_timeout(s, remaining)
                .unwrap_or_else(|e| e.into_inner());
        }
    }
}

use crate::fuse::control::fd_mount_id;

/// Controller-only operations. No persistent strong Engine reference: the
/// controller can wait for a close acknowledgement without itself pinning storage.
pub(super) struct UnmountGate {
    ingress: Arc<Ingress>,
    engine: Weak<Engine>,
    path: PathBuf,
    id: u64,
    root: (u64, u64),
    // Serializes the monitor operations, NOT the FUSE callbacks they require.
    observer: Mutex<Option<File>>,
}

impl UnmountGate {
    fn open_observer(ingress: &Ingress, path: &Path) -> Result<File> {
        {
            let mut s = ingress.lock();
            ensure!(
                s.phase != Phase::Open && s.observer_tid.is_none(),
                "观测 fd 重开必须在门内串行进行"
            );
            s.observer_seen = false;
            s.observer_tid = Some(unsafe { libc::gettid() } as u32);
        }
        let opened = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path);
        let mut s = ingress.lock();
        s.observer_tid = None;
        let seen = s.observer_seen;
        drop(s);
        let file = opened.context("打开挂载根目录观测 fd")?;
        ensure!(seen, "观测 fd 未命中原 FUSE 会话根目录");
        Ok(file)
    }

    pub(super) fn start(
        ingress: Arc<Ingress>,
        engine: &Arc<Engine>,
        path: PathBuf,
    ) -> Result<Self> {
        let fd = Self::open_observer(&ingress, &path)?;
        let id = fd_mount_id(&fd)?;
        let attr = fd.metadata()?;
        Ok(Self {
            ingress,
            engine: Arc::downgrade(engine),
            path,
            id,
            root: (attr.dev(), attr.ino()),
            observer: Mutex::new(Some(fd)),
        })
    }

    /// Captured from the original authenticated observer fd, never from a fresh path lookup.
    pub(super) fn mount_id(&self) -> u64 {
        self.id
    }

    fn check_path(&self) -> Result<()> {
        let fd = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH | libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&self.path)?;
        let attr = fd.metadata()?;
        ensure!(
            fd_mount_id(&fd)? == self.id && (attr.dev(), attr.ino()) == self.root,
            "挂载点已不是原挂载 ID {}",
            self.id
        );
        Ok(())
    }

    pub(super) fn publish(&self) -> Result<()> {
        self.check_path()?;
        let mut s = self.ingress.lock();
        ensure!(s.phase == Phase::Starting, "重复发布挂载就绪");
        s.phase = Phase::Open;
        Ok(())
    }

    pub(super) fn prepare(&self, deadline: Instant, hooks: &dyn FuseHooks) -> Result<()> {
        let mut observer = self
            .observer
            .lock()
            .map_err(|_| anyhow!("观测 fd 锁损坏"))?;
        if self.ingress.lock().phase == Phase::RecoveryRequired {
            self.restore_observer(&mut observer, Phase::Closing)?;
        } else {
            let mut s = self.ingress.lock();
            ensure!(s.phase == Phase::Open, "挂载未开放或已有卸载请求");
            s.phase = Phase::Closing;
        }
        if let Err(err) = self.drain(deadline, hooks, &mut observer) {
            if let Err(reopen) = self.restore_observer(&mut observer, Phase::Open) {
                return Err(err).context(format!("无法安全恢复准入，保持关门：{reopen:#}"));
            }
            return Err(err);
        }
        Ok(())
    }

    fn drain(
        &self,
        deadline: Instant,
        hooks: &dyn FuseHooks,
        observer: &mut Option<File>,
    ) -> Result<()> {
        hooks.on_unmount_phase("gate_closed")?;
        self.check_path()?;
        self.ingress.wait_idle(deadline, false)?;
        self.sync_observer(observer)?;
        self.ingress.wait_idle(deadline, true)?;
        self.engine
            .upgrade()
            .context("FUSE 引擎已结束")?
            .prepare_unmount()?;
        self.close_observer(observer)?;
        self.ingress.check()?;
        ensure!(Instant::now() < deadline, "FUSE 排空超时");
        Ok(())
    }

    fn sync_observer(&self, observer: &Option<File>) -> Result<()> {
        let fd = observer.as_ref().context("观测 fd 不在位")?;
        // SAFETY: the monitor owns a live open file for the duration of syncfs.
        if unsafe { libc::syncfs(fd.as_raw_fd()) } != 0 {
            let failure = anyhow!(io::Error::last_os_error()).context("syncfs 观测到写回错误");
            self.ingress.latch(format!("{failure:#}"));
            if let Some(engine) = self.engine.upgrade() {
                engine.record_error(&failure);
            }
            return Err(failure);
        }
        Ok(())
    }

    fn close_observer(&self, observer: &mut Option<File>) -> Result<()> {
        let fd = observer.take().context("观测 fd 不在位")?;
        crate::error::close_file(fd)
            .context("关闭观测 fd")
            .inspect_err(|err| self.ingress.latch(format!("{err:#}")))
    }

    pub(super) fn sealed(&self) -> bool {
        self.ingress.lock().phase == Phase::Sealed
    }

    // SIGTERM/SIGINT are ordinary stops, never handoff acknowledgements. Do not
    // interfere with a controller holding the gate across final drain and detach.
    pub(super) fn signal_stop(&self) -> Result<()> {
        {
            let mut observer = self
                .observer
                .lock()
                .map_err(|_| anyhow!("观测 fd 锁损坏"))?;
            self.check_path()?;
            let mut s = self.ingress.lock();
            ensure!(s.phase == Phase::Open, "已有卸载请求或尚未就绪");
            s.phase = Phase::Closing;
            drop(s);
            // Never lose the old error cursor on EBUSY + retry. With a known
            // sticky fault we may still stop normally, but cannot certify a handoff.
            if let Err(err) = self
                .ingress
                .wait_idle(Instant::now() + Duration::from_secs(5), false)
                && self.ingress.check().is_ok()
            {
                self.restore_observer(&mut observer, Phase::Open)?;
                return Err(err);
            }
            let _ = self.sync_observer(&observer);
            let _ = self.close_observer(&mut observer);
        }
        if let Err(err) = self.detach_verified() {
            self.resume()?;
            return Err(err);
        }
        Ok(())
    }

    fn detach_verified(&self) -> Result<()> {
        self.check_path()?;
        let status = std::process::Command::new("fusermount3")
            .args(["-u", "--"])
            .arg(&self.path)
            .status()?;
        ensure!(status.success(), "普通卸载失败：{status}");
        Ok(())
    }

    pub(super) fn abort_verified(&self) -> Result<()> {
        let mut fd = self
            .observer
            .lock()
            .map_err(|_| anyhow!("观测 fd 锁损坏"))?;
        self.ingress.lock().phase = Phase::Closing;
        drop(fd.take());
        self.detach_verified()
    }

    pub(super) fn resume(&self) -> Result<()> {
        let mut observer = self
            .observer
            .lock()
            .map_err(|_| anyhow!("观测 fd 锁损坏"))?;
        self.restore_observer(&mut observer, Phase::Open)
    }

    fn restore_observer(&self, observer: &mut Option<File>, next: Phase) -> Result<()> {
        {
            let mut s = self.ingress.lock();
            ensure!(
                matches!(
                    s.phase,
                    Phase::Closing | Phase::Sealed | Phase::RecoveryRequired
                ),
                "没有可恢复的卸载尝试"
            );
            s.phase = Phase::RecoveryRequired;
        }
        self.check_path()?;
        if observer.is_none() {
            let fd = Self::open_observer(&self.ingress, &self.path)?;
            ensure!(fd_mount_id(&fd)? == self.id, "重开观测 fd 不属于原挂载");
            *observer = Some(fd);
        }
        self.ingress.lock().phase = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_registered_root_opendir_consumes_the_single_use_exception() {
        let gate = Ingress::new(true);
        gate.lock().observer_tid = Some(11);
        let root = crate::engine::ROOT_INODE;
        assert!(gate.admit(false).is_err());
        assert!(gate.opendir(root, 12).is_err());
        assert!(gate.opendir(root + 1, 11).is_err());
        let (permit, observer) = gate.opendir(root, 11).unwrap();
        assert!(observer);
        drop(permit);
        assert!(gate.opendir(root, 11).is_err());
    }

    #[test]
    fn a_reused_path_cannot_reopen_admission_with_or_without_the_old_fd() -> Result<()> {
        let replacement = tempfile::tempdir()?;
        let original = File::open("/proc/self")?;
        let original_id = fd_mount_id(&original)?;
        let other_id = fd_mount_id(&File::open(replacement.path())?)?;
        assert_ne!(original_id, other_id);
        let gate = UnmountGate {
            ingress: Ingress::new(true),
            engine: Weak::new(),
            path: replacement.path().to_owned(),
            id: original_id,
            root: (original.metadata()?.dev(), original.metadata()?.ino()),
            observer: Mutex::new(Some(original)),
        };
        gate.ingress.lock().phase = Phase::Closing;
        for _ in 0..2 {
            assert!(gate.resume().unwrap_err().to_string().contains("原挂载 ID"));
            assert!(gate.ingress.admit(false).is_err());
            drop(gate.observer.lock().unwrap().take());
        }
        Ok(())
    }

    #[test]
    fn admitted_open_cannot_escape_the_busy_check() {
        let gate = Ingress::new(false);
        let pending_open = gate.admit(false).unwrap();
        gate.lock().phase = Phase::Closing;
        assert!(
            gate.wait_idle(Instant::now() + Duration::from_millis(1), true)
                .is_err()
        );
        gate.opened();
        drop(pending_open);
        assert!(
            gate.wait_idle(Instant::now() + Duration::from_secs(2), true)
                .unwrap_err()
                .to_string()
                .contains("EBUSY")
        );
        gate.released();
        gate.wait_idle(Instant::now() + Duration::from_secs(2), true)
            .unwrap();
        assert!(gate.admit(false).is_err());
        assert!(gate.cleanup().is_none());
    }

    #[test]
    fn late_writeback_after_seal_invalidates_final_join_confirmation() {
        let gate = Ingress::new(false);
        gate.lock().phase = Phase::Closing;
        gate.wait_idle(Instant::now() + Duration::from_secs(2), true)
            .unwrap();
        assert!(gate.check().is_ok());
        assert!(gate.admit(true).is_err());
        assert!(gate.check().is_err());
    }

    #[test]
    fn abandoned_queued_writeback_blocks_all_subsequent_drain_attempts() {
        let gate = Ingress::new(false);
        let deferred = gate.admit(true).unwrap();
        gate.lock().phase = Phase::Closing;
        assert!(
            gate.wait_idle(Instant::now() + Duration::from_millis(1), true)
                .is_err()
        );
        assert!(gate.check().is_ok());
        drop(deferred);
        for _ in 0..2 {
            assert!(
                gate.wait_idle(Instant::now() + Duration::from_secs(2), true)
                    .unwrap_err()
                    .to_string()
                    .contains("写回")
            );
        }
    }
}
