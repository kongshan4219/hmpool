//! The mount owner supervises this socket outside FUSE. Only this session can
//! report a successful drain, ordinary detach and checked backend close.
mod runtime;

use super::{FuseHooks, scrub::Job};
pub use crate::config::control_directory;
use crate::{config::PoolConfig, engine::Engine};
use anyhow::{Context, Result, bail, ensure};
pub(super) use runtime::fd_mount_id;
use runtime::{Location, Phase, Record, Registry, SessionLock, mount_id, open_mountpoint};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

const POLL_INTERVAL: Duration = Duration::from_millis(25);

fn remaining(deadline: Instant) -> Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .context("受控卸载超时，尚未确认可搬盘；请重试原命令")
}

// Each message has its own deadline. Do not let a partial frame extend it.
fn receive(stream: &mut UnixStream, deadline: Instant) -> Result<String> {
    let mut line = Vec::new();
    let mut byte = [0];
    while line.len() < 8192 {
        stream.set_read_timeout(Some(remaining(deadline)?))?;
        stream
            .read_exact(&mut byte)
            .context("控制通道断开或等待超时，未取得阶段确认")?;
        if byte[0] == b'\n' {
            return Ok(String::from_utf8(line)?);
        }
        line.push(byte[0]);
    }
    bail!("控制通道答复过长")
}

fn reply_error(stream: &mut UnixStream, err: &anyhow::Error) {
    let diagnostic = format!("{err:#}").replace(['\r', '\n'], " ");
    let _ = writeln!(stream, "ERROR {diagnostic}");
}

pub(super) struct ControlServer {
    engine: std::sync::Weak<Engine>,
    scrub: Option<Job>,
    registry: Registry,
    listener: UnixListener,
    owner: Option<File>,
    _underlay: File,
    publishing: Option<File>,
    record: Record,
    hooks: Arc<dyn FuseHooks>,
}

impl ControlServer {
    pub(super) fn reserve(
        mount: &Path,
        device: &Path,
        metadata: &Path,
        engine: &Arc<Engine>,
        hooks: Arc<dyn FuseHooks>,
    ) -> Result<Self> {
        let mount = Location::capture(mount)?;
        let device = Location::capture(device)?;
        let metadata = Location::capture(metadata)?;
        engine.verify_control_paths(device.path(), metadata.path())?;
        engine.verify_session_device(device.block_rdev)?;
        let device_c = device.path().canonicalize()?;
        crate::config::ensure_three_distinct_dirs(&device_c, metadata.path(), mount.path())?;
        crate::config::isolated_control_directory([&device_c, metadata.path(), mount.path()])?;
        let registry = Registry::at(mount.path(), true)?;
        let publishing = registry.lock(SessionLock::Request)?;
        let owner = registry.lock(SessionLock::Owner)?;
        if let Some(old) = registry.read_optional()? {
            match old.phase {
                Phase::Serving => (),
                Phase::Unconfirmed | Phase::Detaching | Phase::Detached => {
                    // No final kernel confirmation. An explicit mount of the original pair
                    // permits verification/rewrites; this never certifies the old handoff.
                    old.check_detached()?;
                    ensure!(
                        old.uuid == engine.identity().instance_uuid.to_string()
                            && old.device_id == engine.identity().device_id
                            && old.device.same_device(&device)
                            && old.metadata == metadata,
                        "须用原会话的数据盘与元数据重新挂载恢复"
                    );
                }
                _ => bail!(
                    "挂载点有待核对的会话 {}，请先重试原 unmount 命令",
                    old.generation
                ),
            }
            // A previous daemon may have been killed. We now own its registration lock.
            let _ = fs::remove_file(registry.socket(&old.generation));
        }
        // Pin the covered directory as well. A concurrent external detach cannot
        // make a second ordinary umount dismantle the underlying filesystem.
        let underlay = open_mountpoint(mount.path())?;
        let generation = Uuid::new_v4().to_string();
        let record = Record {
            uuid: engine.identity().instance_uuid.to_string(),
            device_id: engine.identity().device_id.clone(),
            underlay_id: fd_mount_id(&underlay)?,
            mount_id: 0,
            generation,
            mount,
            device,
            metadata,
            phase: Phase::Serving,
            detail: String::new(),
        };
        let listener = UnixListener::bind(registry.socket(&record.generation))?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            engine: Arc::downgrade(engine),
            scrub: None,
            registry,
            owner: Some(owner),
            _underlay: underlay,
            publishing: Some(publishing),
            listener,
            record,
            hooks,
        })
    }

    pub(super) fn publish(&mut self, observer_id: u64) -> Result<()> {
        self.record.mount_id = mount_id(self.record.mount.path())?;
        ensure!(
            self.record.mount_id == observer_id && self.record.mount_id != self.record.underlay_id,
            "目标未发布独立的 FUSE 挂载"
        );
        self.registry.save(&self.record)?;
        self.publishing.take();
        Ok(())
    }

    fn set_phase(&mut self, phase: Phase, detail: String) -> Result<()> {
        self.record.phase = phase;
        self.record.detail = detail;
        self.registry.save(&self.record)
    }

    fn detach(&mut self, stream: &mut UnixStream, deadline: Instant) -> Result<()> {
        self.hooks.on_unmount_phase("before_detach")?;
        writeln!(stream, "PREPARED")?;
        ensure!(
            receive(stream, deadline)? == "DETACH",
            "控制方未确认执行普通卸载"
        );
        self.set_phase(Phase::Detaching, String::new())?;
        ensure!(self.record.attached()?, "原挂载 ID 已变化，停止卸载");
        let output = Command::new("fusermount3")
            .args(["-u", "--"])
            .arg(self.record.mount.path())
            .output()
            .context("执行普通 fusermount3 -u")?;
        ensure!(
            output.status.success(),
            "普通卸载失败（占用时为 EBUSY），{}：{}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
        self.record.check_detached()?;
        self.set_phase(Phase::Detached, String::new())
    }

    fn attempt(
        &mut self,
        stream: &mut UnixStream,
        prepare: &mut impl FnMut(Instant) -> Result<()>,
        resume: &mut impl FnMut() -> Result<()>,
    ) -> Result<bool> {
        let hello = receive(stream, Instant::now() + Duration::from_secs(2))?;
        let (token, millis) = hello.split_once(' ').context("无效的控制请求")?;
        ensure!(token == self.record.generation, "控制会话已换代");
        ensure!(
            self.record.phase == Phase::Serving && self.record.attached()?,
            "原实例未在目标挂载上服务"
        );
        if let Some(rate) = millis.strip_prefix("SCRUB ") {
            ensure!(
                self.scrub.as_ref().is_none_or(Job::finished),
                "该实例正在巡检"
            );
            let engine = self.engine.upgrade().context("挂载会话已关闭")?;
            self.scrub = Some(Job::start(engine, stream.try_clone()?, rate.parse()?)?);
            return Ok(false);
        }
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(millis.parse()?))
            .context("无效超时")?;
        drop(self.scrub.take());
        prepare(deadline).context("关门与排空失败")?;
        if let Err(err) = self.detach(stream, deadline) {
            if self.record.attached()? {
                resume().context("恢复写回观测与准入失败")?;
                self.set_phase(Phase::Serving, String::new())?;
            } else {
                self.set_phase(Phase::Unconfirmed, format!("{err:#}"))?;
            }
            return Err(err);
        }
        Ok(true)
    }

    pub(super) fn supervise(
        mut self,
        mut prepare: impl FnMut(Instant) -> Result<()>,
        mut resume: impl FnMut() -> Result<()>,
        mut finished: impl FnMut() -> bool,
        join_and_check: impl FnOnce() -> Result<()>,
        close: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let mut waiting = None;
        while !finished() {
            if self.record.phase == Phase::Serving {
                match self.listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_write_timeout(Some(Duration::from_secs(2)))?;
                        match self.attempt(&mut stream, &mut prepare, &mut resume) {
                            Ok(true) => waiting = Some(stream),
                            Ok(false) => (),
                            Err(err) => reply_error(&mut stream, &err),
                        }
                        continue;
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
                    Err(e) => return Err(e.into()),
                }
            }
            thread::sleep(POLL_INTERVAL);
        }
        drop(self.scrub.take());
        let joined = join_and_check();
        if self.record.phase != Phase::Detached {
            let result = joined.and(close());
            if self.record.phase == Phase::Serving {
                self.registry.remove()?;
            }
            return result;
        }
        // Record a positive kernel-session result before backend close. Only this
        // boundary permits exclusive recovery if the daemon dies during close.
        let recoverable = joined.is_ok();
        let barrier = joined.and_then(|()| {
            self.set_phase(Phase::Closing, String::new())?;
            self.hooks.on_unmount_phase("before_close")
        });
        let result = barrier
            .and(close())
            .and_then(|()| self.record.check_detached());
        match &result {
            Ok(()) => self.set_phase(Phase::Closed, String::new())?,
            Err(e) if recoverable => self.set_phase(Phase::CloseFailed, format!("{e:#}"))?,
            Err(e) => self.set_phase(Phase::Unconfirmed, format!("{e:#}"))?,
        }
        self.owner.take();
        if let Some(mut stream) = waiting {
            match &result {
                Ok(()) => {
                    let _ = writeln!(stream, "CLOSED {}", self.record.generation);
                }
                Err(e) => reply_error(&mut stream, e),
            }
        }
        result
    }
}

impl Drop for ControlServer {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.registry.socket(&self.record.generation));
    }
}

fn recover_closed(record: &Record) -> Result<()> {
    record.check_detached()?;
    let device = record.device.path();
    let metadata = record.metadata.path();
    ensure!(
        record.device.matches(device)? && record.metadata.matches(metadata)?,
        "原始数据盘或元数据目录已被替换"
    );
    // Verify the session identity under the same exclusive locks held for recovery.
    let engine = Engine::reopen_for_handoff(
        device,
        metadata,
        Uuid::parse_str(&record.uuid)?,
        &record.device_id,
        record.device.block_rdev,
    )?;
    engine.prepare_unmount()?;
    engine.close()?;
    record.check_detached()
}

/// A missing mount, dead daemon, EOF, or successful fusermount alone can never ACK a handoff.
/// Connect only to the caller's existing, generation-bound control endpoint.
/// Never hold the unmount request lock for the duration of a scan.
pub fn scrub(mount: &Path, rate_mib: u32) -> Result<()> {
    use std::io::{BufRead, BufReader};
    let path = mount.canonicalize().context("定位巡检挂载点")?;
    let registry = Registry::at(&path, false)?;
    let record = registry.read()?;
    record.check_config(&path, None)?;
    ensure!(
        record.phase == Phase::Serving && record.attached()?,
        "目标没有对应的在线实例"
    );
    let mut stream =
        UnixStream::connect(registry.socket(&record.generation)).context("连接巡检控制会话")?;
    writeln!(stream, "{} SCRUB {rate_mib}", record.generation)?;
    let mut reader = BufReader::new(stream);
    loop {
        let mut line = String::new();
        reader.by_ref().take(8192).read_line(&mut line)?;
        ensure!(line.ends_with('\n'), "巡检会话中断或答复过长");
        let msg = line.trim_end();
        if msg.starts_with("PROGRESS ") {
            eprintln!("{msg}");
            continue;
        }
        ensure!(
            msg.starts_with(&format!("DONE uuid={} ", record.uuid)),
            "{msg}"
        );
        println!("{msg}");
        return Ok(());
    }
}

pub fn unmount(mount: &Path, config: Option<&PoolConfig>, timeout: Duration) -> Result<String> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .context("超时超出支持范围")?;
    remaining(deadline)?;
    let path = mount.canonicalize().context("定位目标挂载目录")?;
    let registry = Registry::at(&path, false)?;
    let request = registry.lock(SessionLock::Request)?;
    let mut record = registry.read()?;
    let uuid = record.uuid.clone();
    record.check_config(&path, config)?;
    let generation = record.generation.clone();
    if record.phase == Phase::Serving {
        ensure!(record.attached()?, "会话记录存在，但目标已不是原挂载 ID");
        let mut stream =
            UnixStream::connect(registry.socket(&generation)).context("联系挂载控制会话失败")?;
        writeln!(
            stream,
            "{} {}",
            generation,
            remaining(deadline)?.as_millis()
        )?;
        let msg = receive(&mut stream, deadline)?;
        ensure!(msg == "PREPARED", "{msg}");
        ensure!(record.attached()?, "排空后目标挂载已换代");
        writeln!(stream, "DETACH")?;
        let msg = receive(&mut stream, deadline)
            .context("未收到收尾确认；请检查是否仍有 bind mount 或其他命名空间引用，再重试")?;
        ensure!(msg == format!("CLOSED {generation}"), "{msg}");
        record.check_detached()?;
    } else {
        // If the first client timed out or died after authorizing detach, the daemon
        // keeps the gate shut and publishes its independent final result for this retry.
        while matches!(
            record.phase,
            Phase::Detaching | Phase::Detached | Phase::Closing
        ) {
            remaining(deadline).context("等待原会话收尾；请检查其他挂载引用")?;
            if let Ok(_owner) = registry.lock(SessionLock::Owner) {
                // The owner may have written its result between our read and this lock.
                record = registry.read()?;
                ensure!(
                    !matches!(record.phase, Phase::Detaching | Phase::Detached),
                    "原会话在确认收尾前中断，保留原配对重新挂载并核验"
                );
                break;
            }
            thread::sleep(POLL_INTERVAL);
            record = registry.read()?;
            ensure!(record.generation == generation, "重试等待期间会话已换代");
        }
        ensure!(
            matches!(
                record.phase,
                Phase::Closed | Phase::CloseFailed | Phase::Closing
            ),
            "原会话未确认离线，须用原配对重新挂载并从可靠来源核验或恢复：{}",
            record.detail
        );
        // A slow device sync must not extend the caller's timeout. Keep the path
        // reservation until the worker finishes even if a library caller times out.
        let worker_lock = request.try_clone()?;
        let (send, result) = std::sync::mpsc::sync_channel(1);
        thread::Builder::new()
            .name("hmpool-recover-close".into())
            .spawn(move || {
                let verified = recover_closed(&record);
                drop(worker_lock);
                let _ = send.send(verified);
            })?;
        result
            .recv_timeout(remaining(deadline)?)
            .context("离线核验超时或中断，请保留原配对重试")??;
    }
    remaining(deadline)?;
    registry.remove().context("消费原会话收尾记录")?;
    Ok(uuid)
}
