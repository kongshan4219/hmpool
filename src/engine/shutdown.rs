use super::*;
use crate::error::{close_file, collect_error};

pub(super) enum DrainMode {
    Flush,
    Unmount,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnmountStage {
    OrphansReaped,
    DeviceSynced,
    MetadataPersisted,
}

impl Storage {
    /// Runs as one worker job, after any already-issued append/GC. No background
    /// publication can race between the final disk barrier and the metadata transaction.
    pub(super) fn prepare_unmount(&self) -> Result<()> {
        {
            let mut state = self.control.lock()?;
            state.check_fault()?;
            self.store.check_errors()?;
            self.store
                .reap_quiescent_orphans(false)
                .context("排空前清理孤儿数据")?;
            self.control.changed(&mut state);
        }
        self.hooks.on_unmount_stage(UnmountStage::OrphansReaped);
        self.drain().context("排空有效待刷数据")?;
        {
            let mut device = self.device()?;
            device.sync_all().context("设备最终同步")?;
            self.store
                .validate_zone_tails(|zone, end| device.read(zone, end, &mut []))
                .context("排空后核实映射与设备尾部")?;
        }
        self.hooks.on_unmount_stage(UnmountStage::DeviceSynced);
        self.store.persist_drained().context("最终元数据持久化")?;
        self.hooks.on_unmount_stage(UnmountStage::MetadataPersisted);
        self.control.lock()?.check_fault()
    }
}

pub(super) struct FlushWorker {
    thread: Option<JoinHandle<()>>,
    control: Arc<WorkerControl>,
}

impl FlushWorker {
    pub(super) fn new(thread: JoinHandle<()>, control: Arc<WorkerControl>) -> Self {
        Self {
            thread: Some(thread),
            control,
        }
    }

    fn stop(&mut self) -> Result<()> {
        if let Some(worker) = self.thread.take() {
            {
                let mut state = self.control.state.lock().unwrap_or_else(|p| p.into_inner());
                state.shutdown = true;
                self.control.changed(&mut state);
            }
            worker
                .join()
                .map_err(|_| err_with_kind(StorageError::IoError, "刷盘线程异常退出"))?;
        }
        Ok(())
    }
}

impl Drop for FlushWorker {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl Engine {
    /// The caller must hold the admission gate, have checked all handles and completed
    /// kernel writeback. Keep the gate closed through detach. This is not a close ACK.
    pub fn prepare_unmount(&self) -> Result<()> {
        self.check_errors()?;
        self.request_drain(DrainMode::Unmount)?;
        self.check_errors()
    }

    /// Report the first per-instance error without clearing it. A second sync is not recovery.
    pub fn check_errors(&self) -> Result<()> {
        self.control.lock()?.check_fault()?;
        self.storage.store.check_errors()
    }

    /// Latch asynchronous writeback/release errors, not ordinary foreground policy errors.
    pub fn record_error(&self, error: &anyhow::Error) {
        let mut state = self.control.state.lock().unwrap_or_else(|p| p.into_inner());
        state.latch(error);
        self.control.changed(&mut state);
    }

    /// Consuming final barrier after the FUSE session ends. Never retries a released fd.
    /// On failure the pair is unconfirmed; retain both media for verified recovery.
    pub fn close(mut self) -> Result<()> {
        let mut result = self.worker.stop();
        #[cfg(any(target_os = "linux", test))]
        if let Some(mut refills) = self.refills.take() {
            collect_error(&mut result, refills.stop());
        }
        collect_error(&mut result, self.check_errors());
        let storage = Arc::try_unwrap(self.storage)
            .map_err(|_| err_with_kind(StorageError::Busy, "后端仍被引用"))?;
        let mut dev = match storage.device.into_inner() {
            Ok(device) => device,
            Err(poisoned) => {
                collect_error(
                    &mut result,
                    Err(err_with_kind(StorageError::IoError, "设备锁已中毒")),
                );
                poisoned.into_inner()
            }
        };
        if result.is_ok() {
            // Surface delayed device errors since prepare. Do not promote a failed append's
            // volatile tail on an instance already marked for recovery.
            result = dev.sync_all().context("关闭前最后一次设备同步");
        }
        if result.is_ok() {
            // Late FORGET can legitimately mutate shells after prepare; no staged writes
            // may be silently discarded or certified. Drop of the redb backend follows.
            result = (|| {
                storage
                    .store
                    .recover_orphans()
                    .context("结束会话后清理孤儿")?;
                ensure!(
                    storage.store.staged_summary()?.extents == 0,
                    "关闭时仍有待刷记录"
                );
                Ok(())
            })();
        }
        collect_error(&mut result, dev.close().context("关闭数据设备"));
        collect_error(&mut result, storage.store.close().context("关闭元数据"));
        for (name, file) in [("元数据锁", self.meta_lock), ("设备锁", self.device_lock)] {
            collect_error(
                &mut result,
                close_file(file).with_context(|| format!("关闭{name}")),
            );
        }
        result
    }
}
