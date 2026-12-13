//! Dual-buffer simulated zoned device with explicit volatile/durable barrier separation,
//! deterministic sync gates, and single-shot fault injection for M2 power-loss recovery tests.

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, ensure};

use crate::config::sync_dir;
use crate::error::{StorageError, err_with_kind};
use crate::zbd::file::{FileZbd, zone_path};
use crate::zbd::identity::{ALIGN, DEVICE_LOCK_FILE, GEOMETRY_FILE, OnDiskIdentity, ZoneGeometry};
use crate::zbd::{WriteHeads, ZoneDevice, padded_record_len};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeviceGateStage {
    /// Fires before writing anything to the volatile buffer.
    BeforeAppend,
    /// Fires after writing aligned data to the volatile zone buffer, before promoting to durable.
    AfterVolatileBeforeSync,
    /// Fires after promoting aligned data to the durable image, before returning from `append`.
    AfterSync,
    /// Reset gates are independent of append gates. `offset` is the pre-reset WP in bytes,
    /// and both payload lengths are zero.
    BeforeReset,
    /// The live zone is empty; power loss still restores its old durable image.
    AfterVolatileResetBeforeSync,
    /// The empty zone is durable; a reported error cannot undo the reset.
    AfterResetSync,
    /// Device-wide barriers: zone, offset and length fields are unused (zero).
    BeforeFinalSync,
    BeforeClose,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeviceGateHit {
    pub stage: DeviceGateStage,
    pub zone: u32,
    pub offset: u64,
    pub raw_len: usize,
    pub padded_len: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GateResolution {
    Continue,
    FailIo,
}

struct GateState {
    armed: Option<DeviceGateStage>,
    hit: Option<DeviceGateHit>,
    resolution: Option<GateResolution>,
}

struct CrashDeviceInner {
    identity: OnDiskIdentity,
    /// Strictly durable zone contents; only updated at `sync` (or explicitly via partial-durable fault).
    durable_zones: Vec<Vec<u8>>,
    /// Volatile zone contents seen by the running device before power loss.
    volatile_zones: Vec<Vec<u8>>,
    heads: WriteHeads,
    append_count: u64,
    sync_count: u64,
    /// Optional single-shot I/O error on next append. Inner `Option<usize>` optionally persists a
    /// 4 KiB-aligned prefix to `durable_zones` before failing to simulate partial physical consumption.
    next_append_error: Option<Option<usize>>,
    gate: GateState,
}

/// Shared external controller for observing durable state, arming/releasing gates,
/// injecting I/O failures, and exporting the post-power-loss durable image.
#[derive(Clone)]
pub struct CrashDeviceController {
    inner: Arc<Mutex<CrashDeviceInner>>,
    condvar: Arc<Condvar>,
}

pub struct CrashZoneDevice {
    identity: OnDiskIdentity,
    controller: CrashDeviceController,
}

impl CrashZoneDevice {
    /// Initializes a crash-capable zone device from an existing Format v1 `FileZbd`.
    pub fn from_file_zbd(dev: &FileZbd) -> Result<(Self, CrashDeviceController)> {
        let identity = dev.identity().clone();
        let geometry = identity.geometry;
        let zones = dev.snapshot_zone_bytes()?;
        let heads = WriteHeads::new(geometry, zones.iter().map(|z| z.len() as u64).collect())?;
        let inner = Arc::new(Mutex::new(CrashDeviceInner {
            identity: identity.clone(),
            durable_zones: zones.clone(),
            volatile_zones: zones,
            heads,
            append_count: 0,
            sync_count: 0,
            next_append_error: None,
            gate: GateState {
                armed: None,
                hit: None,
                resolution: None,
            },
        }));
        let controller = CrashDeviceController {
            inner,
            condvar: Arc::new(Condvar::new()),
        };
        Ok((
            Self {
                identity,
                controller: controller.clone(),
            },
            controller,
        ))
    }

    fn device_gate(&self, stage: DeviceGateStage) -> Result<()> {
        self.controller.pause_if_armed(DeviceGateHit {
            stage,
            zone: 0,
            offset: 0,
            raw_len: 0,
            padded_len: 0,
        })
    }

    pub fn controller(&self) -> CrashDeviceController {
        self.controller.clone()
    }
}

impl CrashDeviceController {
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, CrashDeviceInner>> {
        self.inner
            .lock()
            .map_err(|_| anyhow!("crash device lock poisoned"))
    }

    pub fn arm_gate(&self, stage: DeviceGateStage) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.gate.armed = Some(stage);
        guard.gate.hit = None;
        guard.gate.resolution = None;
        self.condvar.notify_all();
    }

    pub fn clear_gate(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.gate.armed = None;
        guard.gate.resolution = Some(GateResolution::Continue);
        self.condvar.notify_all();
    }

    pub fn wait_for_gate_hit(&self, timeout: Duration) -> Result<DeviceGateHit> {
        let deadline = Instant::now() + timeout;
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| anyhow!("crash device lock poisoned"))?;
        loop {
            if let Some(hit) = guard.gate.hit {
                return Ok(hit);
            }
            let now = Instant::now();
            if now >= deadline {
                anyhow::bail!("timed out waiting for device gate hit");
            }
            let (next, _) = self
                .condvar
                .wait_timeout(guard, deadline - now)
                .map_err(|_| anyhow!("crash device lock poisoned"))?;
            guard = next;
        }
    }

    pub fn release_gate(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.gate.armed = None;
        guard.gate.resolution = Some(GateResolution::Continue);
        self.condvar.notify_all();
    }

    /// Releases a held gate by returning `EIO` to the blocked append or reset call (leaving durable state
    /// at whatever had already been synced prior to the gate).
    pub fn release_gate_with_io_error(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.gate.armed = None;
        guard.gate.resolution = Some(GateResolution::FailIo);
        self.condvar.notify_all();
    }

    /// Injects a single-shot I/O failure on the next `append`.
    /// When `partial_durable_bytes` is `Some(n)` (4 KiB aligned), the first `n` bytes of the
    /// padded write are promoted to `durable_zones` before returning `EIO` to model partial
    /// physical write pointer advancement during an interrupted append.
    pub fn inject_next_append_error(&self, partial_durable_bytes: Option<usize>) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.next_append_error = Some(partial_durable_bytes);
    }

    /// Promotes an aligned prefix of the current volatile zone buffer into the durable image
    /// (for simulating partial physical persistence at a held `AfterVolatileBeforeSync` gate).
    pub fn persist_partial_volatile_prefix(&self, zone: u32, aligned_end: usize) -> Result<()> {
        ensure!(
            aligned_end > 0 && (aligned_end as u64).is_multiple_of(ALIGN),
            "partial durable end must be positive and 4 KiB aligned"
        );
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| anyhow!("crash device lock poisoned"))?;
        let idx = zone as usize;
        ensure!(idx < guard.volatile_zones.len(), "invalid zone {zone}");
        ensure!(
            aligned_end <= guard.volatile_zones[idx].len(),
            "aligned_end exceeds volatile zone length"
        );
        let prefix = guard.volatile_zones[idx][..aligned_end].to_vec();
        guard.durable_zones[idx] = prefix;
        Ok(())
    }

    pub fn durable_write_pointers(&self) -> Vec<u64> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.durable_zones.iter().map(|z| z.len() as u64).collect()
    }

    pub fn volatile_write_pointers(&self) -> Vec<u64> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .volatile_zones
            .iter()
            .map(|z| z.len() as u64)
            .collect()
    }

    pub fn append_count(&self) -> u64 {
        self.inner.lock().map(|g| g.append_count).unwrap_or(0)
    }

    pub fn sync_count(&self) -> u64 {
        self.inner.lock().map(|g| g.sync_count).unwrap_or(0)
    }

    /// Exports **only** the durable zone images, Format v1 geometry manifest, and `device.lock`
    /// into a fresh cold directory `dest`, discarding all unsynced volatile writes.
    pub fn export_durable_to_dir(&self, dest: &Path) -> Result<()> {
        let (geometry, durable_zones) = {
            let guard = self
                .inner
                .lock()
                .map_err(|_| anyhow!("crash device lock poisoned"))?;
            (guard.identity.geometry, guard.durable_zones.clone())
        };
        fs::create_dir_all(dest)
            .with_context(|| format!("create cold device dir {}", dest.display()))?;
        File::create_new(dest.join(DEVICE_LOCK_FILE))
            .with_context(|| format!("create cold device lock in {}", dest.display()))?
            .sync_all()?;
        for (zone, bytes) in durable_zones.iter().enumerate() {
            let path = zone_path(dest, zone as u32);
            let mut file = File::create_new(&path)
                .with_context(|| format!("write cold zone file {}", path.display()))?;
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        let mut geom = File::create_new(dest.join(GEOMETRY_FILE))
            .with_context(|| format!("write cold geometry in {}", dest.display()))?;
        geom.write_all(&geometry.encode())?;
        geom.sync_all()?;
        sync_dir(dest)?;
        Ok(())
    }

    /// One barrier persists only the target zone, including the empty image after reset.
    fn sync_zone(&self, zone: u32) -> Result<()> {
        let mut guard = self.lock()?;
        let idx = zone as usize;
        guard.durable_zones[idx] = guard.volatile_zones[idx].clone();
        guard.sync_count += 1;
        Ok(())
    }

    fn pause_if_armed(&self, hit: DeviceGateHit) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| anyhow!("crash device lock poisoned"))?;
        if guard.gate.armed != Some(hit.stage) {
            return Ok(());
        }
        guard.gate.hit = Some(hit);
        guard.gate.resolution = None;
        self.condvar.notify_all();
        while guard.gate.resolution.is_none() {
            guard = self
                .condvar
                .wait(guard)
                .map_err(|_| anyhow!("crash device lock poisoned"))?;
        }
        let resolution = guard.gate.resolution.take();
        guard.gate.hit = None;
        match resolution {
            Some(GateResolution::Continue) => Ok(()),
            Some(GateResolution::FailIo) => Err(err_with_kind(
                StorageError::IoError,
                format!("injected device EIO at gate {:?}", hit.stage),
            )),
            None => Ok(()),
        }
    }
}

impl ZoneDevice for CrashZoneDevice {
    fn identity(&self) -> &OnDiskIdentity {
        &self.identity
    }

    fn geometry(&self) -> ZoneGeometry {
        self.identity.geometry
    }

    fn capacity(&self) -> u64 {
        self.identity.geometry.zone_capacity
    }

    fn zone_count(&self) -> u32 {
        self.identity.geometry.zones
    }

    fn first_data_zone(&self) -> u32 {
        self.identity.geometry.first_data_zone
    }

    fn identity_zone(&self) -> u32 {
        self.identity.geometry.identity_zone
    }

    fn total_data_capacity(&self) -> u64 {
        u64::from(self.identity.geometry.data_zone_count()) * self.capacity()
    }

    fn total_remaining(&self) -> u64 {
        let guard = self
            .controller
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.heads.total_remaining()
    }

    fn remaining(&self) -> u64 {
        let guard = self
            .controller
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.heads.remaining()
    }

    fn zone_write_pointers(&self) -> Result<Vec<u64>> {
        let guard = self.controller.lock()?;
        Ok(guard
            .volatile_zones
            .iter()
            .map(|z| z.len() as u64)
            .collect())
    }

    fn append(&mut self, data: &[u8]) -> Result<(u32, u64)> {
        let padded_len = padded_record_len(data, self.capacity())?;
        let zone = self.controller.lock()?.heads.next_zone(padded_len)?;
        Ok((zone, self.append_to(zone, data)?))
    }

    fn append_to(&mut self, zone: u32, data: &[u8]) -> Result<u64> {
        let padded_len = padded_record_len(data, self.capacity())?;
        let (offset, end) = self
            .controller
            .lock()?
            .heads
            .append_range(zone, padded_len)?;
        let buffer_end = usize::try_from(end).context("volatile zone exceeds address space")?;

        // Gate 1: before volatile write.
        let hit = DeviceGateHit {
            stage: DeviceGateStage::BeforeAppend,
            zone,
            offset,
            raw_len: data.len(),
            padded_len,
        };
        self.controller.pause_if_armed(hit)?;

        // Write padded bytes to volatile zone buffer first.
        let injected = {
            let mut guard = self.controller.lock()?;
            let zbuf = &mut guard.volatile_zones[zone as usize];
            ensure!(
                zbuf.len() as u64 == offset,
                "volatile zone {zone} write pointer drifted"
            );
            zbuf.resize(buffer_end, 0);
            zbuf[offset as usize..offset as usize + data.len()].copy_from_slice(data);
            guard.heads.set(zone, end);
            guard.append_count += 1;
            guard.next_append_error.take()
        };

        if let Some(partial_durable) = injected {
            if let Some(prefix_bytes) = partial_durable {
                let prefix = (prefix_bytes as u64).min(padded_len);
                if prefix > 0 && prefix.is_multiple_of(ALIGN) {
                    let mut guard = self.controller.lock()?;
                    let durable_end = (offset + prefix) as usize;
                    let slice = guard.volatile_zones[zone as usize][..durable_end].to_vec();
                    guard.durable_zones[zone as usize] = slice;
                }
            }
            return Err(err_with_kind(
                StorageError::IoError,
                format!("injected simulated device append/sync EIO on zone {zone}"),
            ));
        }

        // Gate 2: volatile written, durable NOT yet updated (unsynced window).
        self.controller.pause_if_armed(DeviceGateHit {
            stage: DeviceGateStage::AfterVolatileBeforeSync,
            ..hit
        })?;
        self.controller.sync_zone(zone)?;

        // Gate 3: device synced durably, mapping commit not yet started.
        self.controller.pause_if_armed(DeviceGateHit {
            stage: DeviceGateStage::AfterSync,
            ..hit
        })?;

        Ok(offset)
    }

    fn reset_zone(&mut self, zone: u32) -> Result<()> {
        let offset = self.controller.lock()?.heads.data_wp(zone)?;
        let hit = DeviceGateHit {
            stage: DeviceGateStage::BeforeReset,
            zone,
            offset,
            raw_len: 0,
            padded_len: 0,
        };
        self.controller.pause_if_armed(hit)?;
        {
            let mut guard = self.controller.lock()?;
            guard.volatile_zones[zone as usize].clear();
            guard.heads.set(zone, 0);
        }
        self.controller.pause_if_armed(DeviceGateHit {
            stage: DeviceGateStage::AfterVolatileResetBeforeSync,
            ..hit
        })?;
        self.controller.sync_zone(zone)?;
        self.controller.pause_if_armed(DeviceGateHit {
            stage: DeviceGateStage::AfterResetSync,
            ..hit
        })?;
        ensure!(
            self.controller.lock()?.volatile_zones[zone as usize].is_empty(),
            "zone {zone} not empty after reset"
        );
        Ok(())
    }

    fn sync_all(&mut self) -> Result<()> {
        self.device_gate(DeviceGateStage::BeforeFinalSync)?;
        let mut state = self.controller.lock()?;
        state.durable_zones = state.volatile_zones.clone();
        state.sync_count += 1;
        Ok(())
    }

    fn close(self: Box<Self>) -> Result<()> {
        self.device_gate(DeviceGateStage::BeforeClose)
    }

    fn read(&self, zone: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        if zone >= self.identity.geometry.zones {
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!("非法 Zone 编号 {zone}"),
            ));
        }
        let end = offset
            .checked_add(u64::try_from(buf.len())?)
            .context("read range overflow")?;
        let guard = self.controller.lock()?;
        let zbuf = &guard.volatile_zones[zone as usize];
        if end > self.capacity() || end > zbuf.len() as u64 {
            return Err(err_with_kind(
                StorageError::ZoneTailMismatch,
                format!(
                    "Zone {zone} 物理尾部不足：需要末端 {end} 字节，实际写指针 {} 字节",
                    zbuf.len()
                ),
            ));
        }
        if !buf.is_empty() {
            buf.copy_from_slice(&zbuf[offset as usize..end as usize]);
        }
        Ok(())
    }
}
