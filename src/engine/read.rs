//! Admission of foreground cache misses. Disk operations and mutations still
//! take the device mutex. Hits never join the queue.
use super::*;
use crate::zbd::{Lookup, ReadCache, Refill};

#[derive(Default)]
struct ReadQueue {
    waiting: Mutex<VecDeque<u64>>,
    changed: Condvar,
}

// A ticket can travel to the refill worker. Retire cancelled hints and
// newly satisfied demands as well as the request at the head of the queue.
struct Turn {
    queue: Arc<ReadQueue>,
    id: u64,
}

impl Turn {
    fn enqueue(queue: &Arc<ReadQueue>, waiting: &mut VecDeque<u64>) -> Self {
        let id = waiting.back().copied().unwrap_or(0).wrapping_add(1);
        waiting.push_back(id);
        Self {
            queue: Arc::clone(queue),
            id,
        }
    }

    fn wait(&self, mut hit: impl FnMut() -> Result<bool>) -> Result<bool> {
        let queue = &self.queue;
        let mut waiting = queue
            .waiting
            .lock()
            .map_err(|_| anyhow!("读队列锁已中毒"))?;
        while waiting.front() != Some(&self.id) {
            if hit()? {
                return Ok(false);
            }
            waiting = queue
                .changed
                .wait(waiting)
                .map_err(|_| anyhow!("读队列锁已中毒"))?;
        }
        Ok(true)
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut waiting = self.queue.waiting.lock().unwrap_or_else(|p| p.into_inner());
        let first = waiting.front() == Some(&self.id);
        waiting.retain(|&id| id != self.id);
        if first {
            self.queue.changed.notify_all();
        }
    }
}

struct Request {
    turn: Turn,
    inode: u64,
    logical: u64,
    hint: Refill,
    #[cfg(test)]
    timing: (ReadCache, std::time::Instant),
}

pub(super) struct Refills {
    tx: Option<mpsc::SyncSender<Request>>,
    worker: Option<JoinHandle<()>>,
    cache: ReadCache,
    queue: Arc<ReadQueue>,
}

impl Refills {
    pub(super) fn start(storage: Arc<Storage>, cache: ReadCache) -> Result<Self> {
        let (tx, rx) = mpsc::sync_channel::<Request>(8);
        let worker = thread::Builder::new()
            .name("hmpool-prefetch".into())
            .spawn(move || {
                while let Ok(request) = rx.recv() {
                    // A failed speculative read revokes device trust inside the
                    // backend. It cannot fail the already completed demand.
                    let _ = storage.refill(request);
                }
            })?;
        Ok(Self {
            tx: Some(tx),
            worker: Some(worker),
            cache,
            queue: Arc::default(),
        })
    }

    pub(super) fn stop(&mut self) -> Result<()> {
        self.tx.take();
        if let Some(worker) = self.worker.take() {
            worker.join().map_err(|_| anyhow!("预读线程异常退出"))?;
        }
        Ok(())
    }

    pub(super) fn read(
        &self,
        storage: &Storage,
        file: Option<(u64, u64)>,
        zone: u32,
        physical: u64,
        out: &mut [u8],
        ahead: u64,
    ) -> Result<()> {
        if !storage.device.is_poisoned() {
            match self.cache.lookup(zone, physical, out, ahead)? {
                Lookup::Miss => {}
                Lookup::Hit => return Ok(()),
                Lookup::Ahead(hint) => {
                    // Reserve the turn at the hit, before this reader can
                    // arrive at the next window. Send in ticket order.
                    if let Some((inode, base)) = file
                        && let Some(logical) = base.checked_add(hint.end - physical)
                        && let Some(tx) = &self.tx
                        && let Ok(mut waiting) = self.queue.waiting.try_lock()
                    {
                        let turn = Turn::enqueue(&self.queue, &mut waiting);
                        let sent = tx.try_send(Request {
                            turn,
                            inode,
                            logical,
                            hint,
                            #[cfg(test)]
                            timing: (self.cache.clone(), std::time::Instant::now()),
                        });
                        // A rejected request still owns a Turn. Its Drop
                        // locks the same queue to withdraw the reservation.
                        drop(waiting);
                        drop(sent);
                    }
                    return Ok(());
                }
            }
        }
        let turn = {
            let mut waiting = self
                .queue
                .waiting
                .lock()
                .map_err(|_| anyhow!("读队列锁已中毒"))?;
            Turn::enqueue(&self.queue, &mut waiting)
        };
        if !turn.wait(|| {
            Ok(!storage.device.is_poisoned() && self.cache.hit(zone, physical, out, ahead)?)
        })? {
            return Ok(());
        }
        storage.device()?.read_mapped(zone, physical, out, ahead)
    }
}

impl Drop for Refills {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl Storage {
    fn refill(&self, request: Request) -> Result<()> {
        let Request {
            turn,
            inode,
            logical,
            hint,
            #[cfg(test)]
            timing,
        } = request;
        turn.wait(|| Ok(false))?;
        #[cfg(test)]
        timing.0.queued_for(timing.1.elapsed());
        // Never block a queued GC writer while owning a turn needed by an
        // existing reader. Take a fresh view, not a stale physical address.
        let Ok(_reader) = self.readers.try_read() else {
            return Ok(());
        };
        let mut pending = Some(hint);
        self.store
            .probe_mapped(inode, logical, |zone, physical, available| {
                if let Some(hint) = pending.take()
                    && zone == hint.zone
                    && physical == hint.end
                    && let Ok(mut device) = self.device.try_lock()
                {
                    device.refill(hint, available)?;
                }
                Ok(())
            })?;
        Ok(())
    }
}
