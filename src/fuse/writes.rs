//! Coalesce ordinary appends arriving during a commit, without delaying a lone WRITE.
//! One waiter per mount retries quota-blocked requests with their durable prefixes.
use super::FuseHooks;
use crate::engine::{
    AppendGroup, Engine, InodeAttr, MAX_GROUP_BYTES, MAX_GROUP_WRITES, WriteProgress,
};
use crate::zbd::ALIGN;
use anyhow::{Result, anyhow};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

// Hold up to two transactions so an eight-stream burst of 1 MiB writes
// doesn't send the last dispatchers racing ahead for single commits.
const COLLECT_BYTES: usize = 2 * MAX_GROUP_BYTES;
const LARGE_WRITE: usize = 128 * 1024;
const HANDOFF: Duration = Duration::from_micros(200);

// Keep the kernel permit and reply together until the durable outcome is known.
pub(super) trait Reply: Send + 'static {
    fn error(self, error: &anyhow::Error);
    fn committed(
        self,
        engine: &Engine,
        hooks: &dyn FuseHooks,
        offset: u64,
        result: (InodeAttr, u64, usize),
        written: u32,
    );
}

pub(super) struct WriteRequest<R> {
    pub inode: u64,
    pub offset: u64,
    pub writeback: bool,
    pub reply: R,
    pub progress: WriteProgress,
}

impl<R: Reply> WriteRequest<R> {
    fn groupable(&self, len: usize) -> bool {
        !self.writeback
            && self.progress.can_group()
            && self.offset.is_multiple_of(ALIGN)
            && (1..=MAX_GROUP_BYTES).contains(&len)
            && len.is_multiple_of(ALIGN as usize)
    }

    fn attempt(mut self, engine: &Engine, hooks: &dyn FuseHooks, data: &[u8]) -> Option<Self> {
        let writeback = self.writeback;
        let result = engine.advance_write(
            self.inode,
            self.offset,
            data,
            writeback,
            &mut self.progress,
            false,
        );
        let outcome = match result {
            Ok(false) => return Some(self),
            Ok(true) => self.progress.result(),
            Err(err) => Err(err),
        };
        let (attr, tx_seq, len) = match outcome {
            Ok(info) => info,
            Err(err) => {
                if writeback {
                    engine.record_error(&err);
                }
                self.reply.error(&err);
                return None;
            }
        };
        let written = if writeback { data.len() } else { len } as u32;
        self.reply
            .committed(engine, hooks, self.offset, (attr, tx_seq, len), written);
        None
    }
}

type Deferred<R> = (WriteRequest<R>, Vec<u8>);

// With synchronous clients, a writer cannot send its next request until
// we reply. Only allow a short handoff once two large writers overlap.
enum Recent {
    One(u64),
    Pair,
    Other,
}

impl Recent {
    fn batch<R>(q: &VecDeque<Deferred<R>>) -> Self {
        match q.len() {
            1 if q[0].1.len() >= LARGE_WRITE => Self::One(q[0].0.inode),
            2 if q[0].0.inode != q[1].0.inode
                && q.iter().all(|(_, data)| data.len() >= LARGE_WRITE) =>
            {
                Self::Pair
            }
            _ => Self::Other,
        }
    }

    fn needs_peer<R>(&self, q: &VecDeque<Deferred<R>>) -> bool {
        match (self, q.len()) {
            (Self::Pair, 1) => q[0].1.len() >= LARGE_WRITE,
            (Self::One(inode), 1) => q[0].1.len() >= LARGE_WRITE && q[0].0.inode != *inode,
            _ => false,
        }
    }
}

#[derive(Default)]
struct Waiter {
    // A scheduling hint only. All writes still go through admission.
    backlog: AtomicBool,
    // Only an engine condvar wait requires a wake under the admission lock.
    armed: AtomicBool,
}

pub(super) struct WriteQueue<R: Reply> {
    // Some while a dispatcher is committing a write. Other dispatchers
    // can leave work for its next transaction without waiting for a timer.
    collecting: Mutex<Option<VecDeque<Deferred<R>>>>,
    arrived: Condvar,
    waiter: Arc<Waiter>,
    tx: Option<Sender<Deferred<R>>>,
    worker: Option<thread::JoinHandle<()>>,
    engine: Arc<Engine>,
}

impl<R: Reply> WriteQueue<R> {
    pub fn start(engine: Arc<Engine>, hooks: Arc<dyn FuseHooks>) -> Result<Self> {
        let (tx, rx) = mpsc::channel();
        let worker_engine = engine.clone();
        let waiter = Arc::new(Waiter::default());
        let signal = waiter.clone();
        let worker = thread::Builder::new()
            .name("hmpool-write-wait".into())
            .spawn(move || {
                if let Err(err) = run(&worker_engine, &*hooks, rx, &signal) {
                    eprintln!("FUSE 写入等待线程退出：{err:#}");
                }
            })?;
        Ok(Self {
            collecting: Mutex::new(None),
            arrived: Condvar::new(),
            waiter,
            tx: Some(tx),
            worker: Some(worker),
            engine,
        })
    }

    pub fn submit(&self, request: WriteRequest<R>, data: &[u8], hooks: &dyn FuseHooks) {
        if !request.groupable(data.len()) {
            return self.single(request, data, hooks);
        }
        // Share newly available quota with older appends instead of racing
        // the waiter for each released batch.
        if self.waiter.backlog.load(Ordering::Relaxed) {
            return self.defer(request, data.to_vec());
        }
        {
            let mut slot = self.collecting.lock().unwrap();
            if let Some(queue) = slot.as_mut() {
                if queue.len() < MAX_GROUP_WRITES
                    && queue.iter().map(|(_, bytes)| bytes.len()).sum::<usize>() + data.len()
                        <= COLLECT_BYTES
                {
                    queue.push_back((request, data.to_vec()));
                    self.arrived.notify_one();
                    return;
                }
                drop(slot);
                return self.single(request, data, hooks);
            }
            *slot = Some(VecDeque::new());
        }
        let mut recent = if data.len() >= LARGE_WRITE {
            Recent::One(request.inode)
        } else {
            Recent::Other
        };
        self.single(request, data, hooks);
        loop {
            let mut batch = {
                let slot = self.collecting.lock().unwrap();
                let (mut slot, _) = self
                    .arrived
                    .wait_timeout_while(slot, HANDOFF, |slot| {
                        !self.waiter.backlog.load(Ordering::Relaxed)
                            && recent.needs_peer(slot.as_ref().unwrap())
                    })
                    .unwrap();
                let batch = slot.take().unwrap();
                if batch.is_empty() {
                    return;
                }
                *slot = Some(VecDeque::new());
                batch
            };
            recent = Recent::batch(&batch);
            attempt_pass(&self.engine, hooks, &mut batch);
            if !batch.is_empty() {
                recent = Recent::Other;
            }
            for (req, data) in batch {
                self.defer(req, data);
            }
        }
    }

    fn single(&self, request: WriteRequest<R>, data: &[u8], hooks: &dyn FuseHooks) {
        let Some(request) = request.attempt(&self.engine, hooks, data) else {
            return;
        };
        self.defer(request, data.to_vec());
    }

    fn defer(&self, request: WriteRequest<R>, data: Vec<u8>) {
        if let Err(e) = self.tx.as_ref().unwrap().send((request, data)) {
            e.0.0.reply.error(&anyhow!("write queue stopped"));
        } else if self.waiter.armed.swap(false, Ordering::AcqRel) {
            self.engine.wake_write_queue();
        }
    }
}

impl<R: Reply> Drop for WriteQueue<R> {
    fn drop(&mut self) {
        drop(self.tx.take());
        self.engine.wake_write_queue();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

// Try each request at most once per pass. Retain unpaid requests in order
// and keep their original buffers, reply permits and any durable prefix.
fn attempt_pass<R: Reply>(
    engine: &Engine,
    hooks: &dyn FuseHooks,
    pending: &mut VecDeque<Deferred<R>>,
) {
    let mut left = pending.len();
    while left != 0 {
        let count = commit_prefix(engine, hooks, pending, left);
        if count > 0 {
            left -= count;
            continue;
        }
        let (req, data) = pending.pop_front().unwrap();
        if let Some(req) = req.attempt(engine, hooks, &data) {
            pending.push_back((req, data));
        }
        left -= 1;
    }
}

// A failed eligibility check leaves the head available for ordinary
// partial progress, pressure and GC. No sleeping to fill a group.
fn commit_prefix<R: Reply>(
    engine: &Engine,
    hooks: &dyn FuseHooks,
    pending: &mut VecDeque<Deferred<R>>,
    limit: usize,
) -> usize {
    if limit < 2 {
        return 0;
    }
    let mut remaining = MAX_GROUP_BYTES;
    let mut writes = Vec::new();
    for (req, bytes) in pending.iter().take(limit.min(MAX_GROUP_WRITES)) {
        if !req.groupable(bytes.len()) || bytes.len() > remaining {
            break;
        }
        remaining -= bytes.len();
        writes.push((req.inode, req.offset, bytes.as_slice()));
    }
    if writes.len() < 2 {
        return 0;
    }
    let result = loop {
        match engine.try_block_appends(&writes) {
            Ok(AppendGroup::Single) => return 0,
            Ok(AppendGroup::Wait) => {
                let count = writes.len();
                pending.rotate_left(count);
                return count;
            }
            Ok(AppendGroup::Prefix(n)) => writes.truncate(n),
            Ok(AppendGroup::Committed(results)) => break Ok(results),
            Err(error) => break Err(error),
        }
    };
    let count = writes.len();
    match result {
        Ok(results) => {
            for ((req, data), (attr, seq)) in pending.drain(..count).zip(results) {
                req.reply.committed(
                    engine,
                    hooks,
                    req.offset,
                    (attr, seq, data.len()),
                    data.len() as u32,
                );
            }
        }
        Err(error) => {
            // A commit failure can leave an uncertain root. Never retry it.
            for (req, _) in pending.drain(..count) {
                req.reply.error(&error);
            }
        }
    }
    count
}

fn run<R: Reply>(
    engine: &Engine,
    hooks: &dyn FuseHooks,
    rx: Receiver<Deferred<R>>,
    waiter: &Waiter,
) -> Result<()> {
    let mut pending = VecDeque::new();
    loop {
        if pending.is_empty() {
            let Ok(first) = rx.recv() else { return Ok(()) };
            waiter.backlog.store(true, Ordering::Relaxed);
            engine.observed_space_wait();
            pending.push_back(first);
        }
        // Snapshot before examining either the request queue or admission predicates.
        let epoch = engine.write_epoch()?;
        loop {
            match rx.try_recv() {
                Ok(item) => {
                    engine.observed_space_wait();
                    pending.push_back(item);
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => return Ok(()),
            }
        }
        attempt_pass(engine, hooks, &mut pending);
        if pending.is_empty() {
            waiter.backlog.store(false, Ordering::Relaxed);
        } else {
            // Publish intent before the final receive. A send racing this
            // exchange is either visible here or wakes the condvar. The
            // earlier epoch still covers quota releases and faults.
            waiter.armed.swap(true, Ordering::AcqRel);
            match rx.try_recv() {
                Ok(item) => {
                    engine.observed_space_wait();
                    pending.push_back(item);
                }
                Err(TryRecvError::Empty) => engine.wait_for_write_change(epoch)?,
                Err(TryRecvError::Disconnected) => return Ok(()),
            }
            waiter.armed.store(false, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests;
