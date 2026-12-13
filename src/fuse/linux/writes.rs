//! A WRITE that cannot acquire quota retains its reply and durable prefix here.
//! One waiter per mount retries all pending requests when space or the queue changes.
use super::*;
use crate::engine::WriteProgress;
use std::collections::VecDeque;
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};

pub(super) struct WriteRequest {
    pub permit: gate::Permit,
    pub inode: u64,
    pub fh: FileHandle,
    pub offset: u64,
    pub flags: WriteFlags,
    pub reply: ReplyWrite,
    pub progress: WriteProgress,
}

impl WriteRequest {
    pub fn attempt(mut self, engine: &Engine, hooks: &dyn FuseHooks, data: &[u8]) -> Option<Self> {
        let writeback = self.flags.contains(WriteFlags::FUSE_WRITE_CACHE);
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
                self.reply.error(map_errno(err));
                return None;
            }
        };
        let written = if writeback { data.len() } else { len } as u32;
        if writeback && len == 0 {
            self.reply.written(written);
            self.permit.unfinished_writeback = false;
            return None;
        }
        self.reply_committed(engine, hooks, (attr, tx_seq, len), written);
        None
    }

    fn reply_committed(
        mut self,
        engine: &Engine,
        hooks: &dyn FuseHooks,
        (attr, tx_seq, len): (InodeAttr, u64, usize),
        written: u32,
    ) {
        let staged = if hooks.collect_staged_on_write() {
            engine.staged_summary().ok()
        } else {
            None
        };
        let event = WriteEvent {
            inode: self.inode,
            fh: u64::from(self.fh),
            offset: self.offset,
            len,
            size: attr.size,
            generation: attr.generation,
            tx_seq,
            staged,
            write_flags: self.flags.bits(),
        };
        hooks.on_write_committed(&event);
        self.reply.written(written);
        self.permit.unfinished_writeback = false;
        hooks.on_write_replied(&event);
    }
}

type Deferred = (WriteRequest, Vec<u8>);

pub(super) struct WriteQueue {
    // Some while a dispatcher is committing a small write. Other dispatchers
    // can leave work for its next transaction without waiting for a timer.
    collecting: Mutex<Option<Vec<Deferred>>>,
    tx: Option<Sender<Deferred>>,
    worker: Option<thread::JoinHandle<()>>,
    engine: Arc<Engine>,
}

impl WriteQueue {
    pub fn start(engine: Arc<Engine>, hooks: Arc<dyn FuseHooks>) -> Result<Self> {
        let (tx, rx) = mpsc::channel();
        let worker_engine = engine.clone();
        let worker = thread::Builder::new()
            .name("hmpool-write-wait".into())
            .spawn(move || {
                if let Err(err) = run(&worker_engine, &*hooks, rx) {
                    eprintln!("FUSE 写入等待线程退出：{err:#}");
                }
            })?;
        Ok(Self {
            collecting: Mutex::new(None),
            tx: Some(tx),
            worker: Some(worker),
            engine,
        })
    }

    pub fn submit(&self, request: WriteRequest, data: &[u8], hooks: &dyn FuseHooks) {
        if data.len() != BLOCK_SIZE as usize || request.flags.contains(WriteFlags::FUSE_WRITE_CACHE)
        {
            return self.single(request, data, hooks);
        }
        {
            let mut slot = self.collecting.lock().unwrap();
            if let Some(queue) = slot.as_mut() {
                if queue.len() < 16 {
                    queue.push((request, data.to_vec()));
                    return;
                }
                drop(slot);
                return self.single(request, data, hooks);
            }
            *slot = Some(Vec::new());
        }
        self.single(request, data, hooks);
        loop {
            let batch = {
                let mut slot = self.collecting.lock().unwrap();
                let batch = slot.take().unwrap();
                if batch.is_empty() {
                    return;
                }
                *slot = Some(Vec::new());
                batch
            };
            let writes: Vec<_> = batch
                .iter()
                .map(|(r, data)| (r.inode, r.offset, data.as_slice()))
                .collect();
            match self.engine.try_block_appends(&writes) {
                Ok(Some(results)) => {
                    for ((req, data), (attr, seq)) in batch.into_iter().zip(results) {
                        req.reply_committed(
                            &self.engine,
                            hooks,
                            (attr, seq, data.len()),
                            BLOCK_SIZE,
                        );
                    }
                }
                Ok(None) => {
                    for (req, data) in batch {
                        self.single(req, &data, hooks);
                    }
                }
                Err(error) => {
                    // A commit failure can leave an uncertain root. Never retry it.
                    let errno = map_errno(error);
                    for (req, _) in batch {
                        req.reply.error(errno);
                    }
                }
            }
        }
    }

    fn single(&self, request: WriteRequest, data: &[u8], hooks: &dyn FuseHooks) {
        let Some(request) = request.attempt(&self.engine, hooks, data) else {
            return;
        };
        if let Err(e) = self.tx.as_ref().unwrap().send((request, data.to_vec())) {
            e.0.0.reply.error(Errno::EIO);
        } else {
            self.engine.wake_write_queue();
        }
    }
}

impl Drop for WriteQueue {
    fn drop(&mut self) {
        drop(self.tx.take());
        self.engine.wake_write_queue();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn run(engine: &Engine, hooks: &dyn FuseHooks, rx: Receiver<Deferred>) -> Result<()> {
    let mut pending = VecDeque::new();
    loop {
        if pending.is_empty() {
            let Ok(first) = rx.recv() else { return Ok(()) };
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
        for _ in 0..pending.len() {
            let (req, bytes) = pending.pop_front().unwrap();
            if let Some(req) = req.attempt(engine, hooks, &bytes) {
                pending.push_back((req, bytes));
            }
        }
        if !pending.is_empty() {
            engine.wait_for_write_change(epoch)?;
        }
    }
}
