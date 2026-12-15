use super::*;
use crate::engine::{EngineOptions, MetaSyncStage};
use crate::fuse::NoopHooks;
use std::time::Duration;
use tempfile::tempdir;

mod profile;

const MIB: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

type Outcome = Option<(u64, u64, u32)>;
struct Capture(Sender<Outcome>);
impl Reply for Capture {
    fn error(self, _: &anyhow::Error) {
        self.0.send(None).unwrap();
    }
    fn committed(
        self,
        _: &Engine,
        _: &dyn FuseHooks,
        offset: u64,
        (attr, seq, len): (InodeAttr, u64, usize),
        written: u32,
    ) {
        assert_eq!(written as usize, len);
        assert!(attr.size >= offset + u64::from(written));
        self.0.send(Some((attr.inode, seq, written))).unwrap();
    }
}

fn request(inode: u64, offset: u64, tx: &Sender<Outcome>) -> WriteRequest<Capture> {
    WriteRequest {
        inode,
        offset,
        writeback: false,
        progress: WriteProgress::default(),
        reply: Capture(tx.clone()),
    }
}

#[test]
fn new_appends_join_a_quota_waiter_after_space_returns() -> Result<()> {
    struct PauseFirst {
        ready: Sender<()>,
        resume: Mutex<Option<Receiver<()>>>,
    }
    impl crate::engine::EngineHooks for PauseFirst {
        fn on_space_wait(&self) {
            if let Some(resume) = self.resume.lock().unwrap().take() {
                self.ready.send(()).unwrap();
                resume.recv_timeout(TIMEOUT).unwrap();
            }
        }
    }
    let (ready, parked) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let opts = EngineOptions {
        cache_limit_bytes: 2 * MIB as u64,
        pause_background_flush: true,
        hooks: Arc::new(PauseFirst {
            ready,
            resume: Mutex::new(Some(resume)),
        }),
        ..Default::default()
    };
    let e = Arc::new(Engine::create_pair(&d, &m, 5, 4 * MIB as u64, None, opts)?);
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.write(a, 0, &vec![1; 2 * MIB])?;
    let queue = WriteQueue::start(e.clone(), Arc::new(NoopHooks))?;
    let (tx, rx) = mpsc::channel();
    queue.submit(request(a, 2 * MIB as u64, &tx), &vec![2; MIB], &NoopHooks);
    parked.recv_timeout(TIMEOUT)?;
    e.flush()?;
    let seq = e.current_tx_seq()?;
    queue.submit(request(b, 0, &tx), &vec![3; MIB], &NoopHooks);
    let early = rx.try_recv();
    release.send(())?;
    assert_eq!(early, Err(TryRecvError::Empty));
    assert_eq!(rx.recv_timeout(TIMEOUT)?, Some((a, seq + 1, MIB as u32)));
    assert_eq!(rx.recv_timeout(TIMEOUT)?, Some((b, seq + 2, MIB as u32)));
    Ok(())
}

#[test]
fn quota_pass_commits_the_funded_prefix_and_checks_the_blocked_tail_once() -> Result<()> {
    #[derive(Default)]
    struct Checks(Mutex<Vec<(usize, Option<u64>)>>);
    impl crate::engine::EngineHooks for Checks {
        fn on_append_check(&self, writes: &[(u64, u64, &[u8])], short: Option<u64>) {
            self.0.lock().unwrap().push((writes.len(), short));
        }
    }
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let checks = Arc::new(Checks::default());
    let opts = EngineOptions {
        cache_limit_bytes: 2 * MIB as u64,
        pause_background_flush: true,
        hooks: checks.clone(),
        ..Default::default()
    };
    let e = Engine::create_pair(&d, &m, 5, 4 * MIB as u64, None, opts)?;
    let (tx, rx) = mpsc::channel();
    let mut pending = VecDeque::new();
    for i in 0..4 {
        let inode = e.create_file(&format!("s{i}"))?;
        pending.push_back((request(inode, 0, &tx), vec![i; MIB]));
    }
    let order: Vec<_> = pending.iter().map(|r| r.0.inode).collect();
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert_eq!(pending.len(), 2);
    assert_eq!(e.staged_summary()?.bytes, 2 * MIB as u64);
    let events = std::mem::take(&mut *checks.0.lock().unwrap());
    assert_eq!(
        events
            .iter()
            .filter(|x| x.1.is_none())
            .map(|x| x.0)
            .collect::<Vec<_>>(),
        [2]
    );
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, order[0]);
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, order[1]);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert_eq!(*checks.0.lock().unwrap(), [(2, Some(0))]);
    e.flush()?;
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert!(pending.is_empty());
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, order[2]);
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, order[3]);
    Ok(())
}

#[test]
fn blocked_large_append_does_not_strand_a_small_one() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let opts = EngineOptions {
        cache_limit_bytes: MIB as u64,
        pause_background_flush: true,
        ..Default::default()
    };
    let e = Engine::create_pair(&d, &m, 5, 4 * MIB as u64, None, opts)?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.write(a, 0, &vec![1; MIB - 4096])?;
    let (tx, rx) = mpsc::channel();
    let mut pending = VecDeque::from([
        (request(a, (MIB - 4096) as u64, &tx), vec![2; MIB]),
        (request(b, 0, &tx), vec![3; 4096]),
    ]);
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert_eq!(pending.len(), 1);
    assert_eq!(
        rx.recv_timeout(TIMEOUT)?,
        Some((b, e.current_tx_seq()?, 4096))
    );
    assert_eq!(e.staged_summary()?.bytes, MIB as u64);
    e.flush()?;
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert!(pending.is_empty());
    assert_eq!(
        rx.recv_timeout(TIMEOUT)?,
        Some((a, e.current_tx_seq()?, MIB as u32))
    );
    Ok(())
}

#[test]
fn quota_retry_does_not_replay_a_durable_prefix() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let opts = EngineOptions {
        cache_limit_bytes: (MIB / 2) as u64,
        pause_background_flush: true,
        ..Default::default()
    };
    let e = Engine::create_pair(&d, &m, 5, 4 * MIB as u64, None, opts)?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    let (tx, rx) = mpsc::channel();
    let mut pending = VecDeque::from([
        (request(a, 0, &tx), vec![1; MIB]),
        (request(b, 0, &tx), vec![2; MIB / 2]),
    ]);
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert_eq!(pending.len(), 2);
    assert!(!pending[0].0.groupable(MIB));
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(e.staged_summary()?.bytes, (MIB / 2) as u64);
    e.flush()?;
    e.write(a, 0, &[3; 4096])?;
    e.flush()?;
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert_eq!(pending.len(), 1);
    assert_eq!(
        rx.recv_timeout(TIMEOUT)?,
        Some((a, e.current_tx_seq()?, MIB as u32))
    );
    e.flush()?;
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert!(pending.is_empty());
    assert_eq!(
        rx.recv_timeout(TIMEOUT)?,
        Some((b, e.current_tx_seq()?, (MIB / 2) as u32))
    );
    assert_eq!(
        e.read(a, 0, MIB)?,
        [vec![3; 4096], vec![1; MIB - 4096]].concat()
    );
    assert_eq!(e.read(b, 0, MIB)?, vec![2; MIB / 2]);
    Ok(())
}

#[test]
fn overwrite_and_writeback_follow_the_individual_path() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let e = Engine::create_pair(
        &d,
        &m,
        5,
        4 * MIB as u64,
        None,
        EngineOptions {
            pause_background_flush: true,
            ..Default::default()
        },
    )?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.write(a, 0, &vec![1; MIB])?;
    let (tx, rx) = mpsc::channel();
    let mut pending = VecDeque::from([
        (request(a, 0, &tx), vec![2; MIB / 2]),
        (request(b, 0, &tx), vec![3; MIB]),
    ]);
    assert_eq!(commit_prefix(&e, &NoopHooks, &mut pending, 2), 0);
    pending[0].0.offset = MIB as u64;
    pending[0].0.writeback = true;
    assert_eq!(commit_prefix(&e, &NoopHooks, &mut pending, 2), 0);
    pending[0].0.offset = 0;
    pending[0].0.writeback = false;
    attempt_pass(&e, &NoopHooks, &mut pending);
    assert!(pending.is_empty());
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, a);
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, b);
    assert_eq!(
        e.read(a, 0, MIB)?,
        [vec![2; MIB / 2], vec![1; MIB / 2]].concat()
    );
    assert_eq!(e.read(b, 0, MIB)?, vec![3; MIB]);
    Ok(())
}

#[test]
fn followers_join_in_flight_writer_without_early_replies() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let opts = EngineOptions {
        pause_background_flush: true,
        ..Default::default()
    };
    let e = Engine::create_pair(&d, &m, 5, 4 * MIB as u64, None, opts.clone())?;
    let files = (0..8)
        .map(|i| e.create_file(&format!("file{i}")))
        .collect::<Result<Vec<_>>>()?;
    let lengths = [MIB, MIB, MIB, MIB, MIB, MIB, MIB, MIB / 2];
    let seq = e.current_tx_seq()?;
    e.close()?;
    let (e, _, meta) = Engine::open_crash_pair(&d, &m, opts)?;
    let queue = WriteQueue::start(Arc::new(e), Arc::new(NoopHooks))?;
    let before = meta.sync_calls_seen();
    meta.arm_sync_gate(MetaSyncStage::BeforeSync);
    let (tx, rx) = mpsc::channel();
    let (sent, submitted) = mpsc::channel();
    thread::scope(|scope| -> Result<()> {
        scope.spawn(|| queue.submit(request(files[0], 0, &tx), &vec![1; MIB], &NoopHooks));
        meta.wait_for_gate_hit(TIMEOUT)?;
        scope.spawn(|| {
            for i in 1..files.len() {
                queue.submit(
                    request(files[i], 0, &tx),
                    &vec![i as u8; lengths[i]],
                    &NoopHooks,
                );
            }
            let _ = sent.send(());
        });
        let collected = submitted.recv_timeout(TIMEOUT);
        let early = rx.try_recv();
        meta.release_gate();
        collected?;
        assert_eq!(early, Err(TryRecvError::Empty));
        Ok(())
    })?;
    for (index, (ino, len)) in files.into_iter().zip(lengths).enumerate() {
        assert_eq!(
            rx.recv_timeout(TIMEOUT)?,
            Some((ino, seq + 1 + index as u64, len as u32))
        );
    }
    // The leader was already syncing. Its followers use 4 MiB and 2.5 MiB.
    assert_eq!(meta.sync_calls_seen() - before, 3);
    Ok(())
}

#[test]
fn only_a_lone_large_follower_can_wait_for_a_peer() {
    let (tx, _) = mpsc::channel();
    let mut q = VecDeque::new();
    assert!(!Recent::One(1).needs_peer(&q));
    assert!(!Recent::Pair.needs_peer(&q));
    q.push_back((request(2, 0, &tx), vec![0; 4096]));
    assert!(!Recent::One(1).needs_peer(&q));
    assert!(!Recent::Pair.needs_peer(&q));
    q[0].1.resize(MIB, 0);
    assert!(!Recent::Other.needs_peer(&q));
    assert!(!Recent::One(2).needs_peer(&q));
    assert!(Recent::One(1).needs_peer(&q));
    assert!(Recent::Pair.needs_peer(&q));
    q.push_back((request(1, 0, &tx), vec![1; MIB]));
    assert!(!Recent::One(1).needs_peer(&q));
    assert!(!Recent::Pair.needs_peer(&q));
    assert!(matches!(Recent::batch(&q), Recent::Pair));
    q[0].0.inode = 1;
    assert!(matches!(Recent::batch(&q), Recent::Other));
}

#[test]
fn sleeping_waiter_wakes_for_a_smaller_request_and_then_for_quota() -> Result<()> {
    struct Signal(Sender<()>);
    impl crate::engine::EngineHooks for Signal {
        fn on_space_queued(&self) {
            let _ = self.0.send(());
        }
    }
    let (ready, sleeping) = mpsc::channel();
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let opts = EngineOptions {
        cache_limit_bytes: MIB as u64,
        pause_background_flush: true,
        hooks: Arc::new(Signal(ready)),
        ..Default::default()
    };
    let e = Arc::new(Engine::create_pair(&d, &m, 5, 4 * MIB as u64, None, opts)?);
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.write(a, 0, &vec![1; MIB - 4096])?;
    let queue = WriteQueue::start(e.clone(), Arc::new(NoopHooks))?;
    let (tx, rx) = mpsc::channel();
    queue.submit(
        request(a, (MIB - 4096) as u64, &tx),
        &vec![2; MIB],
        &NoopHooks,
    );
    sleeping.recv_timeout(TIMEOUT)?;
    queue.submit(request(b, 0, &tx), &[3; 4096], &NoopHooks);
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, b);
    sleeping.recv_timeout(TIMEOUT)?;
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    e.flush()?;
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, a);
    Ok(())
}

#[test]
fn dispatchers_do_not_take_the_admission_lock_to_notify_an_active_waiter() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let opts = EngineOptions {
        pause_background_flush: true,
        ..Default::default()
    };
    let e = Engine::create_pair(&d, &m, 5, 4 * MIB as u64, None, opts.clone())?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.close()?;
    let (e, _, meta) = Engine::open_crash_pair(&d, &m, opts)?;
    let queue = WriteQueue::start(Arc::new(e), Arc::new(NoopHooks))?;
    let (tx, rx) = mpsc::channel();
    let (sent, submitted) = mpsc::channel();
    meta.arm_sync_gate(MetaSyncStage::BeforeSync);
    thread::scope(|scope| -> Result<()> {
        scope.spawn(|| queue.defer(request(a, 0, &tx), vec![1; MIB]));
        meta.wait_for_gate_hit(TIMEOUT)?;
        scope.spawn(|| {
            queue.submit(request(b, 0, &tx), &vec![2; MIB], &NoopHooks);
            let _ = sent.send(());
        });
        let collected = submitted.recv_timeout(Duration::from_secs(3));
        let early = rx.try_recv();
        meta.release_gate();
        collected?;
        assert_eq!(early, Err(TryRecvError::Empty));
        Ok(())
    })?;
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, a);
    assert_eq!(rx.recv_timeout(TIMEOUT)?.unwrap().0, b);
    Ok(())
}

#[test]
fn queued_group_fails_together_without_retrying_uncertain_commit() -> Result<()> {
    let dir = tempdir()?;
    let (d, m) = (dir.path().join("d"), dir.path().join("m"));
    let opts = EngineOptions {
        pause_background_flush: true,
        ..Default::default()
    };
    let e = Engine::create_pair(&d, &m, 5, 4 * MIB as u64, None, opts.clone())?;
    let a = e.create_file("a")?;
    let b = e.create_file("b")?;
    e.close()?;
    let (e, dev, meta) = Engine::open_crash_pair(&d, &m, opts.clone())?;
    let (tx, rx) = mpsc::channel();
    let (pending, work) = mpsc::channel();
    for inode in [a, b] {
        pending
            .send((request(inode, 0, &tx), vec![5; MIB]))
            .unwrap();
    }
    let before = meta.sync_calls_seen();
    meta.arm_sync_gate(MetaSyncStage::AfterSync);
    thread::scope(|scope| -> Result<()> {
        let worker = scope.spawn(|| run(&e, &NoopHooks, work, &Waiter::default()));
        meta.wait_for_gate_hit(TIMEOUT)?;
        let early = rx.try_recv();
        meta.release_gate_with_io_error();
        assert_eq!(early, Err(TryRecvError::Empty));
        assert!(rx.recv_timeout(TIMEOUT)?.is_none());
        assert!(rx.recv_timeout(TIMEOUT)?.is_none());
        drop(pending);
        worker.join().unwrap()?;
        Ok(())
    })?;
    assert_eq!(meta.sync_calls_seen() - before, 1);
    assert!(e.write(b, 0, b"x").is_err());
    let (cd, cm) = (dir.path().join("cd"), dir.path().join("cm"));
    dev.export_durable_to_dir(&cd)?;
    meta.export_durable_to_dir(&cm)?;
    let cold = Engine::open_pair_with_options(&cd, &cm, opts)?;
    for ino in [a, b] {
        assert_eq!(cold.read(ino, 0, MIB)?.len(), MIB);
    }
    Ok(())
}
