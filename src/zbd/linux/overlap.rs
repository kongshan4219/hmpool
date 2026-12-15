//! Exercise the actual engine locks, redb mapping snapshots and Linux window
//! planner. Only the medium and its latency are synthetic.
use super::*;
use crate::engine::Engine;
use crate::meta::{DATABASE_FILE, Store, Timestamp};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

thread_local! {
    static BYTES: Cell<usize> = const { Cell::new(0) };
    static FIRST_IO: Cell<Option<Instant>> = const { Cell::new(None) };
}

#[derive(Debug)]
pub(super) struct Sample {
    at: u64,
    len: usize,
    background: bool,
}

#[derive(Debug)]
pub(super) enum Probe {
    Pause {
        at: Vec<u64>,
        entered: mpsc::Sender<usize>,
        resume: mpsc::Receiver<()>,
    },
    Timed(Arc<Mutex<Vec<Sample>>>),
}

impl Probe {
    pub(super) fn before_read(&self, offset: u64, len: usize) -> Result<()> {
        BYTES.set(BYTES.get() + len);
        match self {
            Self::Pause {
                at,
                entered,
                resume,
            } if at.contains(&offset) => {
                entered.send(len)?;
                resume.recv_timeout(Duration::from_secs(10))?;
            }
            Self::Timed(log) => {
                if FIRST_IO.get().is_none() {
                    FIRST_IO.set(Some(Instant::now()));
                }
                log.lock().unwrap().push(Sample {
                    at: offset,
                    len,
                    background: thread::current().name() == Some("hmpool-prefetch"),
                });
                thread::sleep(Duration::from_micros(500 + len as u64 / 1024));
            }
            _ => {}
        }
        Ok(())
    }
}

fn mapped_files(
    path: &std::path::Path,
    count: u32,
    size: usize,
    probe: impl FnOnce(&File) -> Probe,
) -> Result<(Engine, Vec<u64>)> {
    let (engine, files, _) = mapped_layout(path, count, size, size, probe)?;
    Ok((engine, files))
}

fn mapped_layout(
    path: &std::path::Path,
    count: u32,
    size: usize,
    run: usize,
    probe: impl FnOnce(&File) -> Probe,
) -> Result<(Engine, Vec<u64>, crate::zbd::ReadCache)> {
    let mut file = medium(count + 1, size + (size - 1) / run * MIB)?;
    for z in &mut file.zones.borrow_mut()[1..=count as usize] {
        z.condition = FULL;
        z.wp_sector = u64::MAX;
    }
    file.probe = Some(probe(&file));
    let dev = LinuxZbd::from_claim(file, true)?;
    let store = Store::create_v1(
        &path.join(DATABASE_FILE),
        dev.identity(),
        0,
        0,
        Timestamp::now(),
    )?;
    let mut files = Vec::new();
    for z in 1..=count {
        let inode = store.create_file(&format!("stream-{z}"))?;
        let data = vec![z as u8; size.min(4 * MIB)];
        let mut pos = 0;
        while pos < size {
            let len = data.len().min(size - pos).min(run - pos % run);
            store.write(inode, pos as u64, &data[..len])?;
            let batch = store.pending_batch(len, inode..=inode)?;
            assert_eq!(batch.iter().map(|p| p.data.len()).sum::<usize>(), len);
            let physical = pos + pos / run * MIB;
            let (published, _) = store.commit_batch(&batch, z, physical as u64)?;
            pos += len;
            assert!(published.into_iter().all(|live| live));
        }
        files.push(inode);
    }
    let cache = dev.read_cache().unwrap();
    Ok((Engine::start_for_test(store, Box::new(dev))?, files, cache))
}

#[test]
fn complete_hit_returns_while_another_suffix_is_loading() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let (entered, paused) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let (engine, files) = mapped_files(temp.path(), 2, MIB, |f| Probe::Pause {
        at: vec![f.zones.borrow()[2].start_sector * SECTOR + 2 * CHUNK as u64],
        entered,
        resume: wait,
    })?;
    let read = |stream: usize, index: usize| -> Result<()> {
        let got = engine.read(files[stream], (index * CHUNK) as u64, CHUNK)?;
        assert_eq!(got.len(), CHUNK);
        assert!(got.iter().all(|&b| b == stream as u8 + 1));
        Ok(())
    };
    read(0, 0)?;
    read(0, 1)?;
    read(1, 0)?;
    thread::scope(|s| -> Result<()> {
        let loader = s.spawn(|| read(1, 1));
        paused.recv_timeout(Duration::from_secs(3))?;
        let (done, hit) = mpsc::channel();
        let ready = s.spawn(move || done.send(read(0, 2)));
        let waiting = s.spawn(move || -> Result<usize> {
            read(1, 2)?;
            Ok(BYTES.get())
        });
        let early = hit.recv_timeout(Duration::from_secs(1));
        let premature = waiting.is_finished();
        resume.send(())?;
        loader.join().unwrap()?;
        ready.join().unwrap()?;
        assert_eq!(
            waiting.join().unwrap()?,
            0,
            "miss must recheck the new suffix"
        );
        assert!(!premature, "unpublished suffix escaped");
        early.context("complete hit blocked behind device I/O")??;
        Ok(())
    })?;
    engine.close()
}

#[test]
fn a_busy_reader_refills_before_consuming_its_last_chunk() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let (entered, paused) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let end = 8 * MIB + CHUNK;
    let (engine, files) = mapped_files(temp.path(), 4, 20 * MIB, |f| Probe::Pause {
        at: f.zones.borrow()[1..=2]
            .iter()
            .map(|z| z.start_sector * SECTOR + end as u64)
            .collect(),
        entered,
        resume: wait,
    })?;
    for off in [0, CHUNK] {
        for &inode in &files {
            engine.read(inode, off as u64, CHUNK)?;
        }
    }
    let read = |at: usize| -> Result<()> {
        let bytes = engine.read(files[0], at as u64, CHUNK)?;
        assert_eq!(bytes.len(), CHUNK);
        assert!(bytes.iter().all(|&b| b == 1));
        Ok(())
    };
    for off in (2 * CHUNK..end - CHUNK).step_by(CHUNK) {
        read(off)?;
    }
    paused
        .recv_timeout(Duration::from_secs(2))
        .context("no refill before exhaustion")?;
    // Queue another hint while the worker is paused. Its old snapshot
    // allows a full window, but the fresh snapshot only allows 1 MiB.
    for off in (2 * CHUNK..end - CHUNK).step_by(CHUNK) {
        engine.read(files[1], off as u64, CHUNK)?;
    }
    engine.truncate(files[1], (end + MIB) as u64)?;
    let before = BYTES.get();
    read(end - CHUNK)?;
    resume.send(())?;
    let shorter = paused.recv_timeout(Duration::from_secs(2))?;
    resume.send(())?;
    assert_eq!(shorter, MIB);
    read(end)?;
    assert_eq!(
        BYTES.get(),
        before,
        "tail and first new chunk must both hit"
    );
    engine.close()
}

// Four FUSE workers share application streams. The request split and
// queue depth are controlled inputs, not a trace of the Linux scheduler.
#[test]
#[ignore = "local refill admission and latency profile"]
fn profile_refill_contention() -> Result<()> {
    const SIZE: usize = 32 * MIB;
    for (n, run, burst) in [
        (4, SIZE, 1),
        (8, SIZE, 1),
        (4, 13 * MIB, 2),
        (8, 13 * MIB, 2),
        (8, 13 * MIB, 8),
    ] {
        let temp = tempfile::tempdir()?;
        let log = Arc::default();
        let (engine, files, cache) = mapped_layout(temp.path(), n, SIZE, run, |_| {
            Probe::Timed(Arc::clone(&log))
        })?;
        let start = Barrier::new(files.len() + 1);
        let (send, receive) = mpsc::channel::<(usize, usize, usize)>();
        let receive = Mutex::new(receive);
        let (reply, receivers): (Vec<_>, Vec<_>) = files.iter().map(|_| mpsc::channel()).unzip();
        let (elapsed, mut times) = thread::scope(|scope| -> Result<_> {
            let mut pool = Vec::new();
            for _ in 0..4 {
                pool.push(scope.spawn(|| -> Result<()> {
                    loop {
                        let job = receive.lock().unwrap().recv();
                        let Ok((i, off, len)) = job else { break };
                        let buf = engine.read(files[i], off as u64, len)?;
                        assert_eq!(buf.len(), len);
                        assert_eq!([buf[0], buf[len - 1]], [i as u8 + 1; 2]);
                        reply[i].send(())?;
                    }
                    Ok(())
                }));
            }
            let mut clients = Vec::new();
            for (i, rx) in receivers.into_iter().enumerate() {
                let tx = send.clone();
                let start = &start;
                clients.push(scope.spawn(move || -> Result<_> {
                    let mut times = Vec::new();
                    start.wait();
                    for base in (0..SIZE).step_by(MIB) {
                        let begin = Instant::now();
                        let mut pending = 0;
                        for off in (base..base + MIB).step_by(CHUNK) {
                            let split = (off / CHUNK + 7 * i + 1).is_multiple_of(15);
                            let first = if split { 4096 } else { CHUNK };
                            tx.send((i, off, first))?;
                            pending += 1;
                            if split {
                                tx.send((i, off + first, CHUNK - first))?;
                                pending += 1;
                            }
                            if (off / CHUNK + 1).is_multiple_of(burst) {
                                for _ in 0..pending {
                                    rx.recv_timeout(Duration::from_secs(5))?;
                                }
                                pending = 0;
                            }
                        }
                        times.push(begin.elapsed());
                    }
                    Ok(times)
                }));
            }
            drop(send);
            let mut times = Vec::new();
            let now = Instant::now();
            start.wait();
            for client in clients {
                times.extend(client.join().unwrap()?);
            }
            let elapsed = now.elapsed();
            for worker in pool {
                worker.join().unwrap()?;
            }
            Ok((elapsed, times))
        })?;
        engine.close()?;
        let log = log.lock().unwrap();
        let reads: usize = log.iter().map(|s| s.len).sum();
        let jumps = log
            .windows(2)
            .filter(|p| p[0].at + p[0].len as u64 != p[1].at)
            .count();
        let mut s = cache.take_stats();
        assert_eq!(s.loaded, log.iter().filter(|r| r.background).count());
        let q99 = p99(&mut s.waits);
        let q50 = s.waits.get(s.waits.len() / 2).copied().unwrap_or_default();
        assert!(s.peak <= 32 * MIB);
        let total = files.len() * SIZE;
        println!(
            "streams={n} run={} burst={burst} rate={:.2} p99={:.3} amp={:.5} jumps={jumps} hints={} queued={} attempts={} gaps={} budget={} tier={} short={} loaded={} early={} share={:.2} q50={:.3} q99={:.3} peak={}",
            run / MIB,
            total as f64 / MIB as f64 / elapsed.as_secs_f64(),
            p99(&mut times).as_secs_f64() * 1000.,
            reads as f64 / total as f64,
            s.hints,
            s.waits.len(),
            s.attempts,
            s.gaps,
            s.budget,
            s.tier,
            s.short,
            s.loaded,
            s.started_early,
            100. * s.bytes as f64 / reads as f64,
            q50.as_secs_f64() * 1000.,
            q99.as_secs_f64() * 1000.,
            s.peak / 1024
        );
    }
    Ok(())
}

fn p99(samples: &mut [Duration]) -> Duration {
    if samples.is_empty() {
        return Duration::ZERO;
    }
    samples.sort_unstable();
    samples[(samples.len() * 99).div_ceil(100) - 1]
}

#[test]
#[ignore = "local timing profile with injected I/O latency"]
fn profile_concurrent_reads() -> Result<()> {
    const SIZE: usize = 32 * MIB;
    // Warm the test process before measuring the short one-stream run.
    for (round, n) in [1, 1, 2, 4, 8].into_iter().enumerate() {
        let temp = tempfile::tempdir()?;
        let log = Arc::default();
        let (engine, files) =
            mapped_files(temp.path(), n, SIZE, |_| Probe::Timed(Arc::clone(&log)))?;
        let start = Barrier::new(files.len() + 1);
        thread::scope(|s| -> Result<()> {
            let mut workers = Vec::new();
            for (i, &inode) in files.iter().enumerate() {
                let (start, engine) = (&start, &engine);
                workers.push(s.spawn(move || -> Result<_> {
                    let mut reads = Vec::with_capacity(SIZE / CHUNK);
                    let mut groups = Vec::with_capacity(SIZE / MIB);
                    start.wait();
                    let mut group = Instant::now();
                    for off in (0..SIZE).step_by(CHUNK) {
                        FIRST_IO.set(None);
                        let time = Instant::now();
                        let data = engine.read(inode, off as u64, CHUNK)?;
                        reads.push((time, time.elapsed(), FIRST_IO.take(), off));
                        if (off + CHUNK).is_multiple_of(MIB) {
                            groups.push(group.elapsed());
                            group = Instant::now();
                        }
                        assert_eq!(data.len(), CHUNK);
                        assert_eq!((data[0], data[CHUNK - 1]), (i as u8 + 1, i as u8 + 1));
                    }
                    Ok((reads, groups))
                }));
            }
            let mut hits = Vec::new();
            let mut groups = Vec::new();
            let mut all = Vec::new();
            let mut queue = Vec::new();
            let mut starts = Vec::new();
            let now = Instant::now();
            start.wait();
            for w in workers {
                let (reads, spans) = w.join().unwrap()?;
                groups.extend(spans);
                for (at, latency, first, off) in reads {
                    all.push(latency);
                    if let Some(first) = first {
                        // Exclude the first two demands when measuring refills.
                        if off >= 2 * CHUNK {
                            queue.push(first - at);
                            starts.push((at, 1_i32));
                            starts.push((first, -1));
                        }
                    } else {
                        hits.push(latency);
                    }
                }
            }
            let elapsed = now.elapsed().as_secs_f64();
            if round == 0 {
                return Ok(());
            }
            let requested = files.len() * SIZE;
            starts.sort_unstable();
            let mut pending = 0;
            let mut peak = 0;
            for (_, delta) in starts {
                pending += delta;
                peak = peak.max(pending);
            }
            let log = log.lock().unwrap();
            let bytes: usize = log.iter().map(|s| s.len).sum();
            let mut tail = 0;
            let mut adjacent = 0;
            let early = log.iter().filter(|s| s.background).count();
            for &Sample { at, len, .. } in log.iter() {
                if at != tail {
                    adjacent += 1;
                }
                tail = at + len as u64;
            }
            println!(
                "readers={n} foreground_wait_P99={:?} foreground_peak={peak} noncontiguous={adjacent} background={early} calls={}",
                p99(&mut queue),
                log.len()
            );
            println!(
                "streams={n} MiB/s={:.2} P99={:?} no_local_io_P99={:?} group_P99={:?} foreground_loads={} bytes={bytes} amp={:.4}",
                requested as f64 / MIB as f64 / elapsed,
                p99(&mut all),
                p99(&mut hits),
                p99(&mut groups),
                all.len() - hits.len(),
                bytes as f64 / requested as f64
            );
            Ok(())
        })?;
        engine.close()?;
    }
    Ok(())
}
