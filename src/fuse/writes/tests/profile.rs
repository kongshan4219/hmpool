use super::*;
use std::collections::HashMap;
use std::sync::Barrier;
use std::time::Instant;

#[derive(Default)]
struct Sample {
    denied: Option<Instant>,
    granted: Option<Instant>,
    width: usize,
    worker: bool,
}

#[derive(Default)]
struct Profile {
    requests: HashMap<(u64, u64), Sample>,
    rejected_groups: usize,
    split: usize,
    denied_checks: usize,
    sleeps: usize,
}
#[derive(Default)]
struct Recorder(Mutex<Profile>);

impl crate::engine::EngineHooks for Recorder {
    fn on_append_check(&self, writes: &[(u64, u64, &[u8])], short: Option<u64>) {
        let now = Instant::now();
        let mut p = self.0.lock().unwrap();
        if let Some(free) = short {
            if writes.len() > 1 {
                p.rejected_groups += 1;
                if free >= 2 * MIB as u64 {
                    p.split += 1;
                }
            }
            p.denied_checks += 1;
        }
        for &(inode, offset, bytes) in writes {
            let s = p.requests.entry((inode, offset)).or_default();
            if let Some(free) = short {
                // Count a real quota miss only if this write by itself
                // could not have fitted. Never charge a rejected peer.
                if free < bytes.len() as u64 {
                    s.denied.get_or_insert(now);
                }
            } else {
                assert!(s.granted.replace(now).is_none());
                s.width = writes.len();
                s.worker = thread::current().name() == Some("hmpool-write-wait");
            }
        }
    }
    fn on_space_queued(&self) {
        self.0.lock().unwrap().sleeps += 1;
    }
}
fn p99(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    if values.is_empty() {
        0.
    } else {
        values[(values.len() - 1) * 99 / 100]
    }
}

// Run only this ignored test so the backend sync counter is uncontaminated.
#[test]
#[ignore = "local file-backed write queue profile"]
fn profile_concurrent_appends() -> Result<()> {
    const SIZE: usize = 256;
    for n in [1usize, 2, 4, 8] {
        let dir = tempdir()?;
        let (d, m) = (dir.path().join("d"), dir.path().join("m"));
        let recorder = Arc::new(Recorder::default());
        let e = Arc::new(Engine::create_pair(
            &d,
            &m,
            6,
            128 * MIB as u64,
            None,
            EngineOptions {
                hooks: recorder.clone(),
                ..Default::default()
            },
        )?);
        let files = (0..n)
            .map(|i| e.create_file(&format!("stream{i}")))
            .collect::<Result<Vec<_>>>()?;
        let queue = WriteQueue::start(Arc::clone(&e), Arc::new(NoopHooks))?;
        let barrier = Barrier::new(n + 1);
        let (send, jobs) = mpsc::channel::<(WriteRequest<Capture>, Arc<Vec<u8>>)>();
        let jobs = Mutex::new(jobs);
        let syncs = || crate::meta::PROFILE_SYNCS.load(std::sync::atomic::Ordering::Relaxed);
        let before = syncs();
        let (elapsed, times) = thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    loop {
                        let job = jobs.lock().unwrap().recv();
                        let Ok((req, data)) = job else { break };
                        queue.submit(req, &data, &NoopHooks);
                    }
                });
            }
            let writers = files
                .iter()
                .enumerate()
                .map(|(i, &inode)| {
                    let (barrier, e, submit) = (&barrier, &e, send.clone());
                    s.spawn(move || {
                        let data = Arc::new(vec![i as u8 + 1; MIB]);
                        let (tx, rx) = mpsc::channel();
                        let mut lat = Vec::new();
                        barrier.wait();
                        for j in 0..SIZE / n {
                            let req = request(inode, (j * MIB) as u64, &tx);
                            let t = Instant::now();
                            submit.send((req, data.clone())).unwrap();
                            let (ino, _, size) = rx.recv_timeout(TIMEOUT).unwrap().unwrap();
                            lat.push((
                                (inode, (j * MIB) as u64),
                                t,
                                t.elapsed().as_secs_f64() * 1000.,
                            ));
                            assert_eq!((ino, size), (inode, MIB as u32));
                        }
                        e.fsync(inode).unwrap();
                        (Instant::now(), lat)
                    })
                })
                .collect::<Vec<_>>();
            drop(send);
            let t = Instant::now();
            barrier.wait();
            let mut end = t;
            let mut times = Vec::new();
            for w in writers {
                let (done, lat) = w.join().unwrap();
                end = end.max(done);
                times.extend(lat);
            }
            (end.duration_since(t).as_secs_f64(), times)
        });
        drop(queue);
        e.flush()?;
        let calls = syncs() - before;
        let batches = e.flush_append_count();
        assert_eq!(e.staged_summary()?.bytes, 0);
        let p = recorder.0.lock().unwrap();
        assert_eq!(p.requests.len(), SIZE);
        let mut waits = Vec::new();
        let mut before_commit = Vec::new();
        let mut lat = Vec::new();
        let mut grouped = 0;
        let mut worker_grouped = 0;
        let mut worker = 0;
        let mut commits = 0.;
        for (key, t, ms) in times {
            let s = &p.requests[&key];
            let grant = s.granted.unwrap();
            lat.push(ms);
            before_commit.push((grant - t).as_secs_f64() * 1000.);
            if let Some(deny) = s.denied {
                waits.push((grant - deny).as_secs_f64() * 1000.);
            }
            if s.width > 1 {
                grouped += 1;
                worker_grouped += usize::from(s.worker);
            }
            worker += usize::from(s.worker);
            commits += 1. / s.width as f64;
        }
        assert_eq!(commits.round() as u64 + batches, calls);
        println!(
            "QUEUE n={n} grouped={grouped} worker_grouped={worker_grouped} worker={worker} blocked={} wait_sum_ms={:.3} wait_p99_ms={:.3} before_commit_p99_ms={:.3} rejected={} partial_fit={} denied_checks={} sleeps={}",
            waits.len(),
            waits.iter().fold(0., |sum, ms| sum + ms),
            p99(&mut waits),
            p99(&mut before_commit),
            p.rejected_groups,
            p.split,
            p.denied_checks,
            p.sleeps
        );
        drop(p);
        let p99 = p99(&mut lat);
        Arc::try_unwrap(e).ok().unwrap().close()?;
        let cold = Engine::open_inspector_pair(&d, &m)?;
        for (i, &inode) in files.iter().enumerate() {
            let bytes = cold.read_on_disk_only(inode)?;
            assert_eq!(bytes.len(), SIZE / n * MIB);
            assert!(bytes.iter().all(|&b| b == i as u8 + 1));
        }
        println!(
            "APPEND n={n} MiB={SIZE} rate={:.3} p99_ms={p99:.3} meta_syncs={calls} batches={batches}",
            SIZE as f64 / elapsed
        );
    }
    Ok(())
}
