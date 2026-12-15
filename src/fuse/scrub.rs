//! One read-only job per controlled mount. Joining it releases the last
//! transient Engine reference before the ordinary drain and close protocol.
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub(super) struct Job {
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Job {
    pub(super) fn finished(&self) -> bool {
        self.worker.as_ref().is_none_or(|h| h.is_finished())
    }

    pub(super) fn start(
        engine: Arc<Engine>,
        mut output: impl Write + Send + 'static,
        rate: u32,
    ) -> Result<Self> {
        ensure!((1..=1024).contains(&rate), "巡检速率必须在 1..=1024 MiB/s");
        let stop = Arc::new(AtomicBool::new(false));
        let cancel = stop.clone();
        let worker = thread::Builder::new()
            .name("hmpool-scrub".into())
            .spawn(move || {
                if let Err(e) = serve(&engine, &mut output, rate, &cancel) {
                    let _ = writeln!(
                        output,
                        "ERROR {}",
                        format!("{e:#}").replace(['\r', '\n'], " ")
                    );
                }
            })?;
        Ok(Self {
            stop,
            worker: Some(worker),
        })
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.worker.take() {
            h.thread().unpark();
            let _ = h.join();
        }
    }
}

fn serve(engine: &Engine, out: &mut impl Write, rate: u32, stop: &AtomicBool) -> Result<()> {
    let mut tick = Instant::now();
    let mut last = tick;
    let mut sent = 0;
    let r = engine.scrub(|r| {
        ensure!(!stop.load(Ordering::Acquire), "巡检已取消");
        // Pace outside all engine locks. Limit catch-up credit after slow
        // reads, amortize sleep granularity for small extents.
        let bytes = r.bytes - sent;
        let interval = Duration::from_secs_f64(bytes as f64 / (rate as f64 * 1048576.0));
        if interval >= Duration::from_millis(5) {
            while let Some(wait) = interval.checked_sub(tick.elapsed()) {
                if wait.is_zero() {
                    break;
                }
                thread::park_timeout(wait);
                ensure!(!stop.load(Ordering::Acquire), "巡检已取消");
            }
            tick = Instant::now();
            sent = r.bytes;
        }
        if last.elapsed() >= Duration::from_secs(1) {
            writeln!(
                out,
                "PROGRESS extents={} bytes={} damaged={}",
                r.extents, r.bytes, r.damaged
            )?;
            last = Instant::now();
        }
        Ok(())
    })?;
    ensure!(!stop.load(Ordering::Acquire), "巡检已取消");
    let summary = format!(
        "uuid={} extents={} bytes={} staged_bytes={} damaged={} changed={}",
        engine.identity().instance_uuid,
        r.extents,
        r.bytes,
        r.staged_bytes,
        r.damaged,
        r.changed
    );
    if let Some(first) = r.first_error {
        bail!("{summary} first={first}");
    }
    writeln!(out, "DONE {summary}")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_end_and_cancel_release_engine_before_close() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let (d, m) = (tmp.path().join("d"), tmp.path().join("m"));
        let engine = Arc::new(Engine::create_pair(
            &d,
            &m,
            6,
            2 << 20,
            None,
            Default::default(),
        )?);
        let i = engine.create_file("file")?;
        engine.write(i, 0, &vec![1; 2 << 20])?;
        engine.flush()?;
        let mut answer = Vec::new();
        serve(&engine, &mut answer, 1024, &AtomicBool::new(false))?;
        let msg = String::from_utf8(answer)?;
        assert!(
            msg.contains("DONE uuid=")
                && msg.contains("bytes=2097152")
                && msg.contains("damaged=0")
        );
        assert!(Job::start(engine.clone(), std::io::sink(), 0).is_err());
        let job = Job::start(engine.clone(), std::io::sink(), 1)?;
        assert!(!job.finished());
        drop(job);
        assert_eq!(Arc::strong_count(&engine), 1);
        Arc::try_unwrap(engine).unwrap().close()
    }
}
