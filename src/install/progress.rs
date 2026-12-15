use hmpool::zbd::ResetStage;
use std::io::Write;
use std::time::Duration;

pub(super) struct Progress<W> {
    out: W,
    steps: u8,
    started: Duration,
    last: Duration,
    last_done: u64,
}

fn clock(seconds: u64) -> String {
    format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

impl<W: Write> Progress<W> {
    pub fn new(out: W, has_prefix: bool) -> Self {
        Self {
            out,
            steps: if has_prefix { 4 } else { 2 },
            started: Duration::ZERO,
            last: Duration::ZERO,
            last_done: 0,
        }
    }

    /// Display errors must never interrupt a disk reset or its verification.
    pub fn update(&mut self, stage: ResetStage, done: u64, total: u64, now: Duration) {
        let complete = done == total;
        if done == 0 {
            self.started = now;
            self.last = now;
            self.last_done = 0;
            let (step, title) = match stage {
                ResetStage::ZeroPrefix => (1, "清零常规区"),
                ResetStage::CheckPrefix => (2, "读回校验常规区"),
                ResetStage::ResetZones => (self.steps - 1, "重置顺序区"),
            };
            let _ = writeln!(self.out, "[{step}/{}] {title}", self.steps);
        } else if !complete && now - self.last < Duration::from_secs(1) {
            return;
        }

        let elapsed = now - self.started;
        let (count, divisor, unit) = if stage == ResetStage::ResetZones {
            (format!("{done}/{total}"), 1.0, "Zone/s")
        } else {
            const GIB: f64 = (1u64 << 30) as f64;
            (
                format!("{:.2}/{:.2} GiB", done as f64 / GIB, total as f64 / GIB),
                1_000_000.0,
                "MB/s",
            )
        };
        // Use the latest interval for speed, the stage average for a steadier ETA.
        let stats = if elapsed.is_zero() || done == 0 {
            if complete {
                "已完成".to_owned()
            } else {
                "速度和剩余时间估算中".to_owned()
            }
        } else if complete {
            let rate = done as f64 / elapsed.as_secs_f64() / divisor;
            format!("平均 {rate:.1} {unit}  用时 {}", clock(elapsed.as_secs()))
        } else {
            let rate = (done - self.last_done) as f64 / (now - self.last).as_secs_f64() / divisor;
            let eta = (total - done) as f64 * elapsed.as_secs_f64() / done as f64;
            format!("{rate:.1} {unit}  剩余 {}", clock(eta.ceil() as u64))
        };
        let tenths = (u128::from(done) * 1000 / u128::from(total)) as usize;
        let filled = tenths / 100;
        let bar = "█".repeat(filled) + &"░".repeat(10 - filled);
        let percent = tenths as f64 / 10.0;
        let _ = write!(self.out, "\r\x1b[2K{bar} {percent:5.1}%  {count}  {stats}");
        if complete {
            let _ = writeln!(self.out);
        }
        let _ = self.out.flush();
        self.last = now;
        self.last_done = done;
    }

    pub fn installing(&mut self) {
        let _ = writeln!(self.out, "[{0}/{0}] 空白盘检查与安装", self.steps);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ResetStage::*;

    #[test]
    fn byte_progress_throttles_refresh_and_resets_the_timer_for_readback() {
        let mut p = Progress::new(Vec::new(), true);
        let gib = 1 << 30;
        p.update(ZeroPrefix, 0, 4 * gib, Duration::ZERO);
        let start = String::from_utf8_lossy(&p.out);
        assert!(
            start.contains("[1/4] 清零常规区") && start.contains("估算中"),
            "{start}"
        );
        let len = p.out.len();
        p.update(ZeroPrefix, gib / 2, 4 * gib, Duration::from_millis(100));
        assert_eq!(p.out.len(), len);
        p.update(ZeroPrefix, gib, 4 * gib, Duration::from_secs(8));
        let line = String::from_utf8_lossy(&p.out);
        for field in ["25.0%", "1.00/4.00 GiB", "134.2 MB/s", "剩余 00:00:24"] {
            assert!(line.contains(field), "{line}");
        }
        p.update(ZeroPrefix, 4 * gib, 4 * gib, Duration::from_secs(32));
        p.update(CheckPrefix, 0, 4 * gib, Duration::from_secs(32));
        p.update(CheckPrefix, gib, 4 * gib, Duration::from_secs(36));
        let text = String::from_utf8_lossy(&p.out);
        assert!(text.contains("[2/4] 读回校验常规区"));
        assert!(
            text.contains("268.4 MB/s") && text.contains("剩余 00:00:12"),
            "{text}"
        );
    }

    #[test]
    fn speed_uses_the_recent_interval_and_eta_uses_the_stage_average() {
        let mut p = Progress::new(Vec::new(), true);
        p.update(ResetZones, 0, 100, Duration::from_secs(17));
        p.update(ResetZones, 10, 100, Duration::from_secs(18));
        p.update(ResetZones, 40, 100, Duration::from_secs(19));
        let text = String::from_utf8_lossy(&p.out);
        let last = text.rsplit('\r').next().unwrap();
        assert!(text.contains("[3/4] 重置顺序区"));
        assert!(
            last.contains("30.0 Zone/s") && last.contains("剩余 00:00:03"),
            "{text}"
        );
        p.update(ResetZones, 100, 100, Duration::from_secs(22));
        p.installing();
        let text = String::from_utf8_lossy(&p.out);
        assert!(text.contains("平均 20.0 Zone/s") && text.contains("[4/4] 空白盘检查与安装"));
    }

    #[test]
    fn reset_reports_zones_and_only_finishes_after_verification() {
        let mut p = Progress::new(Vec::new(), false);
        p.update(ResetZones, 0, 51632, Duration::ZERO);
        p.update(ResetZones, 1000, 51632, Duration::from_secs(100));
        p.update(ResetZones, 51631, 51632, Duration::from_secs(200));
        let line = String::from_utf8_lossy(&p.out);
        for field in [
            "[1/2] 重置顺序区",
            "1000/51632",
            "10.0 Zone/s",
            "剩余 01:24:24",
            "99.9%",
        ] {
            assert!(line.contains(field), "{line}");
        }
        assert!(!line.contains("100.0%"));
        p.update(ResetZones, 51632, 51632, Duration::from_secs(200));
        p.installing();
        let text = String::from_utf8_lossy(&p.out);
        for field in ["100.0%", "用时 00:03:20", "[2/2] 空白盘检查与安装"] {
            assert!(text.contains(field), "{text}");
        }
    }
}
