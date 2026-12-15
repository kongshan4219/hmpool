//! The disk has already been cleared. Only the read-only blank check belongs here.
use anyhow::Result;
use hmpool::error::{StorageError, storage_error};
use std::time::Duration;

const INTERVAL: Duration = Duration::from_millis(200);
const TIMEOUT: Duration = Duration::from_secs(10);

pub(super) fn verify_blank(
    mut inspect: impl FnMut() -> Result<()>,
    elapsed: impl Fn() -> Duration,
    mut sleep: impl FnMut(Duration),
) -> Result<()> {
    // Closing the writable device can trigger a udev probe that briefly locks it.
    let mut waiting = false;
    while let Err(err) = inspect() {
        if storage_error(&err) != Some(StorageError::Busy) {
            return Err(err.context(
                "清盘已完成，但空白盘检查未通过，未创建新实例。请核对设备和盘面，勿再次强制初始化",
            ));
        }
        let remaining = TIMEOUT.saturating_sub(elapsed());
        if !remaining.is_zero() {
            if !waiting {
                eprintln!(
                    "清盘已完成，设备暂时被占用，将重试只读检查，最多等待 {} 秒。",
                    TIMEOUT.as_secs()
                );
                waiting = true;
            }
            sleep(INTERVAL.min(remaining));
        }
        if elapsed() >= TIMEOUT {
            return Err(err.context(
                "清盘已完成，等待设备释放超时，未创建新实例。请排除占用，重新运行安装向导，先选择“只读预览新盘”，通过后选择“安装空白盘”。请勿再次强制初始化",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hmpool::error::err_with_kind;
    use std::cell::Cell;
    use std::fs::TryLockError;

    #[test]
    fn temporary_exclusive_lock_releases_before_next_blank_check() -> Result<()> {
        let holder = tempfile::NamedTempFile::new()?;
        let reader = holder.reopen()?;
        holder.as_file().try_lock()?;
        let elapsed = Cell::new(Duration::ZERO);
        let mut checks = 0;
        verify_blank(
            || {
                checks += 1;
                match reader.try_lock_shared() {
                    Ok(()) => Ok(()),
                    Err(TryLockError::WouldBlock) => Err(err_with_kind(
                        StorageError::Busy,
                        "device flock already held",
                    )),
                    Err(TryLockError::Error(e)) => Err(e.into()),
                }
            },
            || elapsed.get(),
            |delay| {
                elapsed.set(elapsed.get() + delay);
                holder.as_file().unlock().unwrap();
            },
        )?;
        assert_eq!(checks, 2);
        assert_eq!(elapsed.get(), Duration::from_millis(200));
        Ok(())
    }

    #[test]
    fn persistent_busy_expires_without_restarting_the_reset() {
        let elapsed = Cell::new(Duration::ZERO);
        let mut checks = 0;
        let err = verify_blank(
            || {
                checks += 1;
                assert!(checks <= 51);
                Err(err_with_kind(StorageError::Busy, "claim disk with O_EXCL"))
            },
            || elapsed.get(),
            |delay| {
                assert_eq!(delay, Duration::from_millis(200));
                elapsed.set(elapsed.get() + delay);
            },
        )
        .unwrap_err();
        assert_eq!(elapsed.get(), Duration::from_secs(10));
        assert_eq!(storage_error(&err), Some(StorageError::Busy));
        let message = format!("{err:#}");
        for text in [
            "清盘已完成",
            "超时",
            "未创建新实例",
            "安装空白盘",
            "请勿再次强制初始化",
            "O_EXCL",
        ] {
            assert!(message.contains(text), "{message}");
        }
    }

    #[test]
    fn a_failed_safety_check_after_contention_stops_immediately() {
        let mut checks = 0;
        let mut waits = 0;
        let err = verify_blank(
            || {
                checks += 1;
                if checks == 1 {
                    return Err(err_with_kind(StorageError::Busy, "flock"));
                }
                Err(err_with_kind(
                    StorageError::IdentityMismatch,
                    "设备身份已变化",
                ))
            },
            || Duration::ZERO,
            |_| waits += 1,
        )
        .unwrap_err();
        assert_eq!((checks, waits), (2, 1));
        assert_eq!(storage_error(&err), Some(StorageError::IdentityMismatch));
        assert!(!err.to_string().contains("安装空白盘"));
    }

    #[test]
    fn an_untyped_failure_never_retries_even_if_it_mentions_busy() {
        let err = verify_blank(
            || anyhow::bail!("blkid 探测失败 (EBUSY)"),
            || Duration::ZERO,
            |_| panic!("must not retry an ambiguous signature probe"),
        )
        .unwrap_err();
        assert!(err.to_string().contains("清盘已完成"));
        assert!(format!("{err:#}").contains("blkid"));
    }

    #[test]
    fn a_slow_probe_consumes_the_wait_budget() {
        let elapsed = Cell::new(Duration::ZERO);
        let err = verify_blank(
            || {
                elapsed.set(Duration::from_secs(11));
                Err(err_with_kind(StorageError::Busy, "flock"))
            },
            || elapsed.get(),
            |_| panic!("timeout already elapsed"),
        )
        .unwrap_err();
        assert!(err.to_string().contains("超时"));
    }
}
