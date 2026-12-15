use anyhow::{Context, Result, ensure};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, PartialEq)]
pub(super) struct Candidate {
    pub node: String,
    pub by_id: PathBuf,
    pub model: String,
    pub dev: String,
    // The same WWN and device number can reappear after a disconnect during a retry.
    pub diskseq: Option<u64>,
    pub sectors: u64,
}

/// Cheap inventory only. The selected disk still needs an exclusive, read-only claim.
pub(super) fn candidate(sys: &Path, ids: &Path) -> Result<Option<Candidate>> {
    let attr = |name: &str| -> Result<String> {
        let path = sys.join(name);
        Ok(fs::read_to_string(&path)
            .with_context(|| format!("无法读取 {}", path.display()))?
            .trim()
            .into())
    };
    if attr("queue/zoned")? != "host-managed" {
        return Ok(None);
    }
    let node = sys
        .file_name()
        .and_then(|v| v.to_str())
        .context("无效的设备名")?;
    ensure!(attr("ro")? == "0", "只读设备");
    for dir in ["holders", "slaves"] {
        ensure!(
            fs::read_dir(sys.join(dir))?.next().transpose()?.is_none(),
            "设备已有映射或属于组合设备"
        );
    }
    for entry in fs::read_dir(sys)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() && entry.path().join("partition").try_exists()? {
            anyhow::bail!("硬盘存在分区");
        }
    }
    let mut aliases = Vec::new();
    for entry in fs::read_dir(ids)? {
        let path = entry?.path();
        let Some(id) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !id.chars().any(char::is_control)
            && path.is_symlink()
            && fs::canonicalize(&path)
                .ok()
                .as_deref()
                .and_then(Path::file_name)
                == sys.file_name()
        {
            aliases.push((!id.starts_with("wwn-"), path));
        }
    }
    let (_, by_id) = aliases
        .into_iter()
        .min()
        .context("缺少稳定的 /dev/disk/by-id 标识")?;
    let model = attr("device/model")
        .unwrap_or_default()
        .replace(char::is_control, "");
    Ok(Some(Candidate {
        node: node.into(),
        by_id,
        model,
        dev: attr("dev")?,
        diskseq: if sys.join("diskseq").try_exists()? {
            Some(attr("diskseq")?.parse().context("无效的内核磁盘序号")?)
        } else {
            None // Older kernels. WholeDiskReset independently requires diskseq.
        },
        sectors: attr("size")?.parse()?,
    }))
}

#[derive(Debug, PartialEq)]
pub(super) struct Mount {
    id: u64,
    pub path: PathBuf,
    pub dev: String,
    pub writable: bool,
    pub source: String,
}

pub(super) fn storage<'a>(mounts: &'a [Mount], path: &Path) -> Result<&'a Mount> {
    ensure!(
        !["/dev", "/proc", "/sys"]
            .iter()
            .any(|p| path.starts_with(p)),
        "不可使用系统设备或内核目录"
    );
    let m = mounts
        .iter()
        .filter(|m| path.starts_with(&m.path))
        .max_by_key(|m| m.path.components().count())
        .context("无法确认承载文件系统")?;
    ensure!(m.writable, "{} 所在文件系统只读", path.display());
    Ok(m)
}

pub(super) fn mounts(info: &str) -> Result<Vec<Mount>> {
    let unescape = |s: &str| {
        s.replace("\\040", " ")
            .replace("\\011", "\t")
            .replace("\\012", "\n")
            .replace("\\134", "\\")
    };
    info.lines()
        .map(|line| {
            let (left, right) = line.split_once(" - ").context("mountinfo 缺少分隔符")?;
            let mut fields = left.split_ascii_whitespace();
            let id = fields.next().context("mountinfo 缺少挂载 ID")?.parse()?;
            let dev = fields.nth(1).context("mountinfo 缺少设备号")?.to_owned();
            let path = unescape(fields.nth(1).context("mountinfo 缺少挂载点")?).into();
            let options = fields.next().context("mountinfo 缺少挂载选项")?;
            let mut fs = right.split_ascii_whitespace();
            let source = unescape(fs.nth(1).context("mountinfo 缺少挂载来源")?);
            let rw = |s: &str| s.split(',').any(|opt| opt == "rw");
            let writable = rw(options) && rw(fs.next().context("mountinfo 缺少文件系统选项")?);
            Ok(Mount {
                id,
                dev,
                path,
                writable,
                source,
            })
        })
        .collect()
}

pub(super) fn check_signatures(code: Option<i32>, stdout: &[u8], stderr: &[u8]) -> Result<()> {
    ensure!(
        code != Some(0),
        "blkid 发现文件系统、分区表或其他签名，禁止新建"
    );
    ensure!(
        code == Some(2) && stdout.is_empty() && stderr.is_empty(),
        "blkid 无法排除已有数据（退出码 {code:?}），停止预检"
    );
    Ok(())
}

/// Only an explicit destructive selection may accept a recognized filesystem.
pub(super) fn check_reset_probe(code: Option<i32>, stdout: &[u8], stderr: &[u8]) -> Result<()> {
    if code != Some(0) {
        return check_signatures(code, stdout, stderr);
    }
    let text = std::str::from_utf8(stdout)?;
    ensure!(
        stderr.is_empty()
            && text
                .lines()
                .any(|s| s.strip_prefix("TYPE=").is_some_and(|t| !t.is_empty()))
            && !text.lines().any(|s| s.starts_with("PTTYPE=")
                || s.starts_with("PTUUID=")
                || s.starts_with("PART_ENTRY_")),
        "签名探测异常或存在分区表，拒绝强制初始化"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn storage_cannot_fall_through_a_readonly_or_changed_mount() -> Result<()> {
        let info = "1 0 8:1 / / rw - ext4 /dev/sda1 rw\n2 1 9:0 / /raid rw - ext4 /dev/md0 rw\n";
        let list = mounts(info)?;
        let path = Path::new("/raid/disk/meta");
        assert_eq!(storage(&list, path)?.dev, "9:0");
        assert_ne!(storage(&list, path)?, storage(&list[..1], path)?);
        assert_eq!(storage(&list, Path::new("/raid2/meta"))?.dev, "8:1");
        assert!(storage(&mounts(&info.replace("/raid rw", "/raid ro"))?, path).is_err());
        assert!(storage(&list, Path::new("/proc/custom")).is_err());
        Ok(())
    }

    #[test]
    fn mountinfo_handles_escapes_and_optional_fields() -> Result<()> {
        let list = mounts(
            "50 1 8:1 / /mnt/My\\040Disk rw,nosuid shared:2 - ext4 /dev/sda1 rw\n51 1 8:2 / /boot ro - ext4 /dev/sda2 rw\n",
        )?;
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].path, Path::new("/mnt/My Disk"));
        assert_eq!(list[0].dev, "8:1");
        assert_eq!(list[1].source, "/dev/sda2");
        assert!(list[0].writable && !list[1].writable);
        assert!(mounts("malformed").is_err());
        Ok(())
    }

    #[test]
    fn only_an_unambiguous_negative_probe_can_continue() {
        assert!(check_signatures(Some(2), b"", b"").is_ok());
        for status in [Some(0), Some(4), Some(8), None] {
            assert!(check_signatures(status, b"", b"").is_err());
        }
        assert!(check_signatures(Some(2), b"", b"I/O error").is_err());
        assert!(check_signatures(Some(2), b"TYPE=zonefs", b"").is_err());
    }

    #[test]
    fn only_reset_accepts_known_signatures_and_still_rejects_partitions_or_ambiguity() {
        for sig in ["TYPE=zonefs", "TYPE=ext4"] {
            assert!(check_signatures(Some(0), sig.as_bytes(), b"").is_err());
            assert!(check_reset_probe(Some(0), sig.as_bytes(), b"").is_ok());
        }
        assert!(check_reset_probe(Some(2), b"", b"").is_ok());
        for sig in [
            "",
            "TYPE=",
            "TYPE=zonefs\nPTTYPE=gpt",
            "TYPE=ext4\nPTUUID=1",
        ] {
            assert!(check_reset_probe(Some(0), sig.as_bytes(), b"").is_err());
        }
        assert!(check_reset_probe(Some(8), b"TYPE=ext4", b"").is_err());
        assert!(check_reset_probe(Some(0), b"TYPE=ext4", b"I/O error").is_err());
    }

    #[test]
    fn selects_by_stable_id_and_rejects_unsafe_devices() -> Result<()> {
        let root = tempfile::tempdir()?;
        let sys = root.path().join("block/disk");
        let ids = root.path().join("by-id");
        for dir in ["queue", "holders", "slaves", "device"] {
            fs::create_dir_all(sys.join(dir))?;
        }
        fs::create_dir(&ids)?;
        fs::write(sys.join("dev"), "8:16\n")?;
        fs::write(sys.join("device/model"), "drive\n")?;
        fs::write(sys.join("size"), "123456\n")?;
        fs::write(sys.join("ro"), "0")?;
        fs::write(sys.join("diskseq"), "12\n")?;
        fs::write(sys.join("queue/zoned"), "none")?;
        assert!(candidate(&sys, &ids)?.is_none());
        fs::write(sys.join("queue/zoned"), "host-managed")?;
        assert!(candidate(&sys, &ids).is_err());
        let id = ids.join("wwn-0x1234");
        symlink_test_disk(&id, root.path())?;
        let disk = candidate(&sys, &ids)?.unwrap();
        assert_eq!(disk.by_id, id);
        assert_eq!(disk.sectors, 123456);
        assert_eq!(disk.dev, "8:16");
        assert_eq!(disk.model, "drive");
        fs::write(sys.join("diskseq"), "13\n")?;
        assert_ne!(
            candidate(&sys, &ids)?.unwrap(),
            disk,
            "同一盘重新连接须重新确认"
        );
        for entry in ["holders/dm-1", "slaves/sdb", "disk1/partition"] {
            let p = sys.join(entry);
            fs::create_dir_all(p.parent().unwrap())?;
            fs::write(&p, "1")?;
            assert!(candidate(&sys, &ids).is_err(), "{entry}");
            fs::remove_file(p)?;
        }
        fs::write(sys.join("ro"), "1")?;
        assert!(candidate(&sys, &ids).is_err());
        Ok(())
    }

    fn symlink_test_disk(id: &Path, root: &Path) -> Result<()> {
        let target = root.join("disk");
        fs::write(&target, "")?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(target, id)?;
        #[cfg(windows)]
        std::os::windows::fs::symlink_file(target, id)?;
        Ok(())
    }
}
