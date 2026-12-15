use anyhow::{Result, ensure};
use hmpool::config::{DiskConfig, PoolConfig};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Instance {
    pub config_version: u32,
    pub disks: Vec<DiskConfig>,
    pub managed: Binding,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Binding {
    pub by_id: String,
    pub offset: u64,
    pub length: u64,
    pub instance_uuid: String,
    pub map_uuid: String,
    pub uid: u32,
    pub user: String,
    pub cache_bytes: u64,
}

pub(super) const BIN: &str = "/usr/local/bin/hmpool";

fn mount_unit(path: &str, suffix: &str) -> String {
    let mut unit = String::new();
    for byte in path.trim_start_matches('/').bytes() {
        match byte {
            b'/' => unit.push('-'),
            b'_' | b':' | b'.' | b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' => {
                unit.push(char::from(byte))
            }
            b => unit.push_str(&format!("\\x{b:02x}")),
        }
    }
    format!("{unit}.{suffix}")
}

impl Instance {
    pub fn independent_of(&self, old: &Instance) -> Result<()> {
        use std::path::Path;
        ensure!(
            self.name() != old.name()
                && self.managed.by_id != old.managed.by_id
                && self.managed.instance_uuid != old.managed.instance_uuid,
            "实例名、原盘或身份已被 {} 使用",
            old.name()
        );
        let d = &self.disks[0];
        let other = &old.disks[0];
        for a in [&d.metadata, &d.mount] {
            for b in [&other.metadata, &other.mount] {
                hmpool::config::ensure_distinct_dirs(
                    Path::new(a),
                    self.name(),
                    Path::new(b),
                    old.name(),
                )?;
            }
        }
        Ok(())
    }
    pub fn validate(&self, name: &str) -> Result<()> {
        use std::path::Path;
        super::plan::check_name(name)?;
        let b = &self.managed;
        let cfg = PoolConfig {
            config_version: Some(self.config_version),
            disks: self.disks.clone(),
        };
        let disk = cfg.select_disk(None)?;
        ensure!(
            disk.name.as_deref() == Some(name)
                && disk.device == format!("/dev/mapper/hmpool-{name}"),
            "托管名称或映射不符"
        );
        ensure!(
            Path::new(&b.by_id).parent() == Some(Path::new("/dev/disk/by-id"))
                && Path::new(&b.by_id).file_name().is_some(),
            "需要稳定设备名"
        );
        for raw in [&b.by_id, &disk.metadata, &disk.mount] {
            ensure!(
                raw.starts_with('/')
                    && raw.len() > 1
                    && !raw.chars().any(char::is_control)
                    && !raw.contains("/../"),
                "无效托管路径"
            );
        }
        ensure!(
            b.length > 0 && b.offset.checked_add(b.length).is_some() && b.cache_bytes > 0,
            "映射或缓存参数无效"
        );
        uuid::Uuid::parse_str(&b.instance_uuid)?;
        uuid::Uuid::parse_str(b.map_uuid.strip_prefix("hmpool-").unwrap_or_default())?;
        cfg.check_init_layout(disk)
    }

    pub fn name(&self) -> &str {
        self.disks[0].name.as_deref().expect("validated name")
    }
    pub fn unit(&self) -> String {
        let name = self.name();
        let uid = self.managed.uid;
        let disk = &self.disks[0];
        let quote = |p: &str| {
            p.replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('%', "%%")
        };
        let ma = quote(&disk.metadata);
        let parent = quote(
            std::path::Path::new(&disk.mount)
                .parent()
                .unwrap()
                .to_str()
                .unwrap(),
        );
        let dev = mount_unit(&self.managed.by_id, "device");
        let mount = mount_unit(&disk.mount, "mount");
        format!(
            "[Unit]
Description=hmpool managed instance {name}
RequiresMountsFor=\"{ma}\" \"{parent}\"
Requires={dev}
After={dev} {mount}

[Service]
Type=exec
User={uid}
UMask=0077
RuntimeDirectory=hmpool-{name}
RuntimeDirectoryMode=0700
ExecStartPre=+{BIN} service prepare {name}
ExecStart={BIN} service mount {name}
ExecStartPost={BIN} service ready {name}
ExecStop={BIN} service stop {name}
TimeoutStartSec=300
TimeoutStopSec=240
TimeoutStopFailureMode=terminate
SendSIGKILL=no

[Install]
WantedBy=multi-user.target
"
        )
    }

    pub fn table(&self, dev: &str) -> String {
        format!(
            "0 {} linear {dev} {}",
            self.managed.length, self.managed.offset
        )
    }
    pub fn check_map(&self, dev: &str, table: &str, uuid: &str) -> Result<()> {
        ensure!(
            self.managed.map_uuid == uuid.trim() && table.trim() == self.table(dev),
            "现有映射 UUID、源盘或范围不匹配"
        );
        Ok(())
    }
}

/// Switch only after all previous sessions drained. On failure, restart only those we stopped.
pub(super) fn upgrade_running<T>(
    running: &[T],
    mut service: impl FnMut(&T, &str) -> Result<()>,
    mut replace: impl FnMut(bool) -> Result<()>,
) -> Result<()> {
    let mut stopped = 0;
    let mut switched = false;
    let mut started = 0;
    let result = (|| -> Result<()> {
        for i in running {
            service(i, "stop")?;
            stopped += 1;
        }
        switched = true;
        replace(true)?;
        for i in running {
            service(i, "start")?;
            started += 1;
        }
        Ok(())
    })();
    if let Err(cause) = result {
        if switched {
            for i in running[..started].iter().rev() {
                service(i, "stop")
                    .map_err(|e| anyhow::anyhow!("升级中断 {cause:#}，回退前停机失败 {e:#}"))?;
            }
            replace(false)
                .map_err(|e| anyhow::anyhow!("升级中断 {cause:#}，恢复程序失败 {e:#}"))?;
        }
        let failed: Vec<_> = running[..stopped]
            .iter()
            .filter_map(|i| service(i, "start").err())
            .collect();
        ensure!(
            failed.is_empty(),
            "升级中断 {cause:#}，部分实例恢复失败 {failed:?}"
        );
        return Err(cause.context("升级未完成，已停止的实例已按原程序恢复"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_disks_cannot_alias_paths_names_or_identity() -> Result<()> {
        let a = example();
        let mut b = example();
        b.disks[0].name = Some("disk2".into());
        b.disks[0].device = "/dev/mapper/hmpool-disk2".into();
        b.managed.by_id = "/dev/disk/by-id/wwn-5678".into();
        b.disks[0].metadata = "/srv/raid/meta2".into();
        b.disks[0].mount = "/mnt/other".into();
        b.independent_of(&a)?;
        b.disks[0].mount = "/srv/SSD %i/meta/sub".into();
        assert!(b.independent_of(&a).is_err());
        b.disks[0].mount = "/mnt/other".into();
        b.managed.instance_uuid = a.managed.instance_uuid.clone();
        assert!(b.independent_of(&a).is_err());
        assert!(a.independent_of(&a).is_err());
        Ok(())
    }

    #[test]
    fn rollback_restores_all_previously_running_services() {
        let mut events = vec![];
        let mut versions = vec![];
        let mut first = true;
        let result = upgrade_running(
            &["a", "b"],
            |name, action| {
                events.push(format!("{action} {name}"));
                if *name == "b" && action == "start" && first {
                    first = false;
                    anyhow::bail!("readiness failure");
                }
                Ok(())
            },
            |new| {
                versions.push(new);
                Ok(())
            },
        );
        assert!(result.is_err());
        assert_eq!(
            events,
            [
                "stop a", "stop b", "start a", "start b", "stop a", "start a", "start b"
            ]
        );
        assert_eq!(versions, [true, false]);
    }
    #[test]
    fn busy_instance_aborts_before_replacement() {
        let mut events = vec![];
        let result = upgrade_running(
            &["a", "b"],
            |name, action| {
                events.push(format!("{action} {name}"));
                ensure!(*name != "b", "busy");
                Ok(())
            },
            |_| panic!("unexpected binary switch"),
        );
        assert!(result.is_err());
        assert_eq!(events, ["stop a", "stop b", "start a"]);
    }

    fn example() -> Instance {
        Instance {
            config_version: 1,
            disks: vec![DiskConfig {
                name: Some("disk1".into()),
                device: "/dev/mapper/hmpool-disk1".into(),
                metadata: "/srv/SSD %i/meta".into(),
                mount: "/mnt/my disk".into(),
            }],
            managed: Binding {
                by_id: "/dev/disk/by-id/wwn-1234".into(),
                offset: 2048,
                length: 4096,
                instance_uuid: uuid::Uuid::new_v4().to_string(),
                map_uuid: format!("hmpool-{}", uuid::Uuid::new_v4()),
                uid: 1000,
                user: "alice".into(),
                cache_bytes: 67108864,
            },
        }
    }

    #[test]
    fn service_cannot_initialize_or_interpolate_user_paths_into_commands() -> Result<()> {
        let i = example();
        i.validate("disk1")?;
        let text = toml::to_string(&i)?;
        assert_eq!(PoolConfig::parse_toml(&text)?.disks, i.disks);
        let unit = i.unit();
        for key in [
            "User=1000",
            "service prepare disk1",
            "service mount disk1",
            "service ready disk1",
            "service stop disk1",
            "SendSIGKILL=no",
            "%%i",
        ] {
            assert!(unit.contains(key), "{key} {unit}");
        }
        assert!(!unit.contains(" init "));
        assert!(
            unit.lines()
                .filter(|l| l.starts_with("Exec"))
                .all(|l| !l.contains("/mnt") && !l.contains("/srv"))
        );
        Ok(())
    }

    #[test]
    fn do_not_reuse_or_remove_foreign_maps() -> Result<()> {
        let i = example();
        let b = &i.managed;
        let table = "0 4096 linear 8:0 2048";
        i.check_map("8:0", table, &b.map_uuid)?;
        assert!(i.check_map("8:1", table, &b.map_uuid).is_err());
        assert!(i.check_map("8:0", table, "other").is_err());
        assert!(
            i.check_map("8:0", &format!("{table}\n4096 4096 zero"), &b.map_uuid)
                .is_err()
        );
        for name in ["wrong", "../disk1"] {
            assert!(i.validate(name).is_err());
        }
        let mut bad = example();
        bad.managed.by_id = "/dev/sda".into();
        assert!(bad.validate("disk1").is_err());
        Ok(())
    }
}
