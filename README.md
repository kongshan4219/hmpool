# hmpool

**v1.0.0 · Rust · Linux FUSE · Host-managed SMR**

hmpool 把一块主机管理型叠瓦硬盘（HM-SMR）挂载为一个普通目录。应用可以创建文件、改名、追加数据，也可以从文件中间覆盖几段内容。hmpool 负责把这些修改转换为硬盘分区（Zone）内的顺序追加。

适合以照片、视频和归档文件为主，写入后经常读取、较少修改的场景。每块盘有独立的挂载点和元数据目录。多块盘可以共用一份配置，各自挂载和回收空间。

## 写入和读取

1. **写入**　挂载时，hmpool 先把变化的字节和文件元数据一起持久化到元数据目录。建议把该目录放在 SSD 上。默认每个实例允许 **64 MiB** 待刷数据，所有文件共享这个额度。
2. **刷盘**　后台线程把待刷数据顺序追加到 HM-SMR，尽量连续写入同一个文件。数据同步成功后再更新文件到盘上位置的映射。
3. **读取**　读取时合并待刷内容与盘上的有效区间，返回文件的最新内容。覆盖一段数据无需重写整个文件。
4. **回收**　删除或覆盖文件会使旧区间失效。空间回收时，hmpool 搬迁仍在使用的数据，更新映射，等旧读者退出后再重置源 Zone。

> **请同时保护硬盘和元数据目录。** 元数据目录保存文件索引和可能尚未写入机械盘的数据。即使待刷量为零，仍需保留配套元数据才能打开实例。重要数据请另存独立备份。

## 从源码构建

需要 Rust 1.89 或更高版本及 Cargo。在仓库根目录执行以下命令。

```sh
cargo build --release --locked --bin hmpool
./target/release/hmpool --version
./target/release/hmpool --help
```

Linux 支持真实 zoned 块设备和 FUSE 挂载。挂载需要可访问的 `/dev/fuse` 和 `fusermount3`。Windows 可以使用文件模拟盘和离线命令，可执行文件为 `target\release\hmpool.exe`。

## 用文件模拟盘完成一次读写

下面的 Bash 示例只在新建的临时目录里生成普通文件，无需真实 HM-SMR 设备或管理员权限。请在同一终端执行。配置中 `device` 保存模拟盘，`metadata` 保存文件索引和待刷内容，`mount` 留给后续 FUSE 挂载。

```bash
hp="$PWD/target/release/hmpool"
demo=$(mktemp -d) || exit 1
mkdir "$demo/mnt"
cat > "$demo/pool.toml" <<EOF
config_version = 1

[[disks]]
name = "demo"
device = "$demo/zones"
metadata = "$demo/meta"
mount = "$demo/mnt"
EOF

"$hp" init --config "$demo/pool.toml" --zones 8 --zone-mib 2
printf 'hello hmpool\n' > "$demo/input.txt"
"$hp" write --config "$demo/pool.toml" hello.txt "$demo/input.txt"
"$hp" flush --config "$demo/pool.toml"
"$hp" read --config "$demo/pool.toml" hello.txt --output "$demo/output.txt"
cmp "$demo/input.txt" "$demo/output.txt" && echo "读回一致"
"$hp" inspect --config "$demo/pool.toml" --verify-on-disk
```

预期看到“读回一致”和 `hello.txt` 的 `on_disk_sha256`。示例分配 8 个 2 MiB 的 Zone，其中 1 个用于实例身份，另留 1 个作为回收工作区，文件可用容量为 12 MiB。

### 在 Linux 上挂载

继续使用上面的模拟盘。下列命令先打印第二个终端所需的变量，再以前台方式挂载，默认仅挂载用户可访问。

```bash
printf 'hp=%q\ndemo=%q\n' "$hp" "$demo"
"$hp" mount --config "$demo/pool.toml" --cache-limit-bytes 67108864
```

在同一用户的另一个 Bash 终端粘贴刚才打印的两行变量赋值。确认挂载后读取文件，关闭所有使用该目录的程序，再执行受控卸载。

```bash
mountpoint -q "$demo/mnt" && cat "$demo/mnt/hello.txt"
"$hp" unmount "$demo/mnt" --config "$demo/pool.toml" --timeout 30 &&
  "$hp" inspect --config "$demo/pool.toml" --verify-on-disk
```

## 真实设备与数据安全

- **初始化前先确认设备身份和备份。** `init` 会写入设备，只适用于专用空白设备。已有实例使用 `mount` 打开。上例的 `--zones` 和 `--zone-mib` 仅供文件模拟盘使用。
- **先检查布局。** Linux 下可用 `hmpool report <设备路径>` 只读查看 Zone。Format v1 要求逻辑 Zone 0 之后的数据区均为顺序写入区，可写容量一致且按 4 KiB 对齐。开头有多个常规区的整盘可能无法直接使用。
- **区分缓存和落盘。** `fsync` 确认已持久化的状态，数据此时可能仍在 SSD 上。`--cache-limit-bytes` 限制本次挂载的待刷量，元数据库还需要额外空间。
- **移动磁盘前受控卸载。** 只有 `hmpool unmount` 返回 0 才能确认数据已排空、挂载已解除且后端已关闭。系统 `umount` 不能代替这一步。卸载失败或超时时请保留原盘和原元数据，排查占用与日志，切勿重新初始化或用旧元数据覆盖。
- **离线核对。** 成功卸载后，可以用 `inspect --verify-on-disk` 从数据盘读取文件并计算 SHA-256。迁移时请保留本次卸载后的完整元数据目录，包括其中的隐藏文件。
