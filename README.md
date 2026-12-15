# hmpool

**v1.1.0 · Rust · Linux FUSE · Host-managed SMR**

hmpool 把一块主机管理型叠瓦硬盘（HM-SMR）挂载为一个普通目录。应用可以创建文件、改名、追加数据，也可以从文件中间覆盖几段内容。hmpool 负责把这些修改转换为硬盘分区（Zone）内的顺序追加。

适合以照片、视频和归档文件为主，写入后经常读取、较少修改的场景。每块盘有独立的挂载点和元数据目录。多块盘可以共用一份配置，各自挂载和回收空间。

## v1.1.0 更新说明

- **文件数据校验和**　新建实例默认使用元数据 v2。每段文件映射按 4 KiB 计算 CRC32C，覆盖 SSD 待刷内容和已写入数据盘的内容。读取时发现校验不符会返回 I/O 错误。
- **在线巡检**　Linux 上可用 `hmpool scrub` 限速检查已挂载实例，扫描期间文件仍可读写。巡检绕过 hmpool 预读缓存，报告损坏位置。单副本无法自动修复损坏。
- **顺序读取**　合并同一 Zone 内相邻的文件映射，按并发情况分配 1–16 MiB 的预读窗口，每台设备共享 32 MiB 预算。设备独占期间，正常读取已发布数据可复用核验过的写指针。已核验的缓存命中可在其他线程读盘时返回。
- **并发追加**　不同文件的对齐大块追加可以共用一次持久化提交，组内请求等到提交成功才收到成功回复。默认待刷上限仍为 64 MiB，后台每批最多 4 MiB。

**已有实例可以继续用 v1。** 升级程序不会自动改写元数据。要在旧实例上启用校验和，请先阅读下方的[旧实例迁移说明](#旧实例迁移)。迁移成功后，旧程序将无法打开该实例。

## 写入和读取

1. **写入**　挂载时，hmpool 先把变化的字节和文件元数据一起持久化到元数据目录。建议把该目录放在 SSD 上。默认每个实例允许 **64 MiB** 待刷数据，所有文件共享这个额度。
2. **刷盘**　后台线程把待刷数据顺序追加到 HM-SMR，尽量连续写入同一个文件。数据同步成功后再更新文件到盘上位置的映射。
3. **读取**　读取时合并待刷内容与盘上的有效区间，返回文件的最新内容。覆盖一段数据无需重写整个文件。
4. **回收**　删除或覆盖文件会使旧区间失效。空间回收时，hmpool 搬迁仍在使用的数据，更新映射，等旧读者退出后再重置源 Zone。

> **请同时保护硬盘和元数据目录。** 元数据目录保存文件索引和可能尚未写入机械盘的数据。即使待刷量为零，仍需保留配套元数据才能打开实例。重要数据请另存独立备份。

## 获取程序

### Linux x86-64 预编译包

从本仓库的 **Releases** 下载 `hmpool-v1.1.0-x86_64-unknown-linux-musl.tar.gz` 和 `SHA256SUMS`，放入同一个空目录。在该目录中核对下载文件并解压。

```bash
sha256sum -c SHA256SUMS &&
  tar -xzf hmpool-v1.1.0-x86_64-unknown-linux-musl.tar.gz &&
  hp="$PWD/hmpool" &&
  "$hp" --version
```

版本应为 `hmpool 1.1.0`。校验通过后，可直接在同一个终端运行下方的模拟盘示例。

### 从源码构建

需要 Rust 1.89 或更高版本及 Cargo。在仓库根目录执行以下命令。

```sh
cargo build --release --locked --bin hmpool
hp="$PWD/target/release/hmpool"
"$hp" --version
"$hp" --help
```

Linux 支持真实 zoned 块设备和 FUSE 挂载。挂载需要可访问的 `/dev/fuse` 和 `fusermount3`。Windows 可以使用文件模拟盘和离线命令，可执行文件为 `target\release\hmpool.exe`。

## 用文件模拟盘完成一次读写

下面的 Bash 示例只在新建的临时目录里生成普通文件，无需真实 HM-SMR 设备或管理员权限。请在同一终端执行。配置中 `device` 保存模拟盘，`metadata` 保存文件索引和待刷内容，`mount` 留给后续 FUSE 挂载。

```bash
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

预期看到“读回一致”、`metadata_version=2 checksums=crc32c` 和 `hello.txt` 的 `on_disk_sha256`。示例分配 8 个 2 MiB 的 Zone，其中 1 个用于实例身份，另留 1 个作为回收工作区，文件可用容量为 12 MiB。

### 在 Linux 上挂载

继续使用上面的模拟盘。下列命令先打印第二个终端所需的变量，再以前台方式挂载，默认仅挂载用户可访问。

```bash
printf 'hp=%q\ndemo=%q\n' "$hp" "$demo"
"$hp" mount --config "$demo/pool.toml" --cache-limit-bytes 67108864
```

在同一用户的另一个 Bash 终端粘贴刚才打印的两行变量赋值。确认挂载后读取文件并启动巡检。

```bash
mountpoint -q "$demo/mnt" &&
  cat "$demo/mnt/hello.txt" &&
  "$hp" scrub "$demo/mnt" --rate-mib 32
```

关闭使用该目录的程序，离开挂载目录，再执行受控卸载和离线核对。

```bash
"$hp" unmount "$demo/mnt" --config "$demo/pool.toml" --timeout 30 &&
  "$hp" inspect --config "$demo/pool.toml" --verify-on-disk
```

## 在线巡检

以挂载用户运行 `hmpool scrub <挂载点> --rate-mib 32`。默认限速 32 MiB/s，允许 1–1024 MiB/s。同一实例同时只能运行一个巡检任务。巡检按有效文件映射逐段检查，跳过文件空洞和未发布区域。

| 输出 | 如何判断 |
| --- | --- |
| `PROGRESS` | 进度写到标准错误，短任务可能直接结束。 |
| `DONE` | 退出码为 0 表示本次扫描完成。核对实例 UUID、映射数 `extents`、检查字节数 `bytes` 及其中的待刷字节数 `staged_bytes`。 |
| `damaged` | 校验失败的映射数。发现损坏会以非零状态退出并报告首个错误。请保留原盘及配套元数据，从可信备份核对受影响文件。 |
| `changed=true` | 扫描期间有事务变化，结果来自多个时点。需要确认同一静态状态时，等写入和后台刷盘结束再运行一次。 |

若控制会话中断或巡检被取消，本轮检查不完整。巡检无法代替独立备份。

## Linux 安装与升级

托管实例需要 systemd、udev、FUSE 3、Device Mapper 和 util-linux。先在终端运行 `sudo ./hmpool install --preview` 只读预检。实际安装使用 `sudo ./hmpool install`。有数据的原实例要选择接管，并指定最新的配套元数据。**强制初始化会清空整块硬盘。**

以下以托管实例 `disk1` 为例。升级前关闭占用挂载点的文件和终端，使用新下载或编译的程序执行升级。

| 操作 | 命令 |
| --- | --- |
| 查看实例 | `sudo hmpool manage list` |
| 受控停止或启动 | `sudo hmpool manage stop disk1` 或 `sudo hmpool manage start disk1` |
| 升级所有托管实例 | `sudo ./hmpool manage upgrade`。确认后会短暂停止运行中的实例，替换程序并恢复原先运行的实例。 |

### 旧实例迁移

盘端格式仍为 v1。请看 `inspect` 输出中的 `metadata_version` 判断校验功能是否可用。元数据 v1 没有历史校验和，巡检会拒绝运行。

1. **先核对独立备份和当前文件内容。** 建立基线会信任本次读到的数据，无法发现迁移前已有的静默损坏。请为读取全部有效数据预留停机时间，为校验表、索引和一次完整事务预留 SSD 空间。迁移中断后无法断点续建。
2. 停止业务，按原方式受控卸载。确认设备和元数据目录空闲。用新版程序和原配置执行 `hmpool inspect --config disk.toml`，确认实例 UUID、设备、元数据版本和待刷状态。若有未完成的 GC 恢复，先按原格式完成恢复。
3. 仅当明确接受当前内容作为基线时，才执行下列命令。示例使用单盘配置，请替换配置路径及 UUID。**迁移后必须使用支持元数据 v2 的程序。**

   ```sh
   hmpool enable-checksums --config disk.toml --trust-current-data '<已核对的实例 UUID>'
   hmpool inspect --config disk.toml
   ```

4. 确认命令成功且显示 `metadata_version=2 checksums=crc32c` 后，按原方式挂载并执行一次在线巡检。若提交或关闭报错，请保持离线并重新检查，切勿重新初始化、重复建立基线或用旧元数据覆盖现库。

## 真实设备与数据安全

- **初始化前先确认设备身份和备份。** `init` 会写入设备，只适用于专用空白设备。已有实例使用 `mount` 打开。上例的 `--zones` 和 `--zone-mib` 仅供文件模拟盘使用。
- **先检查布局。** Linux 下可用 `hmpool report <设备路径>` 只读查看 Zone。Format v1 要求逻辑 Zone 0 之后的数据区均为顺序写入区，可写容量一致且按 4 KiB 对齐。开头有多个常规区的整盘可能无法直接使用。
- **区分缓存和落盘。** `fsync` 确认已持久化的状态，数据此时可能仍在 SSD 上。`--cache-limit-bytes` 限制本次挂载的待刷量，元数据库还需要额外空间。
- **移动磁盘前受控卸载。** 只有 `hmpool unmount` 返回 0 才能确认数据已排空、挂载已解除且后端已关闭。系统 `umount` 不能代替这一步。卸载失败或超时时请保留原盘和原元数据，排查占用与日志，切勿重新初始化或用旧元数据覆盖。
- **离线核对。** 成功卸载后，可以用 `inspect --verify-on-disk` 从数据盘读取文件并计算 SHA-256。迁移时请保留本次卸载后的完整元数据目录，包括其中的隐藏文件。
