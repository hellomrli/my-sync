# MySync · 多网盘、多终端同步与备份

一套 Rust 核心，CLI、Tauri 桌面端和 Android 共用同一个 runtime。
支持版本化备份、单向复制、单向镜像、双向同步，以及网盘到网盘的传输。

**不需要先部署服务器。** 每个终端可以独立执行本地任务；可选的工作台只负责设备、授权任务、命令和状态，不中转文件，也不保管网盘凭据。

> 当前为开发版本。内存提供方、本地 HTTP WebDAV、FFI、前端及平台构建有自动化验收；
> 真实网盘账号、Android 真机后台与各平台安装包仍需实测。具体证据和边界见 [验收记录](docs/acceptance.md)。
> 新测试版：[`v0.2.0-beta.2`](https://github.com/hellomrli/my-sync/releases/tag/v0.2.0-beta.2)，修复 WebDAV 目录读取异常可能导致的误删，并加强中断恢复时的归档校验。
> 原 `v0.1.0` 不包含这些更新；升级前请备份完整数据目录并停止旧执行进程。

## 先选对模式

| 入口 | 用途 | 删除与冲突 |
|---|---|---|
| `job` 版本化备份 | 本地目录 → 网盘历史仓库 | 覆盖前归档；默认删除也归档；可按快照恢复 |
| `sync --mode copy` | 左端 → 右端复制 | 覆盖前归档；不传播左端删除 |
| `sync --mode mirror` | 左端 → 右端镜像 | 传播文件删除，但先归档；不递归删除空目录 |
| `sync --mode bidirectional` | 两端协作 | 三方比较共同基线；冲突保留两份；并发编辑优先于删除 |

两个同步端点可以是本地目录、不同网盘，或同一网盘的不同目录。
网盘到网盘的内容经过**执行终端的临时区**，不是由工作台转发，也不是所有网盘都支持服务端直接复制。

双向同步不能代替独立备份。新建关系时先预览，确认方向、删除计划和空间占用。

## 快速体验：不用网盘

需要当前 Rust stable；锁定依赖要求核心至少 Rust 1.88、桌面端至少 1.90。

```bash
cargo build --release --locked -p mysync-cli
alias mysync=./target/release/mysync

mkdir -p ~/MySyncTest/left ~/MySyncTest/right
printf 'hello\n' > ~/MySyncTest/left/hello.txt
mysync init
mysync sync add --name 本地测试 \
  --left "local:$HOME/MySyncTest/left" \
  --right "local:$HOME/MySyncTest/right" --mode bidirectional
mysync sync list
mysync sync run <同步ID> --dry-run
mysync sync run <同步ID>
```

`--data-dir` 或 `MYSYNC_HOME` 可以选择运行数据目录。不要让数据目录位于任务源目录内，也不要把同一数据目录复制到两台同时运行的设备。

## 添加网盘与备份

```bash
mysync provider schema webdav
mysync provider add --kind webdav --label 我的WebDAV \
  --endpoint https://dav.example.com/dav/ \
  --secret username=USER --secret password=APP_PASSWORD
mysync provider test <账户ID>

mysync job add --name 文档 --provider <账户ID> \
  --local ~/Documents --remote /backups/laptop \
  --schedule daily:03:30 --exclude node_modules --exclude .git
mysync job run <备份ID> --dry-run
mysync job run <备份ID>
mysync snapshot list <备份ID>
mysync job restore <备份ID> --snapshot latest --to /tmp/mysync-restore
```

- 新备份会在所选目录下分配 `mysync-<仓库ID>` 子目录；使用命令输出的实际路径，不要把父目录当作仓库。
- `--secret` 的值可能进入 shell 历史和进程参数；日常使用优先在本机客户端表单填写，妥善保护凭据。
- 常驻执行本地计划：`mysync daemon`。关闭 CLI/桌面后不会凭空继续运行，需要保留执行进程或配置系统服务。

## 多终端同步

```bash
# 网盘源/目标目录必须已存在，避免把不可用目录误判为空目录
mysync provider mkdir <账户ID> /shared-docs
mysync sync add --name 共享文档 \
  --left "local:$HOME/Documents" \
  --right cloud:<账户ID>:/shared-docs \
  --mode bidirectional --schedule 30m
mysync sync run <同步ID> --dry-run
mysync sync run <同步ID>
mysync sync status <同步ID>
```

第一台终端生成数据集 ID。第二台终端**新建自己的同步关系**，使用相同的网盘目录和 `--dataset <数据集ID>`。
每个关系只有一个执行设备和一份共同基线；不要复制关系 ID 或数据库来制造第二个执行者。
两台终端可以先后同步；不会因为某台离线就自动把它的写入权转给别的设备。

WebDAV 的同步依赖服务器正确实现条件创建和不覆盖 MOVE。其它接口默认拒绝缺少原子操作的同步，只有明确传入 `--exclusive-access` 才放行：这表示**由你保证运行期间没有其它终端或网盘客户端写入**，不是软件提供了分布式锁。

详细语义、断电锁恢复、冲突目录与重规划见 [同步与恢复](docs/sync.md)。

## 可选工作台

```bash
# 独立数据目录，不与执行终端共用
mysync --data-dir ~/.local/share/mysync-hub hub serve
# 浏览器打开 http://127.0.0.1:8787
# 管理员令牌只写入该目录的 hub-admin.token，不打印到日志

# 在执行终端查看设备 ID，然后在工作台登记
mysync doctor
# 把工作台生成的设备令牌安全写入本机文件，再授权具体任务
mysync agent configure --url https://sync.example.com \
  --token-file /secure/device.token --allow <本地任务ID>
mysync agent run
```

工作台可从桌面或手机浏览器访问，支持登记/撤销设备、设备令牌轮换/重新配对、任务预览/执行/取消和结果查看。
设备主动轮询，不需要给终端开放入站端口。远程部署必须使用 HTTPS；示例和协议见 [工作台部署](docs/hub.md)。

令牌丢失或需要更换时，先停止终端 agent，再在工作台轮换令牌（已撤销的节点选择重新配对），
用新令牌保存本地授权并重启。设备 ID 和历史保留，旧令牌立即失效，旧命令不会自动重放；
已经开始或离线执行的传输仍需在终端确认，轮换令牌不等于远程停止文件操作。

## 平台与网盘

| 平台 | 当前入口 |
|---|---|
| Linux / Windows / macOS | CLI；Tauri 桌面端：账户、备份/同步、恢复、仓库导入、工作台配对 |
| Android | Compose + JNI；共享调度器、前台 WorkManager、账户/任务/恢复/配对 |
| 任意现代浏览器 | 工作台控制面；浏览器本身不是本地文件同步执行器 |

| 网盘 | 接口 | 限制 |
|---|---|---|
| WebDAV | 标准协议 | 已有真实本地 HTTP 验收；商业服务的条件写兼容性仍需验证 |
| Google Drive | 官方 OAuth2 | 续传已接入；图形化 OAuth 登录尚未实现；同步需独占访问 |
| 夸克 | 非官方 Cookie | 实验性；>5 MiB 上传明确拒绝；同步需独占访问 |
| 迅雷 | 非官方 Token | 实验性；中断后整文件重传；同步需独占访问 |
| 联通云盘 | 非官方 Token | 实验性；分片检查点已接入；同步需独占访问 |

所有真实账号联调均未在本次任务中执行。非官方接口可能随时变更，不能作为唯一备份。见 [适配器说明](docs/providers.md)。

## 构建与验收

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --locked -p mysync-cli -p mysync-ffi
python3 tools/webdav_smoke.py
python3 tools/ffi_smoke.py

pnpm --dir apps/desktop install --frozen-lockfile
pnpm --dir apps/desktop build
# Linux Tauri 需要 WebKitGTK 4.1/GTK 开发库
cargo check --locked --manifest-path apps/desktop/src-tauri/Cargo.toml
```

Android 的 SDK/NDK、带校验和的 Gradle wrapper 和 APK 构建步骤见 [Android 文档](apps/android/README.md)。
浏览器验收、平台证据和 CI 门禁见 [验收记录](docs/acceptance.md)。

## 安全与迁移

- 先备份旧数据目录，再升级；SQLite 会迁移到 schema 4，并拒绝用旧运行时打开更新版本的 schema。
- 旧仓库保留现有路径。换机可以发现/导入仓库，但导入默认只读，不自动接管写入。
- 凭据保存在本机私有文件中，**不是加密保险箱**；尚未接入系统钥匙串/Android Keystore。
- 端点内容、清单、冲突副本和历史均为明文；没有端到端加密。
- 同步目前全量扫描并计算内容哈希，会下载远端文件，需预留流量和本机临时空间。
- 同步历史与删除标记不做按年龄自动 GC；备份 GC 遇到缺失、损坏或未知清单时停止。
- Android 使用文件系统路径和“所有文件访问”，尚无 SAF `content://` 适配，不宣称可直接上架 Play Store。

更多见 [架构](docs/architecture.md)、[迁移](docs/migration.md)、[安全边界](docs/security.md)、[后续路线图](docs/roadmap.md)。
