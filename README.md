# MySync · 多端网盘备份

把 Windows / Linux / Android 上的任意文件夹，按计划**版本化增量备份**到网盘。
一套 Rust 备份引擎，三个客户端外壳（Tauri 桌面端、Kotlin Android、CLI）。

> 当前状态：核心引擎与 CLI 已完成并测试；桌面 UI 可构建；四家网盘适配器已实现但**未联调**
> （没有真实账号）。详见 [路线图](docs/roadmap.md)。

## 下载（v0.1.0）

仓库：<https://github.com/hellomrli/my-sync>（private，需要登录对应账号）
发布页：<https://github.com/hellomrli/my-sync/releases/tag/v0.1.0>

| 平台 | 文件 |
|---|---|
| Windows | `MySync-0.1.0-windows-x64-setup.exe` |
| Linux | `MySync-0.1.0-linux-amd64.deb` |
| macOS (Apple Silicon) | `MySync-0.1.0-macos-arm64.dmg` |
| Android | `mysync-0.1.0-android-debug.apk` |
| CLI | `mysync-0.1.0-{linux-x64,windows-x64,macos-arm64}-cli.*` |

安装包均未签名：Windows 走 SmartScreen「仍要运行」，macOS 右键 → 打开，Android 需允许安装未知来源。

## 为什么是「版本化增量」而不是同步盘

| 行为 | 普通同步盘 | MySync |
|---|---|---|
| 本机删除文件 | 网盘也删 | 进 `.mysync/versions/`，可回溯 |
| 误改文件 | 覆盖，找不回 | 旧内容按内容哈希留存 |
| 网盘里看文件 | 只能看最新 | `current/` 是明文镜像，可直接浏览下载 |
| 恢复历史 | 依赖回收站，期限不定 | 任意快照，哈希校验后还原 |

## 网盘支持

| 网盘 | 认证 | 状态 | 说明 |
|---|---|---|---|
| **夸克** | Cookie | 实验性 | 上传走夸克 OSS 单分片；>5MiB 暂不支持 |
| **迅雷** | Refresh Token | 实验性 | 需抓包获取 client_id/secret；单次 PUT |
| **联通云盘** | Access/Refresh Token | 实验性 | dispatcher + AES-CBC；8MiB 分片 |
| **Google Drive** | OAuth2 | 官方 | 8MiB 可续传上传、服务端复制 |
| **WebDAV** | Basic / Bearer | 官方 | 坚果云 / Nextcloud / 自建；也是测试基准 |

> 夸克、迅雷、联通没有面向个人开发者的公开网盘 API，走的是网页端接口。
> 会随官方改版失效，**不要作为唯一备份**。失效时适配器会明确报错，不会静默漏传。

## 快速开始（CLI）

```bash
cargo build --release -p mysync-cli
alias mysync=./target/release/mysync

# 1. 初始化（数据库 + 凭据目录）
mysync init

# 2. 添加网盘（以 WebDAV 为例，最容易先跑通）
mysync provider add --kind webdav --label 坚果云 \
  --endpoint https://dav.jianguoyun.com/dav/ \
  --secret username=you@example.com --secret password=应用密码
mysync provider test <账户ID>

# 3. 建任务：本地 ~/Documents → 网盘 /backups/laptop
mysync job add --name 文档 --provider <账户ID> \
  --local ~/Documents --remote /backups/laptop \
  --schedule daily:03:30 --exclude node_modules --exclude .git

# 4. 先干跑看计划，再正式备份
mysync job run <任务ID> --dry-run
mysync job run <任务ID>

# 5. 看快照、恢复
mysync snapshot list <任务ID>
mysync job restore <任务ID> --snapshot latest --to /tmp/restore
```

常驻调度：`mysync daemon`（Ctrl-C 退出）。

## 桌面端

```bash
cd apps/desktop
pnpm install
pnpm build            # 已验证：tsc + vite 构建通过
pnpm tauri dev        # 需要 libwebkit2gtk-4.1-dev（本机未安装，故未实跑）
```

界面包含：任务卡片与实时进度、新建任务向导（本地目录 + 网盘目录浏览）、
网盘账户与连通性测试、快照列表与恢复弹窗、设置与已知限制。

## 网盘上的目录结构

```
<任务根目录>/
├── current/                      # 最新镜像，明文，可直接在网盘 App 浏览
│   └── 与本地相同的目录树
└── .mysync/
    ├── snapshots/<快照ID>.json   # 每次备份的完整清单（不可变）
    └── versions/<BLAKE3>/<路径>  # 被覆盖或删除的旧内容，按内容哈希寻址
```

- **旧版本用内容哈希命名**：恢复任意快照时，只要该文件之后被改过/删过，
  就去 `versions/<清单里的哈希>/<路径>` 取；否则 `current/` 就是原内容。
  这样清单永远不需要回写，历史不可变。
- 同一内容只存一份（不同路径/不同快照共享同一哈希目录）。

## 仓库结构

```
crates/
├── mysync-core/       领域模型、网盘 trait、路径/哈希/凭据
├── mysync-index/      SQLite：任务、索引、快照、断点
├── mysync-providers/  5 个适配器 + 重试/HTTP 公共层
├── mysync-engine/     扫描 → 计划 → 上传 → 清单 → 清理 → 恢复
├── mysync-cli/        mysync 命令行
└── mysync-ffi/        C ABI + JNI（Android 共用核心）
apps/
├── desktop/           Tauri 2 + React + TS
└── android/           Kotlin + Compose + WorkManager
docs/                  架构、网盘适配、路线图
```

## 测试

```bash
cargo test --workspace      # 38 项：路径/哈希/索引/扫描/差异/版本/恢复/断点/镜像模式
cd apps/desktop && pnpm build
python3 tools/ffi_smoke.py  # FFI 端到端（需先 cargo build -p mysync-ffi）
```

引擎的关键语义全部用**内存网盘**做端到端验证，不依赖任何网盘凭据：
首次备份 → 改文件只传改动 → 旧版本按哈希归档 → 本地删除后仍可恢复 →
空目录也恢复 → 镜像模式真删 → 中断重试 → 干跑不落盘。

## 安全

- 凭据存 `secrets.json`，权限 0600；桌面端后续切换到系统钥匙串，Android 用 Keystore。
- 不做任何遥测；日志只落本地。
- 非官方接口的 Cookie/Token 等同于账号登录态，泄露即失守，请勿共享数据目录。

## 已知限制

1. 夸克 >5MiB 文件、三家非官方接口的大文件分片续传尚未完成（会明确报 Unsupported）。
2. Google Drive 图形化 OAuth 登录未接入，目前需手动粘贴 token。
3. Android 未编译验证：缺 Gradle wrapper / SDK；目录权限需 `MANAGE_EXTERNAL_STORAGE`。
4. 清单是未压缩 JSON，10 万文件级目录会偏大。
5. 非官方接口随时可能失效，属于设计内风险，不是 bug。
