# 架构

## 分层

```
┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│ Tauri 桌面端 │  │ Android(UI)  │  │  mysync CLI  │
└──────┬───────┘  └──────┬───────┘  └──────┬───────┘
       │ Tauri command   │ JNI              │ 直接调用
       └─────────────────┴──────────────────┘
                         │
                 ┌───────▼────────┐
                 │ mysync-engine  │  扫描/计划/上传/清单/恢复/清理
                 └───┬────────┬───┘
          ┌──────────▼──┐  ┌──▼─────────────┐
          │ mysync-index│  │ mysync-providers│
          │  SQLite     │  │ 5 个网盘适配器   │
          └─────────────┘  └──┬──────────────┘
                    ┌─────────▼────────┐
                    │ mysync-core      │
                    │ trait/模型/哈希/路径│
                    └──────────────────┘
```

`mysync-engine` **不依赖** `mysync-providers`：它接收一个
`ProviderFactory`（`Fn(&ProviderAccount) -> Arc<dyn StorageProvider>`）。
因此测试可以注入内存网盘，Android/桌面可以各自控制构造时机。

## 数据模型

| 表 | 作用 | 关键点 |
|---|---|---|
| `accounts` | 网盘账户 | 敏感信息不在这里，在 `secrets.json` |
| `jobs` | 备份任务 | 本地根、远端根、过滤、计划、策略 |
| `entries` | 文件索引 | `(job_id, path)` 唯一，记录**上次成功上传**的大小/mtime/哈希 |
| `snapshots` | 快照 | 清单 JSON 同时存库里与网盘 |
| `upload_sessions` | 断点 | 分片上传的 upload_id / offset |

`entries` 是「远端真实状态」的本地投影：只有上传并校验成功才写入。
扫描结果是「本地现状」，两者的差就是本次计划。

## 一次备份的执行顺序

1. **准备**：确保 `<root>/current`、`.mysync/snapshots`、`.mysync/versions` 存在。
2. **扫描**：`walkdir` 遍历，按隐藏文件 / gitignore 风格排除 / 大小上限过滤。
3. **计划**：
   - 索引里没有 → 新增
   - 大小 + mtime 都没变 → 跳过（不读盘）
   - 变了 → 算 BLAKE3；哈希相同 → 只更新 mtime；不同 → 覆盖
   - 索引有、本地没有 → 归档（默认）或删除（镜像模式）
4. **传输**：并发上传；每个文件先归档旧内容，再传新内容；每成功一个立即落库。
5. **清单**：用「索引当前状态」生成 JSON，本地留一份 + 上传到网盘。
6. **清理**：保留最近 N 份快照；删除不再被任何保留快照引用的 `versions/<hash>`。

任一步失败：快照标记为 `failed`，已成功的文件仍然有效；下次运行接着补。
进程被杀：`running` 快照在下次启动时被标记为中断，未完成的分片从 `upload_sessions` 续传。

## 为什么旧版本按内容哈希寻址

朴素做法是把旧文件移到 `versions/<快照ID>/<路径>`，但清单是不可变历史：
一旦 `current/a.txt` 被覆盖，旧清单里的 `current/a.txt` 就指向了新内容，历史被破坏。

按内容哈希存放后：

- 旧清单里记录的是 `blake3 = H`，恢复时先探测 `versions/H/<path>` 是否存在；
- 存在 → 说明该文件之后被改过/删过，取历史版本；
- 不存在 → `current/<path>` 仍是当时的内容；
- 下载后校验哈希，不一致就报错，绝不「恢复出一个看起来像的文件」。

由此清单永远只追加，不需要回写历史，也不会因为覆盖而丢失可恢复性。

## 崩溃安全

| 崩溃点 | 后果 | 下次运行 |
|---|---|---|
| 归档后、上传前 | `current/p` 缺失，旧内容在 versions | 重新上传；旧快照仍可恢复 |
| 上传中 | 分片会话落库 | 从 offset 续传 |
| 上传后、索引落库前 | 远端有新文件，索引还是旧的 | 重新上传（幂等） |
| 清单上传前 | 快照无清单 | 标记 failed；下次生成新快照 |
| 清理中 | 可能多删快照清单 | 不影响 `current/` 的数据完整性 |

不变量：**任何时刻 `current/` 中的每个文件都能对应到索引中的一条记录**（除崩溃窗口），
而 `versions/` 只增不减（清理策略除外）。

## 并发

- 上传并发由 `policy.parallel` 控制（1–16），默认 3。
- 每个文件的「归档 → 上传 → 落库」是独立流水线，互不共享可变状态。
- 目录创建必须幂等：WebDAV 的 `MKCOL` 405、Google 的同名冲突都按「已存在」处理。
- SQLite 单连接 + Mutex，WAL 模式；写入是短事务，不跨 await 持锁。

## 恢复解析

```
目标快照 T 中的文件 p，内容哈希 H：
  最新快照里 p 的哈希 == H ?
    是 → GET current/p        （之后没改过）
    否 → GET versions/H/p     （之后改过或删过）
  下载后 BLAKE3 == H ? 否则报错
```

只对「之后变过的文件」做一次 `stat`，不会为每个文件都探测历史版本。

## 新增一个网盘

1. 在 `ProviderKind` 加变体（`as_str` / `parse` / `display_name` / `maturity` / `auth_kind`）。
2. 在 `mysync-providers` 加一个文件，实现 `StorageProvider`：
   - 路径型 facade 覆盖 ID 型 API（内部维护 path→id 缓存）；
   - `create_dir` / `delete` 必须幂等；
   - `upload` 负责重试，可续传的协议在 `Interrupted` 里带 `ResumeState`；
   - 不支持的操作用 `Unsupported`，不要假装成功。
3. 在 `lib.rs` 的 `build()` 注册，并在 `credential_fields` / `extra_fields` 里描述登录字段。
4. 在 `docs/providers.md` 记录接口事实与联调状态。

## 关键不变量（改代码前必读）

1. `current/<path>` 永远是「某个快照的内容」，不是「本地最新内容」的保证；索引才是。
2. 清单只追加；`versions` 的目录名 = 内容哈希，不得随意改命名规则。
3. `create_dir` / `delete` 幂等，因为崩溃恢复会重放。
4. 上传成功但校验失败时**不得**写索引，否则下次会误判为已完成。
5. 恢复路径必须过 `safe_relative`，防止 `../` 逃逸。
