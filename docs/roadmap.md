# 路线图

## 已完成（本次交付）

- [x] Rust 工作区 + 核心契约（`StorageProvider`、模型、错误、路径、哈希、凭据）
- [x] SQLite 索引：任务、文件状态、快照、断点会话
- [x] 备份引擎：扫描 → 差异 → 归档 → 上传 → 清单 → 清理
- [x] 版本化语义：内容哈希寻址的 `versions/`，快照清单只追加
- [x] 恢复：当前/历史版本自动解析 + BLAKE3 校验 + mtime 还原
- [x] 断点续传接口 + 引擎级中断重试
- [x] 5 个网盘适配器（WebDAV 完整；夸克/迅雷/联通/Google 已实现未联调）
- [x] CLI：init / provider / job / snapshot / daemon / doctor
- [x] Tauri 2 桌面端（React + TS，`tsc` + `vite build` 通过）
- [x] C ABI + JNI 桥（Python ctypes 端到端验证）
- [x] Android 工程骨架（Compose + WorkManager + 前台服务）
- [x] 38 项测试：路径/哈希/索引/扫描/差异/版本/恢复/断点/镜像
- [x] 架构、网盘适配、Android 构建文档

## P0 · 让它真正可用（下一步）

- [ ] **Google OAuth 图形登录**：桌面端 loopback + PKCE，Android 自定义 scheme；CLI `account login`
- [ ] **夸克 >5MiB 分片上传**（OSS multipart + CompleteMultipartUpload）
- [ ] **真实账号联调**四家适配器，把「未联调」逐个改成「已联调」
- [ ] 桌面端 `pnpm tauri build` 实测（安装 `libwebkit2gtk-4.1-dev`）
- [ ] Android `gradlew assembleDebug` 实测（SDK/NDK + cargo-ndk）
- [ ] 失败重试 UI：区分「网络抖动 / 需要重新登录 / 空间不足」，给出可操作按钮

## P1 · 可靠性

- [ ] 分片续传持久化完善：会话过期后的清理与重建
- [ ] 对账模式常态化：定期 `--verify-remote`，发现远端漂移自动修补
- [ ] 文件锁 / 进程单实例（避免两个进程同时写同一任务）
- [ ] 带宽限速（目前只有全局配置字段，尚未接入传输层）
- [ ] 清单压缩（zstd）+ 大目录增量清单（只存差量）
- [ ] 网盘侧「任务元数据」`job.json`：换机后可直接导入任务
- [ ] 只读保护：恢复时默认拒绝覆盖非空目录
- [ ] 结构化日志文件 + `mysync doctor --bundle` 导出诊断包

## P2 · 体验与扩展

- [ ] 托盘常驻、开机自启（Tauri autostart）
- [ ] 桌面端多任务队列与并发上限
- [ ] 客户端加密（零知识）：XChaCha20-Poly1305 + 可选文件名混淆
- [ ] 快照对比视图（哪些文件新增/修改/删除）
- [ ] 通知（桌面系统通知、Android 前台通知进度）
- [ ] 更多网盘：百度、阿里云盘、OneDrive、123、天翼
- [ ] 通用 WebDAV 之外的 S3 / SFTP 后端
- [ ] 增量文件列表缓存（远端目录树快照），减少列表请求

## 明确不做

- 双向同步 / 冲突合并：与「备份」语义冲突，误删风险高。
- 云端去重指针（硬链接）：绝大多数网盘不支持，收益不足以抵消复杂度。
- 依赖官方未公开接口的「秒传」：不稳定，且容易把用户置于违规风险。
