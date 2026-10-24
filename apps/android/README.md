# Android 端（Kotlin + Compose + WorkManager）

## 结构

```
app/src/main/java/app/mysync/
├── MainActivity.kt          入口，申请「所有文件访问」，启动周期任务
├── MySyncApp.kt             Application、通知渠道
├── core/Native.kt           JNI 声明（对应 crates/mysync-ffi 的导出符号）
├── core/CoreApi.kt          JSON 封装：账户/任务/运行/快照/事件轮询
├── ui/App.kt                Compose 界面（任务 / 网盘 / 设置）
└── work/
    ├── BackupWorker.kt      WorkManager 周期唤醒（最小 15 分钟）
    ├── BackupService.kt     传输期间的前台服务
    └── BootReceiver.kt      开机恢复周期任务
```

## 构建

本仓库当前环境没有 Android SDK / NDK，所以这部分**未编译验证**，只保证结构与契约一致。

```bash
# 1. 工具链
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android
cargo install cargo-ndk

# 2. 编 Rust 核心为各 ABI 的 .so
cargo ndk -t arm64-v8a -t armeabi-v7a -t x86_64 \
  -o apps/android/app/src/main/jniLibs \
  build --release -p mysync-ffi

# 3. 编 APK（需要 Android SDK 35 + JDK 17）
cd apps/android
gradle wrapper          # 首次生成 wrapper，或直接用 Android Studio 打开
./gradlew assembleDebug
```

## 已验证 / 未验证

- ✅ JNI 符号与 Rust 侧一致（`Java_app_mysync_core_Native_call` / `_version`），Rust 库在本机编译通过
- ✅ 同一套 JSON 协议已用 Python ctypes 端到端验证（init → 账户 → 任务 → 运行 → 事件）
- ❌ Gradle 构建、真机运行、SAF 目录选择、Doze 行为均未验证

## 两个必须知道的平台约束

1. **目录权限**：Rust 核心以文件系统路径工作。Android 10+ 的分区存储下，遍历任意目录需要
   `MANAGE_EXTERNAL_STORAGE`（所有文件访问）。这是备份类工具的常见做法，但上架 Google Play
   需要说明用途，且可能被拒。
   替代方案：用 SAF `content://` 树 + 核心增加「URI 源」实现（流式读），代价是每读一个文件
   都要走 ContentResolver，性能与实现复杂度都会上升。当前选择前者，后续按分发渠道切换。
2. **定时精度**：WorkManager 最小周期 15 分钟，Doze 下会推迟。任务的真实计划（每小时 / 每天
   03:30）由 Rust 侧 `next_due` 判断，Worker 只负责定期唤醒。要求更准时需改用
   `AlarmManager.setExactAndAllowWhileIdle`，并申请精确闹钟权限。

## 下一步

- [ ] Gradle wrapper 与 CI（`assembleDebug` 进流水线）
- [ ] 账户登录向导（夸克 Cookie / 迅雷 Token / 联通 Token / Google OAuth）
- [ ] SAF 目录选择 + URI 源适配（面向 Play Store）
- [ ] 仅 Wi-Fi / 仅充电 / 电量阈值
- [ ] 前台服务进度通知（从 `poll_events` 更新）
