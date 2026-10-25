# Android（Kotlin + Compose + 共享 Rust runtime）

Android 不是另一套同步引擎。`CoreApi` 通过 JNI 调用 `mysync-ffi`，和 CLI/Tauri
复用账户、任务、运行记录、调度、重试、取消、备份、同步及工作台协议。

## 当前界面与执行方式

- 账户：同一份 provider schema 生成凭据表单。
- 备份：创建任务、快照历史、排队恢复、导入远端只读仓库。
- 同步：本地/云端端点、模式、数据集 ID、预览/执行/取消。
- 工作台：查看本机设备 ID，配置 HTTPS URL、设备令牌及任务 allowlist。
- 状态：轮询持久化运行结果；失败、取消与部分失败不会变成成功提示。

手动备份/同步/恢复进入唯一的 OneTimeWorkRequest；周期唤醒用同一个 `BackupWorker`。
Worker 先进入前台，再调用 Rust。通知由 WorkManager 的 `SystemForegroundService`
承载，不保留另一套独立的 BackupService。取消使用持久化运行 ID，并停止对应排队任务。

```text
app/src/main/java/app/mysync/
  MainActivity.kt             初始化、通知和文件访问权限
  MySyncApplication.kt        通知渠道
  core/Native.kt              JNI 声明
  core/CoreApi.kt             JSON/DTO、错误与结果适配
  ui/App.kt                   备份/账户/设置入口
  ui/ControlScreens.kt        同步、创建任务、恢复、导入、工作台配对
  work/BackupWorker.kt        前台 WorkManager + 共享 due 调度
  work/BootReceiver.kt        开机恢复周期唤醒
```

## 构建

需要 JDK 17、Android SDK platform 35、Build Tools 34.0.0（AGP 8.7.3 默认）、
NDK 26.1.10909125、Rust 和 cargo-ndk。Gradle 8.9 wrapper 已提交，并固定官方分发包 SHA-256。

```bash
# 在仓库根目录
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android
cargo install cargo-ndk --locked
sdkmanager "platforms;android-35" "build-tools;34.0.0" "ndk;26.1.10909125"
export ANDROID_NDK_HOME="$ANDROID_HOME/ndk/26.1.10909125"

cargo ndk --platform 26 -t arm64-v8a -t armeabi-v7a -t x86_64 \
  -o apps/android/app/src/main/jniLibs \
  build --release --locked -p mysync-ffi

cd apps/android
./gradlew assembleDebug --no-daemon
```

产物：`app/build/outputs/apk/debug/app-debug.apk`。这是 debug 签名包，不是已配置正式发布签名的产品。
只编译 ARM64 时，使用 `./gradlew assembleDebug -PmysyncAbis=arm64-v8a --no-daemon`，
同时限制打包的 ABI，不能拿它验证 x86_64 模拟器或 32 位设备。
构建会检查每种声明 ABI 的 MySync JNI 库，缺少时直接失败，不生成可安装但启动缺库的包。
CI 检查 ARM64 APK；release workflow 保留三种 ABI 的构建。

## 已验证与未验证

- 本机：Kotlin 编译、ARM64 Rust/JNI 交叉编译、Gradle wrapper 下载校验与 debug APK 组装。
- 本机：Python ctypes 调用同一 C ABI，覆盖旧备份 DTO、错误、持久化取消、手动任务不被唤醒、本地双向同步、冲突和幂等运行。
- 未执行：安装到真机/模拟器、JNI 的设备内执行、厂商后台策略、Doze、电池优化、通知交互、文件权限授权流程、16 KiB 页设备。
- 未执行：Android 上的真实网盘账号联调。

详见仓库根目录的 [验收记录](../../docs/acceptance.md)。构建通过不等于后台长期可靠性已证明。

## 平台边界

### 文件访问

当前用文件系统路径。Android 11+ 申请 `MANAGE_EXTERNAL_STORAGE`；Android 10
使用 legacy storage，较老版本申请读写存储权限。Android 自身的目录访问限制仍然生效，
例如其它应用的私有目录不能因为获得“所有文件访问”就随意读取。

`ByteSource` 已抽象出通用字节读取契约，但 SAF `content://`/ContentResolver
目录适配**尚未实现**。不能把 content URI 填进文件路径框，也不宣称已满足 Play Store 审核条件。
凭据仍是应用私有目录里的文件，尚未接入 Keystore。

### 调度与联网

WorkManager 最短周期约 15 分钟；Doze/省电/配额会延迟甚至中止执行。
Rust 决定任务是否真正 due，系统唤醒不会无条件跑完所有手动任务。
当前工作约束要求网络连接（包括手动任务）；仅 Wi-Fi/充电/电量阈值尚未开放。
前台 Worker 也不意味着可绕过系统运行时长限制。

Android agent 在平台给予的前台执行窗口内轮询和处理命令，不承诺常驻在线。
工作台上的“离线排队”不会把这台手机拥有的关系转给其它设备执行。

### 恢复

强制停止或进程被杀后，共享 runtime 在重新初始化时恢复遗留运行状态。
云端强写锁仍可能遗留；需要先隔离旧执行者，再使用 CLI 的 inspect/unlock/replan
流程进行恢复。目前没有手机上的高级日志重规划或写锁接管向导。
