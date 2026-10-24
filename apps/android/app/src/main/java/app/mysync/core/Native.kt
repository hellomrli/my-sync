package app.mysync.core

/**
 * Rust 核心的 JNI 入口（crates/mysync-ffi）。
 *
 * 方法名必须与 Rust 侧导出符号严格对应：
 *   Java_app_mysync_core_Native_call
 *   Java_app_mysync_core_Native_version
 *
 * 构建：cargo ndk -t arm64-v8a -o app/src/main/jniLibs build --release -p mysync-ffi
 */
object Native {
    init {
        System.loadLibrary("mysync_ffi")
    }

    external fun call(method: String, args: String): String
    external fun version(): String
}
