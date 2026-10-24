package app.mysync.core

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject
import java.io.File

data class Account(
    val id: String,
    val label: String,
    val kind: String,
    val kindLabel: String,
    val maturity: String,
)

data class Job(
    val id: String,
    val name: String,
    val localRoot: String,
    val remoteRoot: String,
    val scheduleText: String,
    val providerLabel: String,
    val deleteMode: String,
    val enabled: Boolean,
    val snapshotCount: Int,
    val lastStatus: String?,
    val lastAt: String?,
    val lastSummary: String?,
)

data class Snapshot(
    val id: String,
    val createdAt: String,
    val status: String,
    val summary: String,
)

/**
 * 对 Rust 核心的薄封装：所有能力都在 Rust 里，Kotlin 只负责 UI 与系统调度。
 * 约定：init 必须先调用；其它方法失败时抛 CoreException（带后端错误原文）。
 */
object CoreApi {
    @Volatile
    private var initialized = false

    class CoreException(message: String) : Exception(message)

    fun init(context: Context) {
        if (initialized) return
        val dataDir = File(context.filesDir, "mysync").absolutePath
        call("init", JSONObject().put("dataDir", dataDir))
        initialized = true
    }

    private fun call(method: String, args: JSONObject = JSONObject()): JSONObject {
        val raw = Native.call(method, args.toString())
        val obj = JSONObject(raw)
        if (!obj.optBoolean("ok", false)) {
            throw CoreException(obj.optString("error", "核心返回未知错误"))
        }
        return obj
    }

    fun version(): String = Native.version()

    fun listAccounts(): List<Account> {
        val arr = call("list_accounts").getJSONArray("data")
        return (0 until arr.length()).map { i ->
            val o = arr.getJSONObject(i)
            Account(
                id = o.getString("id"),
                label = o.getString("label"),
                kind = o.getString("kind"),
                kindLabel = o.optString("kindLabel", o.getString("kind")),
                maturity = o.optString("maturity", "unofficial"),
            )
        }
    }

    fun addAccount(kind: String, label: String, endpoint: String?, secrets: Map<String, String>, extras: Map<String, String> = emptyMap()): String {
        val args = JSONObject()
            .put("kind", kind)
            .put("label", label)
            .put("secrets", JSONObject(secrets))
            .put("extras", JSONObject(extras))
        if (!endpoint.isNullOrBlank()) args.put("endpoint", endpoint)
        return call("add_account", args).getJSONObject("data").getString("id")
    }

    fun deleteAccount(id: String) {
        call("delete_account", JSONObject().put("id", id))
    }

    fun listJobs(): List<Job> {
        val arr = call("list_jobs").getJSONArray("data")
        return (0 until arr.length()).map { i ->
            val o = arr.getJSONObject(i)
            val last = o.optJSONObject("lastSnapshot")
            Job(
                id = o.getString("id"),
                name = o.getString("name"),
                localRoot = o.getString("localRoot"),
                remoteRoot = o.getString("remoteRoot"),
                scheduleText = o.optString("scheduleText", "仅手动"),
                providerLabel = o.optString("providerLabel", ""),
                deleteMode = o.optString("deleteMode", "versioned"),
                enabled = o.optBoolean("enabled", true),
                snapshotCount = o.optInt("snapshotCount", 0),
                lastStatus = last?.optString("status"),
                lastAt = last?.optString("createdAt"),
                lastSummary = last?.optString("summary"),
            )
        }
    }

    fun createJob(
        name: String,
        providerId: String,
        localRoot: String,
        remoteRoot: String,
        schedule: String,
        excludes: List<String>,
        deleteMode: String,
        parallel: Int,
    ): String {
        val args = JSONObject()
            .put("name", name)
            .put("providerId", providerId)
            .put("localRoot", localRoot)
            .put("remoteRoot", remoteRoot)
            .put("schedule", schedule)
            .put("excludes", JSONArray(excludes))
            .put("deleteMode", deleteMode)
            .put("parallel", parallel)
            .put("keepSnapshots", 30)
        return call("create_job", args).getJSONObject("data").getString("id")
    }

    fun deleteJob(id: String) {
        call("delete_job", JSONObject().put("id", id))
    }

    /** 阻塞直到完成；必须在 IO 线程调用。返回一句话摘要。 */
    fun runJob(jobId: String, dryRun: Boolean = false): String {
        val data = call("run_job", JSONObject().put("jobId", jobId).put("dryRun", dryRun))
            .getJSONObject("data")
        return data.optString("summary", "完成")
    }

    fun cancelJob(jobId: String) {
        call("cancel_job", JSONObject().put("jobId", jobId))
    }

    fun snapshots(jobId: String, limit: Int = 50): List<Snapshot> {
        val arr = call("list_snapshots", JSONObject().put("jobId", jobId).put("limit", limit))
            .getJSONArray("data")
        return (0 until arr.length()).map { i ->
            val o = arr.getJSONObject(i)
            Snapshot(
                id = o.getString("id"),
                createdAt = o.getString("createdAt"),
                status = o.getString("status"),
                summary = o.optString("summary", ""),
            )
        }
    }

    /** 轮询进度事件（每次取走清空）。 */
    fun pollEvents(): List<JSONObject> {
        val arr = call("poll_events").getJSONArray("data")
        return (0 until arr.length()).map { arr.getJSONObject(it) }
    }
}
