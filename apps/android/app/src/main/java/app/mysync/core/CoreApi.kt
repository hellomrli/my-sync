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
    val readOnly: Boolean,
)

data class SyncRelation(val id: String, val name: String, val left: String, val right: String, val mode: String, val datasetId: String)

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

    @Synchronized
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
                readOnly = o.optBoolean("readOnly", false),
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
    fun runJob(jobId: String, dryRun: Boolean = false, runId: String? = null): String {
        val args = JSONObject().put("jobId", jobId).put("dryRun", dryRun)
        if (runId != null) args.put("runId", runId)
        val data = call("run_job", args)
            .getJSONObject("data")
        if (data.optString("status") != "ok") {
            throw CoreException("${data.optString("status")}: ${data.optString("summary")}")
        }
        return data.optString("summary", "完成")
    }

    fun runDue(runId: String? = null): Int {
        val args = JSONObject()
        if (runId != null) args.put("runId", runId)
        val results = call("run_due", args).getJSONArray("data")
        for (i in 0 until results.length()) {
            val run = results.getJSONObject(i)
            if (run.getString("status") != "ok") {
                throw CoreException("${run.getString("status")}: ${run.optString("error")}")
            }
        }
        return results.length()
    }

    fun cancelAll() { call("cancel_all") }

    fun newRunId(): String = call("new_run_id").getString("data")
    fun cancelRun(runId: String) { call("cancel_run", JSONObject().put("runId", runId)) }
    fun deviceId(): String = call("device_id").getString("data")
    fun providerSchema(kind: String): JSONObject = call("provider_schema", JSONObject().put("kind", kind)).getJSONObject("data")
    fun runs(): List<JSONObject> {
        val arr = call("list_runs").getJSONArray("data")
        return (0 until arr.length()).map { arr.getJSONObject(it) }
    }
    fun listSyncTasks(): List<SyncRelation> {
        val arr = call("list_sync_tasks").getJSONArray("data")
        return (0 until arr.length()).map { i ->
            val row = arr.getJSONObject(i)
            SyncRelation(row.getString("id"), row.getString("name"),
                row.getJSONObject("left").getJSONObject("endpoint").getJSONObject("location").getString("root"),
                row.getJSONObject("right").getJSONObject("endpoint").getJSONObject("location").getString("root"),
                row.getString("mode"), row.getJSONObject("dataset").getString("id"))
        }
    }
    fun createSyncTask(input: JSONObject): String = call("create_sync_task", input).getJSONObject("data").getString("id")
    fun deleteSyncTask(id: String) { call("delete_sync_task", JSONObject().put("id", id)) }
    fun runSyncTask(id: String, dryRun: Boolean = false, runId: String? = null): String {
        val args = JSONObject().put("id", id).put("dryRun", dryRun)
        if (runId != null) args.put("runId", runId)
        val data = call("run_sync_task", args).getJSONObject("data")
        return "复制 ${data.getLong("copied")}，删除 ${data.getLong("deleted")}，保留冲突 ${data.getJSONArray("conflicts").length()}"
    }
    fun mkdirRemote(accountId: String, path: String) { call("mkdir_remote", JSONObject().put("accountId", accountId).put("path", path)) }
    fun configureAgent(url: String, token: String, tasks: List<String>) {
        call("configure_agent", JSONObject().put("url", url).put("token", token).put("allowedTasks", JSONArray(tasks)))
    }
    fun agentConfig(): JSONObject? = call("agent_status").optJSONObject("data")

    fun restore(jobId: String, snapshotId: String, dest: String, runId: String? = null): String {
        val args = JSONObject().put("jobId", jobId).put("snapshotId", snapshotId).put("dest", dest).put("overwrite", false)
        if (runId != null) args.put("runId", runId)
        val data = call("restore", args).getJSONObject("data")
        if (data.getInt("failedFiles") > 0) throw CoreException(data.getString("message"))
        return data.getString("message")
    }
    fun discoverRepositories(accountId: String, root: String): List<JSONObject> {
        val arr = call("discover_repositories", JSONObject().put("accountId", accountId).put("root", root)).getJSONArray("data")
        return (0 until arr.length()).map { arr.getJSONObject(it) }
    }
    fun importRepository(accountId: String, root: String, dest: String): String =
        call("import_repository", JSONObject().put("accountId", accountId).put("root", root).put("dest", dest)).getJSONObject("data").getString("id")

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
