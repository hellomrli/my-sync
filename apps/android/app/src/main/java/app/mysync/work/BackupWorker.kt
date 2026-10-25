package app.mysync.work

import android.content.Context
import android.content.pm.ServiceInfo
import android.os.Build
import androidx.core.app.NotificationCompat
import androidx.work.BackoffPolicy
import androidx.work.Constraints
import androidx.work.Worker
import androidx.work.ExistingPeriodicWorkPolicy
import androidx.work.ExistingWorkPolicy
import androidx.work.ForegroundInfo
import androidx.work.NetworkType
import androidx.work.PeriodicWorkRequestBuilder
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.workDataOf
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import app.mysync.core.CoreApi
import app.mysync.MySyncApplication
import java.util.concurrent.TimeUnit

/**
 * 系统级定时器。WorkManager 的最小周期是 15 分钟，因此这里只做「唤醒」，
 * 真正的计划（每小时 / 每天 03:30）由 Rust 侧的 due 判断决定。
 *
 * 注意：Doze 下可能被推迟；需要更准时可改用 AlarmManager + setExactAndAllowWhileIdle。
 */
class BackupWorker(context: Context, params: WorkerParameters) : Worker(context, params) {
    @Volatile private var requestId: String? = null

    override fun doWork(): Result {
        CoreApi.init(applicationContext)
        if (isStopped) return Result.failure()
        requestId = CoreApi.newRunId()
        val notification = NotificationCompat.Builder(applicationContext, MySyncApplication.CHANNEL_BACKUP)
            .setSmallIcon(android.R.drawable.stat_sys_upload)
            .setContentTitle("MySync")
            .setContentText("检查并运行到期任务")
            .setOngoing(true)
            .setSilent(true)
            .build()
        setForegroundAsync(if (Build.VERSION.SDK_INT >= 29) {
            ForegroundInfo(43, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        } else {
            ForegroundInfo(43, notification)
        }).get()
        if (isStopped) {
            requestId?.let { CoreApi.cancelRun(it) }
            return Result.failure()
        }
        val taskId = inputData.getString("taskId")
        return try {
            when (inputData.getString("operation")) {
                "backup" -> CoreApi.runJob(taskId!!, inputData.getBoolean("dryRun", false), requestId)
                "sync" -> CoreApi.runSyncTask(taskId!!, inputData.getBoolean("dryRun", false), requestId)
                "restore" -> CoreApi.restore(taskId!!, inputData.getString("snapshotId")!!, inputData.getString("dest")!!, requestId)
                else -> CoreApi.runDue(requestId)
            }
            Result.success()
        } catch (e: Exception) {
            // Task retry/backoff lives in Rust; this is only the platform wakeup.
            if (taskId == null) Result.retry() else Result.failure(workDataOf("error" to (e.message ?: "同步未完成").take(1000)))
        } finally {
            requestId = null
        }
    }

    override fun onStopped() {
        runCatching {
            requestId?.let { CoreApi.cancelRun(it) }
            if (inputData.getString("operation") == "restore") inputData.getString("taskId")?.let { CoreApi.cancelJob(it) }
        }
        super.onStopped()
    }
}

object Scheduler {
    private const val PERIODIC_WORK = "mysync.periodic"

    fun cancelTask(context: Context, id: String) {
        WorkManager.getInstance(context).cancelUniqueWork("mysync.manual.$id").result.get()
        runCatching { CoreApi.cancelJob(id) }
    }

    fun runTask(context: Context, id: String, operation: String, dryRun: Boolean = false, snapshotId: String? = null, dest: String? = null) {
        val request = OneTimeWorkRequestBuilder<BackupWorker>()
            .setInputData(workDataOf("taskId" to id, "operation" to operation, "dryRun" to dryRun, "snapshotId" to snapshotId, "dest" to dest))
            .setConstraints(Constraints.Builder().setRequiredNetworkType(NetworkType.CONNECTED).build())
            .build()
        WorkManager.getInstance(context).enqueueUniqueWork("mysync.manual.$id", ExistingWorkPolicy.KEEP, request)
    }

    fun ensurePeriodicWork(context: Context) {
        val constraints = Constraints.Builder()
            .setRequiredNetworkType(NetworkType.CONNECTED)
            .build()
        val request = PeriodicWorkRequestBuilder<BackupWorker>(15, TimeUnit.MINUTES)
            .setConstraints(constraints)
            .setBackoffCriteria(BackoffPolicy.EXPONENTIAL, 10, TimeUnit.MINUTES)
            .build()
        WorkManager.getInstance(context).enqueueUniquePeriodicWork(
            PERIODIC_WORK,
            ExistingPeriodicWorkPolicy.UPDATE,
            request,
        )
    }
}
