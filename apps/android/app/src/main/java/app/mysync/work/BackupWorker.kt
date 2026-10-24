package app.mysync.work

import android.content.Context
import androidx.work.BackoffPolicy
import androidx.work.Constraints
import androidx.work.CoroutineWorker
import androidx.work.ExistingPeriodicWorkPolicy
import androidx.work.NetworkType
import androidx.work.PeriodicWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import app.mysync.core.CoreApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.util.concurrent.TimeUnit

/**
 * 系统级定时器。WorkManager 的最小周期是 15 分钟，因此这里只做「唤醒」，
 * 真正的计划（每小时 / 每天 03:30）由 Rust 侧的 due 判断决定。
 *
 * 注意：Doze 下可能被推迟；需要更准时可改用 AlarmManager + setExactAndAllowWhileIdle。
 */
class BackupWorker(context: Context, params: WorkerParameters) : CoroutineWorker(context, params) {
    override suspend fun doWork(): Result = withContext(Dispatchers.IO) {
        CoreApi.init(applicationContext)
        val jobs = runCatching { CoreApi.listJobs().filter { it.enabled } }.getOrElse { return@withContext Result.retry() }
        if (jobs.isEmpty()) return@withContext Result.success()

        var failed = false
        jobs.forEach { job ->
            try {
                CoreApi.runJob(job.id)
            } catch (e: Exception) {
                failed = true
            }
        }
        if (failed) Result.retry() else Result.success()
    }
}

object Scheduler {
    private const val PERIODIC_WORK = "mysync.periodic"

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
