package app.mysync.work

import android.app.Notification
import android.app.NotificationManager
import android.app.Service
import android.content.Intent
import android.os.IBinder
import androidx.core.app.NotificationCompat
import app.mysync.MySyncApplication
import app.mysync.core.CoreApi
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch

/**
 * 长传输期间的前台服务：避免 Doze / 后台限制把进程冻结。
 * 目前串行跑所有启用任务；后续会接入「按计划 + 仅 Wi-Fi + 仅充电」约束。
 */
class BackupService : Service() {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        startForeground(NOTIFICATION_ID, notification("正在准备备份…"))
        scope.launch {
            CoreApi.init(applicationContext)
            val jobs = runCatching { CoreApi.listJobs().filter { it.enabled } }.getOrDefault(emptyList())
            jobs.forEachIndexed { index, job ->
                updateNotification("(${index + 1}/${jobs.size}) ${job.name}")
                runCatching { CoreApi.runJob(job.id) }
            }
            stopSelf()
        }
        return START_NOT_STICKY
    }

    private fun notification(text: String): Notification =
        NotificationCompat.Builder(this, MySyncApplication.CHANNEL_BACKUP)
            .setSmallIcon(android.R.drawable.stat_sys_upload)
            .setContentTitle("MySync 备份")
            .setContentText(text)
            .setOngoing(true)
            .setSilent(true)
            .build()

    private fun updateNotification(text: String) {
        val manager = getSystemService(NotificationManager::class.java)
        manager.notify(NOTIFICATION_ID, notification(text))
    }

    companion object {
        private const val NOTIFICATION_ID = 42
    }
}
