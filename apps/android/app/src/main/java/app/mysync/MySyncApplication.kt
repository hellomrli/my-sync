package app.mysync

import android.app.Application
import android.app.NotificationChannel
import android.app.NotificationManager
import android.os.Build

class MySyncApplication : Application() {
    override fun onCreate() {
        super.onCreate()
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val manager = getSystemService(NotificationManager::class.java)
            manager.createNotificationChannel(
                NotificationChannel(
                    CHANNEL_BACKUP,
                    "备份进度",
                    NotificationManager.IMPORTANCE_LOW,
                ).apply {
                    description = "显示正在进行的网盘备份"
                },
            )
        }
    }

    companion object {
        const val CHANNEL_BACKUP = "mysync.backup"
    }
}
