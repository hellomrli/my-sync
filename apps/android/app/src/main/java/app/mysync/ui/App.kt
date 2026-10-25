package app.mysync.ui

import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import app.mysync.core.CoreApi
import app.mysync.core.Job
import app.mysync.work.Scheduler
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONObject

private val Bg = Color(0xFF0C0E12)
private val Panel = Color(0xFF151A23)
private val Line = Color(0xFF242C3A)
private val Accent = Color(0xFF5B8CFF)
private val Muted = Color(0xFF8E99AB)
private val Ok = Color(0xFF35C28F)
private val Err = Color(0xFFEF5F6B)

internal fun runStatusLabel(status: String): String = when (status) {
    "running" -> "运行中"
    "ok" -> "已完成"
    "failed" -> "失败"
    "cancelled" -> "已取消"
    "interrupted" -> "执行中断"
    else -> status
}

@Composable
fun MySyncTheme(content: @Composable () -> Unit) {
    MaterialTheme(
        colorScheme = darkColorScheme(
            primary = Accent,
            background = Bg,
            surface = Panel,
            onSurface = Color(0xFFE7EBF3),
            outline = Line,
        ),
        content = content,
    )
}

@Composable
fun MySyncApp() {
    var tab by remember { mutableStateOf(0) }
    Scaffold(
        containerColor = Bg,
        bottomBar = {
            NavigationBar(containerColor = Panel) {
                NavigationBarItem(
                    selected = tab == 0,
                    onClick = { tab = 0 },
                    icon = { Text("⇅") },
                    label = { Text("任务") },
                )
                NavigationBarItem(
                    selected = tab == 1,
                    onClick = { tab = 1 },
                    icon = { Text("☁") },
                    label = { Text("网盘") },
                )
                NavigationBarItem(
                    selected = tab == 2,
                    onClick = { tab = 2 },
                    icon = { Text("⚙") },
                    label = { Text("设置") },
                )
                NavigationBarItem(selected = tab == 3, onClick = { tab = 3 }, icon = { Text("↔") }, label = { Text("同步") })
            }
        },
    ) { padding ->
        Box(Modifier.padding(padding).fillMaxSize()) {
            when (tab) {
                0 -> JobsScreen()
                1 -> AccountsScreen()
                3 -> SyncScreen()
                else -> SettingsScreen()
            }
        }
    }
}

@Composable
private fun JobsScreen() {
    var jobs by remember { mutableStateOf<List<Job>>(emptyList()) }
    var runs by remember { mutableStateOf<List<JSONObject>>(emptyList()) }
    val running = runs.any { it.optString("status") == "running" }
    var progress by remember { mutableStateOf<JSONObject?>(null) }
    var message by remember { mutableStateOf<String?>(null) }
    var messageStatus by remember { mutableStateOf("info") }
    var creating by remember { mutableStateOf(false) }
    var importing by remember { mutableStateOf(false) }
    var history by remember { mutableStateOf<Job?>(null) }
    val scope = rememberCoroutineScope()
    val context = LocalContext.current

    suspend fun reload() {
        jobs = withContext(Dispatchers.IO) { CoreApi.listJobs() }
    }

    LaunchedEffect(Unit) {
        while (true) {
            runCatching {
                reload()
                runs = withContext(Dispatchers.IO) { CoreApi.runs() }
                val last = runs.firstOrNull()
                if (last != null && last.optString("status") != "running") {
                    messageStatus = last.optString("status")
                    message = "${runStatusLabel(messageStatus)} · ${last.optString("finished_at")}" +
                        if (!last.isNull("error")) " · ${last.optString("error")}" else ""
                }
            }.onFailure { messageStatus = "failed"; message = "失败：${it.message}" }
            delay(2000)
        }
    }

    // 进度轮询：事件队列在 Rust 侧，Kotlin 每 300ms 取一次
    LaunchedEffect(running) {
        while (running) {
            progress = withContext(Dispatchers.IO) {
                CoreApi.pollEvents().lastOrNull { it.optString("type") != "log" }
            }
            delay(300)
        }
        progress = null
    }

    Column(Modifier.fillMaxSize().padding(16.dp)) {
        Text("备份任务", fontSize = 22.sp, fontWeight = FontWeight.SemiBold)
        Text("版本化增量备份 · 本地删除不误删网盘", color = Muted, fontSize = 12.sp)
        Spacer(Modifier.height(14.dp))
        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
            Button(onClick = { creating = true }) { Text("新建备份") }
            OutlinedButton(onClick = { importing = true }) { Text("导入历史") }
        }
        message?.let {
            Text(it, color = when (messageStatus) { "failed", "interrupted" -> Err; "ok" -> Ok; else -> Muted }, fontSize = 12.sp)
            Spacer(Modifier.height(8.dp))
        }
        LazyColumn(verticalArrangement = Arrangement.spacedBy(10.dp)) {
            items(jobs, key = { it.id }) { job ->
                val last = runs.firstOrNull { it.optString("task_id") == job.id }
                JobCard(
                    job = job,
                    lastRun = last,
                    running = last?.optString("status") == "running",
                    progress = if (progress?.optString("job_id") == job.id) progress else null,
                    onRun = {
                        Scheduler.runTask(context, job.id, "backup")
                        messageStatus = "info"
                        message = "已排队，将以前台任务执行"
                    },
                    onHistory = { history = job },
                    onCancel = {
                        scope.launch { runCatching { withContext(Dispatchers.IO) { Scheduler.cancelTask(context, job.id) } }
                            .onSuccess { messageStatus = "info"; message = "已请求取消（包括排队任务）" }
                            .onFailure { messageStatus = "failed"; message = "取消失败：${it.message}" } }
                    },
                )
            }
        }
    }
    if (creating) NewTaskDialog(true, onDismiss = { creating = false }, onSaved = { creating = false; scope.launch { reload() } })
    if (importing) ImportHistoryDialog(onDismiss = { importing = false }, onSaved = { importing = false; scope.launch { reload() } })
    history?.let { HistoryDialog(it, onDismiss = { history = null }) }
}

@Composable
private fun JobCard(
    job: Job,
    lastRun: JSONObject?,
    running: Boolean,
    progress: JSONObject?,
    onRun: () -> Unit,
    onCancel: () -> Unit,
    onHistory: () -> Unit,
) {
    val status = lastRun?.optString("status") ?: job.lastStatus
    Card(colors = CardDefaults.cardColors(containerColor = Panel), shape = RoundedCornerShape(14.dp)) {
        Column(Modifier.padding(15.dp), verticalArrangement = Arrangement.spacedBy(7.dp)) {
            Row(verticalAlignment = Alignment.CenterVertically) {
                Text(job.name, fontWeight = FontWeight.SemiBold, fontSize = 16.sp, modifier = Modifier.weight(1f))
                Text(
                    if (running) "运行中" else if (job.readOnly) "只读历史" else status?.let(::runStatusLabel) ?: "未备份",
                    color = when { running -> Accent; status == "ok" -> Ok; status == "failed" || status == "interrupted" -> Err; else -> Muted },
                    fontSize = 11.sp,
                )
            }
            Text(job.localRoot, color = Muted, fontSize = 11.sp, maxLines = 1)
            Text("→ ${job.remoteRoot}", color = Accent, fontSize = 11.sp, maxLines = 1)
            Text("${job.providerLabel} · ${job.scheduleText}", color = Muted, fontSize = 11.sp)

            if (running) {
                val phase = progress?.optString("phase").orEmpty()
                val index = progress?.optInt("index", 0) ?: 0
                val total = progress?.optInt("total", 0) ?: 0
                LinearProgressIndicator(
                    progress = {
                        if (total > 0) (index.toFloat() / total).coerceIn(0f, 1f) else 0.35f
                    },
                    modifier = Modifier.fillMaxWidth(),
                )
                Text(
                    if (phase.isNotEmpty()) "阶段：$phase $index/$total" else "准备中…",
                    color = Muted,
                    fontSize = 10.sp,
                )
            } else if (job.lastSummary != null) {
                Text(job.lastSummary, color = Muted, fontSize = 11.sp, maxLines = 2)
            }
            if (!running && lastRun != null && !lastRun.isNull("error")) {
                Text(lastRun.optString("error"), color = if (status == "cancelled") Muted else Err, fontSize = 11.sp)
            }

            Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                if (running) {
                    OutlinedButton(onClick = onCancel) { Text("取消") }
                } else {
                    Button(onClick = onRun, enabled = !job.readOnly) { Text("立即备份") }
                }
                OutlinedButton(onClick = onHistory) { Text("快照") }
            }
        }
    }
}

@Composable
private fun AccountsScreen() {
    var accounts by remember { mutableStateOf<List<app.mysync.core.Account>>(emptyList()) }
    var adding by remember { mutableStateOf(false) }
    val scope = rememberCoroutineScope()
    suspend fun reload() {
        accounts = withContext(Dispatchers.IO) { CoreApi.listAccounts() }
    }
    LaunchedEffect(Unit) { reload() }
    Column(Modifier.fillMaxSize().padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
        Text("网盘账户", fontSize = 22.sp, fontWeight = FontWeight.SemiBold)
        Text("账户与凭据仅保存在此终端", color = Muted, fontSize = 12.sp)
        Button(onClick = { adding = true }) { Text("添加网盘") }
        accounts.forEach { a ->
            Row(
                Modifier.fillMaxWidth().background(Panel, RoundedCornerShape(12.dp)).padding(14.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Column(Modifier.weight(1f)) {
                    Text(a.label, fontWeight = FontWeight.Medium)
                    Text(a.kindLabel, color = Muted, fontSize = 11.sp)
                }
                Text(
                    if (a.maturity == "official") "官方" else "实验性",
                    color = if (a.maturity == "official") Ok else Color(0xFFF0B429),
                    fontSize = 11.sp,
                )
            }
        }
    }
    if (adding) AccountDialog(onDismiss = { adding = false }, onSaved = { adding = false; scope.launch { reload() } })
}

@Composable
private fun SettingsScreen() {
    val version = remember { runCatching { CoreApi.version() }.getOrDefault("{}") }
    Column(Modifier.fillMaxSize().verticalScroll(rememberScrollState()).padding(16.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Text("设置", fontSize = 22.sp, fontWeight = FontWeight.SemiBold)
        Text("核心版本：$version", color = Muted, fontSize = 11.sp)
        HubPanel()
        Text(
            "定时策略：WorkManager 每 15 分钟唤醒一次，按任务计划决定是否真正备份；" +
                "传输期间使用前台服务，避免被系统冻结。",
            color = Muted,
            fontSize = 12.sp,
        )
        Text(
            "权限说明：备份任意目录需要「所有文件访问」权限。上架 Google Play 需改为 SAF 流式读取。",
            color = Muted,
            fontSize = 12.sp,
        )
    }
}
