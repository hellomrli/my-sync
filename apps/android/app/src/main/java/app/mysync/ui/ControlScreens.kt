package app.mysync.ui

import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.text.input.VisualTransformation
import androidx.compose.ui.unit.dp
import app.mysync.core.Account
import app.mysync.core.CoreApi
import app.mysync.core.Job
import app.mysync.core.Snapshot
import app.mysync.core.SyncRelation
import app.mysync.work.Scheduler
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONObject

@Composable
private fun Choice(label: String, value: String, options: List<Pair<String, String>>, onChange: (String) -> Unit) {
    var expanded by remember { mutableStateOf(false) }
    Box {
        OutlinedButton(onClick = { expanded = true }) { Text("$label：${options.find { it.first == value }?.second ?: "请选择"}") }
        DropdownMenu(expanded = expanded, onDismissRequest = { expanded = false }) {
            options.forEach { (key, text) -> DropdownMenuItem(text = { Text(text) }, onClick = { onChange(key); expanded = false }) }
        }
    }
}

@Composable
internal fun SyncScreen() {
    val context = LocalContext.current
    val scope = rememberCoroutineScope()
    var tasks by remember { mutableStateOf<List<SyncRelation>>(emptyList()) }
    var runs by remember { mutableStateOf<List<JSONObject>>(emptyList()) }
    var creating by remember { mutableStateOf(false) }
    var message by remember { mutableStateOf("") }
    LaunchedEffect(Unit) {
        while (true) {
            runCatching { withContext(Dispatchers.IO) { CoreApi.listSyncTasks() to CoreApi.runs() } }
                .onSuccess { tasks = it.first; runs = it.second }.onFailure { message = "失败：${it.message}" }
            delay(2000)
        }
    }
    Column(Modifier.fillMaxSize().padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
        Text("端点同步", style = MaterialTheme.typography.headlineSmall)
        Text("共同基线 · 冲突保留 · 不依赖服务端", style = MaterialTheme.typography.bodySmall)
        Button(onClick = { creating = true }) { Text("新建同步关系") }
        if (message.isNotEmpty()) Text(message, style = MaterialTheme.typography.bodySmall)
        LazyColumn(verticalArrangement = Arrangement.spacedBy(10.dp)) {
            items(tasks, key = { it.id }) { task ->
                val last = runs.firstOrNull { it.optString("task_id") == task.id }
                val running = last?.optString("status") == "running"
                Card {
                    Column(Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(6.dp)) {
                        Text(task.name, style = MaterialTheme.typography.titleMedium)
                        Text("${task.left}\n${if (task.mode == "bidirectional") "↔" else "→"} ${task.right}", style = MaterialTheme.typography.bodySmall)
                        Text("数据集 ${task.datasetId}", style = MaterialTheme.typography.labelSmall)
                        Text(last?.optString("status")?.let(::runStatusLabel) ?: "未运行", color = if (running) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.onSurface)
                        if (last != null && !last.isNull("error")) Text(last.optString("error"), color = MaterialTheme.colorScheme.error, style = MaterialTheme.typography.bodySmall)
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            OutlinedButton(enabled = !running, onClick = { Scheduler.runTask(context, task.id, "sync", true); message = "预览已排队" }) { Text("预览") }
                            Button(enabled = !running, onClick = { Scheduler.runTask(context, task.id, "sync"); message = "同步已排队" }) { Text("同步") }
                            OutlinedButton(onClick = { scope.launch { runCatching { withContext(Dispatchers.IO) { Scheduler.cancelTask(context, task.id) }; message = "已请求取消（包括排队任务）" }.onFailure { message = "失败：${it.message}" } } }) { Text("取消") }
                        }
                    }
                }
            }
        }
    }
    if (creating) NewTaskDialog(false, onDismiss = { creating = false }, onSaved = { creating = false })
}

@Composable
internal fun NewTaskDialog(backup: Boolean, onDismiss: () -> Unit, onSaved: () -> Unit) {
    val scope = rememberCoroutineScope()
    var accounts by remember { mutableStateOf<List<Account>>(emptyList()) }
    var name by remember { mutableStateOf("") }
    var leftKind by remember { mutableStateOf("local") }
    var rightKind by remember { mutableStateOf("") }
    var leftRoot by remember { mutableStateOf("/storage/emulated/0/Documents") }
    var rightRoot by remember { mutableStateOf(if (backup) "/backups/phone" else "/mysync-shared") }
    var dataset by remember { mutableStateOf("") }
    var mode by remember { mutableStateOf("bidirectional") }
    var schedule by remember { mutableStateOf("manual") }
    var exclusive by remember { mutableStateOf(false) }
    var message by remember { mutableStateOf("") }
    var busy by remember { mutableStateOf(false) }
    LaunchedEffect(Unit) {
        runCatching { withContext(Dispatchers.IO) { CoreApi.listAccounts() } }
            .onSuccess { accounts = it; rightKind = it.firstOrNull()?.id ?: if (backup) "" else "local" }
            .onFailure { message = "失败：${it.message}" }
    }
    fun endpoint(kind: String, root: String): JSONObject = if (kind == "local") JSONObject().put("kind", "local").put("root", root)
        else JSONObject().put("kind", "cloud").put("account_id", kind).put("root", root)
    val cloudOptions = accounts.map { it.id to "${it.label} / ${it.kindLabel}" }
    AlertDialog(onDismissRequest = onDismiss, title = { Text(if (backup) "新建版本备份" else "新建同步关系") }, text = {
        Column(Modifier.verticalScroll(rememberScrollState()), verticalArrangement = Arrangement.spacedBy(8.dp)) {
            OutlinedTextField(value = name, onValueChange = { name = it }, label = { Text("名称") })
            if (!backup) Choice("左端", leftKind, listOf("local" to "本地") + cloudOptions) { leftKind = it }
            OutlinedTextField(value = leftRoot, onValueChange = { leftRoot = it }, label = { Text(if (backup) "本地目录绝对路径" else "左端目录") })
            Choice("右端", rightKind, (if (backup) emptyList() else listOf("local" to "本地")) + cloudOptions) { rightKind = it }
            OutlinedTextField(value = rightRoot, onValueChange = { rightRoot = it }, label = { Text("右端目录") })
            if (!backup && rightKind != "local" && rightKind.isNotEmpty()) OutlinedButton(enabled = !busy, onClick = {
                scope.launch { busy = true; runCatching { withContext(Dispatchers.IO) { CoreApi.mkdirRemote(rightKind, rightRoot) } }
                    .onSuccess { message = "网盘目录已就绪（不会清空已有文件）" }.onFailure { message = "失败：${it.message}" }; busy = false }
            }) { Text("创建右端网盘目录") }
            OutlinedTextField(value = schedule, onValueChange = { schedule = it }, label = { Text("计划：manual / 30m / 2h") })
            if (!backup) {
                Choice("模式", mode, listOf("bidirectional" to "双向（冲突保留）", "copy" to "左到右复制", "mirror" to "左到右镜像（含删除）")) { mode = it }
                OutlinedTextField(value = dataset, onValueChange = { dataset = it }, label = { Text("已有数据集 ID（可选）") })
                Row { Checkbox(checked = exclusive, onCheckedChange = { exclusive = it }); Text("弱接口独占访问：运行期间无其它终端/客户端写入") }
                Text("WebDAV 可用写锁协调多终端。两端目录都必须存在。历史与删除标记不自动清理。", style = MaterialTheme.typography.bodySmall)
            } else Text("会在右端目录中分配独立仓库；默认保留历史并回读校验。", style = MaterialTheme.typography.bodySmall)
            if (message.isNotEmpty()) Text(message, style = MaterialTheme.typography.bodySmall)
        }
    }, confirmButton = {
        TextButton(enabled = !busy && rightKind.isNotEmpty() && name.isNotBlank(), onClick = {
            scope.launch {
                busy = true
                runCatching { withContext(Dispatchers.IO) {
                    if (backup) CoreApi.createJob(name, rightKind, leftRoot, rightRoot, schedule, emptyList(), "versioned", 2)
                    else CoreApi.createSyncTask(JSONObject().put("name", name).put("left", endpoint(leftKind, leftRoot))
                        .put("right", endpoint(rightKind, rightRoot)).put("mode", mode).put("schedule", schedule)
                        .put("datasetId", dataset.trim().ifEmpty { null }).put("exclusiveAccess", exclusive))
                } }.onSuccess { onSaved() }.onFailure { message = "失败：${it.message}" }
                busy = false
            }
        }) { Text("创建") }
    }, dismissButton = { TextButton(onClick = onDismiss) { Text("取消") } })
}

@Composable
internal fun AccountDialog(onDismiss: () -> Unit, onSaved: () -> Unit) {
    val scope = rememberCoroutineScope()
    var kind by remember { mutableStateOf("webdav") }
    var label by remember { mutableStateOf("") }
    var schema by remember { mutableStateOf<JSONObject?>(null) }
    val fields = remember { mutableStateMapOf<String, String>() }
    var busy by remember { mutableStateOf(false) }
    var message by remember { mutableStateOf("") }
    LaunchedEffect(kind) {
        fields.clear()
        runCatching { withContext(Dispatchers.IO) { CoreApi.providerSchema(kind) } }.onSuccess { schema = it }.onFailure { message = "失败：${it.message}" }
    }
    AlertDialog(onDismissRequest = onDismiss, title = { Text("添加网盘") }, text = {
        Column(Modifier.verticalScroll(rememberScrollState()), verticalArrangement = Arrangement.spacedBy(8.dp)) {
            Choice("类型", kind, listOf("webdav" to "WebDAV", "google" to "Google Drive", "quark" to "夸克（实验）", "xunlei" to "迅雷（实验）", "wopan" to "联通（实验）")) { kind = it }
            OutlinedTextField(value = label, onValueChange = { label = it }, label = { Text("账户名称") })
            for (group in listOf("credentials", "extras")) {
                val specs = schema?.optJSONArray(group)
                for (index in 0 until (specs?.length() ?: 0)) {
                    val spec = specs!!.getJSONObject(index)
                    val key = "$group.${spec.getString("key")}"
                    OutlinedTextField(value = fields[key] ?: "", onValueChange = { fields[key] = it }, label = { Text(spec.getString("label") + if (spec.optBoolean("required")) " *" else "") },
                        visualTransformation = if (spec.optBoolean("secret")) PasswordVisualTransformation() else VisualTransformation.None)
                    if (spec.optString("help").isNotBlank()) Text(spec.getString("help"), style = MaterialTheme.typography.labelSmall)
                }
            }
            Text("令牌与 Cookie 不上传到工作台。非官方接口可能失效。", style = MaterialTheme.typography.bodySmall)
            if (message.isNotEmpty()) Text(message, color = MaterialTheme.colorScheme.error)
        }
    }, confirmButton = {
        TextButton(enabled = !busy && schema != null, onClick = { scope.launch {
            busy = true
            val secrets = fields.filterKeys { it.startsWith("credentials.") }.mapKeys { it.key.removePrefix("credentials.") }
            val extras = fields.filterKeys { it.startsWith("extras.") }.mapKeys { it.key.removePrefix("extras.") }
            runCatching { withContext(Dispatchers.IO) { CoreApi.addAccount(kind, label, extras["endpoint"], secrets, extras - "endpoint") } }
                .onSuccess { onSaved() }.onFailure { message = "失败：${it.message}" }
            busy = false
        } }) { Text("保存") }
    }, dismissButton = { TextButton(onClick = onDismiss) { Text("取消") } })
}

@Composable
internal fun HubPanel() {
    val scope = rememberCoroutineScope()
    var device by remember { mutableStateOf("") }
    var url by remember { mutableStateOf("") }
    var token by remember { mutableStateOf("") }
    var tasks by remember { mutableStateOf<List<Pair<String, String>>>(emptyList()) }
    var allowed by remember { mutableStateOf<Set<String>>(emptySet()) }
    var message by remember { mutableStateOf("") }
    LaunchedEffect(Unit) {
        runCatching { withContext(Dispatchers.IO) {
            device = CoreApi.deviceId()
            tasks = CoreApi.listJobs().filter { !it.readOnly }.map { it.id to it.name } + CoreApi.listSyncTasks().map { it.id to it.name }
            CoreApi.agentConfig()?.let { config ->
                url = config.getString("url")
                val ids = config.getJSONArray("allowed_tasks")
                allowed = (0 until ids.length()).map { ids.getString(it) }.toSet()
            }
        } }.onFailure { message = "失败：${it.message}" }
    }
    Text("可选工作台", style = MaterialTheme.typography.titleMedium)
    Text("设备 ID：$device", style = MaterialTheme.typography.bodySmall)
    Text("先在工作台配对此 ID，然后填写设备令牌并授权任务。系统唤醒时领取命令，不承诺持续在线。无需工作台也能运行本地计划。", style = MaterialTheme.typography.bodySmall)
    OutlinedTextField(value = url, onValueChange = { url = it }, label = { Text("工作台 HTTPS 地址") })
    OutlinedTextField(value = token, onValueChange = { token = it }, label = { Text("设备令牌（不是管理员令牌）") }, visualTransformation = PasswordVisualTransformation())
    tasks.forEach { (id, name) -> Row { Checkbox(checked = id in allowed, onCheckedChange = { allowed = if (it) allowed + id else allowed - id }); Text(name) } }
    Button(enabled = token.isNotBlank(), onClick = { scope.launch {
        runCatching { withContext(Dispatchers.IO) { CoreApi.configureAgent(url, token, allowed.toList()) } }
            .onSuccess { token = ""; message = "授权已保存；只允许运行所选本地任务" }.onFailure { message = "失败：${it.message}" }
    } }) { Text("保存本地授权") }
    if (message.isNotEmpty()) Text(message, style = MaterialTheme.typography.bodySmall)
}

@Composable
internal fun HistoryDialog(job: Job, onDismiss: () -> Unit) {
    val context = LocalContext.current
    var snapshots by remember { mutableStateOf<List<Snapshot>>(emptyList()) }
    var selected by remember { mutableStateOf("") }
    var dest by remember { mutableStateOf("${job.localRoot}-restored") }
    var message by remember { mutableStateOf("") }
    LaunchedEffect(job.id) {
        runCatching { withContext(Dispatchers.IO) { CoreApi.snapshots(job.id) } }.onSuccess { snapshots = it; selected = it.firstOrNull { row -> row.status == "ok" }?.id ?: "" }
            .onFailure { message = "失败：${it.message}" }
    }
    AlertDialog(onDismissRequest = onDismiss, title = { Text("快照恢复") }, text = {
        Column(verticalArrangement = Arrangement.spacedBy(10.dp)) {
            Choice("快照", selected, snapshots.filter { it.status == "ok" }.map { it.id to it.createdAt }) { selected = it }
            OutlinedTextField(value = dest, onValueChange = { dest = it }, label = { Text("恢复目录绝对路径") })
            Text("校验完成后才发布文件；已存在文件不覆盖。", style = MaterialTheme.typography.bodySmall)
            if (message.isNotEmpty()) Text(message)
        }
    }, confirmButton = { TextButton(enabled = selected.isNotEmpty() && dest.isNotBlank(), onClick = { Scheduler.runTask(context, job.id, "restore", snapshotId = selected, dest = dest); onDismiss() }) { Text("排队恢复") } },
        dismissButton = { TextButton(onClick = onDismiss) { Text("关闭") } })
}

@Composable
internal fun ImportHistoryDialog(onDismiss: () -> Unit, onSaved: () -> Unit) {
    val scope = rememberCoroutineScope()
    var accounts by remember { mutableStateOf<List<Account>>(emptyList()) }
    var account by remember { mutableStateOf("") }
    var root by remember { mutableStateOf("/backups") }
    var dest by remember { mutableStateOf("/storage/emulated/0/MySync-restored") }
    var found by remember { mutableStateOf<List<JSONObject>>(emptyList()) }
    var message by remember { mutableStateOf("") }
    var busy by remember { mutableStateOf(false) }
    LaunchedEffect(Unit) { runCatching { withContext(Dispatchers.IO) { CoreApi.listAccounts() } }.onSuccess { accounts = it; account = it.firstOrNull()?.id ?: "" }.onFailure { message = "失败：${it.message}" } }
    AlertDialog(onDismissRequest = onDismiss, title = { Text("只读导入网盘历史") }, text = {
        Column(Modifier.verticalScroll(rememberScrollState()), verticalArrangement = Arrangement.spacedBy(8.dp)) {
            Choice("账户", account, accounts.map { it.id to it.label }) { account = it; found = emptyList() }
            OutlinedTextField(value = root, onValueChange = { root = it; found = emptyList() }, label = { Text("仓库或上一级目录") })
            OutlinedTextField(value = dest, onValueChange = { dest = it }, label = { Text("默认恢复目录") })
            Button(enabled = account.isNotEmpty() && !busy, onClick = { scope.launch { busy = true; runCatching { withContext(Dispatchers.IO) { CoreApi.discoverRepositories(account, root) } }.onSuccess { found = it; message = "发现 ${it.size} 个仓库" }.onFailure { message = "失败：${it.message}" }; busy = false } }) { Text("查找") }
            found.forEach { repo ->
                val template = repo.getJSONObject("template")
                Text(template.getString("name"))
                Text(template.getString("remote_root"), style = MaterialTheme.typography.bodySmall)
                OutlinedButton(enabled = !busy && dest.isNotBlank(), onClick = { scope.launch { busy = true; runCatching { withContext(Dispatchers.IO) { CoreApi.importRepository(account, template.getString("remote_root"), dest) } }.onSuccess { onSaved() }.onFailure { message = "失败：${it.message}" }; busy = false } }) { Text("只读导入") }
            }
            Text(message, style = MaterialTheme.typography.bodySmall)
        }
    }, confirmButton = {}, dismissButton = { TextButton(onClick = onDismiss) { Text("关闭") } })
}
