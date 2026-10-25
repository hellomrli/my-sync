//! C ABI 桥接层：Android（JNI）/ 其它语言客户端通过「JSON in → JSON out」调用同一套核心。
//!
//! 约定：
//! - 先调 `mysync_call("init", {"dataDir": "/data/..."})`；
//! - 其它方法返回 `{"ok": true, "data": ...}` 或 `{"ok": false, "error": "..."}`；
//! - 进度事件用 `poll_events` 轮询（每次取走并清空），避免跨语言回调；
//! - 所有返回的字符串必须用 `mysync_free_string` 释放。

use mysync_core::{DeleteMode, Event, EventSink};
use mysync_engine::{
    restore::{self, RestoreOptions},
    RunOptions,
};
use mysync_runtime::{AddAccountInput, CreateJobInput, Runtime};
use serde_json::{json, Value};
use std::ffi::{c_char, CStr, CString};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use tokio_util::sync::CancellationToken;

type AppCtx = Runtime;
static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
static CTX: OnceLock<AppCtx> = OnceLock::new();
static EVENTS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
static INIT_LOCK: Mutex<()> = Mutex::new(());
static DUE_CANCEL: Mutex<Option<CancellationToken>> = Mutex::new(None);

struct WakeGuard(CancellationToken);
impl Drop for WakeGuard {
    fn drop(&mut self) {
        self.0.cancel();
        if let Ok(mut active) = DUE_CANCEL.lock() {
            active.take();
        }
    }
}

fn events() -> &'static Mutex<Vec<String>> {
    EVENTS.get_or_init(|| Mutex::new(Vec::new()))
}

struct QueueSink;

impl EventSink for QueueSink {
    fn emit(&self, event: Event) {
        if let Ok(text) = serde_json::to_string(&event) {
            let mut q = events().lock().unwrap();
            if q.len() >= 2000 {
                q.drain(0..500);
            }
            q.push(text);
        }
    }
}

fn to_c_string(s: String) -> *mut c_char {
    match CString::new(s) {
        Ok(c) => c.into_raw(),
        Err(_) => CString::new(r#"{"ok":false,"error":"返回值包含 NUL 字符"}"#)
            .unwrap()
            .into_raw(),
    }
}

fn err(msg: impl Into<String>) -> Value {
    json!({"ok": false, "error": msg.into()})
}

fn ok(data: Value) -> Value {
    json!({"ok": true, "data": data})
}

fn context() -> Result<&'static AppCtx, Value> {
    CTX.get().ok_or_else(|| err("尚未初始化，请先调用 init"))
}

fn parse_args(raw: &str) -> Result<Value, Value> {
    if raw.trim().is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_str(raw).map_err(|e| err(format!("参数不是合法 JSON: {e}")))
}

fn get_str(v: &Value, key: &str) -> Option<String> {
    v.get(key)
        .and_then(|x| x.as_str())
        .map(|s| s.to_string())
        .filter(|s| !s.is_empty())
}

fn get_u64(v: &Value, key: &str, default: u64) -> u64 {
    v.get(key).and_then(|x| x.as_u64()).unwrap_or(default)
}

fn get_bool(v: &Value, key: &str, default: bool) -> bool {
    v.get(key).and_then(|x| x.as_bool()).unwrap_or(default)
}

/// 初始化：数据目录、数据库、凭据、引擎。
fn init(args: &Value) -> Value {
    let _init = INIT_LOCK.lock().unwrap();
    let Some(dir) = get_str(args, "dataDir") else {
        return err("缺少 dataDir");
    };
    if let Some(ctx) = CTX.get() {
        return if PathBuf::from(&dir).canonicalize().ok().as_ref() == Some(&ctx.paths.data_dir) {
            ok(json!({"already": true}))
        } else {
            err("核心已使用另一数据目录初始化")
        };
    }
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime")
    });
    let ctx = match Runtime::open(Some(PathBuf::from(dir))) {
        Ok(ctx) => ctx,
        Err(error) => return err(error.to_string()),
    };
    let data = json!({"dataDir": ctx.paths.data_dir, "db": ctx.paths.db_path(), "version": env!("CARGO_PKG_VERSION")});
    let _ = CTX.set(ctx);
    ok(data)
}

fn list_accounts() -> Value {
    let ctx = match context() {
        Ok(c) => c,
        Err(e) => return e,
    };
    match ctx.db.list_accounts() {
        Ok(list) => ok(json!(list
            .iter()
            .map(|a| json!({
                "id": a.id,
                "kind": a.kind.as_str(),
                "kindLabel": a.kind.display_name(),
                "maturity": format!("{:?}", a.kind.maturity()).to_lowercase(),
                "label": a.label,
                "endpoint": a.endpoint,
                "enabled": a.enabled,
            }))
            .collect::<Vec<_>>())),
        Err(e) => err(e.to_string()),
    }
}

fn add_account(args: &Value) -> Value {
    let ctx = match context() {
        Ok(ctx) => ctx,
        Err(e) => return e,
    };
    let input = match serde_json::from_value::<AddAccountInput>(args.clone()) {
        Ok(input) => input,
        Err(e) => return err(e.to_string()),
    };
    match ctx.add_account(input) {
        Ok(account) => ok(json!({"id": account.id, "label": account.label})),
        Err(e) => err(e.to_string()),
    }
}

fn list_jobs() -> Value {
    let ctx = match context() {
        Ok(c) => c,
        Err(e) => return e,
    };
    let jobs = match ctx.db.list_jobs() {
        Ok(j) => j,
        Err(e) => return err(e.to_string()),
    };
    let accounts = ctx.db.list_accounts().unwrap_or_default();
    let out: Vec<Value> = jobs
        .iter()
        .map(|j| {
            let account = accounts.iter().find(|a| a.id == j.provider_id);
            let last = ctx.db.list_snapshots(&j.id, 1).ok().and_then(|items| items.into_iter().next());
            json!({
                "id": j.id,
                "name": j.name,
                "providerId": j.provider_id,
                "providerLabel": account.map(|a| a.label.clone()).unwrap_or_default(),
                "localRoot": j.local_root.display().to_string(),
                "remoteRoot": j.remote_root,
                "schedule": format!("{:?}", j.schedule).to_lowercase(),
                "scheduleText": j.schedule.describe(),
                "deleteMode": match j.policy.delete_mode { DeleteMode::Versioned => "versioned", DeleteMode::Mirror => "mirror" },
                "enabled": j.enabled,
                "readOnly": j.repository.as_ref().is_some_and(|r| r.read_only),
                "snapshotCount": ctx.db.count_snapshots(&j.id).unwrap_or(0),
                "lastSnapshot": last.map(|s| json!({
                    "id": s.id,
                    "createdAt": s.created_at.to_rfc3339(),
                    "status": format!("{:?}", s.status).to_lowercase(),
                    "summary": s.stats.summary(),
                })),
            })
        })
        .collect();
    ok(json!(out))
}

fn create_job(args: &Value) -> Value {
    let ctx = match context() {
        Ok(ctx) => ctx,
        Err(e) => return e,
    };
    let input = match serde_json::from_value::<CreateJobInput>(args.clone()) {
        Ok(input) => input,
        Err(e) => return err(e.to_string()),
    };
    match ctx.create_job(input) {
        Ok(job) => ok(json!({"id": job.id, "name": job.name, "remoteRoot": job.remote_root})),
        Err(e) => err(e.to_string()),
    }
}

fn run_job(args: &Value) -> Value {
    let ctx = match context() {
        Ok(c) => c,
        Err(e) => return e,
    };
    let Some(job_id) = get_str(args, "jobId") else {
        return err("缺少 jobId");
    };
    let token = CancellationToken::new();
    let run_id = get_str(args, "runId").unwrap_or_else(|| ulid::Ulid::new().to_string());
    let rt = RT.get().expect("runtime");
    let result = rt.block_on(ctx.run_backup_id(
        &job_id,
        RunOptions {
            trigger: mysync_core::Trigger::Manual,
            dry_run: get_bool(args, "dryRun", false),
            verify_remote: get_bool(args, "verifyRemote", false),
            cancel: token,
            ..Default::default()
        },
        Arc::new(QueueSink),
        &run_id,
    ));
    match result {
        Ok(report) => ok(json!({
            "snapshotId": report.snapshot_id,
            "status": format!("{:?}", report.status).to_lowercase(),
            "summary": report.stats.summary(),
            "uploadedFiles": report.stats.uploaded_files,
            "uploadedBytes": report.stats.uploaded_bytes,
            "failedFiles": report.stats.failed_files,
            "failures": report.failures.iter().map(|(p, e)| json!({"path": p, "error": e})).collect::<Vec<_>>(),
        })),
        Err(e) => err(e.to_string()),
    }
}

fn cancel_job(args: &Value) -> Value {
    let ctx = match context() {
        Ok(c) => c,
        Err(e) => return e,
    };
    let Some(job_id) = get_str(args, "jobId") else {
        return err("缺少 jobId");
    };
    match ctx.cancel_task(&job_id) {
        Ok(true) => ok(json!(null)),
        Ok(false) => err("该任务没有在运行"),
        Err(e) => err(e.to_string()),
    }
}

fn list_snapshots(args: &Value) -> Value {
    let ctx = match context() {
        Ok(c) => c,
        Err(e) => return e,
    };
    let Some(job_id) = get_str(args, "jobId") else {
        return err("缺少 jobId");
    };
    let limit = get_u64(args, "limit", 50) as u32;
    match ctx.db.list_snapshots(&job_id, limit) {
        Ok(list) => ok(json!(list
            .iter()
            .map(|s| json!({
                "id": s.id,
                "createdAt": s.created_at.to_rfc3339(),
                "status": format!("{:?}", s.status).to_lowercase(),
                "summary": s.stats.summary(),
                "uploadedFiles": s.stats.uploaded_files,
                "uploadedBytes": s.stats.uploaded_bytes,
                "failedFiles": s.stats.failed_files,
            }))
            .collect::<Vec<_>>())),
        Err(e) => err(e.to_string()),
    }
}

fn restore_job(args: &Value) -> Value {
    let ctx = match context() {
        Ok(c) => c,
        Err(e) => return e,
    };
    let (Some(job_id), Some(dest)) = (get_str(args, "jobId"), get_str(args, "dest")) else {
        return err("缺少 jobId / dest");
    };
    let rt = RT.get().expect("runtime");
    let run_id = get_str(args, "runId").unwrap_or_else(|| ulid::Ulid::new().to_string());
    let result = rt.block_on(ctx.restore_id(
        &job_id,
        RestoreOptions {
            snapshot_id: get_str(args, "snapshotId"),
            dest: PathBuf::from(dest),
            only: get_str(args, "only"),
            overwrite: get_bool(args, "overwrite", false),
            verify: true,
            cancel: CancellationToken::new(),
        },
        Arc::new(QueueSink),
        &run_id,
    ));
    match result {
        Ok(r) => ok(json!({
            "snapshotId": r.snapshot_id,
            "files": r.files,
            "bytes": r.bytes,
            "skipped": r.skipped,
            "failedFiles": r.failed.len(),
            "message": restore::summarize(&r),
        })),
        Err(e) => err(e.to_string()),
    }
}

fn poll_events() -> Value {
    let mut q = events().lock().unwrap();
    let drained: Vec<Value> = q
        .drain(..)
        .filter_map(|s| serde_json::from_str(&s).ok())
        .collect();
    ok(json!(drained))
}

fn dispatch(method: &str, args: &Value) -> Value {
    match method {
        "init" => init(args),
        "version" => ok(json!({"version": env!("CARGO_PKG_VERSION")})),
        "list_accounts" => list_accounts(),
        "add_account" => add_account(args),
        "delete_account" => {
            let ctx = match context() {
                Ok(c) => c,
                Err(e) => return e,
            };
            match get_str(args, "id") {
                Some(id) => match ctx.delete_account(&id) {
                    Ok(()) => ok(json!(null)),
                    Err(e) => err(e.to_string()),
                },
                None => err("缺少 id"),
            }
        }
        "list_jobs" => list_jobs(),
        "create_job" => create_job(args),
        "delete_job" => {
            let ctx = match context() {
                Ok(c) => c,
                Err(e) => return e,
            };
            match get_str(args, "id") {
                Some(id) => match ctx.delete_job(&id) {
                    Ok(()) => ok(json!(null)),
                    Err(e) => err(e.to_string()),
                },
                None => err("缺少 id"),
            }
        }
        "run_job" => run_job(args),
        "run_due" => {
            let ctx = match context() {
                Ok(c) => c,
                Err(e) => return e,
            };
            let run_id = get_str(args, "runId").unwrap_or_else(|| ulid::Ulid::new().to_string());
            if ulid::Ulid::from_string(&run_id).is_err() {
                return err("runId 必须是 ULID");
            }
            let cancel = CancellationToken::new();
            {
                let mut active = DUE_CANCEL.lock().unwrap();
                if active.is_some() {
                    return err("调度正在运行");
                }
                *active = Some(cancel.clone());
            }
            let _wake = WakeGuard(cancel.clone());
            let result = RT.get().unwrap().block_on(async {
                if ctx.db.get_document::<bool>("cancel", &run_id)?.unwrap_or(false) { cancel.cancel(); }
                let db = ctx.db.clone();
                let watch_cancel = cancel.clone();
                tokio::spawn(async move {
                    while !watch_cancel.is_cancelled() {
                        if db.get_document::<bool>("cancel", &run_id).map(|value| value.unwrap_or(false)).unwrap_or(true) { watch_cancel.cancel(); break; }
                        tokio::select! {
                            _ = watch_cancel.cancelled() => break,
                            _ = tokio::time::sleep(std::time::Duration::from_millis(300)) => {}
                        }
                    }
                });
                match mysync_hub::agent::Agent::load(ctx.clone(), cancel.child_token()) {
                    Ok(Some(agent)) => {
                        if let Err(error) = agent.run_once().await { tracing::warn!(%error, "Hub wakeup unavailable; continuing local schedules"); }
                    }
                    Ok(None) => {},
                    Err(error) => tracing::debug!(%error, "Agent is not available for this wakeup"),
                }
                ctx.run_due(Arc::new(QueueSink), cancel).await
            });
            match result {
                Ok(results) => ok(json!(results)),
                Err(e) => err(e.to_string()),
            }
        }
        "cancel_all" => {
            let ctx = match context() {
                Ok(c) => c,
                Err(e) => return e,
            };
            if let Some(token) = DUE_CANCEL.lock().unwrap().as_ref() {
                token.cancel();
            }
            match ctx.cancel_all() {
                Ok(()) => ok(json!(null)),
                Err(e) => err(e.to_string()),
            }
        }
        "list_runs" => {
            let ctx = match context() {
                Ok(c) => c,
                Err(e) => return e,
            };
            match ctx
                .db
                .list_runs::<mysync_runtime::RunRecord>(get_str(args, "jobId").as_deref(), 100)
            {
                Ok(runs) => ok(json!(runs)),
                Err(e) => err(e.to_string()),
            }
        }
        "events_after" => {
            let ctx = match context() {
                Ok(c) => c,
                Err(e) => return e,
            };
            match ctx.db.events_after(get_u64(args, "after", 0), 500) {
                Ok(events) => ok(json!(events)),
                Err(e) => err(e.to_string()),
            }
        }
        "cancel_job" => cancel_job(args),
        "list_snapshots" => list_snapshots(args),
        "restore" => restore_job(args),
        "poll_events" => poll_events(),
        _ => extended(method, args),
    }
}

fn serialized<T: serde::Serialize, E: std::fmt::Display>(result: Result<T, E>) -> Value {
    match result {
        Ok(data) => ok(json!(data)),
        Err(error) => err(error.to_string()),
    }
}

fn extended(method: &str, args: &Value) -> Value {
    let ctx = match context() {
        Ok(ctx) => ctx,
        Err(error) => return error,
    };
    match method {
        "new_run_id" => ok(json!(ulid::Ulid::new().to_string())),
        "cancel_run" => match get_str(args, "runId") {
            Some(id) => serialized(ctx.cancel_run(&id)),
            None => err("缺少 runId"),
        },
        "provider_schema" => {
            let Some(kind) =
                get_str(args, "kind").and_then(|s| mysync_core::ProviderKind::parse(&s))
            else {
                return err("未知网盘类型");
            };
            ok(
                json!({"credentials": mysync_providers::credential_fields(kind), "extras": mysync_providers::extra_fields(kind)}),
            )
        }
        "device_id" => serialized(ctx.db.device_id()),
        "list_sync_tasks" => serialized(ctx.list_sync_tasks()),
        "create_sync_task" => {
            match serde_json::from_value::<mysync_runtime::CreateSyncInput>(args.clone()) {
                Ok(input) => serialized(ctx.create_sync_task(input)),
                Err(error) => err(error.to_string()),
            }
        }
        "run_sync_task" => {
            let Some(id) = get_str(args, "id") else {
                return err("缺少 id");
            };
            let run_id = get_str(args, "runId").unwrap_or_else(|| ulid::Ulid::new().to_string());
            serialized(RT.get().unwrap().block_on(ctx.run_sync_id(
                &id,
                mysync_runtime::SyncOptions {
                    dry_run: get_bool(args, "dryRun", false),
                    ..Default::default()
                },
                mysync_core::Trigger::Manual,
                Arc::new(QueueSink),
                &run_id,
            )))
        }
        "mkdir_remote" => {
            let (Some(id), Some(path)) = (get_str(args, "accountId"), get_str(args, "path")) else {
                return err("缺少 accountId/path");
            };
            let path = match mysync_core::path::normalize_remote(&path) {
                Ok(path) => path,
                Err(error) => return err(error.to_string()),
            };
            let (_lock, provider) = match ctx.provider(&id) {
                Ok(parts) => parts,
                Err(error) => return err(error.to_string()),
            };
            serialized(RT.get().unwrap().block_on(provider.ensure_dir(&path)))
        }
        "delete_sync_task" => {
            let Some(id) = get_str(args, "id") else {
                return err("缺少 id");
            };
            serialized(ctx.delete_sync_task(&id))
        }
        "discover_repositories" => {
            let Some(id) = get_str(args, "accountId") else {
                return err("缺少 accountId");
            };
            let root = get_str(args, "root").unwrap_or_else(|| "/".into());
            let (_lock, provider) = match ctx.provider(&id) {
                Ok(parts) => parts,
                Err(error) => return err(error.to_string()),
            };
            serialized(
                RT.get()
                    .unwrap()
                    .block_on(mysync_engine::repository::discover(
                        provider.as_ref(),
                        &root,
                        &CancellationToken::new(),
                    )),
            )
        }
        "import_repository" => {
            let (Some(id), Some(root), Some(dest)) = (
                get_str(args, "accountId"),
                get_str(args, "root"),
                get_str(args, "dest"),
            ) else {
                return err("缺少 accountId/root/dest");
            };
            let _lock = match ctx.task_lock("configuration") {
                Ok(lock) => lock,
                Err(error) => return err(error.to_string()),
            };
            serialized(
                RT.get()
                    .unwrap()
                    .block_on(mysync_engine::repository::import(
                        &ctx.engine,
                        &id,
                        &root,
                        dest.into(),
                        &CancellationToken::new(),
                    )),
            )
        }
        "agent_status" => serialized(
            ctx.db
                .get_document::<mysync_hub::agent::AgentConfig>("hub_agent_config", "self"),
        ),
        "configure_agent" => {
            let (Some(url), Some(token)) = (get_str(args, "url"), get_str(args, "token")) else {
                return err("缺少 url/token");
            };
            let allowed_tasks: Vec<String> = match serde_json::from_value(
                args.get("allowedTasks").cloned().unwrap_or(json!([])),
            ) {
                Ok(ids) => ids,
                Err(error) => return err(error.to_string()),
            };
            let device_id = match ctx.db.device_id() {
                Ok(id) => id,
                Err(error) => return err(error.to_string()),
            };
            serialized(mysync_hub::agent::configure(
                ctx,
                mysync_hub::agent::AgentConfig {
                    url,
                    device_id,
                    allowed_tasks,
                    allow_insecure_http: false,
                },
                token.trim(),
            ))
        }
        _ => err(format!("未知方法：{method}")),
    }
}

fn dispatch_json(method: &str, raw_args: &str) -> String {
    let args = match parse_args(raw_args) {
        Ok(v) => v,
        Err(e) => return e.to_string(),
    };
    dispatch(method, &args).to_string()
}

/// 返回库版本。调用方负责用 `mysync_free_string` 释放。
#[no_mangle]
pub extern "C" fn mysync_version() -> *mut c_char {
    to_c_string(
        serde_json::to_string(&json!({
            "ok": true,
            "data": {"version": env!("CARGO_PKG_VERSION"), "abi": 1}
        }))
        .unwrap_or_default(),
    )
}

/// 统一入口：`method` 与 `args_json` 都是 UTF-8 C 字符串。
///
/// # Safety
/// Non-null arguments must point to valid NUL-terminated strings for this call.
#[no_mangle]
pub unsafe extern "C" fn mysync_call(
    method: *const c_char,
    args_json: *const c_char,
) -> *mut c_char {
    let method = unsafe {
        if method.is_null() {
            return to_c_string(err("method 为空").to_string());
        }
        CStr::from_ptr(method).to_string_lossy().to_string()
    };
    let raw_args = unsafe {
        if args_json.is_null() {
            String::new()
        } else {
            CStr::from_ptr(args_json).to_string_lossy().to_string()
        }
    };
    let response = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dispatch_json(&method, &raw_args)
    }))
    .unwrap_or_else(|_| err("核心发生 panic，已兜住（请上报日志）").to_string());
    to_c_string(response)
}

/// # Safety
/// `ptr` must be null or an unfreed string returned by this library, exactly once.
#[no_mangle]
pub unsafe extern "C" fn mysync_free_string(ptr: *mut c_char) {
    if ptr.is_null() {
        return;
    }
    unsafe {
        drop(CString::from_raw(ptr));
    }
}

// ---------------- JNI（Android）----------------
//
// Kotlin 侧：
//   object Native {
//       init { System.loadLibrary("mysync_ffi") }
//       external fun call(method: String, args: String): String
//       external fun version(): String
//   }
// 方法名必须与 Native 的类路径一致：app.mysync.core.Native

#[no_mangle]
pub extern "system" fn Java_app_mysync_core_Native_call<'local>(
    mut env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
    method: jni::objects::JString<'local>,
    args: jni::objects::JString<'local>,
) -> jni::sys::jstring {
    let m: String = match env.get_string(&method) {
        Ok(s) => s.into(),
        Err(_) => return std::ptr::null_mut(),
    };
    let a: String = match env.get_string(&args) {
        Ok(s) => s.into(),
        Err(_) => return std::ptr::null_mut(),
    };
    let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| dispatch_json(&m, &a)))
        .unwrap_or_else(|_| err("核心发生 panic").to_string());
    match env.new_string(out) {
        Ok(s) => s.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

#[no_mangle]
pub extern "system" fn Java_app_mysync_core_Native_version<'local>(
    env: jni::JNIEnv<'local>,
    _class: jni::objects::JClass<'local>,
) -> jni::sys::jstring {
    let v = serde_json::to_string(&json!({
        "ok": true,
        "data": {"version": env!("CARGO_PKG_VERSION"), "abi": 1}
    }))
    .unwrap_or_default();
    match env.new_string(v) {
        Ok(s) => s.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}
