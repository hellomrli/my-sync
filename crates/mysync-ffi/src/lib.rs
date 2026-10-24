//! C ABI 桥接层：Android（JNI）/ 其它语言客户端通过「JSON in → JSON out」调用同一套核心。
//!
//! 约定：
//! - 先调 `mysync_call("init", {"dataDir": "/data/..."})`；
//! - 其它方法返回 `{"ok": true, "data": ...}` 或 `{"ok": false, "error": "..."}`；
//! - 进度事件用 `poll_events` 轮询（每次取走并清空），避免跨语言回调；
//! - 所有返回的字符串必须用 `mysync_free_string` 释放。

use mysync_core::{
    path as core_path, BackupPolicy, DeleteMode, Event, EventSink, FilterRules, Job,
    ProviderAccount, ProviderKind, Schedule, Secret, SecretStore,
};
use mysync_engine::{
    engine::{BackupEngine, ProviderFactory, RunOptions},
    restore::{self, RestoreOptions},
};
use mysync_index::Db;
use mysync_providers::ProviderDeps;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::ffi::{c_char, CStr, CString};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use tokio_util::sync::CancellationToken;

struct AppCtx {
    db: Arc<Db>,
    secrets: Arc<dyn SecretStore>,
    engine: Arc<BackupEngine>,
    running: Mutex<HashMap<String, CancellationToken>>,
}

static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
static CTX: OnceLock<AppCtx> = OnceLock::new();
static EVENTS: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
static INITIALIZED: AtomicBool = AtomicBool::new(false);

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
    if INITIALIZED.load(Ordering::SeqCst) {
        return ok(json!({"already": true}));
    }
    let Some(dir) = get_str(args, "dataDir") else {
        return err("缺少 dataDir");
    };
    let rt = RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime")
    });
    let _ = rt;

    let paths = match mysync_core::config::AppPaths::resolve(Some(PathBuf::from(&dir))) {
        Ok(p) => p,
        Err(e) => return err(e.to_string()),
    };
    if let Err(e) = paths.ensure() {
        return err(e.to_string());
    }
    let db = match Db::open(&paths.db_path()) {
        Ok(d) => Arc::new(d),
        Err(e) => return err(e.to_string()),
    };
    let secrets: Arc<dyn SecretStore> = match mysync_core::secret::FileSecretStore::open(paths.secrets_path()) {
        Ok(s) => Arc::new(s),
        Err(e) => return err(e.to_string()),
    };
    let deps = Arc::new(ProviderDeps::new(secrets.clone()));
    let factory: ProviderFactory =
        Arc::new(move |acc: &ProviderAccount| mysync_providers::build(acc, &deps));
    let engine = Arc::new(BackupEngine::new(
        db.clone(),
        secrets.clone(),
        factory,
        paths.data_dir.clone(),
    ));
    let _ = CTX.set(AppCtx {
        db,
        secrets,
        engine,
        running: Mutex::new(HashMap::new()),
    });
    INITIALIZED.store(true, Ordering::SeqCst);
    ok(json!({
        "dataDir": paths.data_dir.display().to_string(),
        "db": paths.db_path().display().to_string(),
        "version": env!("CARGO_PKG_VERSION"),
    }))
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
        Ok(c) => c,
        Err(e) => return e,
    };
    let Some(kind) = get_str(args, "kind").and_then(|k| ProviderKind::parse(&k)) else {
        return err("未知网盘类型");
    };
    let label = get_str(args, "label").unwrap_or_else(|| kind.display_name().to_string());
    let mut account = ProviderAccount::new(kind, label);
    account.endpoint = get_str(args, "endpoint");
    if let Some(extra) = args.get("extras").and_then(|v| v.as_object()) {
        account.extra = Value::Object(extra.clone());
    }
    let mut secret = Secret::new();
    if let Some(obj) = args.get("secrets").and_then(|v| v.as_object()) {
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                if !s.is_empty() {
                    secret.set(k.clone(), s);
                }
            }
        }
    }
    if let Err(missing) = mysync_providers::validate_credentials(&account, &secret) {
        return err(format!("还缺：{}", missing.join("、")));
    }
    if let Err(e) = ctx.secrets.set(&account.id, &secret) {
        return err(e.to_string());
    }
    if let Err(e) = ctx.db.upsert_account(&account) {
        return err(e.to_string());
    }
    ok(json!({"id": account.id, "label": account.label}))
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
            let last = ctx
                .db
                .latest_ok_snapshot(&j.id)
                .ok()
                .flatten()
                .map(|(s, _)| s);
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
        Ok(c) => c,
        Err(e) => return e,
    };
    let (Some(name), Some(provider_id), Some(local_root), Some(remote_root)) = (
        get_str(args, "name"),
        get_str(args, "providerId"),
        get_str(args, "localRoot"),
        get_str(args, "remoteRoot"),
    ) else {
        return err("缺少 name / providerId / localRoot / remoteRoot");
    };
    if !PathBuf::from(&local_root).is_dir() {
        return err(format!("本地目录不存在：{local_root}"));
    }
    let remote = match core_path::normalize_remote(&remote_root) {
        Ok(r) => r,
        Err(e) => return err(e.to_string()),
    };
    if remote == "/" {
        return err("请选择网盘子目录");
    }
    let schedule = match get_str(args, "schedule") {
        Some(s) => match Schedule::parse(&s) {
            Ok(s) => s,
            Err(e) => return err(e),
        },
        None => Schedule::Manual,
    };
    let mut excludes = Vec::new();
    if let Some(arr) = args.get("excludes").and_then(|v| v.as_array()) {
        for e in arr {
            if let Some(s) = e.as_str() {
                excludes.push(s.to_string());
            }
        }
    }
    let now = chrono::Utc::now();
    let job = Job {
        id: ulid::Ulid::new().to_string(),
        name,
        provider_id,
        local_root: PathBuf::from(local_root),
        remote_root: remote,
        filter: FilterRules {
            excludes,
            ..Default::default()
        },
        schedule,
        policy: BackupPolicy {
            delete_mode: if get_str(args, "deleteMode").as_deref() == Some("mirror") {
                DeleteMode::Mirror
            } else {
                DeleteMode::Versioned
            },
            keep_snapshots: get_u64(args, "keepSnapshots", 30) as u32,
            parallel: get_u64(args, "parallel", 3) as usize,
            ..Default::default()
        },
        enabled: true,
        created_at: now,
        updated_at: now,
    };
    match ctx.db.upsert_job(&job) {
        Ok(()) => ok(json!({"id": job.id, "name": job.name})),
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
    {
        let mut running = ctx.running.lock().unwrap();
        if running.contains_key(&job_id) {
            return err("该任务正在运行");
        }
        running.insert(job_id.clone(), token.clone());
    }
    let rt = RT.get().expect("runtime");
    let result = rt.block_on(ctx.engine.run(
        &job_id,
        RunOptions {
            trigger: mysync_core::Trigger::Manual,
            dry_run: get_bool(args, "dryRun", false),
            verify_remote: get_bool(args, "verifyRemote", false),
            cancel: token,
            ..Default::default()
        },
        Arc::new(QueueSink),
    ));
    ctx.running.lock().unwrap().remove(&job_id);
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
    let running = ctx.running.lock().unwrap();
    match running.get(&job_id) {
        Some(t) => {
            t.cancel();
            ok(json!(null))
        }
        None => err("该任务没有在运行"),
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
    let result = rt.block_on(restore::restore(
        &ctx.engine,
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
                Some(id) => {
                    let _ = ctx.db.delete_account(&id);
                    let _ = ctx.secrets.delete(&id);
                    ok(json!(null))
                }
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
                Some(id) => match ctx.db.delete_job(&id) {
                    Ok(()) => ok(json!(null)),
                    Err(e) => err(e.to_string()),
                },
                None => err("缺少 id"),
            }
        }
        "run_job" => run_job(args),
        "cancel_job" => cancel_job(args),
        "list_snapshots" => list_snapshots(args),
        "restore" => restore_job(args),
        "poll_events" => poll_events(),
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
#[no_mangle]
pub extern "C" fn mysync_call(method: *const c_char, args_json: *const c_char) -> *mut c_char {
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

#[no_mangle]
pub extern "C" fn mysync_free_string(ptr: *mut c_char) {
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
