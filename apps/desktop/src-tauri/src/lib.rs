//! Tauri 命令层：把核心引擎包装成 UI 可调用的接口，并把进度事件推给前端。
//!
//! 这里刻意不写业务逻辑——所有备份语义都在 mysync-engine 里，桌面端只是外壳。

use chrono::{DateTime, Utc};
use mysync_core::{
    path as core_path, util, BackupPolicy, DeleteMode, Event, EventSink, FilterRules, Job,
    ProviderAccount, ProviderKind, Schedule, Secret, SecretStore, SnapshotStatus,
    Trigger,
};
use mysync_engine::{
    engine::{BackupEngine, ProviderFactory, RunOptions},
    restore::{self, RestoreOptions},
};
use mysync_index::Db;
use mysync_providers::{credential_fields, extra_fields, ProviderDeps};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tauri::{AppHandle, Emitter, State};
use tokio_util::sync::CancellationToken;

// ---------------- DTO ----------------

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountDto {
    pub id: String,
    pub kind: String,
    pub kind_label: String,
    pub maturity: String,
    pub maturity_label: String,
    pub label: String,
    pub endpoint: Option<String>,
    pub enabled: bool,
    pub created_at: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldDto {
    pub key: String,
    pub label: String,
    pub secret: bool,
    pub required: bool,
    pub placeholder: String,
    pub help: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaDto {
    pub kind: String,
    pub display_name: String,
    pub maturity: String,
    pub maturity_label: String,
    pub credential_fields: Vec<FieldDto>,
    pub extra_fields: Vec<FieldDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotDto {
    pub id: String,
    pub created_at: String,
    pub status: String,
    pub trigger: String,
    pub summary: String,
    pub uploaded_files: u64,
    pub uploaded_bytes: u64,
    pub failed_files: u64,
    pub total_files: u64,
    pub manifest_remote: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobDto {
    pub id: String,
    pub name: String,
    pub provider_id: String,
    pub provider_label: String,
    pub provider_kind: String,
    pub local_root: String,
    pub remote_root: String,
    pub schedule: String,
    pub schedule_text: String,
    pub enabled: bool,
    pub delete_mode: String,
    pub parallel: usize,
    pub local_exists: bool,
    pub snapshot_count: u64,
    pub last_snapshot: Option<SnapshotDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteEntryDto {
    pub path: String,
    pub name: String,
    pub kind: String,
    pub size: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderTestDto {
    pub ok: bool,
    pub message: String,
    pub capabilities: Vec<String>,
    pub quota_used: Option<u64>,
    pub quota_total: Option<u64>,
    pub entries: Vec<RemoteEntryDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FailureDto {
    pub path: String,
    pub error: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunReportDto {
    pub snapshot_id: String,
    pub status: String,
    pub summary: String,
    pub uploaded_files: u64,
    pub uploaded_bytes: u64,
    pub failed_files: u64,
    pub duration_ms: u64,
    pub failures: Vec<FailureDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreReportDto {
    pub snapshot_id: String,
    pub files: u64,
    pub bytes: u64,
    pub skipped: u64,
    pub failed_files: u64,
    pub message: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddAccountInput {
    pub kind: String,
    pub label: String,
    pub endpoint: Option<String>,
    #[serde(default)]
    pub secrets: HashMap<String, String>,
    #[serde(default)]
    pub extras: HashMap<String, String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateJobInput {
    pub name: String,
    pub provider_id: String,
    pub local_root: String,
    pub remote_root: String,
    #[serde(default = "default_schedule")]
    pub schedule: String,
    #[serde(default)]
    pub excludes: Vec<String>,
    #[serde(default)]
    pub includes: Vec<String>,
    #[serde(default = "default_delete_mode")]
    pub delete_mode: String,
    #[serde(default = "default_keep")]
    pub keep_snapshots: u32,
    #[serde(default = "default_parallel")]
    pub parallel: usize,
}

fn default_schedule() -> String {
    "manual".into()
}
fn default_delete_mode() -> String {
    "versioned".into()
}
fn default_keep() -> u32 {
    30
}
fn default_parallel() -> usize {
    3
}

// ---------------- 状态 ----------------

pub struct AppState {
    pub db: Arc<Db>,
    pub secrets: Arc<dyn SecretStore>,
    pub engine: Arc<BackupEngine>,
    pub data_dir: PathBuf,
    pub running: Mutex<HashMap<String, CancellationToken>>,
}

#[derive(Clone)]
struct TauriSink {
    app: AppHandle,
}

impl EventSink for TauriSink {
    fn emit(&self, event: Event) {
        let _ = self.app.emit("mysync://event", &event);
    }
}

fn account_dto(a: &ProviderAccount) -> AccountDto {
    AccountDto {
        id: a.id.clone(),
        kind: a.kind.as_str().into(),
        kind_label: a.kind.display_name().into(),
        maturity: format!("{:?}", a.kind.maturity()).to_lowercase(),
        maturity_label: a.kind.maturity().label().into(),
        label: a.label.clone(),
        endpoint: a.endpoint.clone(),
        enabled: a.enabled,
        created_at: a.created_at.to_rfc3339(),
    }
}

fn snapshot_dto(s: &mysync_core::Snapshot) -> SnapshotDto {
    SnapshotDto {
        id: s.id.clone(),
        created_at: s.created_at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string(),
        status: match s.status {
            SnapshotStatus::Running => "running",
            SnapshotStatus::Ok => "ok",
            SnapshotStatus::Failed => "failed",
            SnapshotStatus::Cancelled => "cancelled",
        }
        .into(),
        trigger: s.trigger.as_str().into(),
        summary: s.stats.summary(),
        uploaded_files: s.stats.uploaded_files,
        uploaded_bytes: s.stats.uploaded_bytes,
        failed_files: s.stats.failed_files,
        total_files: s.stats.scanned_files,
        manifest_remote: s.manifest_remote.clone(),
    }
}

fn job_dto(
    job: &Job,
    account: Option<&ProviderAccount>,
    snapshot_count: u64,
    last: Option<&mysync_core::Snapshot>,
) -> JobDto {
    JobDto {
        id: job.id.clone(),
        name: job.name.clone(),
        provider_id: job.provider_id.clone(),
        provider_label: account.map(|a| a.label.clone()).unwrap_or_else(|| "（已删除）".into()),
        provider_kind: account
            .map(|a| a.kind.display_name().to_string())
            .unwrap_or_default(),
        local_root: job.local_root.display().to_string(),
        remote_root: job.remote_root.clone(),
        schedule: format!("{:?}", job.schedule).to_lowercase(),
        schedule_text: job.schedule.describe(),
        enabled: job.enabled,
        delete_mode: match job.policy.delete_mode {
            DeleteMode::Versioned => "versioned".into(),
            DeleteMode::Mirror => "mirror".into(),
        },
        parallel: job.policy.parallel,
        local_exists: job.local_root.is_dir(),
        snapshot_count,
        last_snapshot: last.map(snapshot_dto),
    }
}

fn build_state() -> Result<AppState, String> {
    let paths = mysync_core::config::AppPaths::resolve(None).map_err(|e| e.to_string())?;
    paths.ensure().map_err(|e| e.to_string())?;
    let db = Arc::new(Db::open(&paths.db_path()).map_err(|e| e.to_string())?);
    let secrets: Arc<dyn SecretStore> = Arc::new(
        mysync_core::secret::FileSecretStore::open(paths.secrets_path())
            .map_err(|e| e.to_string())?,
    );
    let deps = Arc::new(ProviderDeps::new(secrets.clone()));
    let factory: ProviderFactory =
        Arc::new(move |acc: &ProviderAccount| mysync_providers::build(acc, &deps));
    let engine = Arc::new(BackupEngine::new(
        db.clone(),
        secrets.clone(),
        factory,
        paths.data_dir.clone(),
    ));
    Ok(AppState {
        db,
        secrets,
        engine,
        data_dir: paths.data_dir,
        running: Mutex::new(HashMap::new()),
    })
}

// ---------------- 命令 ----------------

#[tauri::command]
fn app_info(state: State<'_, AppState>) -> serde_json::Value {
    serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "dataDir": state.data_dir.display().to_string(),
        "dbPath": state.db_path_for_ui(),
    })
}

impl AppState {
    fn db_path_for_ui(&self) -> String {
        self.data_dir.join("mysync.db").display().to_string()
    }
}

#[tauri::command]
fn provider_kinds() -> Vec<SchemaDto> {
    ProviderKind::all()
        .iter()
        .map(|k| schema_for(*k))
        .collect()
}

fn schema_for(kind: ProviderKind) -> SchemaDto {
    let map = |f: mysync_providers::FieldSpec| FieldDto {
        key: f.key.into(),
        label: f.label.into(),
        secret: f.secret,
        required: f.required,
        placeholder: f.placeholder.into(),
        help: f.help.into(),
    };
    SchemaDto {
        kind: kind.as_str().into(),
        display_name: kind.display_name().into(),
        maturity: match kind.maturity() {
            mysync_core::Maturity::Official => "official".into(),
            mysync_core::Maturity::Unofficial => "unofficial".into(),
        },
        maturity_label: kind.maturity().label().into(),
        credential_fields: credential_fields(kind).into_iter().map(map).collect(),
        extra_fields: extra_fields(kind).into_iter().map(map).collect(),
    }
}

#[tauri::command]
fn schema(kind: String) -> Result<SchemaDto, String> {
    let kind = ProviderKind::parse(&kind).ok_or_else(|| format!("未知网盘类型: {kind}"))?;
    Ok(schema_for(kind))
}

#[tauri::command]
fn list_accounts(state: State<'_, AppState>) -> Result<Vec<AccountDto>, String> {
    let accounts = state.db.list_accounts().map_err(|e| e.to_string())?;
    Ok(accounts.iter().map(account_dto).collect())
}

#[tauri::command]
fn add_account(state: State<'_, AppState>, input: AddAccountInput) -> Result<AccountDto, String> {
    let kind = ProviderKind::parse(&input.kind).ok_or_else(|| "未知网盘类型".to_string())?;
    if input.label.trim().is_empty() {
        return Err("请填写账户名称".into());
    }
    let mut account = ProviderAccount::new(kind, input.label.trim());
    account.endpoint = input
        .endpoint
        .as_ref()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let mut extra = serde_json::Map::new();
    for (k, v) in input.extras {
        if !v.trim().is_empty() {
            extra.insert(k, serde_json::Value::String(v.trim().to_string()));
        }
    }
    account.extra = serde_json::Value::Object(extra);

    let mut secret = Secret::new();
    for (k, v) in input.secrets {
        if !v.trim().is_empty() {
            secret.set(k, v.trim());
        }
    }
    if let Err(missing) = mysync_providers::validate_credentials(&account, &secret) {
        return Err(format!("还缺：{}", missing.join("、")));
    }
    state
        .secrets
        .set(&account.id, &secret)
        .map_err(|e| e.to_string())?;
    state.db.upsert_account(&account).map_err(|e| e.to_string())?;
    Ok(account_dto(&account))
}

#[tauri::command]
fn delete_account(state: State<'_, AppState>, id: String) -> Result<(), String> {
    state.db.delete_account(&id).map_err(|e| e.to_string())?;
    state.secrets.delete(&id).map_err(|e| e.to_string())?;
    Ok(())
}

#[tauri::command]
async fn test_account(state: State<'_, AppState>, id: String) -> Result<ProviderTestDto, String> {
    let account = state
        .db
        .get_account(&id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "账户不存在".to_string())?;
    let provider = (state.engine.factory)(&account).map_err(|e| e.to_string())?;
    let caps = provider.capabilities();
    let (entries, message) = match provider.list("/").await {
        Ok(list) => {
            let entries = list
                .iter()
                .take(50)
                .map(|e| RemoteEntryDto {
                    name: core_path::name_remote(&e.path).to_string(),
                    path: e.path.clone(),
                    kind: if e.is_dir() { "dir".into() } else { "file".into() },
                    size: e.size,
                })
                .collect::<Vec<_>>();
            (entries, format!("连接成功，根目录 {} 项", list.len()))
        }
        Err(e) => (Vec::new(), format!("连接失败：{e}")),
    };
    let quota = match provider.quota().await {
        Ok(Some(q)) => Some((q.used, q.total)),
        _ => None,
    };
    Ok(ProviderTestDto {
        ok: !message.starts_with("连接失败"),
        message,
        capabilities: caps.badges().iter().map(|s| s.to_string()).collect(),
        quota_used: quota.map(|q| q.0),
        quota_total: quota.map(|q| q.1),
        entries,
    })
}

#[tauri::command]
async fn browse_remote(
    state: State<'_, AppState>,
    account_id: String,
    path: String,
) -> Result<Vec<RemoteEntryDto>, String> {
    let account = state
        .db
        .get_account(&account_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "账户不存在".to_string())?;
    let provider = (state.engine.factory)(&account).map_err(|e| e.to_string())?;
    let normalized = core_path::normalize_remote(&path).map_err(|e| e.to_string())?;
    let mut list = provider.list(&normalized).await.map_err(|e| e.to_string())?;
    list.sort_by(|a, b| {
        b.is_dir()
            .cmp(&a.is_dir())
            .then_with(|| a.path.to_lowercase().cmp(&b.path.to_lowercase()))
    });
    Ok(list
        .into_iter()
        .map(|e| {
            let name = core_path::name_remote(&e.path).to_string();
            let kind = if e.is_dir() { "dir" } else { "file" };
            RemoteEntryDto {
                name,
                path: e.path,
                kind: kind.into(),
                size: e.size,
            }
        })
        .collect())
}

#[tauri::command]
fn list_jobs(state: State<'_, AppState>) -> Result<Vec<JobDto>, String> {
    let jobs = state.db.list_jobs().map_err(|e| e.to_string())?;
    let accounts = state.db.list_accounts().map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for job in jobs {
        let account = accounts.iter().find(|a| a.id == job.provider_id);
        let count = state.db.count_snapshots(&job.id).unwrap_or(0);
        let last = state
            .db
            .latest_ok_snapshot(&job.id)
            .ok()
            .flatten()
            .map(|(s, _)| s);
        out.push(job_dto(&job, account, count, last.as_ref()));
    }
    Ok(out)
}

#[tauri::command]
fn create_job(state: State<'_, AppState>, input: CreateJobInput) -> Result<JobDto, String> {
    if input.name.trim().is_empty() {
        return Err("请填写任务名称".into());
    }
    let local = PathBuf::from(&input.local_root);
    if !local.is_dir() {
        return Err(format!("本地目录不存在：{}", input.local_root));
    }
    let remote = core_path::normalize_remote(&input.remote_root).map_err(|e| e.to_string())?;
    if remote == "/" {
        return Err("请选择一个网盘子目录，不要直接用根目录".into());
    }
    let account = state
        .db
        .get_account(&input.provider_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "网盘账户不存在".to_string())?;
    let schedule = Schedule::parse(&input.schedule).map_err(|e| e.to_string())?;
    let now = Utc::now();
    let job = Job {
        id: ulid::Ulid::new().to_string(),
        name: input.name.trim().to_string(),
        provider_id: input.provider_id,
        local_root: local,
        remote_root: remote,
        filter: FilterRules {
            excludes: input.excludes,
            includes: input.includes,
            ..Default::default()
        },
        schedule,
        policy: BackupPolicy {
            delete_mode: if input.delete_mode == "mirror" {
                DeleteMode::Mirror
            } else {
                DeleteMode::Versioned
            },
            keep_snapshots: input.keep_snapshots,
            parallel: input.parallel.max(1),
            ..Default::default()
        },
        enabled: true,
        created_at: now,
        updated_at: now,
    };
    state.db.upsert_job(&job).map_err(|e| e.to_string())?;
    Ok(job_dto(&job, Some(&account), 0, None))
}

#[tauri::command]
fn delete_job(state: State<'_, AppState>, id: String) -> Result<(), String> {
    if let Ok(mut running) = state.running.lock() {
        if let Some(token) = running.remove(&id) {
            token.cancel();
        }
    }
    state.db.delete_job(&id).map_err(|e| e.to_string())
}

#[tauri::command]
fn list_snapshots(
    state: State<'_, AppState>,
    job_id: String,
    limit: Option<u32>,
) -> Result<Vec<SnapshotDto>, String> {
    let list = state
        .db
        .list_snapshots(&job_id, limit.unwrap_or(50))
        .map_err(|e| e.to_string())?;
    Ok(list.iter().map(snapshot_dto).collect())
}

#[tauri::command]
async fn run_job(
    app: AppHandle,
    state: State<'_, AppState>,
    job_id: String,
    dry_run: Option<bool>,
    verify_remote: Option<bool>,
) -> Result<RunReportDto, String> {
    let engine = state.engine.clone();
    let token = CancellationToken::new();
    {
        let mut running = state.running.lock().map_err(|e| e.to_string())?;
        if running.contains_key(&job_id) {
            return Err("该任务正在运行".into());
        }
        running.insert(job_id.clone(), token.clone());
    }

    let result = engine
        .run(
            &job_id,
            RunOptions {
                trigger: Trigger::Manual,
                dry_run: dry_run.unwrap_or(false),
                verify_remote: verify_remote.unwrap_or(false),
                cancel: token,
                ..Default::default()
            },
            Arc::new(TauriSink { app }),
        )
        .await;

    if let Ok(mut running) = state.running.lock() {
        running.remove(&job_id);
    }

    let report = result.map_err(|e| e.to_string())?;
    Ok(RunReportDto {
        snapshot_id: report.snapshot_id,
        status: format!("{:?}", report.status).to_lowercase(),
        summary: report.stats.summary(),
        uploaded_files: report.stats.uploaded_files,
        uploaded_bytes: report.stats.uploaded_bytes,
        failed_files: report.stats.failed_files,
        duration_ms: report.stats.duration_ms,
        failures: report
            .failures
            .into_iter()
            .map(|(path, error)| FailureDto { path, error })
            .collect(),
    })
}

#[tauri::command]
fn cancel_job(state: State<'_, AppState>, job_id: String) -> Result<(), String> {
    let running = state.running.lock().map_err(|e| e.to_string())?;
    if let Some(token) = running.get(&job_id) {
        token.cancel();
        Ok(())
    } else {
        Err("该任务没有在运行".into())
    }
}

#[tauri::command]
async fn restore_snapshot(
    app: AppHandle,
    state: State<'_, AppState>,
    job_id: String,
    snapshot_id: Option<String>,
    dest: String,
    only: Option<String>,
    overwrite: bool,
) -> Result<RestoreReportDto, String> {
    if dest.trim().is_empty() {
        return Err("请选择恢复到的目录".into());
    }
    let engine = state.engine.clone();
    let report = restore::restore(
        &engine,
        &job_id,
        RestoreOptions {
            snapshot_id,
            dest: PathBuf::from(dest),
            only,
            overwrite,
            verify: true,
            cancel: CancellationToken::new(),
        },
        Arc::new(TauriSink { app }),
    )
    .await
    .map_err(|e| e.to_string())?;

    let message = restore::summarize(&report);
    Ok(RestoreReportDto {
        snapshot_id: report.snapshot_id,
        files: report.files,
        bytes: report.bytes,
        skipped: report.skipped,
        failed_files: report.failed.len() as u64,
        message,
    })
}

#[tauri::command]
fn device_summary(state: State<'_, AppState>) -> serde_json::Value {
    let jobs = state.db.list_jobs().unwrap_or_default();
    let total_snapshots: u64 = jobs
        .iter()
        .map(|j| state.db.count_snapshots(&j.id).unwrap_or(0))
        .sum();
    let last_run: Option<DateTime<Utc>> = jobs
        .iter()
        .filter_map(|j| state.db.latest_ok_snapshot(&j.id).ok().flatten())
        .map(|(s, _)| s.created_at)
        .max();
    serde_json::json!({
        "jobs": jobs.len(),
        "snapshots": total_snapshots,
        "lastRun": last_run.map(|t| t.with_timezone(&chrono::Local).to_rfc3339()),
        "device": util::device_name(),
    })
}

pub fn run() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,mysync=debug".into()),
        )
        .init();

    let state = match build_state() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("初始化失败：{e}");
            std::process::exit(1);
        }
    };

    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(state)
        .invoke_handler(tauri::generate_handler![
            app_info,
            device_summary,
            provider_kinds,
            schema,
            list_accounts,
            add_account,
            delete_account,
            test_account,
            browse_remote,
            list_jobs,
            create_job,
            delete_job,
            list_snapshots,
            run_job,
            cancel_job,
            restore_snapshot,
        ])
        .run(tauri::generate_context!())
        .expect("Tauri 启动失败");
}
