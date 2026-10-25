//! Tauri 命令层：把核心引擎包装成 UI 可调用的接口，并把进度事件推给前端。
//!
//! 这里刻意不写业务逻辑——所有备份语义都在 mysync-engine 里，桌面端只是外壳。

use chrono::{DateTime, Utc};
use mysync_core::{
    path as core_path, util, DeleteMode, Event, EventSink, Job, ProviderAccount, ProviderKind,
    SnapshotStatus, Trigger,
};
use mysync_engine::{
    restore::{self, RestoreOptions},
    RunOptions,
};
use mysync_providers::{credential_fields, extra_fields};
use mysync_runtime::{AddAccountInput, CreateJobInput, Runtime};
use serde::Serialize;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use tauri::{AppHandle, Emitter, Manager, State};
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
    pub read_only: bool,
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

type AppState = Runtime;

#[derive(Clone)]
struct HostControl {
    stop: CancellationToken,
    agent: Arc<Mutex<Option<CancellationToken>>>,
}

fn start_agent(runtime: Runtime, control: &HostControl) -> Result<(), String> {
    let mut active = control.agent.lock().map_err(|e| e.to_string())?;
    if active.is_some() {
        return Err("执行节点已运行".into());
    }
    let token = control.stop.child_token();
    let Some(agent) =
        mysync_hub::agent::Agent::load(runtime, token.clone()).map_err(|e| e.to_string())?
    else {
        return Ok(());
    };
    *active = Some(token);
    let registry = control.agent.clone();
    tauri::async_runtime::spawn(async move {
        if let Err(error) = agent.serve().await {
            tracing::warn!(%error, "Agent stopped");
        }
        if let Ok(mut active) = registry.lock() {
            active.take();
        }
    });
    Ok(())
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
        created_at: s
            .created_at
            .with_timezone(&chrono::Local)
            .format("%Y-%m-%d %H:%M")
            .to_string(),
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
        provider_label: account
            .map(|a| a.label.clone())
            .unwrap_or_else(|| "（已删除）".into()),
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
        read_only: job.repository.as_ref().is_some_and(|r| r.read_only),
    }
}

fn build_state() -> Result<AppState, String> {
    let runtime = Runtime::open(None).map_err(|e| e.to_string())?;
    Ok(runtime)
}

// ---------------- 命令 ----------------

#[tauri::command]
fn app_info(state: State<'_, AppState>) -> serde_json::Value {
    serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "dataDir": state.paths.data_dir.display().to_string(),
        "dbPath": state.paths.db_path().display().to_string(),
        "deviceId": state.db.device_id().unwrap_or_default(),
    })
}

#[tauri::command]
fn provider_kinds() -> Vec<SchemaDto> {
    ProviderKind::all().iter().map(|k| schema_for(*k)).collect()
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
    let account = state.add_account(input).map_err(|e| e.to_string())?;
    Ok(account_dto(&account))
}

#[tauri::command]
fn delete_account(state: State<'_, AppState>, id: String) -> Result<(), String> {
    state.delete_account(&id).map_err(|e| e.to_string())
}

#[tauri::command]
async fn test_account(state: State<'_, AppState>, id: String) -> Result<ProviderTestDto, String> {
    let account = state
        .db
        .get_account(&id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "账户不存在".to_string())?;
    let (_lock, provider) = state.provider(&account.id).map_err(|e| e.to_string())?;
    let caps = provider.capabilities();
    let (entries, message) = match provider.list("/").await {
        Ok(list) => {
            let entries = list
                .iter()
                .take(50)
                .map(|e| RemoteEntryDto {
                    name: core_path::name_remote(&e.path).to_string(),
                    path: e.path.clone(),
                    kind: if e.is_dir() {
                        "dir".into()
                    } else {
                        "file".into()
                    },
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
    let (_lock, provider) = state.provider(&account.id).map_err(|e| e.to_string())?;
    let normalized = core_path::normalize_remote(&path).map_err(|e| e.to_string())?;
    let mut list = provider
        .list(&normalized)
        .await
        .map_err(|e| e.to_string())?;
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
            .list_snapshots(&job.id, 1)
            .map_err(|e| e.to_string())?
            .into_iter()
            .next();
        out.push(job_dto(&job, account, count, last.as_ref()));
    }
    Ok(out)
}

#[tauri::command]
fn create_job(state: State<'_, AppState>, input: CreateJobInput) -> Result<JobDto, String> {
    let job = state.create_job(input).map_err(|e| e.to_string())?;
    let account = state
        .db
        .get_account(&job.provider_id)
        .map_err(|e| e.to_string())?;
    Ok(job_dto(&job, account.as_ref(), 0, None))
}

#[tauri::command]
fn delete_job(state: State<'_, AppState>, id: String) -> Result<(), String> {
    state.delete_job(&id).map_err(|e| e.to_string())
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
    run_id: Option<String>,
) -> Result<RunReportDto, String> {
    let run_id = run_id.unwrap_or_else(|| ulid::Ulid::new().to_string());
    let result = state
        .run_backup_id(
            &job_id,
            RunOptions {
                trigger: Trigger::Manual,
                dry_run: dry_run.unwrap_or(false),
                verify_remote: verify_remote.unwrap_or(false),
                ..Default::default()
            },
            Arc::new(TauriSink { app }),
            &run_id,
        )
        .await;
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
    match state.cancel_task(&job_id).map_err(|e| e.to_string())? {
        true => Ok(()),
        false => Err("该任务没有在运行".into()),
    }
}

#[tauri::command]
fn cancel_run(state: State<'_, AppState>, run_id: String) -> Result<(), String> {
    state.cancel_run(&run_id).map_err(|e| e.to_string())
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
    run_id: Option<String>,
) -> Result<RestoreReportDto, String> {
    if dest.trim().is_empty() {
        return Err("请选择恢复到的目录".into());
    }
    let run_id = run_id.unwrap_or_else(|| ulid::Ulid::new().to_string());
    let report = state
        .restore_id(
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
            &run_id,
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

    let shutdown_runtime = state.clone();
    let control = HostControl {
        stop: CancellationToken::new(),
        agent: Arc::new(Mutex::new(None)),
    };
    let shutdown = control.stop.clone();
    let closing = Arc::new(AtomicBool::new(false));
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(state)
        .manage(control)
        .setup(|app| {
            let runtime = app.state::<AppState>().inner().clone();
            let sink = Arc::new(TauriSink {
                app: app.handle().clone(),
            });
            let control = app.state::<HostControl>().inner().clone();
            if let Err(error) = start_agent(runtime.clone(), &control) {
                tracing::warn!(%error, "Optional agent not started");
            }
            tauri::async_runtime::spawn(async move {
                runtime.serve_scheduler(sink, control.stop).await;
            });
            Ok(())
        })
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
            mkdir_remote,
            list_jobs,
            create_job,
            delete_job,
            list_snapshots,
            run_job,
            cancel_job,
            cancel_run,
            restore_snapshot,
            list_runs,
            list_sync_tasks,
            create_sync_task,
            run_sync_task,
            delete_sync_task,
            discover_repositories,
            import_repository,
            agent_status,
            configure_agent,
            agent_start,
            agent_stop,
        ])
        .build(tauri::generate_context!())
        .expect("Tauri 启动失败")
        .run(move |app, event| {
            if let tauri::RunEvent::ExitRequested { api, .. } = event {
                if !closing.swap(true, Ordering::SeqCst) {
                    api.prevent_exit();
                    shutdown.cancel();
                    shutdown_runtime.cancel_owned();
                    let runtime = shutdown_runtime.clone();
                    let app = app.clone();
                    tauri::async_runtime::spawn(async move {
                        for _ in 0..300 {
                            if runtime.active_count() == 0 {
                                break;
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        }
                        app.exit(0);
                    });
                }
            }
        });
}

#[tauri::command]
fn list_runs(
    state: State<'_, AppState>,
    task_id: Option<String>,
) -> Result<Vec<mysync_runtime::RunRecord>, String> {
    state
        .db
        .list_runs(task_id.as_deref(), 100)
        .map_err(|e| e.to_string())
}

#[tauri::command]
fn list_sync_tasks(state: State<'_, AppState>) -> Result<Vec<mysync_core::sync::SyncTask>, String> {
    state.list_sync_tasks().map_err(|e| e.to_string())
}

#[tauri::command]
fn create_sync_task(
    state: State<'_, AppState>,
    input: mysync_runtime::CreateSyncInput,
) -> Result<mysync_core::sync::SyncTask, String> {
    state.create_sync_task(input).map_err(|e| e.to_string())
}

#[tauri::command]
async fn run_sync_task(
    app: AppHandle,
    state: State<'_, AppState>,
    id: String,
    dry_run: bool,
    run_id: Option<String>,
) -> Result<mysync_runtime::SyncReport, String> {
    let run_id = run_id.unwrap_or_else(|| ulid::Ulid::new().to_string());
    state
        .run_sync_id(
            &id,
            mysync_runtime::SyncOptions {
                dry_run,
                ..Default::default()
            },
            Trigger::Manual,
            Arc::new(TauriSink { app }),
            &run_id,
        )
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
fn delete_sync_task(state: State<'_, AppState>, id: String) -> Result<(), String> {
    state.delete_sync_task(&id).map_err(|e| e.to_string())
}

#[tauri::command]
async fn discover_repositories(
    state: State<'_, AppState>,
    account_id: String,
    root: String,
) -> Result<Vec<mysync_engine::repository::RepositoryDescriptor>, String> {
    let (_lock, provider) = state.provider(&account_id).map_err(|e| e.to_string())?;
    mysync_engine::repository::discover(provider.as_ref(), &root, &CancellationToken::new())
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn import_repository(
    state: State<'_, AppState>,
    account_id: String,
    root: String,
    dest: String,
) -> Result<String, String> {
    let _lock = state
        .task_lock("configuration")
        .map_err(|e| e.to_string())?;
    if dest.trim().is_empty() {
        return Err("请选择恢复目录".into());
    }
    let job = mysync_engine::repository::import(
        &state.engine,
        &account_id,
        &root,
        dest.into(),
        &CancellationToken::new(),
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(job.id)
}

#[tauri::command]
fn agent_status(
    state: State<'_, AppState>,
    control: State<'_, HostControl>,
) -> Result<serde_json::Value, String> {
    let config = state
        .db
        .get_document::<mysync_hub::agent::AgentConfig>("hub_agent_config", "self")
        .map_err(|e| e.to_string())?;
    Ok(
        serde_json::json!({"config": config, "running": control.agent.lock().map_err(|e| e.to_string())?.is_some()}),
    )
}

#[tauri::command]
fn configure_agent(
    state: State<'_, AppState>,
    url: String,
    token: String,
    allowed_tasks: Vec<String>,
) -> Result<(), String> {
    let config = mysync_hub::agent::AgentConfig {
        url,
        device_id: state.db.device_id().map_err(|e| e.to_string())?,
        allowed_tasks,
        allow_insecure_http: false,
    };
    mysync_hub::agent::configure(&state, config, token.trim()).map_err(|e| e.to_string())
}

#[tauri::command]
fn agent_start(state: State<'_, AppState>, control: State<'_, HostControl>) -> Result<(), String> {
    start_agent(state.inner().clone(), &control)
}

#[tauri::command]
fn agent_stop(control: State<'_, HostControl>) -> Result<(), String> {
    if let Some(token) = control.agent.lock().map_err(|e| e.to_string())?.as_ref() {
        token.cancel();
    }
    Ok(())
}

#[tauri::command]
async fn mkdir_remote(
    state: State<'_, AppState>,
    account_id: String,
    path: String,
) -> Result<(), String> {
    let path = core_path::normalize_remote(&path).map_err(|e| e.to_string())?;
    let (_lock, provider) = state.provider(&account_id).map_err(|e| e.to_string())?;
    provider.ensure_dir(&path).await.map_err(|e| e.to_string())
}
