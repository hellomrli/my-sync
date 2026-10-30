//! Shared application runtime. Hosts translate inputs/events, never assemble engines.

mod lifecycle;
mod schedule;
mod sync;

pub use lifecycle::{RunKind, RunRecord, RunStatus};
pub use mysync_engine::{EngineError as Error, Result};
pub use mysync_sync::{model::SyncReport, SyncOptions};
pub use schedule::{DueResult, ScheduleState};
pub use sync::CreateSyncInput;

use chrono::Utc;
use mysync_core::{
    config::AppPaths, lock::OperationLock, path, BackupPolicy, DeleteMode, EventSink, FilterRules,
    Job, ProviderAccount, ProviderKind, RepositoryBinding, Schedule, Secret, SecretStore,
    StorageProvider,
};
use mysync_engine::{
    BackupEngine, ProviderFactory, RestoreOptions, RestoreReport, RunOptions, RunReport,
};
use mysync_index::Db;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct Runtime {
    pub paths: AppPaths,
    pub db: Arc<Db>,
    pub engine: Arc<BackupEngine>,
    secrets: Arc<dyn SecretStore>,
    running: Arc<Mutex<HashMap<String, CancellationToken>>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddAccountInput {
    pub kind: String,
    pub label: String,
    pub endpoint: Option<String>,
    #[serde(default)]
    pub secrets: HashMap<String, String>,
    #[serde(default)]
    pub extras: HashMap<String, String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateJobInput {
    pub name: String,
    pub provider_id: String,
    pub local_root: String,
    pub remote_root: String,
    #[serde(default = "manual")]
    pub schedule: String,
    #[serde(default)]
    pub excludes: Vec<String>,
    #[serde(default)]
    pub includes: Vec<String>,
    #[serde(default = "versioned")]
    pub delete_mode: String,
    #[serde(default = "keep")]
    pub keep_snapshots: u32,
    #[serde(default = "parallel")]
    pub parallel: usize,
}

fn manual() -> String {
    "manual".into()
}
fn versioned() -> String {
    "versioned".into()
}
fn keep() -> u32 {
    30
}
fn parallel() -> usize {
    3
}

impl Runtime {
    pub fn cancel_owned(&self) {
        for token in self.running.lock().values() {
            token.cancel();
        }
    }

    pub fn active_count(&self) -> usize {
        self.running.lock().len()
    }
    pub fn service_secret(&self, service: &str) -> Result<Option<Secret>> {
        Ok(self.secrets.get(&format!("service:{service}"))?)
    }

    pub fn set_service_secret(&self, service: &str, secret: &Secret) -> Result<()> {
        self.secrets.set(&format!("service:{service}"), secret)?;
        Ok(())
    }

    pub fn delete_service_secret(&self, service: &str) -> Result<()> {
        self.secrets.delete(&format!("service:{service}"))?;
        Ok(())
    }

    pub fn open(data_dir: Option<PathBuf>) -> Result<Self> {
        let paths = AppPaths::resolve(data_dir)?;
        paths.ensure()?;
        let db = Arc::new(Db::open(&paths.db_path())?);
        let secrets: Arc<dyn SecretStore> = Arc::new(mysync_core::secret::FileSecretStore::open(
            paths.secrets_path(),
        )?);
        let deps = Arc::new(mysync_providers::ProviderDeps::new(secrets.clone()));
        // Share the HTTP pool, but reload persisted tokens for each operation.
        // A long-lived provider could retain a token rotated by another host.
        let factory: ProviderFactory =
            Arc::new(move |account| mysync_providers::build(account, &deps));
        Self::from_parts(paths, db, secrets, factory)
    }

    pub fn from_parts(
        mut paths: AppPaths,
        db: Arc<Db>,
        secrets: Arc<dyn SecretStore>,
        factory: ProviderFactory,
    ) -> Result<Self> {
        paths.ensure()?;
        paths.data_dir = paths.data_dir.canonicalize()?;
        db.device_id()?;
        db.put_document(
            "device",
            "self",
            &mysync_core::sync::Device {
                id: db.device_id()?,
                name: mysync_core::util::device_name(),
            },
        )?;
        let engine = Arc::new(BackupEngine::new(
            db.clone(),
            secrets.clone(),
            factory,
            paths.data_dir.clone(),
        ));
        let runtime = Self {
            paths,
            db,
            engine,
            secrets,
            running: Arc::new(Mutex::new(HashMap::new())),
        };
        runtime.recover_interrupted()?;
        Ok(runtime)
    }

    pub fn task_lock(&self, id: &str) -> Result<OperationLock> {
        Ok(OperationLock::acquire(
            &self.paths.data_dir.join("task-locks"),
            id,
        )?)
    }

    pub fn account(&self, id: &str) -> Result<ProviderAccount> {
        let account = self
            .db
            .get_account(id)?
            .ok_or_else(|| Error::AccountNotFound(id.into()))?;
        if !account.enabled {
            return Err(Error::Other("Account is disabled".into()));
        }
        Ok(account)
    }

    /// Hold the returned lock for the entire operation, including token refresh.
    pub fn provider(&self, id: &str) -> Result<(OperationLock, Arc<dyn StorageProvider>)> {
        let account = self.account(id)?;
        let lock = self.engine.operation_lock(&account)?;
        let provider = (self.engine.factory)(&account)?;
        Ok((lock, provider))
    }

    pub fn add_account(&self, input: AddAccountInput) -> Result<ProviderAccount> {
        let _config = self.task_lock("configuration")?;
        let kind = ProviderKind::parse(&input.kind)
            .ok_or_else(|| Error::Other("Unknown provider".into()))?;
        let name = input.label.trim();
        if name.is_empty() || name.len() > 256 {
            return Err(Error::Other("Invalid account name".into()));
        }
        let mut account = ProviderAccount::new(kind, name);
        account.endpoint = input
            .endpoint
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        account.extra = serde_json::to_value(input.extras).map_err(mysync_core::Error::from)?;
        let mut secret = Secret::new();
        for (key, value) in input.secrets {
            // Passwords may intentionally contain leading/trailing whitespace.
            if !value.is_empty() {
                secret.set(key, value);
            }
        }
        mysync_providers::validate_credentials(&account, &secret).map_err(|missing| {
            Error::Other(format!("Missing credentials: {}", missing.join(", ")))
        })?;
        self.secrets.set(&account.id, &secret)?;
        if let Err(error) = self.db.upsert_account(&account) {
            let _ = self.secrets.delete(&account.id);
            return Err(error.into());
        }
        Ok(account)
    }

    pub fn delete_account(&self, id: &str) -> Result<()> {
        let _config = self.task_lock("configuration")?;
        let account = self
            .db
            .get_account(id)?
            .ok_or_else(|| Error::AccountNotFound(id.into()))?;
        let _account = self.engine.operation_lock(&account)?;
        for task in self.list_sync_tasks()? {
            for replica in [&task.left, &task.right] {
                if matches!(&replica.endpoint.location, mysync_core::sync::EndpointLocation::Cloud { account_id, .. } if account_id == id)
                {
                    return Err(Error::Other(
                        "Account is referenced by a sync relationship".into(),
                    ));
                }
            }
        }
        self.db.delete_account(id)?;
        self.secrets.delete(id)?;
        Ok(())
    }

    pub fn create_job(&self, input: CreateJobInput) -> Result<Job> {
        let _config = self.task_lock("configuration")?;
        self.account(&input.provider_id)?;
        if input.name.trim().is_empty() || input.name.len() > 256 {
            return Err(Error::Other("Invalid job name".into()));
        }
        let local = PathBuf::from(input.local_root).canonicalize()?;
        if !local.is_dir() {
            return Err(Error::Other("Source must be a directory".into()));
        }
        let data = self.paths.data_dir.canonicalize()?;
        if data.starts_with(&local) || local.starts_with(&data) {
            return Err(Error::Other(
                "Source must be outside the runtime data tree".into(),
            ));
        }
        let root = path::normalize_remote(&input.remote_root)?;
        if root == "/" {
            return Err(Error::Other("Choose a remote subdirectory".into()));
        }
        let schedule = Schedule::parse(&input.schedule).map_err(Error::Other)?;
        if !(1..=16).contains(&input.parallel) {
            return Err(Error::Other(
                "Parallel transfers must be between 1 and 16".into(),
            ));
        }
        let delete_mode = match input.delete_mode.as_str() {
            "mirror" => DeleteMode::Mirror,
            "versioned" => DeleteMode::Versioned,
            _ => return Err(Error::Other("Unknown delete mode".into())),
        };
        let filter = FilterRules {
            excludes: input.excludes,
            includes: input.includes,
            ..Default::default()
        };
        mysync_engine::scanner::validate_filter(&filter)?;
        let binding = RepositoryBinding {
            id: ulid::Ulid::new().to_string(),
            owner_device: self.db.device_id()?,
            read_only: false,
            isolated: true,
        };
        let now = Utc::now();
        let job = Job {
            id: ulid::Ulid::new().to_string(),
            name: input.name.trim().into(),
            provider_id: input.provider_id,
            local_root: local,
            remote_root: format!("{root}/mysync-{}", binding.id),
            repository: Some(binding),
            filter,
            schedule,
            policy: BackupPolicy {
                delete_mode,
                keep_snapshots: input.keep_snapshots,
                parallel: input.parallel,
                verify_after_upload: true,
                ..Default::default()
            },
            enabled: true,
            created_at: now,
            updated_at: now,
        };
        self.db.upsert_job(&job)?;
        Ok(job)
    }

    pub fn delete_job(&self, id: &str) -> Result<()> {
        let _config = self.task_lock("configuration")?;
        let _task = self.task_lock(id)?;
        // Deleting a running task is never a fire-and-forget cancel + DB delete.
        self.db.delete_job(id)?;
        self.db.delete_document("schedule", id)?;
        Ok(())
    }

    pub async fn run_backup(
        &self,
        id: &str,
        options: RunOptions,
        sink: Arc<dyn EventSink>,
    ) -> Result<RunReport> {
        self.run_backup_id(id, options, sink, &ulid::Ulid::new().to_string())
            .await
    }

    pub async fn restore(
        &self,
        id: &str,
        options: RestoreOptions,
        sink: Arc<dyn EventSink>,
    ) -> Result<RestoreReport> {
        self.restore_id(id, options, sink, &ulid::Ulid::new().to_string())
            .await
    }
}
