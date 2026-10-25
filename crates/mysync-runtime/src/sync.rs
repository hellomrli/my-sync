use crate::{lifecycle::replay, Error, Result, RunKind, RunStatus, Runtime};
use chrono::Utc;
use mysync_core::{
    sync::{Dataset, Endpoint, EndpointLocation, Replica, SyncMode, SyncTask},
    EventSink, Schedule, Trigger,
};
use mysync_sync::{model::SyncReport, SyncEngine, SyncOptions};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateSyncInput {
    pub name: String,
    pub dataset_id: Option<String>,
    pub left: EndpointLocation,
    pub right: EndpointLocation,
    pub mode: SyncMode,
    #[serde(default = "crate::manual")]
    pub schedule: String,
    #[serde(default)]
    pub exclusive_access: bool,
}

impl Runtime {
    pub fn list_sync_tasks(&self) -> Result<Vec<SyncTask>> {
        Ok(self.db.list_documents("sync_task")?)
    }

    pub fn sync_task(&self, id: &str) -> Result<SyncTask> {
        self.db
            .get_document("sync_task", id)?
            .ok_or_else(|| Error::JobNotFound(id.into()))
    }

    fn normalize_endpoint(&self, location: EndpointLocation) -> Result<EndpointLocation> {
        match location {
            EndpointLocation::Local { root } => {
                let root = root.canonicalize()?;
                let data = self.paths.data_dir.canonicalize()?;
                if !root.is_dir() || root.starts_with(&data) || data.starts_with(&root) {
                    return Err(Error::Other(
                        "Local endpoint must be a directory outside the runtime data tree".into(),
                    ));
                }
                Ok(EndpointLocation::Local { root })
            }
            EndpointLocation::Cloud { account_id, root } => {
                self.account(&account_id)?;
                let root = mysync_core::path::normalize_remote(&root)?;
                if root == "/"
                    || root.split('/').any(|p| {
                        p.eq_ignore_ascii_case(".mysync-sync") || p.eq_ignore_ascii_case(".mysync")
                    })
                {
                    return Err(Error::Other(
                        "Select a dedicated cloud subdirectory outside backup metadata".into(),
                    ));
                }
                Ok(EndpointLocation::Cloud { account_id, root })
            }
        }
    }

    pub fn create_sync_task(&self, input: CreateSyncInput) -> Result<SyncTask> {
        let _config = self.task_lock("configuration")?;
        if input.name.trim().is_empty() || input.name.len() > 256 {
            return Err(Error::Other("Invalid task name".into()));
        }
        let left = self.normalize_endpoint(input.left)?;
        let right = self.normalize_endpoint(input.right)?;
        if self.endpoints_overlap(&left, &right)? {
            return Err(Error::Other(
                "A relationship cannot synchronize overlapping endpoint roots".into(),
            ));
        }
        let dataset = Dataset {
            id: input
                .dataset_id
                .unwrap_or_else(|| ulid::Ulid::new().to_string()),
            name: input.name.clone(),
        };
        ulid::Ulid::from_string(&dataset.id)
            .map_err(|_| Error::Other("Dataset ID must be a ULID".into()))?;
        for task in self.list_sync_tasks()? {
            for current in [&task.left.endpoint.location, &task.right.endpoint.location] {
                for new in [&left, &right] {
                    if self.endpoints_overlap(current, new)?
                        && (current != new || task.dataset.id != dataset.id)
                    {
                        return Err(Error::Other(
                            "Overlapping roots must be identical and belong to the same dataset"
                                .into(),
                        ));
                    }
                }
            }
        }
        let device = self.db.device_id()?;
        let replica = |location| Replica {
            id: ulid::Ulid::new().to_string(),
            dataset_id: dataset.id.clone(),
            endpoint: Endpoint {
                id: ulid::Ulid::new().to_string(),
                device_id: device.clone(),
                location,
            },
        };
        let task = SyncTask {
            id: ulid::Ulid::new().to_string(),
            name: input.name.trim().into(),
            left: replica(left),
            right: replica(right),
            dataset,
            owner_device: device,
            mode: input.mode,
            schedule: Schedule::parse(&input.schedule).map_err(Error::Other)?,
            enabled: true,
            exclusive_access: input.exclusive_access,
            created_at: Utc::now(),
        };
        self.db.put_document("sync_task", &task.id, &task)?;
        Ok(task)
    }

    fn endpoints_overlap(&self, a: &EndpointLocation, b: &EndpointLocation) -> Result<bool> {
        Ok(match (a, b) {
            (EndpointLocation::Local { root: a }, EndpointLocation::Local { root: b }) => {
                a.starts_with(b) || b.starts_with(a)
            }
            (
                EndpointLocation::Cloud {
                    account_id: a,
                    root: ar,
                },
                EndpointLocation::Cloud {
                    account_id: b,
                    root: br,
                },
            ) => {
                a == b
                    && (ar == br
                        || ar.starts_with(&format!("{br}/"))
                        || br.starts_with(&format!("{ar}/")))
            }
            _ => false,
        })
    }

    pub fn delete_sync_task(&self, id: &str) -> Result<()> {
        let _config = self.task_lock("configuration")?;
        let _task = self.task_lock(id)?;
        if self
            .db
            .get_document::<serde_json::Value>("sync_journal", id)?
            .is_some()
        {
            return Err(Error::Other(
                "Pending journal must be completed or preserved with sync replan first".into(),
            ));
        }
        self.db.delete_document("sync_task", id)?;
        self.db.delete_document("schedule", id)?;
        // Keep baselines and archives for recovery; deletion is not data GC.
        Ok(())
    }

    pub fn replan_sync(&self, id: &str) -> Result<Option<std::path::PathBuf>> {
        let _task = self.task_lock(id)?;
        self.sync_task(id)?;
        let Some(journal) = self
            .db
            .get_document::<mysync_sync::model::Journal>("sync_journal", id)?
        else {
            return Ok(None);
        };
        ulid::Ulid::from_string(&journal.baseline.generation)
            .map_err(|_| Error::Other("Invalid recovery generation".into()))?;
        let recovery = self
            .paths
            .data_dir
            .join("sync-recovery")
            .join(id)
            .join(&journal.baseline.generation);
        std::fs::create_dir_all(&recovery)?;
        let raw = serde_json::to_vec_pretty(&journal).map_err(mysync_core::Error::from)?;
        let journal_path = recovery.join("journal.json");
        if journal_path.exists() {
            if std::fs::read(&journal_path)? != raw {
                return Err(Error::Other(
                    "Recovery journal differs; preserve it before retrying".into(),
                ));
            }
        } else {
            use std::io::Write;
            let mut file = tempfile::NamedTempFile::new_in(&recovery)?;
            file.write_all(&raw)?;
            file.as_file().sync_all()?;
            file.persist_noclobber(&journal_path).map_err(|e| e.error)?;
        }
        let staging = self.paths.data_dir.join("sync-staging");
        let spool = staging.join(id);
        if spool.exists() {
            // A previous replan may have moved the spool before process death.
            // Preserve subsequent captures separately; never replace that data.
            let mut destination = recovery.join("blobs");
            if destination.exists() {
                destination = recovery.join(format!("additional-blobs-{}", ulid::Ulid::new()));
            }
            std::fs::rename(&spool, destination)?;
        }
        #[cfg(unix)]
        {
            for directory in [
                &recovery,
                recovery.parent().unwrap(),
                &self.paths.data_dir.join("sync-recovery"),
                &self.paths.data_dir,
            ] {
                std::fs::File::open(directory)?.sync_all()?;
            }
            // Explicit recovery must also work when the staging tree was lost.
            if staging.exists() {
                std::fs::File::open(staging)?.sync_all()?;
            }
        }
        self.db.delete_document("sync_journal", id)?;
        Ok(Some(recovery))
    }

    pub async fn run_sync(
        &self,
        id: &str,
        options: SyncOptions,
        sink: Arc<dyn EventSink>,
    ) -> Result<SyncReport> {
        self.run_sync_id(
            id,
            options,
            Trigger::Manual,
            sink,
            &ulid::Ulid::new().to_string(),
        )
        .await
    }

    pub async fn run_sync_id(
        &self,
        id: &str,
        options: SyncOptions,
        trigger: Trigger,
        sink: Arc<dyn EventSink>,
        run_id: &str,
    ) -> Result<SyncReport> {
        self.run_sync_locked(id, options, trigger, sink, run_id, self.task_lock(id)?)
            .await
    }

    pub(crate) async fn run_sync_locked(
        &self,
        id: &str,
        options: SyncOptions,
        _trigger: Trigger,
        sink: Arc<dyn EventSink>,
        run_id: &str,
        task_lock: mysync_core::lock::OperationLock,
    ) -> Result<SyncReport> {
        let request = format!("sync:{}", options.dry_run);
        let mut guard = match self.begin_locked(
            id,
            RunKind::Sync,
            run_id,
            &request,
            options.cancel.clone(),
            task_lock,
        )? {
            Ok(guard) => guard,
            Err(record) => return replay(record),
        };
        let sink = self.durable_sink(run_id, sink, options.cancel.clone());
        let cancel = options.cancel.clone();
        let dry_run = options.dry_run;
        let result = async {
            if cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let task = self.sync_task(id)?;
            let mut providers = BTreeMap::new();
            let mut accounts = BTreeMap::new();
            for replica in [&task.left, &task.right] {
                if let EndpointLocation::Cloud { account_id, .. } = &replica.endpoint.location {
                    accounts.insert(account_id.clone(), self.account(account_id)?);
                }
            }
            let mut locks = Vec::new();
            let mut keys = std::collections::HashSet::new();
            for (id, account) in accounts {
                let key = format!(
                    "{}:{:?}:{}",
                    account.kind.as_str(),
                    account.endpoint,
                    account.extra
                );
                if keys.insert(key) {
                    locks.push(self.engine.operation_lock(&account)?);
                }
                providers.insert(id, (self.engine.factory)(&account)?);
            }
            let engine = SyncEngine {
                db: self.db.clone(),
                data_dir: self.paths.data_dir.clone(),
            };
            engine
                .run(&task, &providers, options, sink.clone())
                .await
                .map_err(|e| Error::Other(e.to_string()))
        }
        .await;
        let events = sink.check();
        let events_failed = events.is_err();
        let result = events.and(result);
        let status = match &result {
            Err(_) if events_failed => RunStatus::Failed,
            Ok(_) => RunStatus::Ok,
            Err(_) if cancel.is_cancelled() => RunStatus::Cancelled,
            _ => RunStatus::Failed,
        };
        let schedule = if dry_run {
            None
        } else {
            self.db
                .get_document::<SyncTask>("sync_task", id)?
                .map(|task| self.finished_schedule(id, &task.schedule, task.created_at, status))
                .transpose()?
        };
        guard.finish(
            status,
            result.as_ref().ok(),
            result.as_ref().err().map(ToString::to_string),
            schedule,
        )?;
        result
    }
}
