//! Conservative endpoint-pair synchronization with a durable three-way baseline.

pub mod model;
pub mod path;
pub mod plan;
mod storage;

use model::*;
use mysync_core::{
    lock::OperationLock,
    sync::{EndpointLocation, SyncTask},
    Event, EventSink, StorageProvider,
};
use mysync_index::Db;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use storage::{Storage, META};
use tokio_util::sync::CancellationToken;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Core(#[from] mysync_core::Error),
    #[error("{0}")]
    Index(#[from] mysync_index::IndexError),
    #[error("{0}")]
    Provider(#[from] mysync_core::ProviderError),
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("Cancelled")]
    Cancelled,
    #[error("{0}")]
    Other(String),
}
pub type Result<T> = std::result::Result<T, Error>;

pub struct SyncEngine {
    pub db: Arc<Db>,
    pub data_dir: PathBuf,
}

#[derive(Clone, Default)]
pub struct SyncOptions {
    pub dry_run: bool,
    pub cancel: CancellationToken,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WriterLock {
    pub id: String,
    pub task_id: String,
    pub device_id: String,
}

#[derive(Serialize, Deserialize)]
struct DatasetMarker {
    schema: u32,
    dataset_id: String,
}

pub async fn inspect_cloud(
    provider: Arc<dyn StorageProvider>,
    root: &str,
    cancel: &CancellationToken,
) -> Result<serde_json::Value> {
    let storage = Storage::Cloud {
        provider,
        root: mysync_core::path::normalize_remote(root)?,
    };
    let dataset: Option<DatasetMarker> = storage
        .read_json(&format!("{META}/dataset.json"), 4096, cancel)
        .await?;
    let writer: Option<WriterLock> = storage
        .read_json(&format!("{META}/writer.json"), 4096, cancel)
        .await?;
    Ok(serde_json::json!({"dataset": dataset, "writer": writer}))
}

/// The caller must explicitly fence the prior executor before invoking this.
pub async fn unlock_cloud(
    provider: Arc<dyn StorageProvider>,
    root: &str,
    expected_id: &str,
) -> Result<()> {
    let cancel = CancellationToken::new();
    let storage = Storage::Cloud {
        provider: provider.clone(),
        root: mysync_core::path::normalize_remote(root)?,
    };
    let lock: WriterLock = storage
        .read_json(&format!("{META}/writer.json"), 4096, &cancel)
        .await?
        .ok_or_else(|| Error::Other("No writer lock exists".into()))?;
    if lock.id != expected_id {
        return Err(Error::Other(
            "Writer lock identity changed; refusing unlock".into(),
        ));
    }
    provider
        .delete(&mysync_core::path::join_remote(
            root,
            &format!("{META}/writer.json"),
        )?)
        .await?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct Relationship {
    schema: u32,
    task_id: String,
    owner_device: String,
    left_replica: String,
    right_replica: String,
}

async fn check_deletion_source(
    op: &Operation,
    endpoints: &[Storage],
    cancel: &CancellationToken,
) -> Result<()> {
    if op.after.is_none() {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let source = &endpoints[if op.side == Side::Left { 1 } else { 0 }];
        if source.exists(&op.path).await? {
            return Err(Error::Other(format!(
                "Deletion source still exists: {}; refusing to remove the other copy",
                op.path
            )));
        }
    }
    Ok(())
}

impl SyncEngine {
    pub async fn run(
        &self,
        task: &SyncTask,
        providers: &BTreeMap<String, Arc<dyn StorageProvider>>,
        opts: SyncOptions,
        sink: Arc<dyn EventSink>,
    ) -> Result<SyncReport> {
        if task.owner_device != self.db.device_id()? {
            return Err(Error::Other(
                "Only the owning device may execute this relationship".into(),
            ));
        }
        ulid::Ulid::from_string(&task.id).map_err(|_| Error::Other("Invalid task ID".into()))?;
        let mut endpoints = Vec::new();
        for replica in [&task.left, &task.right] {
            if replica.dataset_id != task.dataset.id
                || replica.endpoint.device_id != task.owner_device
            {
                return Err(Error::Other("Replica identity mismatch".into()));
            }
            endpoints.push(match &replica.endpoint.location {
                EndpointLocation::Local { root } => Storage::local(root.clone())?,
                EndpointLocation::Cloud { account_id, root } => Storage::Cloud {
                    root: root.clone(),
                    provider: providers
                        .get(account_id)
                        .cloned()
                        .ok_or_else(|| Error::Other("Missing provider session".into()))?,
                },
            });
        }
        let spool = self.data_dir.join("sync-staging").join(&task.id);
        std::fs::create_dir_all(&spool)?;
        let lease = WriterLock {
            id: ulid::Ulid::new().to_string(),
            task_id: task.id.clone(),
            device_id: task.owner_device.clone(),
        };
        let mut local_locks = Vec::new();
        let mut remote_locks = Vec::new();
        let result = async {
            for endpoint in &endpoints { endpoint.check_root().await?; }
            for (index, endpoint) in endpoints.iter().enumerate() {
                if !opts.dry_run {
                    endpoint.create_dir(META).await?;
                    match endpoint {
                        Storage::Local { root, .. } => {
                            endpoint.create_dir(&format!("{META}/locks")).await?;
                            local_locks.push(OperationLock::acquire(&root.join(META).join("locks"), "writer")?);
                        }
                        Storage::Cloud { root, provider } => {
                            if provider.supports_atomic_publish() {
                                let path = format!("{META}/writer.json");
                                if !endpoint.create_json(&path, &lease, false, &opts.cancel).await? {
                                    return Err(Error::Other(format!("Endpoint writer is busy or crashed: {root}; never steal its lock automatically")));
                                }
                                remote_locks.push(index);
                            } else if !task.exclusive_access {
                                return Err(Error::Other("Backend lacks atomic locks/publication; require explicit exclusive-access mode or use WebDAV".into()));
                            }
                        }
                    }
                }
                self.claim(task, endpoint, &opts).await?;
            }
            self.execute(task, &endpoints, &spool, &opts, sink).await
        }.await;
        // Normal failures release leases. Process death deliberately leaves a
        // visible lock: recovery requires fencing, not a time-based lease steal.
        let mut cleanup_error = None;
        for index in remote_locks {
            if let Storage::Cloud { root, provider } = &endpoints[index] {
                let path = format!("{root}/{META}/writer.json");
                let clean = CancellationToken::new();
                match endpoints[index]
                    .read_json::<WriterLock>(&format!("{META}/writer.json"), 4096, &clean)
                    .await
                {
                    Ok(Some(current)) if current == lease => {
                        if let Err(error) = provider.delete(&path).await {
                            cleanup_error = Some(Error::Provider(error));
                        }
                    }
                    _ => {
                        cleanup_error = Some(Error::Other(
                            "Writer lock changed or cannot be read; manual recovery required"
                                .into(),
                        ));
                    }
                }
            }
        }
        drop(local_locks);
        match (result, cleanup_error) {
            (Ok(_), Some(error)) => Err(error),
            (result, _) => result,
        }
    }

    async fn claim(&self, task: &SyncTask, endpoint: &Storage, opts: &SyncOptions) -> Result<()> {
        let marker = format!("{META}/dataset.json");
        let existing = endpoint
            .read_json::<DatasetMarker>(&marker, 4096, &opts.cancel)
            .await?;
        let known = self
            .db
            .get_document::<Baseline>("sync_baseline", &task.id)?
            .is_some()
            || self
                .db
                .get_document::<Journal>("sync_journal", &task.id)?
                .is_some();
        if existing.is_none() && known {
            return Err(Error::Other("Known replica metadata disappeared; refusing to reinitialize an empty or replaced endpoint".into()));
        }
        if existing.is_none() && !opts.dry_run {
            endpoint
                .create_json(
                    &marker,
                    &DatasetMarker {
                        schema: 1,
                        dataset_id: task.dataset.id.clone(),
                    },
                    task.exclusive_access,
                    &opts.cancel,
                )
                .await?;
        }
        if let Some(actual) = endpoint
            .read_json::<DatasetMarker>(&marker, 4096, &opts.cancel)
            .await?
        {
            if actual.schema != 1 || actual.dataset_id != task.dataset.id {
                return Err(Error::Other(
                    "Endpoint belongs to another dataset; join its dataset ID instead".into(),
                ));
            }
        }
        let path = format!("{META}/relationships/{}.json", task.id);
        let relation = Relationship {
            schema: 1,
            task_id: task.id.clone(),
            owner_device: task.owner_device.clone(),
            left_replica: task.left.id.clone(),
            right_replica: task.right.id.clone(),
        };
        if known
            && endpoint
                .read_json::<Relationship>(&path, 4096, &opts.cancel)
                .await?
                .is_none()
        {
            return Err(Error::Other(
                "Known relationship metadata disappeared; explicit recovery is required".into(),
            ));
        }
        if !opts.dry_run {
            endpoint
                .create_json(&path, &relation, task.exclusive_access, &opts.cancel)
                .await?;
        }
        if let Some(actual) = endpoint
            .read_json::<Relationship>(&path, 4096, &opts.cancel)
            .await?
        {
            if actual.schema != 1
                || actual.task_id != task.id
                || actual.owner_device != task.owner_device
                || actual.left_replica != task.left.id
                || actual.right_replica != task.right.id
            {
                return Err(Error::Other(
                    "Relationship is owned by another executor".into(),
                ));
            }
        }
        Ok(())
    }

    async fn execute(
        &self,
        task: &SyncTask,
        endpoints: &[Storage],
        spool: &std::path::Path,
        opts: &SyncOptions,
        sink: Arc<dyn EventSink>,
    ) -> Result<SyncReport> {
        let pending = self.db.get_document::<Journal>("sync_journal", &task.id)?;
        let recovered = pending.is_some();
        let mut journal = if let Some(pending) = pending {
            if pending.schema != 1
                || pending.task_id != task.id
                || pending.task_fingerprint != plan::fingerprint(task)?
                || pending.next > pending.operations.len()
            {
                return Err(Error::Other(
                    "Pending journal does not match task configuration".into(),
                ));
            }
            pending
        } else {
            sink.emit(Event::Phase {
                job_id: task.id.clone(),
                phase: mysync_core::Phase::Scan,
            });
            let left = endpoints[0].snapshot(spool, &opts.cancel).await?;
            let right = endpoints[1].snapshot(spool, &opts.cancel).await?;
            let baseline = self
                .db
                .get_document::<Baseline>("sync_baseline", &task.id)?
                .unwrap_or_else(|| Baseline::empty(&task.id));
            plan::plan(task, &baseline, &left, &right)?
        };
        for op in &journal.operations[journal.next..] {
            check_deletion_source(op, endpoints, &opts.cancel).await?;
        }
        let copied = journal
            .operations
            .iter()
            .filter(|op| op.after.is_some())
            .count() as u64;
        let deleted = journal.operations.len() as u64 - copied;
        sink.emit(Event::PlanReady {
            job_id: task.id.clone(),
            uploads: copied,
            updates: 0,
            deletes: deleted,
            skips: 0,
            bytes: journal
                .operations
                .iter()
                .filter_map(|op| op.after.as_ref())
                .map(|r| r.size)
                .sum(),
        });
        let report = SyncReport {
            task_id: task.id.clone(),
            generation: journal.baseline.generation.clone(),
            copied,
            deleted,
            conflicts: journal.conflicts.clone(),
            dry_run: opts.dry_run,
            recovered,
        };
        if opts.dry_run {
            return Ok(report);
        }
        self.db.put_document("sync_journal", &task.id, &journal)?;
        for (index, dirs) in [&journal.dirs_left, &journal.dirs_right]
            .into_iter()
            .enumerate()
        {
            for dir in dirs {
                endpoints[index].create_dir(dir).await?;
            }
        }
        while journal.next < journal.operations.len() {
            if opts.cancel.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let op = &journal.operations[journal.next];
            path::portable(&op.path)?;
            self.apply(task, op, endpoints, spool, &opts.cancel).await?;
            sink.emit(Event::FileFinished {
                job_id: task.id.clone(),
                path: op.path.clone(),
                status: if op.after.is_some() {
                    mysync_core::FileStatus::Uploaded
                } else {
                    mysync_core::FileStatus::Deleted
                },
            });
            journal.next += 1;
            self.db.put_document("sync_journal", &task.id, &journal)?;
        }
        for op in &journal.operations {
            let target = &endpoints[if op.side == Side::Left { 0 } else { 1 }];
            if target.capture(&op.path, spool, &opts.cancel).await? != op.after {
                return Err(Error::Other(
                    "Endpoint changed after an operation; baseline was not committed".into(),
                ));
            }
        }
        let baseline_path = format!(
            "{META}/baselines/{}/{}.json",
            task.id, journal.baseline.generation
        );
        for endpoint in endpoints {
            endpoint
                .create_json(
                    &baseline_path,
                    &journal.baseline,
                    task.exclusive_access,
                    &opts.cancel,
                )
                .await?;
            let actual: Baseline = endpoint
                .read_json(&baseline_path, 64 * 1024 * 1024, &opts.cancel)
                .await?
                .ok_or_else(|| Error::Other("Baseline publication missing".into()))?;
            if serde_json::to_value(actual)? != serde_json::to_value(&journal.baseline)? {
                return Err(Error::Other(
                    "Published baseline failed verification".into(),
                ));
            }
        }
        self.db
            .commit_document("sync_baseline", &task.id, &journal.baseline, "sync_journal")?;
        // Only committed, unreferenced staging is reclaimed. Tombstones and
        // endpoint archives are retained without an unsafe age-only GC.
        if let Err(error) = std::fs::remove_dir_all(spool) {
            tracing::warn!(%error, "Unreferenced sync staging could not be removed");
        }
        Ok(report)
    }

    async fn apply(
        &self,
        task: &SyncTask,
        op: &Operation,
        endpoints: &[Storage],
        spool: &std::path::Path,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let target = &endpoints[if op.side == Side::Left { 0 } else { 1 }];
        let current = target.capture(&op.path, spool, cancel).await?;
        let archive = format!("{META}/archives/{}/{}/{}", task.id, op.id, op.path);
        if current == op.after {
            if op.before.is_some() && target.capture(&archive, spool, cancel).await? != op.before {
                return Err(Error::Other(format!("Target already changed without a verified archive: {}; retain pending data and replan explicitly", op.path)));
            }
            return Ok(());
        }
        let archived = target.capture(&archive, spool, cancel).await?;
        if archived.is_some() && archived != op.before {
            return Err(Error::Other(format!(
                "Archive differs from the expected revision: {archive}"
            )));
        }
        if current != op.before && !(current.is_none() && archived == op.before) {
            return Err(Error::Other(format!(
                "Journal precondition changed: {}; retain pending data and replan explicitly",
                op.path
            )));
        }
        if current.is_some() {
            // If a prior rename was acknowledged ambiguously, preserve another
            // copy rather than deleting a recreated file on the retry path.
            let archive = if archived.is_some() {
                format!(
                    "{META}/archives/{}/replay-{}/{}",
                    task.id,
                    ulid::Ulid::new(),
                    op.path
                )
            } else {
                archive
            };
            check_deletion_source(op, endpoints, cancel).await?;
            target
                .archive(&op.path, &archive, task.exclusive_access)
                .await?;
            if target.capture(&archive, spool, cancel).await? != op.before {
                return Err(Error::Other(format!(
                    "File changed while archiving; bytes preserved at {archive}"
                )));
            }
        }
        if let Some(revision) = &op.after {
            let temporary = format!("{META}/staging/{}/{}", task.id, op.id);
            target
                .publish(
                    &op.path,
                    revision,
                    &temporary,
                    spool,
                    task.exclusive_access,
                    cancel,
                )
                .await?;
        }
        Ok(())
    }
}
