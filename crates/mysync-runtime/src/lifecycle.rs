use crate::{Error, Result, Runtime, ScheduleState};
use chrono::{DateTime, Utc};
use mysync_core::{lock::OperationLock, Event, EventSink, SnapshotStatus};
use mysync_engine::{RestoreOptions, RestoreReport, RunOptions, RunReport};
use mysync_index::Db;
use serde::{Deserialize, Serialize};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunKind {
    Backup,
    Restore,
    Sync,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Running,
    Ok,
    Failed,
    Cancelled,
    Interrupted,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Ok => "ok",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Interrupted => "interrupted",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub id: String,
    pub task_id: String,
    pub kind: RunKind,
    pub status: RunStatus,
    pub request: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub output: Option<serde_json::Value>,
    pub error: Option<String>,
}

pub(crate) struct RunGuard {
    runtime: Runtime,
    pub record: RunRecord,
    _task: OperationLock,
    _id: OperationLock,
    cancel_watch: tokio::task::JoinHandle<()>,
    finished: bool,
}

impl RunGuard {
    pub fn finish<T: Serialize>(
        &mut self,
        status: RunStatus,
        output: Option<&T>,
        error: Option<String>,
        schedule: Option<ScheduleState>,
    ) -> Result<()> {
        self.record.status = status;
        self.record.finished_at = Some(Utc::now());
        self.record.error = error;
        self.record.output = output
            .map(serde_json::to_value)
            .transpose()
            .map_err(mysync_core::Error::from)?;
        let document = schedule
            .map(|state| serde_json::to_value(state).map(|value| ("schedule", value)))
            .transpose()
            .map_err(mysync_core::Error::from)?;
        self.runtime.db.commit_run(
            &self.record.id,
            &self.record.task_id,
            status.as_str(),
            &self.record,
            document,
        )?;
        self.finished = true;
        Ok(())
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        self.cancel_watch.abort();
        self.runtime.running.lock().remove(&self.record.task_id);
        if !self.finished {
            self.record.status = RunStatus::Interrupted;
            self.record.finished_at = Some(Utc::now());
            self.record.error = Some("Execution interrupted before a durable result".into());
            self.record.output = None;
            if let Err(error) = self.runtime.save_run(&self.record) {
                tracing::error!(%error, "Unable to save interrupted run");
            }
            if self.record.kind == RunKind::Backup {
                let _ = self.runtime.db.mark_stale_running(&self.record.task_id);
            }
        }
    }
}

pub(crate) struct DurableSink {
    db: Arc<Db>,
    id: String,
    delegate: Arc<dyn EventSink>,
    cancel: CancellationToken,
    failed: AtomicBool,
}

impl DurableSink {
    pub fn check(&self) -> Result<()> {
        if self.failed.load(Ordering::Relaxed) {
            Err(Error::Other("Unable to persist runtime events".into()))
        } else {
            Ok(())
        }
    }
}

impl EventSink for DurableSink {
    fn emit(&self, event: Event) {
        if let Err(error) = self.db.append_event(&self.id, &event) {
            tracing::error!(%error, "Event persistence failed; stopping execution");
            self.failed.store(true, Ordering::Relaxed);
            self.cancel.cancel();
        }
        self.delegate.emit(event);
    }
}

impl Runtime {
    pub(crate) fn save_run(&self, record: &RunRecord) -> Result<()> {
        self.db
            .put_run(&record.id, &record.task_id, record.status.as_str(), record)?;
        Ok(())
    }

    pub(crate) fn begin(
        &self,
        task_id: &str,
        kind: RunKind,
        id: &str,
        request: &str,
        cancel: CancellationToken,
    ) -> Result<std::result::Result<RunGuard, RunRecord>> {
        self.begin_locked(task_id, kind, id, request, cancel, self.task_lock(task_id)?)
    }

    pub(crate) fn begin_locked(
        &self,
        task_id: &str,
        kind: RunKind,
        id: &str,
        request: &str,
        cancel: CancellationToken,
        task_lock: OperationLock,
    ) -> Result<std::result::Result<RunGuard, RunRecord>> {
        ulid::Ulid::from_string(id).map_err(|_| Error::Other("Run ID must be a ULID".into()))?;
        let id_lock = self.task_lock(&format!("run:{id}"))?;
        if let Some(mut record) = self.db.get_run::<RunRecord>(id)? {
            if record.task_id != task_id || record.kind != kind || record.request != request {
                return Err(Error::Other(
                    "Run ID is already bound to another request".into(),
                ));
            }
            if record.status == RunStatus::Running {
                record.status = RunStatus::Interrupted;
                record.finished_at = Some(Utc::now());
                record.error =
                    Some("Interrupted command; issue a new run ID to resume safely".into());
                self.save_run(&record)?;
            }
            return Ok(Err(record));
        }
        // This task's OS lock proves its old process is no longer executing it.
        for mut stale in self.db.running_runs::<RunRecord>(Some(task_id))? {
            stale.status = RunStatus::Interrupted;
            stale.finished_at = Some(Utc::now());
            stale.error = Some("Previous process stopped before recording a result".into());
            self.save_run(&stale)?;
        }
        let record = RunRecord {
            id: id.into(),
            task_id: task_id.into(),
            kind,
            request: request.into(),
            status: RunStatus::Running,
            started_at: Utc::now(),
            finished_at: None,
            output: None,
            error: None,
        };
        self.save_run(&record)?;
        if self.db.get_document::<bool>("cancel", id)?.unwrap_or(false) {
            cancel.cancel();
        }
        self.running.lock().insert(task_id.into(), cancel.clone());
        let db = self.db.clone();
        let run_id = id.to_string();
        let watch = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(std::time::Duration::from_millis(300)) => {}
                }
                match db.get_document::<bool>("cancel", &run_id) {
                    Ok(Some(true)) | Err(_) => {
                        cancel.cancel();
                        break;
                    }
                    _ => {}
                }
            }
        });
        Ok(Ok(RunGuard {
            runtime: self.clone(),
            record,
            _task: task_lock,
            _id: id_lock,
            cancel_watch: watch,
            finished: false,
        }))
    }

    pub(crate) fn durable_sink(
        &self,
        id: &str,
        sink: Arc<dyn EventSink>,
        cancel: CancellationToken,
    ) -> Arc<DurableSink> {
        Arc::new(DurableSink {
            db: self.db.clone(),
            id: id.into(),
            delegate: sink,
            cancel,
            failed: AtomicBool::new(false),
        })
    }

    pub fn cancel_task(&self, task_id: &str) -> Result<bool> {
        let runs = self.db.running_runs::<RunRecord>(Some(task_id))?;
        for record in &runs {
            self.db.put_document("cancel", &record.id, &true)?;
        }
        if let Some(token) = self.running.lock().get(task_id) {
            token.cancel();
        }
        Ok(!runs.is_empty())
    }

    pub fn cancel_run(&self, run_id: &str) -> Result<()> {
        ulid::Ulid::from_string(run_id).map_err(|_| Error::Other("Invalid run ID".into()))?;
        self.db.put_document("cancel", run_id, &true)?;
        if let Some(run) = self.db.get_run::<RunRecord>(run_id)? {
            if run.status == RunStatus::Running {
                if let Some(token) = self.running.lock().get(&run.task_id) {
                    token.cancel();
                }
            }
        }
        Ok(())
    }

    pub fn cancel_all(&self) -> Result<()> {
        for run in self.db.running_runs::<RunRecord>(None)? {
            self.cancel_task(&run.task_id)?;
        }
        Ok(())
    }

    pub fn recover_interrupted(&self) -> Result<u64> {
        let mut count = 0;
        for candidate in self.db.running_runs::<RunRecord>(None)? {
            if let Ok(_lock) = self.task_lock(&candidate.task_id) {
                let Some(mut run) = self.db.get_run::<RunRecord>(&candidate.id)? else {
                    continue;
                };
                if run.status != RunStatus::Running {
                    continue;
                }
                run.status = RunStatus::Interrupted;
                run.finished_at = Some(Utc::now());
                run.error = Some("Previous process stopped".into());
                self.save_run(&run)?;
                if run.kind == RunKind::Backup {
                    self.db.mark_stale_running(&run.task_id)?;
                }
                count += 1;
            }
        }
        Ok(count)
    }

    pub async fn run_backup_id(
        &self,
        task_id: &str,
        options: RunOptions,
        sink: Arc<dyn EventSink>,
        run_id: &str,
    ) -> Result<RunReport> {
        self.run_backup_locked(task_id, options, sink, run_id, self.task_lock(task_id)?)
            .await
    }

    pub(crate) async fn run_backup_locked(
        &self,
        task_id: &str,
        options: RunOptions,
        sink: Arc<dyn EventSink>,
        run_id: &str,
        task_lock: OperationLock,
    ) -> Result<RunReport> {
        let request = format!(
            "backup:{}:{}:{:?}",
            options.dry_run, options.verify_remote, options.parallel
        );
        let mut guard = match self.begin_locked(
            task_id,
            RunKind::Backup,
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
        let result = if cancel.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            self.engine.run(task_id, options, sink.clone()).await
        };
        let events = sink.check();
        let events_failed = events.is_err();
        let result = events.and(result);
        let status = match &result {
            Err(_) if events_failed => RunStatus::Failed,
            Ok(report) => match report.status {
                SnapshotStatus::Ok => RunStatus::Ok,
                SnapshotStatus::Cancelled => RunStatus::Cancelled,
                _ => RunStatus::Failed,
            },
            Err(_) if cancel.is_cancelled() => RunStatus::Cancelled,
            Err(_) => RunStatus::Failed,
        };
        let schedule = if dry_run {
            None
        } else {
            self.db
                .get_job(task_id)?
                .map(|job| self.finished_schedule(task_id, &job.schedule, job.created_at, status))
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

    pub async fn restore_id(
        &self,
        task_id: &str,
        options: RestoreOptions,
        sink: Arc<dyn EventSink>,
        run_id: &str,
    ) -> Result<RestoreReport> {
        let request = format!(
            "restore:{:?}:{:?}:{:?}:{}:{}",
            options.snapshot_id, options.dest, options.only, options.overwrite, options.verify
        );
        let mut guard = match self.begin(
            task_id,
            RunKind::Restore,
            run_id,
            &request,
            options.cancel.clone(),
        )? {
            Ok(guard) => guard,
            Err(record) => return replay(record),
        };
        let sink = self.durable_sink(run_id, sink, options.cancel.clone());
        let cancel = options.cancel.clone();
        let result =
            mysync_engine::restore::restore(&self.engine, task_id, options, sink.clone()).await;
        let events = sink.check();
        let events_failed = events.is_err();
        let result = events.and(result);
        let status = match &result {
            Err(_) if events_failed => RunStatus::Failed,
            Ok(report) if report.failed.is_empty() => RunStatus::Ok,
            Err(_) if cancel.is_cancelled() => RunStatus::Cancelled,
            _ => RunStatus::Failed,
        };
        guard.finish(
            status,
            result.as_ref().ok(),
            result.as_ref().err().map(ToString::to_string),
            None,
        )?;
        result
    }
}

pub(crate) fn replay<T: serde::de::DeserializeOwned>(record: RunRecord) -> Result<T> {
    if matches!(record.status, RunStatus::Running | RunStatus::Interrupted) {
        return Err(Error::Other(record.error.unwrap_or_else(|| {
            "Execution interrupted; use a new run ID".into()
        })));
    }
    match record.output {
        Some(value) => serde_json::from_value(value).map_err(|e| Error::Other(e.to_string())),
        None => Err(Error::Other(
            record
                .error
                .unwrap_or_else(|| record.status.as_str().into()),
        )),
    }
}
