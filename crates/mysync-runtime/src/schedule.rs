use crate::{Result, RunRecord, RunStatus, Runtime};
use chrono::{DateTime, Duration, Utc};
use mysync_core::{EventSink, Schedule, Trigger};
use mysync_engine::RunOptions;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleState {
    pub schedule: Schedule,
    pub next_due: Option<DateTime<Utc>>,
    pub retry_at: Option<DateTime<Utc>>,
    pub failures: u32,
    pub last_finished: Option<DateTime<Utc>>,
}

impl ScheduleState {
    pub fn new(schedule: Schedule, anchor: DateTime<Utc>) -> Self {
        Self {
            next_due: schedule.next_after(anchor),
            schedule,
            retry_at: None,
            failures: 0,
            last_finished: None,
        }
    }

    pub fn due(&self, now: DateTime<Utc>) -> Option<Trigger> {
        if self.schedule == Schedule::Manual {
            return None;
        }
        if let Some(retry) = self.retry_at {
            return (retry <= now).then_some(Trigger::Retry);
        }
        self.next_due
            .filter(|at| *at <= now)
            .map(|_| Trigger::Scheduled)
    }

    pub fn finish(&mut self, status: RunStatus, now: DateTime<Utc>) {
        self.last_finished = Some(now);
        self.next_due = self.schedule.next_after(now);
        if status == RunStatus::Failed && self.schedule != Schedule::Manual {
            self.failures = self.failures.saturating_add(1);
            self.retry_at =
                (self.failures <= 3).then(|| now + Duration::minutes(1 << (self.failures - 1)));
            if self.retry_at.is_none() {
                self.failures = 0;
            }
        } else {
            self.failures = 0;
            self.retry_at = None;
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DueResult {
    pub task_id: String,
    pub status: RunStatus,
    pub error: Option<String>,
}

impl Runtime {
    pub fn schedule_state(
        &self,
        id: &str,
        schedule: &Schedule,
        anchor: DateTime<Utc>,
    ) -> Result<ScheduleState> {
        let state = self.db.get_document::<ScheduleState>("schedule", id)?;
        Ok(match state {
            Some(state) if &state.schedule == schedule => state,
            _ => ScheduleState::new(schedule.clone(), anchor),
        })
    }

    pub(crate) fn finished_schedule(
        &self,
        id: &str,
        schedule: &Schedule,
        anchor: DateTime<Utc>,
        status: RunStatus,
    ) -> Result<ScheduleState> {
        let mut state = self.schedule_state(id, schedule, anchor)?;
        state.finish(status, Utc::now());
        Ok(state)
    }

    pub async fn run_due(
        &self,
        sink: Arc<dyn EventSink>,
        cancel: CancellationToken,
    ) -> Result<Vec<DueResult>> {
        // All hosts use this lock; manual invocations still use task/account locks.
        let _scheduler = self.task_lock("scheduler")?;
        let mut results = Vec::new();
        for job in self.db.list_jobs()? {
            if cancel.is_cancelled() {
                break;
            }
            // Re-read configuration and due state while holding the same lock
            // as execution, so a finishing manual run cannot leave a stale tick.
            let Ok(task_lock) = self.task_lock(&job.id) else {
                continue;
            };
            let Some(job) = self.db.get_job(&job.id)? else {
                continue;
            };
            if !job.enabled || job.repository.as_ref().is_some_and(|r| r.read_only) {
                continue;
            }
            let state = self.schedule_state(&job.id, &job.schedule, job.created_at)?;
            let Some(trigger) = state.due(Utc::now()) else {
                continue;
            };
            let run_id = ulid::Ulid::new().to_string();
            let result = self
                .run_backup_locked(
                    &job.id,
                    RunOptions {
                        trigger,
                        cancel: cancel.child_token(),
                        ..Default::default()
                    },
                    sink.clone(),
                    &run_id,
                    task_lock,
                )
                .await;
            results.push(DueResult {
                task_id: job.id,
                status: self.due_status(&run_id)?,
                error: match result {
                    Ok(report) => (!report.failures.is_empty())
                        .then(|| format!("{} files failed", report.failures.len())),
                    Err(error) => Some(error.to_string()),
                },
            });
        }
        for task in self.list_sync_tasks()? {
            if cancel.is_cancelled() {
                break;
            }
            let Ok(task_lock) = self.task_lock(&task.id) else {
                continue;
            };
            let Some(task) = self
                .db
                .get_document::<mysync_core::sync::SyncTask>("sync_task", &task.id)?
            else {
                continue;
            };
            if !task.enabled {
                continue;
            }
            let state = self.schedule_state(&task.id, &task.schedule, task.created_at)?;
            let Some(trigger) = state.due(Utc::now()) else {
                continue;
            };
            let run_id = ulid::Ulid::new().to_string();
            let result = self
                .run_sync_locked(
                    &task.id,
                    crate::SyncOptions {
                        dry_run: false,
                        cancel: cancel.child_token(),
                    },
                    trigger,
                    sink.clone(),
                    &run_id,
                    task_lock,
                )
                .await;
            results.push(DueResult {
                task_id: task.id,
                status: self.due_status(&run_id)?,
                error: result.err().map(|error| error.to_string()),
            });
        }
        Ok(results)
    }

    fn due_status(&self, run_id: &str) -> Result<RunStatus> {
        // A task's child token can be cancelled without stopping this tick.
        // The durable run, not the scheduler's parent token, is authoritative.
        Ok(self
            .db
            .get_run::<RunRecord>(run_id)?
            .map(|run| run.status)
            .unwrap_or(RunStatus::Failed))
    }

    pub async fn serve_scheduler(&self, sink: Arc<dyn EventSink>, cancel: CancellationToken) {
        loop {
            if cancel.is_cancelled() {
                break;
            }
            if let Err(error) = self.run_due(sink.clone(), cancel.child_token()).await {
                tracing::debug!(%error, "Scheduler tick skipped");
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {}
            }
        }
    }
}
