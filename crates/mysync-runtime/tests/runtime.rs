use chrono::{Duration, Utc};
use mysync_core::{
    config::AppPaths, event::NoopSink, secret::MemorySecretStore, ProviderAccount, ProviderKind,
    Schedule,
};
use mysync_engine::RunOptions;
use mysync_index::Db;
use mysync_providers::mock::MockProvider;
use mysync_runtime::{CreateJobInput, RunRecord, RunStatus, Runtime, ScheduleState};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn setup() -> (tempfile::TempDir, Runtime, String) {
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(&temp.path().join("state/mysync.db")).unwrap());
    let mock = Arc::new(MockProvider::new());
    let runtime = Runtime::from_parts(
        AppPaths {
            data_dir: temp.path().join("state"),
        },
        db.clone(),
        Arc::new(MemorySecretStore::default()),
        Arc::new(move |_| Ok(mock.clone())),
    )
    .unwrap();
    let account = ProviderAccount::new(ProviderKind::Webdav, "test");
    db.upsert_account(&account).unwrap();
    std::fs::create_dir_all(temp.path().join("files")).unwrap();
    std::fs::write(temp.path().join("files/a"), "hello").unwrap();
    let job = runtime
        .create_job(CreateJobInput {
            name: "test".into(),
            provider_id: account.id,
            local_root: temp.path().join("files").to_string_lossy().into_owned(),
            remote_root: "/backup".into(),
            schedule: "manual".into(),
            excludes: vec![],
            includes: vec![],
            delete_mode: "versioned".into(),
            keep_snapshots: 30,
            parallel: 2,
        })
        .unwrap();
    (temp, runtime, job.id)
}

fn local_sync(temp: &tempfile::TempDir, runtime: &Runtime) -> mysync_core::sync::SyncTask {
    use mysync_core::sync::{EndpointLocation, SyncMode};
    std::fs::create_dir(temp.path().join("right")).unwrap();
    runtime
        .create_sync_task(mysync_runtime::CreateSyncInput {
            name: "local sync".into(),
            dataset_id: None,
            left: EndpointLocation::Local {
                root: temp.path().join("files"),
            },
            right: EndpointLocation::Local {
                root: temp.path().join("right"),
            },
            mode: SyncMode::Bidirectional,
            schedule: "manual".into(),
            exclusive_access: false,
        })
        .unwrap()
}

#[tokio::test]
async fn run_id_is_durable_and_not_reexecuted() {
    let (_temp, runtime, job_id) = setup();
    let id = ulid::Ulid::new().to_string();
    let first = runtime
        .run_backup_id(&job_id, RunOptions::default(), Arc::new(NoopSink), &id)
        .await
        .unwrap();
    let again = runtime
        .run_backup_id(&job_id, RunOptions::default(), Arc::new(NoopSink), &id)
        .await
        .unwrap();
    assert_eq!(first.snapshot_id, again.snapshot_id);
    assert_eq!(runtime.db.count_snapshots(&job_id).unwrap(), 1);
    assert_eq!(
        runtime
            .db
            .get_run::<RunRecord>(&id)
            .unwrap()
            .unwrap()
            .status,
        RunStatus::Ok
    );
    assert!(!runtime.db.events_after(0, 100).unwrap().is_empty());
    assert!(runtime
        .run_backup_id(
            &job_id,
            RunOptions {
                dry_run: true,
                ..Default::default()
            },
            Arc::new(NoopSink),
            &id
        )
        .await
        .is_err());
}

#[tokio::test]
async fn manual_jobs_are_not_due_and_initial_interval_uses_creation() {
    let (_temp, runtime, job_id) = setup();
    assert!(runtime
        .run_due(Arc::new(NoopSink), CancellationToken::new())
        .await
        .unwrap()
        .is_empty());
    let mut job = runtime.db.get_job(&job_id).unwrap().unwrap();
    job.id = ulid::Ulid::new().to_string();
    job.schedule = Schedule::Interval { minutes: 1 };
    job.created_at = Utc::now() - Duration::minutes(2);
    runtime.db.upsert_job(&job).unwrap();
    let runs = runtime
        .run_due(Arc::new(NoopSink), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, RunStatus::Ok);
    assert!(runtime
        .run_due(Arc::new(NoopSink), CancellationToken::new())
        .await
        .unwrap()
        .is_empty());
}

#[test]
fn retry_is_bounded_cancelled_is_not_retried() {
    let now = Utc::now();
    let mut state = ScheduleState::new(Schedule::Interval { minutes: 60 }, now);
    assert!(state.due(now).is_none());
    for minute in [1, 2, 4] {
        state.finish(RunStatus::Failed, now);
        assert_eq!(state.retry_at, Some(now + Duration::minutes(minute)));
    }
    state.finish(RunStatus::Failed, now);
    assert!(state.retry_at.is_none());
    state.finish(RunStatus::Cancelled, now);
    assert!(state.retry_at.is_none());
}

#[tokio::test]
async fn live_task_cannot_be_removed_or_run_by_other_host() {
    let (_temp, runtime, job_id) = setup();
    let lock = runtime.task_lock(&job_id).unwrap();
    assert!(runtime.delete_job(&job_id).is_err());
    assert!(runtime
        .run_backup(&job_id, RunOptions::default(), Arc::new(NoopSink))
        .await
        .is_err());
    drop(lock);
    let job = runtime.db.get_job(&job_id).unwrap().unwrap();
    assert!(runtime.delete_account(&job.provider_id).is_err());
    runtime.delete_job(&job_id).unwrap();
    runtime.delete_account(&job.provider_id).unwrap();
}

#[tokio::test]
async fn cancellation_before_native_execution_cannot_be_lost() {
    let (_temp, runtime, job_id) = setup();
    let run_id = ulid::Ulid::new().to_string();
    runtime.cancel_run(&run_id).unwrap();
    assert!(runtime
        .run_backup_id(&job_id, RunOptions::default(), Arc::new(NoopSink), &run_id)
        .await
        .is_err());
    assert_eq!(runtime.db.count_snapshots(&job_id).unwrap(), 0);
    assert_eq!(
        runtime
            .db
            .get_run::<RunRecord>(&run_id)
            .unwrap()
            .unwrap()
            .status,
        RunStatus::Cancelled
    );
}

#[tokio::test]
async fn scheduler_skips_live_tasks_and_reloads_completed_schedule_after_restart() {
    let (_temp, runtime, job_id) = setup();
    let mut job = runtime.db.get_job(&job_id).unwrap().unwrap();
    job.schedule = Schedule::Interval { minutes: 60 };
    job.created_at = Utc::now() - Duration::hours(2);
    runtime.db.upsert_job(&job).unwrap();
    runtime
        .db
        .put_document(
            "schedule",
            &job.id,
            &ScheduleState::new(job.schedule.clone(), job.created_at),
        )
        .unwrap();
    let lock = runtime.task_lock(&job_id).unwrap();
    assert!(runtime
        .run_due(Arc::new(NoopSink), CancellationToken::new())
        .await
        .unwrap()
        .is_empty());
    assert!(runtime
        .db
        .list_runs::<RunRecord>(None, 100)
        .unwrap()
        .is_empty());
    drop(lock);
    runtime
        .run_backup(&job_id, RunOptions::default(), Arc::new(NoopSink))
        .await
        .unwrap();
    let reopened = Runtime::open(Some(runtime.paths.data_dir.clone())).unwrap();
    assert!(reopened
        .run_due(Arc::new(NoopSink), CancellationToken::new())
        .await
        .unwrap()
        .is_empty());
    assert_eq!(reopened.db.count_snapshots(&job_id).unwrap(), 1);
    assert!(reopened
        .db
        .get_document::<ScheduleState>("schedule", &job_id)
        .unwrap()
        .unwrap()
        .last_finished
        .is_some());
}

#[tokio::test]
async fn missing_sync_task_is_failed_not_interrupted() {
    let (_temp, runtime, _) = setup();
    let run = ulid::Ulid::new().to_string();
    assert!(runtime
        .run_sync_id(
            &ulid::Ulid::new().to_string(),
            Default::default(),
            mysync_core::Trigger::Manual,
            Arc::new(NoopSink),
            &run
        )
        .await
        .is_err());
    assert_eq!(
        runtime
            .db
            .get_run::<RunRecord>(&run)
            .unwrap()
            .unwrap()
            .status,
        RunStatus::Failed
    );
}

#[tokio::test]
async fn scheduler_reports_task_cancellation_without_stopping_other_due_tasks() {
    struct CancelOnPlan(Runtime);
    impl mysync_core::EventSink for CancelOnPlan {
        fn emit(&self, event: mysync_core::Event) {
            if let mysync_core::Event::PlanReady { job_id, .. } = event {
                assert!(self.0.cancel_task(&job_id).unwrap());
            }
        }
    }
    let (temp, runtime, job_id) = setup();
    let mut job = runtime.db.get_job(&job_id).unwrap().unwrap();
    job.schedule = Schedule::Interval { minutes: 60 };
    job.created_at = Utc::now() - Duration::hours(2);
    runtime.db.upsert_job(&job).unwrap();
    runtime
        .db
        .put_document(
            "schedule",
            &job.id,
            &ScheduleState::new(job.schedule.clone(), job.created_at),
        )
        .unwrap();
    let mut task = local_sync(&temp, &runtime);
    task.schedule = job.schedule;
    task.created_at = job.created_at;
    runtime
        .db
        .put_document("sync_task", &task.id, &task)
        .unwrap();

    let parent = CancellationToken::new();
    let results = runtime
        .run_due(Arc::new(CancelOnPlan(runtime.clone())), parent.clone())
        .await
        .unwrap();
    assert!(!parent.is_cancelled());
    assert_eq!(results.len(), 2);
    for result in results {
        assert_eq!(result.status, RunStatus::Cancelled);
        assert_eq!(
            runtime
                .db
                .list_runs::<RunRecord>(Some(&result.task_id), 1)
                .unwrap()[0]
                .status,
            RunStatus::Cancelled
        );
        assert!(runtime
            .db
            .get_document::<ScheduleState>("schedule", &result.task_id)
            .unwrap()
            .unwrap()
            .retry_at
            .is_none());
    }
}

#[tokio::test]
async fn event_persistence_failure_is_not_reported_as_user_cancellation() {
    use mysync_runtime::RunKind;
    for kind in [RunKind::Backup, RunKind::Restore, RunKind::Sync] {
        let (temp, runtime, job_id) = setup();
        let task_id = if kind == RunKind::Sync {
            local_sync(&temp, &runtime).id
        } else {
            runtime
                .run_backup(&job_id, RunOptions::default(), Arc::new(NoopSink))
                .await
                .unwrap();
            job_id.clone()
        };
        let conn = rusqlite::Connection::open(runtime.paths.db_path()).unwrap();
        conn.execute_batch("CREATE TRIGGER reject_events BEFORE INSERT ON runtime_events BEGIN SELECT RAISE(ABORT, 'injected event failure'); END;").unwrap();
        let id = ulid::Ulid::new().to_string();
        let error = match kind {
            RunKind::Backup => runtime
                .run_backup_id(&task_id, RunOptions::default(), Arc::new(NoopSink), &id)
                .await
                .unwrap_err()
                .to_string(),
            RunKind::Restore => runtime
                .restore_id(
                    &task_id,
                    mysync_engine::RestoreOptions {
                        dest: temp.path().join("restore"),
                        ..Default::default()
                    },
                    Arc::new(NoopSink),
                    &id,
                )
                .await
                .unwrap_err()
                .to_string(),
            RunKind::Sync => runtime
                .run_sync_id(
                    &task_id,
                    Default::default(),
                    mysync_core::Trigger::Manual,
                    Arc::new(NoopSink),
                    &id,
                )
                .await
                .unwrap_err()
                .to_string(),
        };
        assert!(error.contains("Unable to persist runtime events"));
        assert_eq!(
            runtime
                .db
                .get_run::<RunRecord>(&id)
                .unwrap()
                .unwrap()
                .status,
            RunStatus::Failed,
            "{kind:?}"
        );
    }
}

#[test]
fn stale_runs_are_recovered_only_after_the_executor_releases_its_lock() {
    let (_temp, runtime, job_id) = setup();
    let run = RunRecord {
        id: ulid::Ulid::new().to_string(),
        task_id: job_id.clone(),
        kind: mysync_runtime::RunKind::Backup,
        status: RunStatus::Running,
        request: "backup:false:false:None".into(),
        started_at: Utc::now(),
        finished_at: None,
        output: None,
        error: None,
    };
    runtime
        .db
        .put_run(&run.id, &job_id, "running", &run)
        .unwrap();
    let lock = runtime.task_lock(&job_id).unwrap();
    assert_eq!(runtime.recover_interrupted().unwrap(), 0);
    drop(lock);
    let reopened = Runtime::open(Some(runtime.paths.data_dir.clone())).unwrap();
    assert_eq!(reopened.recover_interrupted().unwrap(), 0);
    assert_eq!(
        runtime
            .db
            .get_run::<RunRecord>(&run.id)
            .unwrap()
            .unwrap()
            .status,
        RunStatus::Interrupted
    );
}

#[test]
fn cancellation_child_process() {
    let Ok(path) = std::env::var("MYSYNC_TEST_CANCEL_DATA") else {
        return;
    };
    let runtime = Runtime::open(Some(path.into())).unwrap();
    assert!(runtime
        .cancel_task(&std::env::var("MYSYNC_TEST_CANCEL_TASK").unwrap())
        .unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_process_can_cancel_a_running_transfer() {
    struct Pause(Arc<tokio::sync::Notify>);
    impl mysync_core::EventSink for Pause {
        fn emit(&self, event: mysync_core::Event) {
            if matches!(
                event,
                mysync_core::Event::Phase {
                    phase: mysync_core::Phase::Transfer,
                    ..
                }
            ) {
                self.0.notify_one();
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
    }
    let (_temp, runtime, job_id) = setup();
    let ready = Arc::new(tokio::sync::Notify::new());
    let worker = runtime.clone();
    let task_id = job_id.clone();
    let sink = Arc::new(Pause(ready.clone()));
    let run = tokio::spawn(async move {
        worker
            .run_backup(&task_id, RunOptions::default(), sink)
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), ready.notified())
        .await
        .unwrap();
    let output = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "cancellation_child_process"])
        .env("MYSYNC_TEST_CANCEL_DATA", &runtime.paths.data_dir)
        .env("MYSYNC_TEST_CANCEL_TASK", &job_id)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(tokio::time::timeout(std::time::Duration::from_secs(5), run)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert_eq!(
        runtime.db.list_runs::<RunRecord>(Some(&job_id), 1).unwrap()[0].status,
        RunStatus::Cancelled
    );
}

#[tokio::test]
async fn explicit_replan_preserves_journal_and_spool_even_after_partial_recovery() {
    struct StopAfterFile(CancellationToken);
    impl mysync_core::EventSink for StopAfterFile {
        fn emit(&self, event: mysync_core::Event) {
            if matches!(event, mysync_core::Event::FileFinished { .. }) {
                self.0.cancel();
            }
        }
    }
    for recovery_state in ["original", "partial", "missing_staging"] {
        let (temp, runtime, _) = setup();
        let task = local_sync(&temp, &runtime);
        let cancel = CancellationToken::new();
        assert!(runtime
            .run_sync(
                &task.id,
                mysync_runtime::SyncOptions {
                    cancel: cancel.clone(),
                    dry_run: false
                },
                Arc::new(StopAfterFile(cancel))
            )
            .await
            .is_err());
        let journal = runtime
            .db
            .get_document::<mysync_sync::model::Journal>("sync_journal", &task.id)
            .unwrap()
            .unwrap();
        let recovery = runtime
            .paths
            .data_dir
            .join("sync-recovery")
            .join(&task.id)
            .join(&journal.baseline.generation);
        let spool = runtime.paths.data_dir.join("sync-staging").join(&task.id);
        if recovery_state == "missing_staging" {
            std::fs::remove_dir_all(spool.parent().unwrap()).unwrap();
        } else if recovery_state == "partial" {
            std::fs::create_dir_all(&recovery).unwrap();
            std::fs::write(
                recovery.join("journal.json"),
                serde_json::to_vec_pretty(&journal).unwrap(),
            )
            .unwrap();
            std::fs::rename(&spool, recovery.join("blobs")).unwrap();
            std::fs::create_dir(&spool).unwrap();
            std::fs::write(spool.join("additional-capture"), b"retain this too").unwrap();
        }
        assert_eq!(
            runtime.replan_sync(&task.id).unwrap(),
            Some(recovery.clone())
        );
        assert!(recovery.join("journal.json").is_file());
        if recovery_state != "missing_staging" {
            assert!(recovery
                .join("blobs")
                .join(mysync_core::hash::blake3_hex(b"hello"))
                .is_file());
        }
        if recovery_state == "partial" {
            let additional = std::fs::read_dir(&recovery)
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| {
                    p.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with("additional-blobs-")
                })
                .unwrap();
            assert_eq!(
                std::fs::read(additional.join("additional-capture")).unwrap(),
                b"retain this too"
            );
        }
        assert!(runtime
            .db
            .get_document::<serde_json::Value>("sync_journal", &task.id)
            .unwrap()
            .is_none());
        runtime
            .run_sync(&task.id, Default::default(), Arc::new(NoopSink))
            .await
            .unwrap();
    }
}
