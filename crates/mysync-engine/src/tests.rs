//! 端到端语义测试：不连任何网盘，用内存网盘验证「版本化备份 + 恢复」。

use crate::engine::{BackupEngine, ProviderFactory, RunOptions};
use crate::restore::{restore, RestoreOptions};
use chrono::Utc;
use mysync_core::{
    BackupPolicy, DeleteMode, EventSink, FilterRules, Job, ProviderAccount, ProviderKind, Schedule,
    SecretStore, SnapshotStatus, StorageProvider,
};
use mysync_index::Db;
use mysync_providers::mock::MockProvider;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

struct NullSink;
impl EventSink for NullSink {
    fn emit(&self, _event: mysync_core::Event) {}
}

struct Env {
    _tmp: tempfile::TempDir,
    root: std::path::PathBuf,
    mock: Arc<MockProvider>,
    db: Arc<Db>,
    engine: BackupEngine,
    job_id: String,
}

fn setup() -> Env {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("local");
    std::fs::create_dir_all(root.join("sub")).unwrap();
    std::fs::create_dir_all(root.join("empty")).unwrap();
    std::fs::write(root.join("a.txt"), b"v1").unwrap();
    std::fs::write(root.join("sub/b.txt"), b"b1").unwrap();

    let db = Arc::new(Db::open_memory().unwrap());
    let mock = Arc::new(MockProvider::new());

    let account = ProviderAccount {
        id: "acc".into(),
        kind: ProviderKind::Webdav,
        label: "测试网盘".into(),
        endpoint: None,
        extra: serde_json::Value::Null,
        auth: mysync_core::AuthKind::Basic,
        enabled: true,
        created_at: Utc::now(),
    };
    db.upsert_account(&account).unwrap();

    let job = Job {
        id: "job".into(),
        name: "文档".into(),
        provider_id: "acc".into(),
        local_root: root.clone(),
        remote_root: "/backup/docs".into(),
        repository: None,
        filter: FilterRules::default(),
        schedule: Schedule::Manual,
        policy: BackupPolicy {
            parallel: 2,
            keep_snapshots: 10,
            ..Default::default()
        },
        enabled: true,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    db.upsert_job(&job).unwrap();

    let mock_for_factory = mock.clone();
    let factory: ProviderFactory =
        Arc::new(move |_acc| Ok(mock_for_factory.clone() as Arc<dyn StorageProvider>));
    let secrets: Arc<dyn SecretStore> = Arc::new(mysync_core::secret::MemorySecretStore::default());
    let engine = BackupEngine::new(db.clone(), secrets, factory, tmp.path().join("data"));

    Env {
        _tmp: tmp,
        root,
        mock,
        db,
        engine,
        job_id: "job".into(),
    }
}

async fn run(env: &Env) -> crate::RunReport {
    env.engine
        .run(&env.job_id, RunOptions::default(), Arc::new(NullSink))
        .await
        .unwrap()
}

#[tokio::test]
async fn full_backup_version_restore_cycle() {
    let env = setup();

    // ---- 第一次备份 ----
    let r1 = run(&env).await;
    assert_eq!(r1.status, SnapshotStatus::Ok, "失败: {:?}", r1.failures);
    assert_eq!(r1.stats.uploaded_files, 2);
    assert_eq!(r1.stats.scanned_files, 2);
    assert_eq!(env.mock.read("/backup/docs/current/a.txt").unwrap(), b"v1");
    assert_eq!(
        env.mock.read("/backup/docs/current/sub/b.txt").unwrap(),
        b"b1"
    );
    assert!(env.mock.exists(&format!(
        "/backup/docs/.mysync/snapshots/{}.json",
        r1.snapshot_id
    )));

    // ---- 修改一个文件：只传改动的，旧内容进 versions ----
    std::fs::write(env.root.join("a.txt"), b"v2-longer").unwrap();
    let r2 = run(&env).await;
    assert_eq!(r2.status, SnapshotStatus::Ok, "失败: {:?}", r2.failures);
    assert_eq!(r2.stats.uploaded_files, 1);
    assert_eq!(r2.stats.skipped_files, 1);
    assert_eq!(
        env.mock.read("/backup/docs/current/a.txt").unwrap(),
        b"v2-longer"
    );

    let v1_hash = mysync_core::hash::blake3_hex(b"v1");
    assert_eq!(
        env.mock
            .read(&format!("/backup/docs/.mysync/versions/{v1_hash}/a.txt"))
            .unwrap(),
        b"v1",
        "旧版本必须按内容哈希归档"
    );

    // ---- 删除一个文件：versioned 模式下不真删，进 versions ----
    std::fs::remove_file(env.root.join("sub/b.txt")).unwrap();
    let r3 = run(&env).await;
    assert_eq!(r3.status, SnapshotStatus::Ok, "失败: {:?}", r3.failures);
    assert!(!env.mock.exists("/backup/docs/current/sub/b.txt"));
    assert_eq!(r3.stats.retired_versions, 1);

    // ---- 恢复第一个快照（版本解析的关键路径）----
    let restore_dir = env._tmp.path().join("restore-old");
    let rep = restore(
        &env.engine,
        &env.job_id,
        RestoreOptions {
            snapshot_id: Some(r1.snapshot_id.clone()),
            dest: restore_dir.clone(),
            overwrite: true,
            ..Default::default()
        },
        Arc::new(NullSink),
    )
    .await
    .unwrap();
    assert_eq!(rep.failed, Vec::<(String, String)>::new());
    assert_eq!(std::fs::read(restore_dir.join("a.txt")).unwrap(), b"v1");
    assert_eq!(
        std::fs::read(restore_dir.join("sub/b.txt")).unwrap(),
        b"b1",
        "已删除文件必须能从 versions 恢复"
    );
    assert!(restore_dir.join("empty").is_dir(), "空目录也要恢复");

    // ---- 恢复最近一次：a.txt 是新内容，b.txt 不存在 ----
    let restore_latest = env._tmp.path().join("restore-latest");
    let rep2 = restore(
        &env.engine,
        &env.job_id,
        RestoreOptions {
            dest: restore_latest.clone(),
            overwrite: true,
            ..Default::default()
        },
        Arc::new(NullSink),
    )
    .await
    .unwrap();
    assert_eq!(rep2.failed.len(), 0);
    assert_eq!(
        std::fs::read(restore_latest.join("a.txt")).unwrap(),
        b"v2-longer"
    );
    assert!(!restore_latest.join("sub/b.txt").exists());
}

#[tokio::test]
async fn dry_run_writes_nothing() {
    let env = setup();
    let report = env
        .engine
        .run(
            &env.job_id,
            RunOptions {
                dry_run: true,
                ..Default::default()
            },
            Arc::new(NullSink),
        )
        .await
        .unwrap();
    assert!(report.dry_run);
    assert_eq!(report.stats.uploaded_files, 0);
    assert!(env.mock.files().is_empty());
    assert_eq!(env.db.count_snapshots(&env.job_id).unwrap(), 0);
}

#[tokio::test]
async fn interrupted_upload_is_retried() {
    let env = setup();
    env.mock
        .fail_uploads
        .store(1, std::sync::atomic::Ordering::SeqCst);
    let report = run(&env).await;
    assert_eq!(
        report.status,
        SnapshotStatus::Ok,
        "失败: {:?}",
        report.failures
    );
    assert_eq!(report.stats.uploaded_files, 2);
    // 2 个数据文件 + 1 份快照清单
    assert_eq!(
        env.mock
            .upload_count
            .load(std::sync::atomic::Ordering::SeqCst),
        3
    );
}

#[tokio::test]
async fn unchanged_rerun_uploads_nothing() {
    let env = setup();
    run(&env).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let report = run(&env).await;
    assert_eq!(report.stats.uploaded_files, 0, "内容未变不应重传");
    assert_eq!(report.stats.skipped_files, 2);
}

#[tokio::test]
async fn mirror_mode_deletes_remote() {
    let env = setup();
    {
        let mut job = env.db.get_job(&env.job_id).unwrap().unwrap();
        job.policy.delete_mode = DeleteMode::Mirror;
        env.db.upsert_job(&job).unwrap();
    }
    run(&env).await;
    std::fs::remove_file(env.root.join("sub/b.txt")).unwrap();
    run(&env).await;
    assert!(!env.mock.exists("/backup/docs/current/sub/b.txt"));
    assert!(
        env.mock
            .files()
            .iter()
            .all(|(p, _)| !p.contains("/versions/")),
        "mirror 模式不应产生历史版本"
    );
}

#[tokio::test]
async fn restore_refuses_missing_snapshot() {
    let env = setup();
    let err = restore(
        &env.engine,
        &env.job_id,
        RestoreOptions {
            snapshot_id: Some("nope".into()),
            dest: env._tmp.path().join("x"),
            ..Default::default()
        },
        Arc::new(NullSink),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("快照不存在"));
}

fn _assert_path_type(_p: &Path) {}
