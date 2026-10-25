use mysync_core::{event::NoopSink, sync::*, Schedule, StorageProvider};
use mysync_index::Db;
use mysync_providers::mock::MockProvider;
use mysync_sync::{
    model::{Baseline, Journal},
    SyncEngine, SyncOptions, WriterLock,
};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
};

struct Harness {
    temp: tempfile::TempDir,
    db: Arc<Db>,
    remote: Arc<MockProvider>,
    task: SyncTask,
}

#[cfg(unix)]
#[tokio::test]
async fn replacing_root_during_scan_cannot_delete_the_other_replica() {
    struct ReplaceRoot(PathBuf);
    impl mysync_core::EventSink for ReplaceRoot {
        fn emit(&self, event: mysync_core::Event) {
            if matches!(
                event,
                mysync_core::Event::Phase {
                    phase: mysync_core::Phase::Scan,
                    ..
                }
            ) {
                std::fs::rename(&self.0, self.0.with_extension("moved")).unwrap();
                std::fs::create_dir(&self.0).unwrap();
            }
        }
    }
    let h = Harness::new().await;
    h.write("keep", "valuable data");
    h.run().await.unwrap();
    let engine = SyncEngine {
        db: h.db.clone(),
        data_dir: h.temp.path().join("state"),
    };
    let providers = BTreeMap::from([(
        "remote".into(),
        h.remote.clone() as Arc<dyn StorageProvider>,
    )]);
    engine
        .run(
            &h.task,
            &providers,
            SyncOptions::default(),
            Arc::new(ReplaceRoot(h.local(""))),
        )
        .await
        .unwrap();
    assert_eq!(h.remote.read("/sync/keep").unwrap(), b"valuable data");
    assert!(h.run().await.is_err());
}

impl Harness {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let db = Arc::new(Db::open(&temp.path().join("state/index.db")).unwrap());
        let local = temp.path().join("local");
        std::fs::create_dir_all(&local).unwrap();
        let remote = Arc::new(MockProvider::new());
        remote.create_dir("/sync").await.unwrap();
        let dataset = Dataset {
            id: ulid::Ulid::new().to_string(),
            name: "shared".into(),
        };
        let device = db.device_id().unwrap();
        let make_replica = |location| Replica {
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
            name: "pair".into(),
            left: make_replica(EndpointLocation::Local { root: local }),
            right: make_replica(EndpointLocation::Cloud {
                account_id: "remote".into(),
                root: "/sync".into(),
            }),
            dataset,
            owner_device: device,
            mode: SyncMode::Bidirectional,
            schedule: Schedule::Manual,
            enabled: true,
            exclusive_access: false,
            created_at: chrono::Utc::now(),
        };
        Self {
            temp,
            db,
            remote,
            task,
        }
    }

    fn local(&self, relative: &str) -> PathBuf {
        self.temp.path().join("local").join(relative)
    }
    fn write(&self, path: &str, data: &str) {
        std::fs::create_dir_all(self.local(path).parent().unwrap()).unwrap();
        std::fs::write(self.local(path), data).unwrap();
    }
    async fn run(&self) -> mysync_sync::Result<mysync_sync::model::SyncReport> {
        self.run_options(SyncOptions::default()).await
    }
    async fn run_options(
        &self,
        options: SyncOptions,
    ) -> mysync_sync::Result<mysync_sync::model::SyncReport> {
        let engine = SyncEngine {
            db: self.db.clone(),
            data_dir: self.temp.path().join("state"),
        };
        let mut providers: BTreeMap<String, Arc<dyn StorageProvider>> = BTreeMap::new();
        providers.insert("remote".into(), self.remote.clone());
        engine
            .run(&self.task, &providers, options, Arc::new(NoopSink))
            .await
    }
}

#[tokio::test]
async fn bidirectional_changes_conflicts_and_tombstones() {
    let h = Harness::new().await;
    h.write("left.txt", "initial");
    h.remote.seed("/sync/right.txt", b"remote".to_vec());
    assert_eq!(h.run().await.unwrap().copied, 2);
    assert_eq!(std::fs::read(h.local("right.txt")).unwrap(), b"remote");
    h.write("left.txt", "left edit");
    h.remote.seed("/sync/left.txt", b"right edit".to_vec());
    let report = h.run().await.unwrap();
    assert_eq!(report.conflicts, vec!["left.txt"]);
    assert_eq!(h.remote.read("/sync/left.txt").unwrap(), b"left edit");
    let copies = h
        .remote
        .files()
        .into_iter()
        .filter(|(p, _)| p.starts_with("/sync/_mysync_conflicts/"))
        .collect::<Vec<_>>();
    assert_eq!(copies.len(), 1);
    assert_eq!(h.remote.read(&copies[0].0).unwrap(), b"right edit");
    assert_eq!(h.run().await.unwrap().copied, 0);
    std::fs::remove_file(h.local("left.txt")).unwrap();
    assert_eq!(h.run().await.unwrap().deleted, 1);
    assert!(!h.remote.exists("/sync/left.txt"));
    h.run().await.unwrap();
    let baseline: Baseline =
        h.db.get_document("sync_baseline", &h.task.id)
            .unwrap()
            .unwrap();
    assert!(baseline.states["left.txt"].tombstone.is_some());
    assert!(h
        .remote
        .files()
        .iter()
        .any(|(p, _)| p.contains("/archives/") && p.ends_with("/left.txt")));
}

#[tokio::test]
async fn edit_wins_over_concurrent_delete() {
    let h = Harness::new().await;
    h.write("a", "base");
    h.run().await.unwrap();
    std::fs::remove_file(h.local("a")).unwrap();
    h.remote.seed("/sync/a", b"edited while offline".to_vec());
    let report = h.run().await.unwrap();
    assert_eq!(report.conflicts, vec!["a"]);
    assert_eq!(
        std::fs::read(h.local("a")).unwrap(),
        b"edited while offline"
    );
}

#[tokio::test]
async fn interrupted_publication_replays_durable_journal() {
    let h = Harness::new().await;
    h.write("a", "base");
    h.run().await.unwrap();
    h.write("a", "new");
    h.remote.fail_uploads.store(1, Ordering::Relaxed);
    assert!(h.run().await.is_err());
    assert!(h
        .db
        .get_document::<Journal>("sync_journal", &h.task.id)
        .unwrap()
        .is_some());
    assert!(!h.remote.exists("/sync/.mysync-sync/writer.json"));
    let report = h.run().await.unwrap();
    assert!(report.recovered);
    assert_eq!(h.remote.read("/sync/a").unwrap(), b"new");
    assert!(h
        .db
        .get_document::<Journal>("sync_journal", &h.task.id)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn dry_run_does_not_claim_roots_or_commit_state() {
    let h = Harness::new().await;
    h.write("dir/a", "new");
    let report = h
        .run_options(SyncOptions {
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(report.copied, 1);
    assert!(h.remote.files().is_empty());
    assert!(!h.local(".mysync-sync").exists());
    assert!(h
        .db
        .get_document::<Baseline>("sync_baseline", &h.task.id)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn missing_remote_root_cannot_become_an_empty_mirror_source() {
    let mut h = Harness::new().await;
    h.task.mode = SyncMode::Mirror;
    std::mem::swap(&mut h.task.left, &mut h.task.right);
    h.write("precious", "keep");
    h.remote.delete("/sync").await.unwrap();
    assert!(h.run().await.is_err());
    assert_eq!(std::fs::read(h.local("precious")).unwrap(), b"keep");
    assert!(!h.remote.exists("/sync"));
}

#[tokio::test]
async fn collisions_fail_before_mutating_user_files() {
    let h = Harness::new().await;
    h.write("Readme", "left");
    h.remote.seed("/sync/README", b"right".to_vec());
    assert!(h.run().await.is_err());
    assert_eq!(h.remote.read("/sync/README").unwrap(), b"right");
    assert!(!h.remote.exists("/sync/Readme"));
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_is_an_incomplete_scan_not_a_deletion() {
    let h = Harness::new().await;
    h.write("a", "keep");
    h.run().await.unwrap();
    std::fs::remove_file(h.local("a")).unwrap();
    std::os::unix::fs::symlink("/etc", h.local("escape")).unwrap();
    assert!(h.run().await.is_err());
    assert_eq!(h.remote.read("/sync/a").unwrap(), b"keep");
}

#[tokio::test]
async fn a_crashed_writer_lock_is_not_stolen() {
    let h = Harness::new().await;
    h.write("a", "new");
    let lock = WriterLock {
        id: ulid::Ulid::new().to_string(),
        task_id: "another".into(),
        device_id: "offline-device".into(),
    };
    h.remote.seed(
        "/sync/.mysync-sync/writer.json",
        serde_json::to_vec(&lock).unwrap(),
    );
    assert!(h.run().await.is_err());
    assert!(h.remote.exists("/sync/.mysync-sync/writer.json"));
    assert!(!h.remote.exists("/sync/a"));
}

#[tokio::test]
async fn separate_devices_share_dataset_but_keep_independent_common_baselines() {
    let h1 = Harness::new().await;
    h1.write("a", "base");
    h1.run().await.unwrap();
    let mut h2 = Harness::new().await;
    h2.remote = h1.remote.clone();
    h2.task.dataset = h1.task.dataset.clone();
    h2.task.left.dataset_id = h1.task.dataset.id.clone();
    h2.task.right.dataset_id = h1.task.dataset.id.clone();
    h2.run().await.unwrap();
    h1.write("a", "device one offline edit");
    h2.write("a", "device two offline edit");
    h1.run().await.unwrap();
    assert_eq!(h2.run().await.unwrap().conflicts, vec!["a"]);
    h1.run().await.unwrap();
    assert_eq!(
        std::fs::read(h1.local("a")).unwrap(),
        b"device two offline edit"
    );
    assert!(h1
        .remote
        .files()
        .iter()
        .any(|(p, _)| p.contains("_mysync_conflicts/")));
}

#[tokio::test]
async fn cloud_to_cloud_copy_and_mirror_are_real_transfers() {
    let mut h = Harness::new().await;
    let source = Arc::new(MockProvider::new());
    source.create_dir("/source").await.unwrap();
    source.seed("/source/a", b"from another cloud".to_vec());
    h.task.left.endpoint.location = EndpointLocation::Cloud {
        account_id: "source".into(),
        root: "/source".into(),
    };
    h.task.mode = SyncMode::Copy;
    h.remote
        .seed("/sync/unrelated", b"keep in copy mode".to_vec());
    let mut providers: BTreeMap<String, Arc<dyn StorageProvider>> = BTreeMap::new();
    providers.insert("source".into(), source.clone());
    providers.insert("remote".into(), h.remote.clone());
    let engine = SyncEngine {
        db: h.db.clone(),
        data_dir: h.temp.path().join("state"),
    };
    engine
        .run(
            &h.task,
            &providers,
            SyncOptions::default(),
            Arc::new(NoopSink),
        )
        .await
        .unwrap();
    assert_eq!(h.remote.read("/sync/a").unwrap(), b"from another cloud");
    assert!(h.remote.exists("/sync/unrelated"));
    h.task.mode = SyncMode::Mirror;
    engine
        .run(
            &h.task,
            &providers,
            SyncOptions::default(),
            Arc::new(NoopSink),
        )
        .await
        .unwrap();
    assert!(!h.remote.exists("/sync/unrelated"));
    assert!(h
        .remote
        .files()
        .iter()
        .any(|(p, _)| p.contains("/archives/") && p.ends_with("/unrelated")));
}

#[tokio::test]
async fn replaced_replica_root_is_not_interpreted_as_mass_deletion() {
    let h = Harness::new().await;
    h.write("a", "keep");
    h.run().await.unwrap();
    std::fs::rename(h.local(""), h.temp.path().join("old-root")).unwrap();
    std::fs::create_dir(h.local("")).unwrap();
    assert!(h.run().await.is_err());
    assert_eq!(h.remote.read("/sync/a").unwrap(), b"keep");
}
