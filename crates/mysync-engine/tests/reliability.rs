#[cfg(test)]
mod tests {
    use chrono::Utc;
    use mysync_core::*;
    use mysync_engine::{restore::restore, scanner};
    use mysync_engine::{BackupEngine, ProviderFactory, RestoreOptions, RunOptions, RunReport};
    use mysync_index::{Db, UploadSession};
    use mysync_providers::mock::MockProvider;
    use std::path::{Path, PathBuf};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use tokio_util::sync::CancellationToken;

    struct Sink;
    impl EventSink for Sink {
        fn emit(&self, _: Event) {}
    }

    struct Env {
        tmp: tempfile::TempDir,
        root: PathBuf,
        mock: Arc<MockProvider>,
        db: Arc<Db>,
        engine: BackupEngine,
    }

    fn setup(mock: Arc<MockProvider>, provider: Option<Arc<dyn StorageProvider>>) -> Env {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("local");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("a.txt"), b"old").unwrap();
        let db = Arc::new(Db::open_memory().unwrap());
        let mut account = ProviderAccount::new(ProviderKind::Webdav, "test");
        account.id = "acc".into();
        db.upsert_account(&account).unwrap();
        let job = Job {
            id: "job".into(),
            name: "test".into(),
            provider_id: "acc".into(),
            local_root: root.clone(),
            remote_root: "/backup/docs".into(),
            repository: None,
            filter: FilterRules::default(),
            schedule: Schedule::Manual,
            policy: BackupPolicy {
                parallel: 1,
                keep_snapshots: 30,
                ..Default::default()
            },
            enabled: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        db.upsert_job(&job).unwrap();
        let provider = provider.unwrap_or_else(|| mock.clone() as Arc<dyn StorageProvider>);
        let factory: ProviderFactory = Arc::new(move |_| Ok(provider.clone()));
        let secrets = Arc::new(mysync_core::secret::MemorySecretStore::default());
        let engine = BackupEngine::new(db.clone(), secrets, factory, tmp.path().join("data"));
        Env {
            tmp,
            root,
            mock,
            db,
            engine,
        }
    }

    fn env() -> Env {
        setup(Arc::new(MockProvider::new()), None)
    }
    async fn run(e: &Env) -> RunReport {
        e.engine
            .run("job", RunOptions::default(), Arc::new(Sink))
            .await
            .unwrap()
    }
    async fn recover(e: &Env, dest: PathBuf, overwrite: bool) -> mysync_engine::RestoreReport {
        restore(
            &e.engine,
            "job",
            RestoreOptions {
                dest,
                overwrite,
                ..Default::default()
            },
            Arc::new(Sink),
        )
        .await
        .unwrap()
    }
    fn change(e: &Env, data: &[u8], timestamp: i64) {
        let p = e.root.join("a.txt");
        std::fs::write(&p, data).unwrap();
        filetime::set_file_mtime(p, filetime::FileTime::from_unix_time(timestamp, 0)).unwrap();
    }

    #[tokio::test]
    async fn latest_successful_snapshot_survives_failed_update() {
        let e = env();
        assert_eq!(run(&e).await.status, SnapshotStatus::Ok);
        change(&e, b"new-content", 1700000001);
        e.mock.fail_uploads.store(2, Ordering::SeqCst);
        assert_eq!(run(&e).await.status, SnapshotStatus::Failed);
        let old = mysync_core::hash::blake3_hex(b"old");
        assert!(e
            .mock
            .exists(&format!("/backup/docs/.mysync/versions/{old}/a.txt")));
        let report = recover(&e, e.tmp.path().join("restore"), false).await;
        assert!(
            report.failed.is_empty(),
            "Archived old content exists but restore fails: {:?}",
            report.failed
        );
    }

    #[tokio::test]
    async fn independent_devices_do_not_destroy_each_others_snapshots() {
        let mock = Arc::new(MockProvider::new());
        let first = setup(mock.clone(), None);
        let second = setup(mock.clone(), None);
        assert_eq!(run(&first).await.status, SnapshotStatus::Ok);
        change(&second, b"other-device", 1700000001);
        assert!(second
            .engine
            .run("job", RunOptions::default(), Arc::new(Sink))
            .await
            .is_err());
        let report = recover(&first, first.tmp.path().join("restore"), false).await;
        assert!(
            report.failed.is_empty(),
            "Second device overwrote first without archiving: {:?}",
            report.failed
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn incomplete_scan_must_not_delete_mirror_data() {
        let e = env();
        let mut job = e.db.get_job("job").unwrap().unwrap();
        job.policy.delete_mode = DeleteMode::Mirror;
        job.filter.follow_symlinks = true;
        e.db.upsert_job(&job).unwrap();
        assert_eq!(run(&e).await.status, SnapshotStatus::Ok);
        std::fs::remove_file(e.root.join("a.txt")).unwrap();
        std::os::unix::fs::symlink(
            e.tmp.path().join("unavailable-volume"),
            e.root.join("a.txt"),
        )
        .unwrap();
        let scan = scanner::scan(&e.root, &job.filter, &CancellationToken::new()).unwrap();
        assert!(!scan.errors.is_empty());
        let report = e
            .engine
            .run("job", RunOptions::default(), Arc::new(Sink))
            .await;
        assert!(report.is_err());
        assert!(
            e.mock.exists("/backup/docs/current/a.txt"),
            "Incomplete scan deleted backup"
        );
    }

    #[tokio::test]
    async fn dry_run_must_not_modify_index_mtime() {
        let e = env();
        run(&e).await;
        let before = e.db.load_entries("job").unwrap()["a.txt"].mtime_ns;
        change(&e, b"old", 1700000001);
        e.engine
            .run(
                "job",
                RunOptions {
                    dry_run: true,
                    ..Default::default()
                },
                Arc::new(Sink),
            )
            .await
            .unwrap();
        let after = e.db.load_entries("job").unwrap()["a.txt"].mtime_ns;
        assert_eq!(before, after, "Dry run persisted Touch action");
    }

    #[tokio::test]
    async fn deletion_after_content_reversion_clears_current() {
        let e = env();
        run(&e).await;
        change(&e, b"new-content", 1700000001);
        run(&e).await;
        change(&e, b"old", 1700000002);
        run(&e).await;
        std::fs::remove_file(e.root.join("a.txt")).unwrap();
        assert_eq!(run(&e).await.status, SnapshotStatus::Ok);
        assert!(
            !e.mock.exists("/backup/docs/current/a.txt"),
            "Index removed but current still contains deleted file"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn restore_must_not_follow_symlink_outside_destination() {
        let e = env();
        run(&e).await;
        let dest = e.tmp.path().join("restore");
        let outside = e.tmp.path().join("outside.txt");
        std::fs::create_dir_all(&dest).unwrap();
        std::os::unix::fs::symlink(&outside, dest.join("a.txt")).unwrap();
        let report = recover(&e, dest, false).await;
        assert!(
            !outside.exists(),
            "Restore followed symlink outside root, files={}",
            report.files
        );
    }

    #[tokio::test]
    async fn failed_restore_must_preserve_existing_target() {
        let e = env();
        run(&e).await;
        e.mock
            .seed("/backup/docs/current/a.txt", b"corrupt".to_vec());
        let dest = e.tmp.path().join("restore");
        std::fs::create_dir_all(&dest).unwrap();
        std::fs::write(dest.join("a.txt"), b"valuable-original").unwrap();
        let report = recover(&e, dest.clone(), true).await;
        assert!(!report.failed.is_empty());
        assert_eq!(
            std::fs::read(dest.join("a.txt")).unwrap(),
            b"valuable-original",
            "Checksum failure destroyed target"
        );
    }

    struct MutateAfterPlan {
        file: PathBuf,
        changed: AtomicBool,
    }
    impl EventSink for MutateAfterPlan {
        fn emit(&self, event: Event) {
            if matches!(
                event,
                Event::Phase {
                    phase: mysync_core::event::Phase::Transfer,
                    ..
                }
            ) && !self.changed.swap(true, Ordering::SeqCst)
            {
                let timestamp = filetime::FileTime::from_last_modification_time(
                    &std::fs::metadata(&self.file).unwrap(),
                );
                std::fs::write(&self.file, b"ccc").unwrap();
                filetime::set_file_mtime(&self.file, timestamp).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn committed_hash_must_match_uploaded_bytes() {
        let e = env();
        run(&e).await;
        change(&e, b"bbb", 1700000001);
        let sink = Arc::new(MutateAfterPlan {
            file: e.root.join("a.txt"),
            changed: AtomicBool::new(false),
        });
        let report = e
            .engine
            .run("job", RunOptions::default(), sink)
            .await
            .unwrap();
        assert_eq!(report.status, SnapshotStatus::Failed);
        let recorded = e.db.load_entries("job").unwrap()["a.txt"].blake3.clone();
        let actual =
            mysync_core::hash::blake3_hex(&e.mock.read("/backup/docs/current/a.txt").unwrap());
        assert_eq!(
            recorded, actual,
            "Successful run committed stale planned hash"
        );
    }

    struct ResumeSpy {
        mock: Arc<MockProvider>,
        stale_seen: AtomicBool,
        corrupt_copies: bool,
    }
    #[async_trait::async_trait]
    impl StorageProvider for ResumeSpy {
        fn kind(&self) -> ProviderKind {
            self.mock.kind()
        }
        fn capabilities(&self) -> Capabilities {
            let mut caps = self.mock.capabilities();
            if self.corrupt_copies {
                caps.server_side_move = false;
            }
            caps
        }
        async fn stat(&self, p: &str) -> PResult<Option<RemoteEntry>> {
            self.mock.stat(p).await
        }
        async fn list(&self, p: &str) -> PResult<Vec<RemoteEntry>> {
            self.mock.list(p).await
        }
        async fn create_dir(&self, p: &str) -> PResult<()> {
            self.mock.create_dir(p).await
        }
        async fn delete(&self, p: &str) -> PResult<()> {
            self.mock.delete(p).await
        }
        async fn rename(&self, from: &str, to: &str) -> PResult<()> {
            self.mock.rename(from, to).await
        }
        async fn copy(&self, from: &str, to: &str) -> PResult<()> {
            if self.corrupt_copies {
                self.mock.seed(to, b"corrupted archive".to_vec());
                return Ok(());
            }
            self.mock.copy(from, to).await
        }
        async fn create_exclusive(&self, path: &str, data: &[u8]) -> PResult<bool> {
            self.mock.create_exclusive(path, data).await
        }
        async fn download(
            &self,
            p: &str,
            dest: &Path,
            obs: &dyn TransferObserver,
            cancel: &CancellationToken,
        ) -> PResult<u64> {
            self.mock.download(p, dest, obs, cancel).await
        }
        async fn upload(
            &self,
            task: UploadTask<'_>,
        ) -> std::result::Result<UploadOutcome, UploadFailure> {
            if task.resume.and_then(|r| r.upload_id.as_deref()) == Some("stale-session") {
                self.stale_seen.store(true, Ordering::SeqCst);
            }
            self.mock.upload(task).await
        }
    }

    #[tokio::test]
    async fn changed_file_must_not_reuse_stale_upload_session() {
        let mock = Arc::new(MockProvider::new());
        let spy = Arc::new(ResumeSpy {
            mock: mock.clone(),
            stale_seen: AtomicBool::new(false),
            corrupt_copies: false,
        });
        let e = setup(mock, Some(spy.clone()));
        e.db.save_upload_session(&UploadSession {
            job_id: "job".into(),
            path: "a.txt".into(),
            size: 5000,
            mtime_ns: 100,
            remote_path: "/different-target/a.txt".into(),
            upload_id: Some("stale-session".into()),
            offset: 1024,
            data: serde_json::Value::Null,
            blake3: "old-revision".into(),
            created_at: Utc::now(),
        })
        .unwrap();
        run(&e).await;
        assert!(
            !spy.stale_seen.load(Ordering::SeqCst),
            "Mismatched size/mtime/remote path session was passed to provider"
        );
    }

    #[tokio::test]
    async fn corrupt_copy_cannot_authorize_deleting_current() {
        let mock = Arc::new(MockProvider::new());
        let spy = Arc::new(ResumeSpy {
            mock: mock.clone(),
            stale_seen: AtomicBool::new(false),
            corrupt_copies: true,
        });
        let e = setup(mock, Some(spy));
        run(&e).await;
        change(&e, b"new content", 1700000001);
        assert_eq!(run(&e).await.status, SnapshotStatus::Failed);
        assert_eq!(e.mock.read("/backup/docs/current/a.txt").unwrap(), b"old");
    }

    #[tokio::test]
    async fn existing_corrupt_archive_cannot_authorize_replacement() {
        let e = env();
        run(&e).await;
        let old_hash = mysync_core::hash::blake3_hex(b"old");
        e.mock.seed(
            &format!("/backup/docs/.mysync/versions/{old_hash}/a.txt"),
            b"corrupt".to_vec(),
        );
        change(&e, b"new content", 1700000001);
        assert_eq!(run(&e).await.status, SnapshotStatus::Failed);
        assert_eq!(e.mock.read("/backup/docs/current/a.txt").unwrap(), b"old");
        assert!(recover(&e, e.tmp.path().join("intact-current"), false)
            .await
            .failed
            .is_empty());
    }

    #[tokio::test]
    async fn adopted_repository_identity_cannot_be_silently_recreated() {
        let e = env();
        run(&e).await;
        assert!(e.db.get_job("job").unwrap().unwrap().repository.is_some());
        e.mock
            .delete("/backup/docs/.mysync/repository.json")
            .await
            .unwrap();
        assert!(e
            .engine
            .run("job", RunOptions::default(), Arc::new(Sink))
            .await
            .is_err());
        assert!(!e.mock.exists("/backup/docs/.mysync/repository.json"));
        assert_eq!(e.mock.read("/backup/docs/current/a.txt").unwrap(), b"old");
    }

    async fn gc_ready() -> (Env, Job) {
        let e = env();
        run(&e).await;
        change(&e, b"second revision", 1700000001);
        run(&e).await;
        change(&e, b"third revision", 1700000002);
        run(&e).await;
        let mut job = e.db.get_job("job").unwrap().unwrap();
        job.policy.keep_snapshots = 1;
        job.policy.keep_version_days = 0;
        (e, job)
    }

    #[tokio::test]
    async fn gc_fails_closed_for_missing_corrupt_or_unknown_manifests() {
        for fault in ["missing", "corrupt", "unknown", "local-corrupt"] {
            let (e, job) = gc_ready().await;
            let latest = e.db.list_snapshots("job", 10).unwrap()[0].clone();
            match fault {
                "missing" => {
                    e.mock.delete(&latest.manifest_remote).await.unwrap();
                }
                "corrupt" => {
                    e.mock.seed(&latest.manifest_remote, b"not JSON".to_vec());
                }
                "unknown" => {
                    e.mock.seed(
                        &format!("{}/unknown.json", job.snapshots_prefix()),
                        b"{}".to_vec(),
                    );
                }
                _ => {
                    e.db.save_manifest(&latest.id, "invalid JSON", &latest.manifest_remote)
                        .unwrap();
                }
            }
            let before = e.mock.files();
            assert!(
                mysync_engine::prune::prune(
                    &e.db,
                    &job,
                    e.mock.as_ref(),
                    &CancellationToken::new()
                )
                .await
                .is_err(),
                "{fault}"
            );
            assert_eq!(e.db.count_snapshots("job").unwrap(), 3, "{fault}");
            assert_eq!(e.mock.files(), before, "{fault}");
        }
    }

    #[tokio::test]
    async fn gc_reclaims_only_unreferenced_expired_versions() {
        let (e, job) = gc_ready().await;
        let prefix = format!("{}/not-a-content-hash", job.versions_prefix());
        e.mock.ensure_dir(&prefix).await.unwrap();
        e.mock
            .seed(&format!("{prefix}/keep"), b"unknown data".to_vec());
        let removed =
            mysync_engine::prune::prune(&e.db, &job, e.mock.as_ref(), &CancellationToken::new())
                .await
                .unwrap();
        assert_eq!(removed, (2, 2));
        assert!(e.mock.exists(&format!("{prefix}/keep")));
        let restored = recover(&e, e.tmp.path().join("gc-restore"), false).await;
        assert!(restored.failed.is_empty());
        assert_eq!(
            std::fs::read(e.tmp.path().join("gc-restore/a.txt")).unwrap(),
            b"third revision"
        );
    }
}
