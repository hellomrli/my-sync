//! 备份运行主流程。

use crate::manifest;
use crate::planner::{self, Action, PlanItem};
use crate::prune;
use crate::scanner;
use crate::{EngineError, Result};
use chrono::{DateTime, Utc};
use mysync_core::hash::hash_file;
use mysync_core::{
    path, ContentHashes, Event, EventSink, FileStatus, Job, ProviderAccount, ProviderError,
    ResumeState, RunStats, SecretStore, Snapshot, SnapshotStatus, StagedFile, StorageProvider,
    TransferObserver, Trigger, UploadFailure, UploadTask,
};
use mysync_index::{Db, EntryRow, UploadSession};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// 引擎不直接依赖具体网盘：由调用方（CLI / 桌面端 / Android）注入构造器，
/// 测试里换成内存网盘即可完整验证语义。
pub type ProviderFactory =
    Arc<dyn Fn(&ProviderAccount) -> mysync_core::PResult<Arc<dyn StorageProvider>> + Send + Sync>;

pub struct BackupEngine {
    pub db: Arc<Db>,
    pub secrets: Arc<dyn SecretStore>,
    pub factory: ProviderFactory,
    pub data_dir: PathBuf,
}

#[derive(Clone)]
pub struct RunOptions {
    pub trigger: Trigger,
    pub dry_run: bool,
    /// 对账模式：列出远端 current/，发现缺失/大小不符就重传
    pub verify_remote: bool,
    pub parallel: Option<usize>,
    pub cancel: CancellationToken,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            trigger: Trigger::Manual,
            dry_run: false,
            verify_remote: false,
            parallel: None,
            cancel: CancellationToken::new(),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RunReport {
    pub snapshot_id: String,
    pub status: SnapshotStatus,
    pub stats: RunStats,
    pub failures: Vec<(String, String)>,
    pub dry_run: bool,
}

#[derive(Debug, Clone)]
struct FileOutcome {
    rel: String,
    status: FileStatus,
    bytes: u64,
    retired: bool,
    error: Option<String>,
}

struct TransferContext<'a> {
    snapshot_id: &'a str,
    cancel: &'a CancellationToken,
    sink: &'a Arc<dyn EventSink>,
    index: u64,
    total: u64,
}

struct SinkObserver {
    sink: Arc<dyn EventSink>,
    job_id: String,
    path: String,
    last: AtomicU64,
    checkpoint: Option<(Arc<Db>, UploadSession)>,
}

impl SinkObserver {
    fn new(sink: Arc<dyn EventSink>, job_id: &str, path: &str) -> Self {
        Self {
            sink,
            job_id: job_id.to_string(),
            path: path.to_string(),
            last: AtomicU64::new(0),
            checkpoint: None,
        }
    }
}

impl TransferObserver for SinkObserver {
    fn on_checkpoint(&self, state: &ResumeState) -> mysync_core::PResult<()> {
        if let Some((db, template)) = &self.checkpoint {
            let mut session = template.clone();
            session.upload_id = state.upload_id.clone();
            session.offset = state.offset;
            session.data = state.data.clone();
            db.save_upload_session(&session)
                .map_err(|e| ProviderError::Local(e.to_string()))?;
        }
        Ok(())
    }

    fn on_progress(&self, sent: u64, total: u64) {
        let last = self.last.load(Ordering::Relaxed);
        // 每 4MiB 或完成时回报一次，避免 UI 被高频事件淹没
        if sent == total || sent.saturating_sub(last) >= 4 * 1024 * 1024 {
            self.last.store(sent, Ordering::Relaxed);
            self.sink.emit(Event::FileProgress {
                job_id: self.job_id.clone(),
                path: self.path.clone(),
                sent,
                total,
            });
        }
    }

    fn on_retry(&self, attempt: u32, err: &ProviderError) {
        self.sink.emit(Event::Log {
            job_id: self.job_id.clone(),
            level: "warn".into(),
            message: format!("{} 第 {attempt} 次重试：{err}", self.path),
        });
    }
}

impl BackupEngine {
    pub fn operation_lock(
        &self,
        account: &ProviderAccount,
    ) -> Result<mysync_core::lock::OperationLock> {
        let key = format!(
            "{}:{:?}:{}",
            account.kind.as_str(),
            account.endpoint,
            account.extra
        );
        Ok(mysync_core::lock::OperationLock::acquire(
            &self.data_dir.join("locks"),
            &key,
        )?)
    }

    pub fn new(
        db: Arc<Db>,
        secrets: Arc<dyn SecretStore>,
        factory: ProviderFactory,
        data_dir: PathBuf,
    ) -> Self {
        Self {
            db,
            secrets,
            factory,
            data_dir,
        }
    }

    pub async fn run(
        &self,
        job_id: &str,
        opts: RunOptions,
        sink: Arc<dyn EventSink>,
    ) -> Result<RunReport> {
        let started = Instant::now();
        let job = self
            .db
            .get_job(job_id)?
            .ok_or_else(|| EngineError::JobNotFound(job_id.to_string()))?;
        let account = self
            .db
            .get_account(&job.provider_id)?
            .ok_or_else(|| EngineError::AccountNotFound(job.provider_id.clone()))?;
        if !account.enabled {
            return Err(EngineError::Other(format!(
                "网盘账户「{}」已被禁用",
                account.label
            )));
        }
        let _operation = self.operation_lock(&account)?;
        let provider = (self.factory)(&account)?;
        let snapshot_id = ulid::Ulid::new().to_string();

        sink.emit(Event::JobStarted {
            job_id: job.id.clone(),
            job_name: job.name.clone(),
            snapshot_id: snapshot_id.clone(),
            provider: account.kind,
        });

        if !opts.dry_run {
            self.db.mark_stale_running(&job.id)?;
            self.db.insert_snapshot(&Snapshot {
                id: snapshot_id.clone(),
                job_id: job.id.clone(),
                created_at: Utc::now(),
                status: SnapshotStatus::Running,
                trigger: opts.trigger,
                stats: RunStats::default(),
                manifest_remote: String::new(),
                error: None,
            })?;
        }

        let outcome = self
            .run_inner(&job, provider.clone(), &snapshot_id, &opts, &sink)
            .await;

        match outcome {
            Ok((mut stats, failures)) => {
                stats.duration_ms = started.elapsed().as_millis() as u64;
                let status = if failures.is_empty() {
                    SnapshotStatus::Ok
                } else {
                    SnapshotStatus::Failed
                };
                if !opts.dry_run {
                    let err = if failures.is_empty() {
                        None
                    } else {
                        Some(format!("{} 个文件失败", failures.len()))
                    };
                    self.db
                        .finish_snapshot(&snapshot_id, status, &stats, err.as_deref())?;
                    if status == SnapshotStatus::Ok {
                        match prune::prune(&self.db, &job, provider.as_ref(), &opts.cancel).await {
                            Ok((snapshots, versions)) => sink.emit(Event::Pruned {
                                job_id: job.id.clone(),
                                snapshots,
                                versions,
                            }),
                            Err(e) => sink.emit(Event::Log {
                                job_id: job.id.clone(),
                                level: "warn".into(),
                                message: format!("Backup committed; cleanup deferred: {e}"),
                            }),
                        }
                    }
                }
                sink.emit(Event::JobFinished {
                    job_id: job.id.clone(),
                    stats: stats.clone(),
                });
                Ok(RunReport {
                    snapshot_id,
                    status,
                    stats,
                    failures,
                    dry_run: opts.dry_run,
                })
            }
            Err(e) => {
                let cancelled = opts.cancel.is_cancelled() || matches!(e, EngineError::Cancelled);
                if !opts.dry_run {
                    let stats = RunStats {
                        duration_ms: started.elapsed().as_millis() as u64,
                        ..Default::default()
                    };
                    let _ = self.db.finish_snapshot(
                        &snapshot_id,
                        if cancelled {
                            SnapshotStatus::Cancelled
                        } else {
                            SnapshotStatus::Failed
                        },
                        &stats,
                        Some(&e.to_string()),
                    );
                }
                sink.emit(Event::JobFailed {
                    job_id: job.id.clone(),
                    error: e.to_string(),
                });
                Err(e)
            }
        }
    }

    async fn run_inner(
        &self,
        job: &Job,
        provider: Arc<dyn StorageProvider>,
        snapshot_id: &str,
        opts: &RunOptions,
        sink: &Arc<dyn EventSink>,
    ) -> Result<(RunStats, Vec<(String, String)>)> {
        let mut stats = RunStats::default();
        let cancel = &opts.cancel;

        if !opts.dry_run {
            sink.emit(Event::Phase {
                job_id: job.id.clone(),
                phase: mysync_core::event::Phase::Connect,
            });
            crate::repository::ensure_owned(self, job, provider.as_ref(), cancel).await?;
            for dir in [
                job.current_prefix(),
                job.meta_prefix(),
                job.snapshots_prefix(),
                job.versions_prefix(),
            ] {
                provider.ensure_dir(&dir).await?;
            }
        }

        sink.emit(Event::Phase {
            job_id: job.id.clone(),
            phase: mysync_core::event::Phase::Scan,
        });
        let root = job.local_root.clone();
        let mut filter = job.filter.clone();
        if job.policy.skip_larger_than > 0 {
            filter.max_file_size = Some(
                filter
                    .max_file_size
                    .filter(|v| *v > 0)
                    .unwrap_or(u64::MAX)
                    .min(job.policy.skip_larger_than),
            );
        }
        let token = cancel.clone();
        let scan = tokio::task::spawn_blocking(move || scanner::scan(&root, &filter, &token))
            .await
            .map_err(|e| EngineError::Other(format!("Scanner failed: {e}")))??;
        stats.scanned_files = scan.files.len() as u64;
        stats.scanned_bytes = scan.total_bytes;
        sink.emit(Event::ScanProgress {
            job_id: job.id.clone(),
            files: stats.scanned_files,
            bytes: stats.scanned_bytes,
        });

        sink.emit(Event::Phase {
            job_id: job.id.clone(),
            phase: mysync_core::event::Phase::Plan,
        });
        let index = self.db.load_entries(&job.id)?;
        let mut plan = planner::plan(
            job,
            &scan,
            &index,
            provider.capabilities().needs_md5,
            cancel,
        )
        .await?;

        if opts.verify_remote {
            self.reconcile_remote(&provider, job, &mut plan).await?;
        }

        stats.skipped_files = plan.skips;
        sink.emit(Event::PlanReady {
            job_id: job.id.clone(),
            uploads: plan.uploads,
            updates: plan.updates,
            deletes: plan.deletes,
            skips: plan.skips,
            bytes: plan.bytes,
        });

        if opts.dry_run {
            return Ok((stats, Vec::new()));
        }

        // Only commit metadata after the dry-run boundary.
        for item in plan.items.iter() {
            if matches!(item.action, Action::Touch) {
                self.db
                    .touch_entry_mtime(&job.id, &item.rel, item.mtime_ns)?;
            }
        }

        // Serialize directory creation for ID-based providers that allow duplicate
        // names. Data transfers can safely run concurrently after this barrier.
        for dir in &scan.dirs {
            provider
                .ensure_dir(&format!("{}/{}", job.current_prefix(), dir))
                .await?;
        }
        for item in &plan.items {
            let hash = match &item.action {
                Action::Upload { retire, .. } | Action::Delete { retire } => retire,
                _ => continue,
            };
            if let Some(hash) = hash {
                let version = format!("{}/{}/{}", job.versions_prefix(), hash, item.rel);
                provider.ensure_dir(&path::parent_remote(&version)).await?;
            }
        }

        sink.emit(Event::Phase {
            job_id: job.id.clone(),
            phase: mysync_core::event::Phase::Transfer,
        });

        let items: Vec<PlanItem> = plan.upload_items().cloned().collect();
        let total = items.len() as u64;
        let parallel = opts.parallel.unwrap_or(job.policy.parallel).clamp(1, 16);
        let counter = Arc::new(AtomicU64::new(0));

        let outcomes: Vec<FileOutcome> = {
            use futures::StreamExt;
            futures::stream::iter(items)
                .map(|item| {
                    let provider = provider.clone();
                    let sink = sink.clone();
                    let cancel = cancel.clone();
                    let counter = counter.clone();
                    async move {
                        let index = counter.fetch_add(1, Ordering::SeqCst) + 1;
                        self.transfer_one(
                            job,
                            provider,
                            &item,
                            TransferContext {
                                snapshot_id,
                                cancel: &cancel,
                                sink: &sink,
                                index,
                                total,
                            },
                        )
                        .await
                    }
                })
                .buffer_unordered(parallel)
                .collect()
                .await
        };

        let mut failures = Vec::new();
        for o in outcomes {
            stats.uploaded_files += u64::from(o.status == FileStatus::Uploaded);
            stats.uploaded_bytes += o.bytes;
            stats.retired_versions += u64::from(o.retired);
            if let Some(err) = o.error {
                stats.failed_files += 1;
                sink.emit(Event::FileFailed {
                    job_id: job.id.clone(),
                    path: o.rel.clone(),
                    error: err.clone(),
                });
                failures.push((o.rel, err));
            }
        }

        // 本地已删除的文件
        for item in plan.delete_items() {
            if cancel.is_cancelled() {
                return Err(EngineError::Cancelled);
            }
            if let Action::Delete { retire } = &item.action {
                let result = if let Some(old_hash) = retire {
                    match self
                        .retire(provider.as_ref(), job, &item.rel, old_hash, cancel)
                        .await
                    {
                        Ok(()) => match provider
                            .delete(&format!("{}/{}", job.current_prefix(), item.rel))
                            .await
                        {
                            Ok(()) | Err(ProviderError::NotFound(_)) => Ok(()),
                            Err(e) => Err(e.into()),
                        },
                        Err(e) => Err(e),
                    }
                } else {
                    let remote = format!("{}/{}", job.current_prefix(), item.rel);
                    match provider.delete(&remote).await {
                        Ok(()) | Err(ProviderError::NotFound(_)) => Ok(()),
                        Err(e) => Err(e.into()),
                    }
                };
                match result {
                    Ok(()) => {
                        if retire.is_some() {
                            stats.retired_versions += 1;
                        } else {
                            stats.deleted_remote += 1;
                        }
                        self.db.delete_entry(&job.id, &item.rel)?;
                        sink.emit(Event::FileFinished {
                            job_id: job.id.clone(),
                            path: item.rel.clone(),
                            status: if retire.is_some() {
                                FileStatus::Retired
                            } else {
                                FileStatus::Deleted
                            },
                        });
                    }
                    Err(e) => {
                        stats.failed_files += 1;
                        failures.push((item.rel.clone(), e.to_string()));
                    }
                }
            }
        }

        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }

        // 清单：以索引（= 远端真实状态）为准，保证可恢复
        sink.emit(Event::Phase {
            job_id: job.id.clone(),
            phase: mysync_core::event::Phase::Manifest,
        });
        let entries = self.db.load_entries(&job.id)?;
        let deleted: Vec<String> = plan
            .delete_items()
            .filter(|i| !entries.contains_key(&i.rel))
            .map(|i| i.rel.clone())
            .collect();
        let manifest = manifest::build(
            job,
            snapshot_id,
            opts.trigger,
            &entries,
            &scan.dirs,
            deleted,
            &stats,
        );
        let (remote, json) = manifest::persist(
            provider.as_ref(),
            job,
            &manifest,
            &self.data_dir,
            &manifest::QuietObserver,
            cancel,
        )
        .await?;
        self.db.save_manifest(snapshot_id, &json, &remote)?;
        sink.emit(Event::SnapshotSaved {
            job_id: job.id.clone(),
            snapshot_id: snapshot_id.to_string(),
            remote,
        });

        Ok((stats, failures))
    }

    /// 对账：远端 current/ 里缺失或大小不符的文件强制重传。
    async fn reconcile_remote(
        &self,
        provider: &Arc<dyn StorageProvider>,
        job: &Job,
        plan: &mut planner::Plan,
    ) -> Result<()> {
        let prefix = job.current_prefix();
        let entries = provider.list_tree(&prefix).await?;
        let mut remote: HashMap<String, u64> = HashMap::new();
        for e in entries.iter().filter(|e| !e.is_dir()) {
            if let Some(rel) = e.path.strip_prefix(&format!("{prefix}/")) {
                remote.insert(rel.to_string(), e.size);
            }
        }
        for item in plan.items.iter_mut() {
            let needs = match item.action {
                Action::Skip | Action::Touch => remote.get(&item.rel).copied() != Some(item.size),
                _ => false,
            };
            if needs {
                item.action = Action::Upload {
                    retire: None,
                    hashes: None,
                    is_update: false,
                };
                item.blake3 = None;
                item.md5 = None;
                plan.uploads += 1;
                plan.skips = plan.skips.saturating_sub(1);
                plan.bytes += item.size;
            }
        }
        Ok(())
    }

    async fn transfer_one(
        &self,
        job: &Job,
        provider: Arc<dyn StorageProvider>,
        item: &PlanItem,
        context: TransferContext<'_>,
    ) -> FileOutcome {
        let TransferContext {
            snapshot_id,
            cancel,
            sink,
            index,
            total,
        } = context;
        let fail = |err: String| FileOutcome {
            rel: item.rel.clone(),
            status: FileStatus::Failed,
            bytes: 0,
            retired: false,
            error: Some(err),
        };
        if cancel.is_cancelled() {
            return FileOutcome {
                rel: item.rel.clone(),
                status: FileStatus::Failed,
                bytes: 0,
                retired: false,
                error: Some("已取消".into()),
            };
        }
        sink.emit(Event::FileStarted {
            job_id: job.id.clone(),
            path: item.rel.clone(),
            size: item.size,
            index,
            total,
        });

        let needs_md5 = provider.capabilities().needs_md5;
        let input = match mysync_core::local::LocalRoot::open(&job.local_root)
            .and_then(|root| root.open_file(&item.rel))
        {
            Ok(Some(input)) => input,
            Ok(None) => return fail("Source disappeared after scan".into()),
            Err(error) => return fail(format!("Unsafe source: {error}")),
        };
        let staged = match StagedFile::capture_file(
            input,
            &self.data_dir.join("staging"),
            needs_md5,
            cancel,
        )
        .await
        {
            Ok(s) => s,
            Err(e) => return fail(format!("Staging failed: {e}")),
        };
        if staged.source.size() != item.size
            || (item.mtime.is_some() && staged.modified != item.mtime)
            || item
                .blake3
                .as_ref()
                .is_some_and(|h| h != &staged.hashes.blake3)
        {
            return fail("Source changed after scan/plan; retry later".into());
        }
        let blake3 = staged.hashes.blake3.clone();
        let md5 = staged.hashes.md5.clone();
        if item.size > provider.capabilities().max_file_size {
            return fail(
                ProviderError::TooLarge {
                    size: item.size,
                    limit: provider.capabilities().max_file_size,
                }
                .to_string(),
            );
        }

        // 旧内容归档：先挪进 versions，再覆盖
        let mut retired = false;
        if let Action::Upload {
            retire: Some(old_hash),
            ..
        } = &item.action
        {
            if let Err(e) = self
                .retire(provider.as_ref(), job, &item.rel, old_hash, cancel)
                .await
            {
                return fail(format!("归档旧版本失败: {e}"));
            }
            retired = true;
        }

        let remote = format!("{}/{}", job.current_prefix(), item.rel);
        let content = ContentHashes {
            blake3: Some(blake3.clone()),
            md5: md5.clone(),
            ..Default::default()
        };
        if let Err(e) = provider.ensure_dir(&path::parent_remote(&remote)).await {
            return fail(e.to_string());
        }
        let saved = match self.db.load_upload_session(&job.id, &item.rel) {
            Ok(s) => s,
            Err(e) => return fail(e.to_string()),
        };
        let mut resume = saved
            .filter(|s| {
                s.size == item.size
                    && s.mtime_ns == item.mtime_ns
                    && s.remote_path == remote
                    && s.blake3 == blake3
                    && s.offset <= item.size
            })
            .map(|s| ResumeState {
                upload_id: s.upload_id,
                offset: s.offset,
                data: s.data,
            });
        if resume.is_none() {
            if let Err(e) = self.db.delete_upload_session(&job.id, &item.rel) {
                return fail(e.to_string());
            }
        }
        let checkpoint = UploadSession {
            job_id: job.id.clone(),
            path: item.rel.clone(),
            size: item.size,
            mtime_ns: item.mtime_ns,
            remote_path: remote.clone(),
            blake3: blake3.clone(),
            upload_id: None,
            offset: 0,
            data: serde_json::Value::Null,
            created_at: Utc::now(),
        };

        for attempt in 0..2u32 {
            let mut observer = SinkObserver::new(sink.clone(), &job.id, &item.rel);
            observer.checkpoint = Some((self.db.clone(), checkpoint.clone()));
            let task = UploadTask {
                remote_path: &remote,
                size: item.size,
                mtime: item.mtime.map(DateTime::<Utc>::from),
                hashes: &content,
                source: &staged.source,
                resume: resume.as_ref(),
                observer: &observer,
                cancel,
            };
            match provider.upload(task).await {
                Ok(outcome) => {
                    if outcome.entry.size != item.size {
                        return fail("Upload outcome has unexpected size".into());
                    }
                    if job.policy.verify_after_upload {
                        match provider.stat(&remote).await {
                            Ok(Some(e)) if e.size == item.size => {}
                            Ok(_) => {
                                return fail("上传后校验失败：远端大小不符".into());
                            }
                            Err(e) => return fail(format!("上传后校验失败: {e}")),
                        }
                        let temp = match tempfile::NamedTempFile::new() {
                            Ok(t) => t,
                            Err(e) => return fail(e.to_string()),
                        };
                        if let Err(e) = provider
                            .download(&remote, temp.path(), &manifest::QuietObserver, cancel)
                            .await
                        {
                            return fail(e.to_string());
                        }
                        match hash_file(temp.path(), false, Some(cancel)).await {
                            Ok(h) if h.blake3 == blake3 => {}
                            Ok(_) => return fail("Uploaded content checksum mismatch".into()),
                            Err(e) => return fail(e.to_string()),
                        }
                    }
                    let row = EntryRow::new(
                        &item.rel,
                        item.size,
                        item.mtime,
                        &remote,
                        snapshot_id,
                        &blake3,
                        md5.as_deref(),
                    );
                    if let Err(e) = self.db.upsert_entry(&job.id, &row) {
                        return fail(format!("写入索引失败: {e}"));
                    }
                    let _ = self.db.delete_upload_session(&job.id, &item.rel);
                    sink.emit(Event::FileFinished {
                        job_id: job.id.clone(),
                        path: item.rel.clone(),
                        status: FileStatus::Uploaded,
                    });
                    return FileOutcome {
                        rel: item.rel.clone(),
                        status: FileStatus::Uploaded,
                        bytes: outcome.bytes_sent,
                        retired,
                        error: None,
                    };
                }
                Err(UploadFailure::Interrupted {
                    reason,
                    resume: next,
                }) => {
                    if let Err(e) = observer.on_checkpoint(&next) {
                        return fail(e.to_string());
                    }
                    if attempt == 0 && !cancel.is_cancelled() {
                        resume = Some(next);
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        continue;
                    }
                    return fail(reason.to_string());
                }
                Err(UploadFailure::Failed(e)) => return fail(e.to_string()),
            }
        }
        fail("上传失败（重试耗尽）".into())
    }

    /// 把 current/<rel> 挪到 .mysync/versions/<旧哈希>/<rel>（幂等）。
    async fn retire(
        &self,
        provider: &dyn StorageProvider,
        job: &Job,
        rel: &str,
        old_hash: &str,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let from = format!("{}/{}", job.current_prefix(), rel);
        let to = format!("{}/versions/{}/{}", job.meta_prefix(), old_hash, rel);
        if provider.stat(&to).await?.is_some() {
            self.verify_archive(provider, &to, old_hash, cancel).await?;
            self.db.set_meta(
                &format!("archive:{}:{old_hash}", job.id),
                &Utc::now().to_rfc3339(),
            )?;
            return Ok(());
        }
        let parent = path::parent_remote(&to);
        provider.ensure_dir(&parent).await?;

        let caps = provider.capabilities();
        let moved = if caps.server_side_move {
            provider.rename(&from, &to).await
        } else if caps.server_side_copy {
            match provider.copy(&from, &to).await {
                Ok(()) => {
                    self.verify_archive(provider, &to, old_hash, cancel).await?;
                    match provider.delete(&from).await {
                        Ok(()) | Err(ProviderError::NotFound(_)) => {}
                        Err(e) => return Err(e.into()),
                    }
                    Ok(())
                }
                Err(e) => Err(e),
            }
        } else {
            Err(ProviderError::Unsupported(
                "该网盘既不支持重命名也不支持复制，无法保留历史版本；请把删除策略改为 mirror"
                    .into(),
            ))
        };

        match moved {
            Ok(()) => {
                self.verify_archive(provider, &to, old_hash, cancel).await?;
                self.db.set_meta(
                    &format!("archive:{}:{old_hash}", job.id),
                    &Utc::now().to_rfc3339(),
                )?;
                Ok(())
            }
            Err(ProviderError::NotFound(_)) => Err(EngineError::Other(format!(
                "Neither current nor archived content exists for {rel}; refusing to lose history"
            ))),
            Err(e) => Err(e.into()),
        }
    }

    async fn verify_archive(
        &self,
        provider: &dyn StorageProvider,
        remote: &str,
        expected: &str,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let temp = tempfile::NamedTempFile::new()?;
        provider
            .download(remote, temp.path(), &manifest::QuietObserver, cancel)
            .await?;
        if hash_file(temp.path(), false, Some(cancel)).await?.blake3 != expected {
            return Err(EngineError::Other(
                "Archived content failed verification; refusing to discard current data".into(),
            ));
        }
        Ok(())
    }

    /// 守护进程用：算出每个启用任务的下一次运行时间。
    pub fn due_jobs(&self, now: DateTime<Utc>) -> Result<Vec<(Job, DateTime<Utc>)>> {
        let mut out = Vec::new();
        for job in self.db.list_jobs()? {
            if !job.enabled {
                continue;
            }
            if let Some(next) = job.schedule.next_after(now) {
                out.push((job, next));
            }
        }
        out.sort_by_key(|(_, at)| *at);
        Ok(out)
    }
}
