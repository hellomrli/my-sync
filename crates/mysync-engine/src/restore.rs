//! 恢复：按快照清单把文件拉回本地，自动区分「当前版本」与「历史版本」。
//!
//! 恢复解析规则（关键）：
//!   若某文件在目标快照之后被改过/删过，它的内容已被挪到 `.mysync/versions/<blake3>/<path>`；
//!   Otherwise it remains in current/. Always probe versions first: a failed
//!   backup may already have moved content without publishing a successful snapshot.

use crate::engine::BackupEngine;
use crate::{EngineError, Result};
use mysync_core::local::LocalRoot;
use mysync_core::{
    path, Event, EventSink, FileStatus, Manifest, ManifestEntry, StorageProvider, TransferObserver,
};
use std::path::PathBuf;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct RestoreOptions {
    /// None = 最近一次成功的快照
    pub snapshot_id: Option<String>,
    pub dest: PathBuf,
    /// 只恢复某个子目录（相对任务根目录）
    pub only: Option<String>,
    pub overwrite: bool,
    pub verify: bool,
    pub cancel: CancellationToken,
}

impl Default for RestoreOptions {
    fn default() -> Self {
        Self {
            snapshot_id: None,
            dest: PathBuf::new(),
            only: None,
            overwrite: false,
            verify: true,
            cancel: CancellationToken::new(),
        }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct RestoreReport {
    pub snapshot_id: String,
    pub files: u64,
    pub bytes: u64,
    pub skipped: u64,
    pub failed: Vec<(String, String)>,
}

struct Quiet;
impl TransferObserver for Quiet {}

pub async fn restore(
    engine: &BackupEngine,
    job_id: &str,
    opts: RestoreOptions,
    sink: std::sync::Arc<dyn EventSink>,
) -> Result<RestoreReport> {
    let job = engine
        .db
        .get_job(job_id)?
        .ok_or_else(|| EngineError::JobNotFound(job_id.to_string()))?;
    let account = engine
        .db
        .get_account(&job.provider_id)?
        .ok_or_else(|| EngineError::AccountNotFound(job.provider_id.clone()))?;
    let _operation = engine.operation_lock(&account)?;
    let provider = (engine.factory)(&account)?;

    let (snapshot, manifest_json) = match &opts.snapshot_id {
        Some(id) => engine
            .db
            .get_snapshot(id)?
            .ok_or_else(|| EngineError::Other(format!("快照不存在: {id}")))?,
        None => engine
            .db
            .latest_ok_snapshot(job_id)?
            .ok_or_else(|| EngineError::Other("该任务还没有成功的快照".into()))?,
    };
    if snapshot.job_id != job.id {
        return Err(EngineError::Other(
            "Snapshot belongs to a different job".into(),
        ));
    }

    let json = match manifest_json {
        Some(j) => j,
        None => {
            download_manifest(provider.as_ref(), &snapshot.manifest_remote, &opts.cancel).await?
        }
    };
    let manifest: Manifest =
        serde_json::from_str(&json).map_err(|e| EngineError::Other(format!("清单损坏: {e}")))?;

    if manifest.schema != Manifest::SCHEMA
        || manifest.job_id != job.id
        || manifest.snapshot_id != snapshot.id
        || manifest.root != job.remote_root
    {
        return Err(EngineError::Other(
            "Manifest identity/schema does not match this repository".into(),
        ));
    }

    let dest_root = if opts.dest.as_os_str().is_empty() {
        job.local_root.clone()
    } else {
        opts.dest.clone()
    };
    let destination = LocalRoot::open(&dest_root)?;

    // 先建目录，保证空目录也能恢复
    for dir in &manifest.dirs {
        if !matches_filter(dir, &opts.only) {
            continue;
        }
        destination.create_dir(dir)?;
    }

    let mut report = RestoreReport {
        snapshot_id: snapshot.id.clone(),
        ..Default::default()
    };

    for entry in &manifest.entries {
        if opts.cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        if !matches_filter(&entry.path, &opts.only) {
            continue;
        }
        match restore_one(provider.as_ref(), &job, entry, &destination, &opts).await {
            Ok(Some(bytes)) => {
                report.files += 1;
                report.bytes += bytes;
                sink.emit(Event::FileFinished {
                    job_id: job.id.clone(),
                    path: entry.path.clone(),
                    status: FileStatus::Restored,
                });
            }
            Ok(None) => {
                report.skipped += 1;
            }
            Err(e) => {
                report.failed.push((entry.path.clone(), e.to_string()));
                sink.emit(Event::FileFailed {
                    job_id: job.id.clone(),
                    path: entry.path.clone(),
                    error: e.to_string(),
                });
            }
        }
    }

    Ok(report)
}

fn matches_filter(path: &str, only: &Option<String>) -> bool {
    match only {
        None => true,
        Some(prefix) => {
            let p = prefix.trim_matches('/');
            path == p || path.starts_with(&format!("{p}/"))
        }
    }
}

async fn restore_one(
    provider: &dyn StorageProvider,
    job: &mysync_core::Job,
    entry: &ManifestEntry,
    destination: &LocalRoot,
    opts: &RestoreOptions,
) -> Result<Option<u64>> {
    let rel = path::safe_relative(&entry.path)?;
    if entry.blake3.len() != 64 || !entry.blake3.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(EngineError::Other(
            "Invalid content hash in manifest".into(),
        ));
    }
    if destination.exists(&rel)? && !opts.overwrite {
        return Ok(None);
    }
    let current = format!("{}/{}", job.current_prefix(), rel);
    if entry.remote != current {
        return Err(EngineError::Other(
            "Manifest contains a remote path outside current/".into(),
        ));
    }
    let version = format!("{}/{}/{}", job.versions_prefix(), entry.blake3, rel);
    let mut candidates = match provider.stat(&version).await {
        Ok(Some(_)) => vec![version],
        Ok(None) | Err(mysync_core::ProviderError::NotFound(_)) => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    candidates.push(current);
    let mut verified = None;
    let mut errors = Vec::new();
    // A damaged archive must not hide an intact copy still in current/.
    // Every candidate is checked before it can replace the destination.
    for remote in candidates {
        let temporary = tempfile::NamedTempFile::new()?;
        let result: Result<u64> = async {
            let bytes = provider
                .download(&remote, temporary.path(), &Quiet, &opts.cancel)
                .await?;
            if bytes != entry.size || temporary.as_file().metadata()?.len() != entry.size {
                return Err(EngineError::Other(format!(
                    "Size mismatch restoring {}",
                    entry.path
                )));
            }
            if opts.verify {
                let h = mysync_core::hash::hash_file(temporary.path(), false, Some(&opts.cancel))
                    .await?;
                if h.blake3 != entry.blake3 {
                    return Err(EngineError::Other(format!(
                        "Checksum mismatch restoring {}",
                        entry.path
                    )));
                }
            }
            Ok(bytes)
        }
        .await;
        match result {
            Ok(bytes) => {
                verified = Some((temporary, bytes));
                break;
            }
            Err(_) if opts.cancel.is_cancelled() => return Err(EngineError::Cancelled),
            Err(error) => errors.push(format!("{remote}: {error}")),
        }
    }
    let (temporary, bytes) = verified.ok_or_else(|| EngineError::Other(errors.join("; ")))?;

    // 还原修改时间
    if let Some(mtime) = entry.mtime {
        let ft =
            filetime::FileTime::from_unix_time(mtime.timestamp(), mtime.timestamp_subsec_nanos());
        filetime::set_file_mtime(temporary.path(), ft)?;
    }
    if opts.cancel.is_cancelled() {
        return Err(EngineError::Cancelled);
    }
    if destination.publish(&rel, temporary.path(), opts.overwrite)? {
        Ok(Some(bytes))
    } else {
        Ok(None)
    }
}

async fn download_manifest(
    provider: &dyn StorageProvider,
    remote: &str,
    cancel: &CancellationToken,
) -> Result<String> {
    if remote.is_empty() {
        return Err(EngineError::Other(
            "本地没有该快照的清单，且快照未记录网盘位置".into(),
        ));
    }
    let manifest: Manifest =
        crate::repository::read_json(provider, remote, 64 * 1024 * 1024, cancel).await?;
    serde_json::to_string(&manifest).map_err(|e| EngineError::Other(e.to_string()))
}

/// 恢复时给 UI 用的摘要（避免把内部类型泄漏到外壳层）。
pub fn summarize(report: &RestoreReport) -> String {
    format!(
        "恢复 {} 个文件 / {}，跳过 {}，失败 {}（快照 {}）",
        report.files,
        mysync_core::util::human_bytes(report.bytes),
        report.skipped,
        report.failed.len(),
        report.snapshot_id
    )
}
