//! 恢复：按快照清单把文件拉回本地，自动区分「当前版本」与「历史版本」。
//!
//! 恢复解析规则（关键）：
//!   若某文件在目标快照之后被改过/删过，它的内容已被挪到 `.mysync/versions/<blake3>/<path>`；
//!   否则仍在 `current/<path>`。因此只需比对「最新快照的哈希」即可决定去哪取，避免逐文件试错。

use crate::engine::BackupEngine;
use crate::{EngineError, Result};
use mysync_core::{
    path, Event, EventSink, FileStatus, Manifest, ManifestEntry, StorageProvider, TransferObserver,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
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

#[derive(Debug, Clone, Default)]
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

    let json = match manifest_json {
        Some(j) => j,
        None => download_manifest(provider.as_ref(), &snapshot.manifest_remote).await?,
    };
    let manifest: Manifest = serde_json::from_str(&json)
        .map_err(|e| EngineError::Other(format!("清单损坏: {e}")))?;

    // 最新快照的哈希表：判断目标快照里的内容是否仍是 current/
    let latest = engine
        .db
        .latest_ok_snapshot(job_id)?
        .and_then(|(_, j)| j)
        .and_then(|j| serde_json::from_str::<Manifest>(&j).ok())
        .map(|m| {
            m.entries
                .into_iter()
                .map(|e| (e.path, e.blake3))
                .collect::<HashMap<_, _>>()
        })
        .unwrap_or_default();

    let dest_root = if opts.dest.as_os_str().is_empty() {
        job.local_root.clone()
    } else {
        opts.dest.clone()
    };
    tokio::fs::create_dir_all(&dest_root)
        .await
        .map_err(|e| EngineError::Other(format!("创建恢复目录失败: {e}")))?;

    // 先建目录，保证空目录也能恢复
    for dir in &manifest.dirs {
        if !matches_filter(dir, &opts.only) {
            continue;
        }
        if let Ok(rel) = path::safe_relative(dir) {
            let _ = tokio::fs::create_dir_all(dest_root.join(rel)).await;
        }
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
        match restore_one(
            provider.as_ref(),
            &job,
            entry,
            &latest,
            &dest_root,
            &opts,
        )
        .await
        {
            Ok(Some(bytes)) => {
                report.files += 1;
                report.bytes += bytes;
                sink.emit(Event::FileFinished {
                    job_id: job.id.clone(),
                    path: entry.path.clone(),
                    status: FileStatus::Uploaded,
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
    latest: &HashMap<String, String>,
    dest_root: &Path,
    opts: &RestoreOptions,
) -> Result<Option<u64>> {
    let rel = path::safe_relative(&entry.path)?;
    let dest = dest_root.join(&rel);
    if dest.exists() && !opts.overwrite {
        return Ok(None);
    }
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| EngineError::Other(format!("创建目录失败: {e}")))?;
    }

    // 目标内容是否仍是 current/
    let still_current = latest
        .get(&entry.path)
        .map(|h| h == &entry.blake3)
        .unwrap_or(false);

    let remote = if still_current {
        entry.remote.clone()
    } else {
        let version = format!(
            "{}/versions/{}/{}",
            job.meta_prefix(),
            entry.blake3,
            entry.path
        );
        match provider.stat(&version).await {
            Ok(Some(_)) => version,
            _ => entry.remote.clone(),
        }
    };

    let bytes = provider
        .download(&remote, &dest, &Quiet, &opts.cancel)
        .await?;

    if opts.verify {
        let h = mysync_core::hash::hash_file(&dest, false, Some(&opts.cancel)).await?;
        if h.blake3 != entry.blake3 {
            return Err(EngineError::Other(format!(
                "校验失败 {}：清单 {} / 实际 {}",
                entry.path, entry.blake3, h.blake3
            )));
        }
    }

    // 还原修改时间
    if let Some(mtime) = entry.mtime {
        let ft = filetime::FileTime::from_unix_time(mtime.timestamp(), mtime.timestamp_subsec_nanos());
        let _ = filetime::set_file_mtime(&dest, ft);
    }
    Ok(Some(bytes))
}

async fn download_manifest(provider: &dyn StorageProvider, remote: &str) -> Result<String> {
    if remote.is_empty() {
        return Err(EngineError::Other(
            "本地没有该快照的清单，且快照未记录网盘位置".into(),
        ));
    }
    let tmp = std::env::temp_dir().join(format!(
        "mysync-manifest-{}.json",
        ulid::Ulid::new()
    ));
    provider
        .download(remote, &tmp, &Quiet, &CancellationToken::new())
        .await?;
    let raw = tokio::fs::read_to_string(&tmp)
        .await
        .map_err(|e| EngineError::Other(format!("读取清单失败: {e}")))?;
    let _ = tokio::fs::remove_file(&tmp).await;
    Ok(raw)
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
