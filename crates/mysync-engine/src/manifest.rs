//! 快照清单：不可变历史 + 可在网盘上直接查看的 JSON。

use crate::{EngineError, Result};
use chrono::Utc;
use mysync_core::{
    ContentHashes, FileSource, Job, Manifest, ManifestEntry, RunStats, StorageProvider, Trigger,
    UploadTask, TransferObserver,
};
use mysync_index::EntryRow;
use std::collections::HashMap;
use std::path::Path;

/// 从索引（= 远端当前实际状态）生成清单。
pub fn build(
    job: &Job,
    snapshot_id: &str,
    trigger: Trigger,
    entries: &HashMap<String, EntryRow>,
    dirs: &[String],
    deleted: Vec<String>,
    stats: &RunStats,
) -> Manifest {
    let mut list: Vec<ManifestEntry> = entries
        .values()
        .map(|e| ManifestEntry {
            path: e.path.clone(),
            kind: mysync_core::EntryKind::File,
            size: e.size,
            // 清单只需要一个展示用的时间，索引里存的是纳秒
            mtime: mysync_index::ns_to_system_time(e.mtime_ns).map(chrono::DateTime::<chrono::Utc>::from),
            blake3: e.blake3.clone(),
            md5: e.md5.clone(),
            remote: e.remote.clone(),
        })
        .collect();
    list.sort_by(|a, b| a.path.cmp(&b.path));

    Manifest {
        schema: Manifest::SCHEMA,
        snapshot_id: snapshot_id.to_string(),
        job_id: job.id.clone(),
        job_name: job.name.clone(),
        device: mysync_core::util::device_name(),
        created_at: Utc::now(),
        trigger,
        root: job.remote_root.clone(),
        entries: list,
        dirs: dirs.to_vec(),
        deleted,
        stats: stats.clone(),
    }
}

pub fn to_json(manifest: &Manifest) -> Result<String> {
    serde_json::to_string_pretty(manifest)
        .map_err(|e| EngineError::Other(format!("清单序列化失败: {e}")))
}

/// 本地留一份（离线可看历史），同时上传到网盘 `<root>/.mysync/snapshots/<id>.json`。
pub async fn persist(
    provider: &dyn StorageProvider,
    job: &Job,
    manifest: &Manifest,
    data_dir: &Path,
    observer: &dyn TransferObserver,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<(String, String)> {
    let json = to_json(manifest)?;
    let local_dir = data_dir.join("manifests");
    std::fs::create_dir_all(&local_dir)?;
    let local_path = local_dir.join(format!("{}.json", manifest.snapshot_id));
    std::fs::write(&local_path, &json)?;

    let remote = format!("{}/{}.json", job.snapshots_prefix(), manifest.snapshot_id);
    provider.ensure_dir(&job.snapshots_prefix()).await?;

    let source = FileSource::open(&local_path)?;
    let hashes = ContentHashes {
        blake3: Some(mysync_core::hash::blake3_hex(json.as_bytes())),
        ..Default::default()
    };
    let task = UploadTask {
        remote_path: &remote,
        size: source.size(),
        mtime: Some(Utc::now()),
        hashes: &hashes,
        source: &source,
        resume: None,
        observer,
        cancel,
    };
    provider
        .upload(task)
        .await
        .map_err(|e| EngineError::Provider(e.into_error()))?;
    Ok((remote, json))
}

/// 只为清单上传准备一个最小 observer（不关心进度）。
pub struct QuietObserver;

impl TransferObserver for QuietObserver {
    fn on_progress(&self, _sent: u64, _total: u64) {}
}
