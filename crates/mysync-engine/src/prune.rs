//! 保留策略：删旧快照与不再被任何保留快照引用的历史版本。
//!
//! 版本目录以内容哈希命名（`versions/<blake3>/<path>`），因此「是否还在用」
//! 可以直接用保留快照里出现过的哈希集合来判断，无需逐个文件 stat。

use crate::{EngineError, Result};
use mysync_core::{Manifest, ProviderError, StorageProvider};
use mysync_index::Db;
use std::collections::HashSet;
use tokio_util::sync::CancellationToken;

pub async fn prune(
    db: &Db,
    job: &mysync_core::Job,
    provider: &dyn StorageProvider,
    cancel: &CancellationToken,
) -> Result<(u64, u64)> {
    let keep = job.policy.keep_snapshots as usize;
    if keep == 0 {
        return Ok((0, 0));
    }
    let all = db.list_snapshots(&job.id, 100_000)?;
    if db.count_snapshots(&job.id)? > all.len() as u64 {
        return Err(EngineError::Other(
            "Snapshot catalog exceeds safe GC limit".into(),
        ));
    }
    let ok: Vec<_> = all
        .iter()
        .filter(|s| s.status == mysync_core::SnapshotStatus::Ok)
        .collect();
    if ok.len() <= keep {
        return Ok((0, 0));
    }

    let (_, stale) = ok.split_at(keep);
    let mut referenced: HashSet<String> = HashSet::new();
    // Validate every catalog entry before deleting anything. Unknown remote
    // manifests may belong to an interrupted publication or an imported device.
    let remote = provider.list(&job.snapshots_prefix()).await?;
    let remote_paths: HashSet<_> = remote.iter().map(|e| e.path.as_str()).collect();
    let known: HashSet<_> = all.iter().map(|s| s.manifest_remote.as_str()).collect();
    if remote_paths.len() != remote.len()
        || remote
            .iter()
            .any(|e| e.is_dir() || !known.contains(e.path.as_str()))
    {
        return Err(EngineError::Other(
            "Uncatalogued remote snapshots; import/reconcile before GC".into(),
        ));
    }
    for snap in &all {
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let (_, json) = db
            .get_snapshot(&snap.id)?
            .ok_or_else(|| EngineError::Other("Snapshot disappeared".into()))?;
        if let Some(json) = json {
            let manifest: Manifest = serde_json::from_str(&json).map_err(|e| {
                EngineError::Other(format!("Refusing GC with an invalid manifest: {e}"))
            })?;
            crate::repository::validate_manifest(job, &manifest)?;
            if manifest.snapshot_id != snap.id
                || snap.manifest_remote != format!("{}/{}.json", job.snapshots_prefix(), snap.id)
            {
                return Err(EngineError::Other(
                    "Snapshot catalog/manifest identity mismatch".into(),
                ));
            }
            if !remote_paths.contains(snap.manifest_remote.as_str()) {
                return Err(EngineError::Other(
                    "Remote manifest is missing; GC requires a complete catalog".into(),
                ));
            }
            let published: Manifest = crate::repository::read_json(
                provider,
                &snap.manifest_remote,
                64 * 1024 * 1024,
                cancel,
            )
            .await?;
            crate::repository::validate_manifest(job, &published)?;
            if serde_json::to_value(&published).map_err(mysync_core::Error::from)?
                != serde_json::to_value(&manifest).map_err(mysync_core::Error::from)?
            {
                return Err(EngineError::Other(
                    "Remote manifest differs from its committed copy; GC aborted".into(),
                ));
            }
            if !stale.iter().any(|s| s.id == snap.id) {
                referenced.extend(manifest.entries.into_iter().map(|e| e.blake3));
            }
        } else if snap.status == mysync_core::SnapshotStatus::Ok
            || remote_paths.contains(snap.manifest_remote.as_str())
        {
            return Err(EngineError::Other(
                "Refusing GC without a committed manifest".into(),
            ));
        }
    }
    referenced.extend(db.load_entries(&job.id)?.into_values().map(|e| e.blake3));

    let mut removed_snapshots = 0u64;
    for snap in stale {
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        if !snap.manifest_remote.is_empty() {
            match provider.delete(&snap.manifest_remote).await {
                Ok(()) | Err(ProviderError::NotFound(_)) => {}
                Err(e) => return Err(EngineError::Provider(e)),
            }
        }
        db.delete_snapshot(&snap.id)?;
        removed_snapshots += 1;
    }

    // 清理未被引用的历史版本目录
    let mut removed_versions = 0u64;
    let versions_root = job.versions_prefix();
    match provider.list(&versions_root).await {
        Ok(children) => {
            for child in children.iter().filter(|c| c.is_dir()) {
                if cancel.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                let hash = mysync_core::path::name_remote(&child.path).to_string();
                if hash.len() != 64
                    || !hash.bytes().all(|b| b.is_ascii_hexdigit())
                    || child.path != format!("{versions_root}/{hash}")
                    || referenced.contains(&hash)
                {
                    continue;
                }
                if job.policy.keep_version_days > 0 {
                    let since = db
                        .get_meta(&format!("archive:{}:{hash}", job.id))?
                        .and_then(|s| chrono::DateTime::parse_from_rfc3339(&s).ok());
                    let cutoff = chrono::Utc::now()
                        .checked_sub_signed(chrono::Duration::days(
                            job.policy.keep_version_days as i64,
                        ))
                        .unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC);
                    if since.is_none_or(|s| s >= cutoff) {
                        continue;
                    }
                }
                match provider.delete(&child.path).await {
                    Ok(()) | Err(ProviderError::NotFound(_)) => removed_versions += 1,
                    Err(e) => tracing::warn!("删除历史版本失败 {}: {e}", child.path),
                }
            }
        }
        Err(ProviderError::NotFound(_)) => {}
        Err(e) => return Err(EngineError::Provider(e)),
    }

    Ok((removed_snapshots, removed_versions))
}
