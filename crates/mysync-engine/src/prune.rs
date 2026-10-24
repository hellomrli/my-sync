//! 保留策略：删旧快照与不再被任何保留快照引用的历史版本。
//!
//! 版本目录以内容哈希命名（`versions/<blake3>/<path>`），因此「是否还在用」
//! 可以直接用保留快照里出现过的哈希集合来判断，无需逐个文件 stat。

use crate::{EngineError, Result};
use mysync_core::{Manifest, ProviderError, SecretStore, StorageProvider};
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
    let ok: Vec<_> = all
        .iter()
        .filter(|s| s.status == mysync_core::SnapshotStatus::Ok)
        .collect();
    if ok.len() <= keep {
        return Ok((0, 0));
    }

    let (kept, stale) = ok.split_at(keep);
    let mut referenced: HashSet<String> = HashSet::new();
    for snap in kept {
        if let Ok(Some((_, Some(json)))) = db.get_snapshot(&snap.id) {
            if let Ok(manifest) = serde_json::from_str::<Manifest>(&json) {
                for e in manifest.entries {
                    referenced.insert(e.blake3);
                }
            }
        }
    }

    let mut removed_snapshots = 0u64;
    for snap in stale {
        if !snap.manifest_remote.is_empty() {
            match provider.delete(&snap.manifest_remote).await {
                Ok(()) | Err(ProviderError::NotFound(_)) => {}
                Err(e) if e.is_retryable() => {
                    tracing::warn!("删除旧清单失败（可重试） {}: {e}", snap.manifest_remote);
                    continue;
                }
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
                if hash.is_empty() || referenced.contains(&hash) {
                    continue;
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

/// 仅供 lint：SecretStore 由引擎持有，这里显式引用以免未来重构时误删依赖。
const _: fn(&dyn SecretStore) = |_| {};
