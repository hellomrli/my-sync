//! 差异计划：把「本地现状 + 上次索引」翻译成一组可执行动作。
//!
//! 判定顺序（从便宜到贵）：
//!   size+mtime 一致  → 跳过（不读盘）
//!   不一致           → 算 BLAKE3；哈希相同 → 只更新 mtime（不传）
//!   哈希不同         → 覆盖上传，旧内容进 versions/<旧哈希>/
//! 本地已删除        → versioned 模式归档到 versions，mirror 模式删远端。

use crate::scanner::ScanResult;
use crate::{EngineError, Result};
use mysync_core::hash::{hash_file, FileHashes};
use mysync_core::{DeleteMode, Job};
use mysync_index::EntryRow;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::SystemTime;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub enum Action {
    /// 内容未变，什么都不做
    Skip,
    /// 只有 mtime 变了，更新索引即可
    Touch,
    Upload {
        /// 旧内容的 BLAKE3：存在则需要先把远端旧文件挪进 versions
        retire: Option<String>,
        /// 计划阶段已算好的哈希（修改过的文件），上传时复用
        hashes: Option<FileHashes>,
        is_update: bool,
    },
    Delete {
        /// versioned 模式下旧内容的哈希（归档），mirror 模式为 None
        retire: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct PlanItem {
    pub rel: String,
    pub abs: PathBuf,
    pub size: u64,
    pub mtime: Option<SystemTime>,
    pub mtime_ns: i64,
    pub blake3: Option<String>,
    pub md5: Option<String>,
    pub action: Action,
}

#[derive(Debug, Default)]
pub struct Plan {
    pub items: Vec<PlanItem>,
    pub dirs: Vec<String>,
    pub uploads: u64,
    pub updates: u64,
    pub deletes: u64,
    pub skips: u64,
    pub bytes: u64,
}

impl Plan {
    pub fn upload_items(&self) -> impl Iterator<Item = &PlanItem> {
        self.items
            .iter()
            .filter(|i| matches!(i.action, Action::Upload { .. }))
    }

    pub fn delete_items(&self) -> impl Iterator<Item = &PlanItem> {
        self.items
            .iter()
            .filter(|i| matches!(i.action, Action::Delete { .. }))
    }
}

pub async fn plan(
    job: &Job,
    scan: &ScanResult,
    index: &HashMap<String, EntryRow>,
    want_md5: bool,
    cancel: &CancellationToken,
) -> Result<Plan> {
    if !scan.errors.is_empty() {
        return Err(EngineError::Other(format!(
            "Incomplete scan; no changes are authorized: {}",
            scan.errors.join("; ")
        )));
    }
    let mut plan = Plan {
        dirs: scan.dirs.clone(),
        ..Default::default()
    };
    let mut seen: HashSet<&str> = HashSet::with_capacity(scan.files.len());

    for file in &scan.files {
        seen.insert(file.rel.as_str());
        match index.get(&file.rel) {
            None => {
                plan.bytes += file.size;
                plan.uploads += 1;
                plan.items.push(PlanItem {
                    rel: file.rel.clone(),
                    abs: file.abs.clone(),
                    size: file.size,
                    mtime: file.mtime,
                    mtime_ns: file.mtime_ns,
                    blake3: None,
                    md5: None,
                    action: Action::Upload {
                        retire: None,
                        hashes: None,
                        is_update: false,
                    },
                });
            }
            Some(old) if old.size == file.size && old.mtime_ns == file.mtime_ns => {
                plan.skips += 1;
                plan.items.push(PlanItem {
                    rel: file.rel.clone(),
                    abs: file.abs.clone(),
                    size: file.size,
                    mtime: file.mtime,
                    mtime_ns: file.mtime_ns,
                    blake3: Some(old.blake3.clone()),
                    md5: old.md5.clone(),
                    action: Action::Skip,
                });
            }
            Some(old) => {
                if cancel.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                // mtime 变了：先算哈希，内容相同就不重传（rsync 式优化）
                let hashes = hash_file(&file.abs, want_md5, Some(cancel)).await?;
                if hashes.blake3 == old.blake3 {
                    plan.skips += 1;
                    plan.items.push(PlanItem {
                        rel: file.rel.clone(),
                        abs: file.abs.clone(),
                        size: file.size,
                        mtime: file.mtime,
                        mtime_ns: file.mtime_ns,
                        blake3: Some(hashes.blake3.clone()),
                        md5: hashes.md5.clone(),
                        action: Action::Touch,
                    });
                    continue;
                }
                plan.bytes += file.size;
                plan.updates += 1;
                plan.items.push(PlanItem {
                    rel: file.rel.clone(),
                    abs: file.abs.clone(),
                    size: file.size,
                    mtime: file.mtime,
                    mtime_ns: file.mtime_ns,
                    blake3: Some(hashes.blake3.clone()),
                    md5: hashes.md5.clone(),
                    action: Action::Upload {
                        retire: Some(old.blake3.clone()),
                        hashes: Some(hashes),
                        is_update: true,
                    },
                });
            }
        }
    }

    // 本地已删除
    for (rel, old) in index {
        if seen.contains(rel.as_str()) {
            continue;
        }
        plan.deletes += 1;
        let retire = match job.policy.delete_mode {
            DeleteMode::Versioned => Some(old.blake3.clone()),
            DeleteMode::Mirror => None,
        };
        plan.items.push(PlanItem {
            rel: rel.clone(),
            abs: PathBuf::new(),
            size: old.size,
            mtime: None,
            mtime_ns: 0,
            blake3: Some(old.blake3.clone()),
            md5: old.md5.clone(),
            action: Action::Delete { retire },
        });
    }

    Ok(plan)
}
