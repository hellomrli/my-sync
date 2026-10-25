use crate::error::{PResult, ProviderError};
use crate::model::ProviderKind;
use crate::path::normalize_remote;
use crate::source::ByteSource;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::path::Path;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryKind {
    File,
    Dir,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteEntry {
    /// 规范化后的绝对路径（以 '/' 开头）
    pub path: String,
    pub kind: EntryKind,
    pub size: u64,
    #[serde(default)]
    pub modified: Option<DateTime<Utc>>,
    /// 网盘内部 ID（ID 型网盘填，路径型可空）
    #[serde(default)]
    pub id: Option<String>,
}

impl RemoteEntry {
    pub fn is_dir(&self) -> bool {
        self.kind == EntryKind::Dir
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Capabilities {
    pub chunked_upload: bool,
    /// 单次简单上传上限（超过需走分片）
    pub max_simple_upload: u64,
    pub max_file_size: u64,
    pub server_side_move: bool,
    pub server_side_copy: bool,
    /// 是否支持「秒传」（按哈希跳过上传）
    pub rapid_upload: bool,
    /// 上传前是否必须提供 MD5
    pub needs_md5: bool,
    pub quota: bool,
}

impl Default for Capabilities {
    fn default() -> Self {
        Self {
            chunked_upload: false,
            max_simple_upload: u64::MAX,
            max_file_size: u64::MAX,
            server_side_move: false,
            server_side_copy: false,
            rapid_upload: false,
            needs_md5: false,
            quota: false,
        }
    }
}

impl Capabilities {
    pub fn badges(&self) -> Vec<&'static str> {
        let mut v = Vec::new();
        if self.chunked_upload {
            v.push("分片续传");
        }
        if self.rapid_upload {
            v.push("秒传");
        }
        if self.server_side_move {
            v.push("服务端移动");
        }
        if self.quota {
            v.push("容量查询");
        }
        v
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Quota {
    pub total: u64,
    pub used: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContentHashes {
    pub blake3: Option<String>,
    pub md5: Option<String>,
    pub sha1: Option<String>,
    pub sha256: Option<String>,
}

impl ContentHashes {
    /// 各网盘秒传/校验要求的 block list（夸克、百度等）。
    pub fn block_list(&self) -> Vec<String> {
        self.md5.iter().chain(self.sha1.iter()).cloned().collect()
    }
}

/// 断点续传状态：由适配器解释，引擎只负责持久化。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResumeState {
    pub upload_id: Option<String>,
    pub offset: u64,
    pub data: serde_json::Value,
}

pub struct UploadTask<'a> {
    /// 网盘内的目标路径（绝对，规范化）
    pub remote_path: &'a str,
    pub size: u64,
    pub mtime: Option<DateTime<Utc>>,
    pub hashes: &'a ContentHashes,
    pub source: &'a dyn ByteSource,
    pub resume: Option<&'a ResumeState>,
    pub observer: &'a dyn TransferObserver,
    pub cancel: &'a CancellationToken,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadOutcome {
    pub entry: RemoteEntry,
    /// 本次实际传输字节（秒传命中时为 0）
    pub bytes_sent: u64,
    #[serde(default)]
    pub upload_id: Option<String>,
}

#[derive(Debug)]
pub enum UploadFailure {
    /// 不可恢复（或重试已耗尽）
    Failed(ProviderError),
    /// 可续传的中断：带上最新断点，引擎落库后下次接着传
    Interrupted {
        reason: ProviderError,
        resume: ResumeState,
    },
}

impl UploadFailure {
    pub fn into_error(self) -> ProviderError {
        match self {
            UploadFailure::Failed(e) => e,
            UploadFailure::Interrupted { reason, .. } => reason,
        }
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(
            self,
            UploadFailure::Failed(ProviderError::Cancelled)
                | UploadFailure::Interrupted {
                    reason: ProviderError::Cancelled,
                    ..
                }
        )
    }
}

/// 传输进度观察者。实现方负责节流（引擎里已有 ThrottledObserver）。
pub trait TransferObserver: Send + Sync {
    /// Persist before starting an upload and after every acknowledged part.
    /// A persistence failure must stop transfer instead of silently losing state.
    fn on_checkpoint(&self, _state: &ResumeState) -> PResult<()> {
        Ok(())
    }
    fn on_progress(&self, sent: u64, total: u64) {
        let _ = (sent, total);
    }
    fn on_retry(&self, attempt: u32, err: &ProviderError) {
        let _ = (attempt, err);
    }
    /// 服务端命中秒传
    fn on_rapid_upload(&self) {}
}

pub struct NoopObserver;
impl TransferObserver for NoopObserver {}

/// 所有网盘的统一契约。
///
/// 设计约束：
/// 1. 路径一律用规范化绝对路径（`/a/b`），ID 型网盘自行维护 path↔id 缓存；
/// 2. `create_dir` / `delete` 必须幂等，引擎会在崩溃恢复后重复调用；
/// 3. `upload` 内部负责重试与断点，只有彻底失败或取消才返回 `Interrupted`/`Failed`。
#[async_trait]
pub trait StorageProvider: Send + Sync {
    fn kind(&self) -> ProviderKind;

    fn capabilities(&self) -> Capabilities;

    /// 网盘容量（不支持则 None）
    async fn quota(&self) -> PResult<Option<Quota>> {
        Ok(None)
    }

    async fn stat(&self, path: &str) -> PResult<Option<RemoteEntry>>;

    /// 列出直接子项
    async fn list(&self, path: &str) -> PResult<Vec<RemoteEntry>>;

    async fn create_dir(&self, path: &str) -> PResult<()>;

    async fn delete(&self, path: &str) -> PResult<()>;

    async fn rename(&self, from: &str, to: &str) -> PResult<()>;

    /// True only when both create_exclusive and rename_no_replace are atomic.
    fn supports_atomic_publish(&self) -> bool {
        false
    }

    async fn rename_no_replace(&self, _from: &str, _to: &str) -> PResult<()> {
        Err(ProviderError::Unsupported(
            "Atomic no-clobber publication".into(),
        ))
    }

    async fn copy(&self, from: &str, to: &str) -> PResult<()>;

    /// Atomic create-if-absent, used for ownership and control records. `false`
    /// means another writer already owns the name. Never emulate with stat+put.
    async fn create_exclusive(&self, _path: &str, _data: &[u8]) -> PResult<bool> {
        Err(ProviderError::Unsupported("Atomic create-if-absent".into()))
    }

    async fn upload(
        &self,
        task: UploadTask<'_>,
    ) -> std::result::Result<UploadOutcome, UploadFailure>;

    async fn download(
        &self,
        path: &str,
        dest: &Path,
        observer: &dyn TransferObserver,
        cancel: &CancellationToken,
    ) -> PResult<u64>;

    /// 逐级创建目录（幂等）。默认实现按段调用 create_dir。
    async fn ensure_dir(&self, path: &str) -> PResult<()> {
        let normalized = normalize_remote(path).map_err(|e| ProviderError::Local(e.to_string()))?;
        if normalized == "/" {
            return Ok(());
        }
        for dir in crate::path::ancestors_inclusive(&normalized) {
            self.create_dir(&dir).await?;
        }
        Ok(())
    }

    /// 递归列出整棵树（用于「对账」模式）。默认用 list 逐层展开。
    async fn list_tree(&self, path: &str) -> PResult<Vec<RemoteEntry>> {
        let root = normalize_remote(path).map_err(|e| ProviderError::Local(e.to_string()))?;
        let mut out = Vec::new();
        let mut queue: VecDeque<String> = VecDeque::from([root]);
        while let Some(dir) = queue.pop_front() {
            for entry in self.list(&dir).await? {
                if entry.is_dir() {
                    queue.push_back(entry.path.clone());
                }
                out.push(entry);
                if out.len() > 1_000_000 {
                    return Err(ProviderError::Remote {
                        code: "too_many_entries".into(),
                        message: "远端文件数超过 100 万，已停止对账".into(),
                        retryable: false,
                    });
                }
            }
        }
        Ok(out)
    }
}
