//! 内存网盘：不联网，专门用来验证引擎语义（版本化、恢复、断点、重试）。
//! 也是 CI 里唯一能无条件跑通的「网盘」。

use chrono::{DateTime, Utc};
use mysync_core::{
    Capabilities, EntryKind, PResult, ProviderError, ProviderKind, RemoteEntry, ResumeState,
    StorageProvider, TransferObserver, UploadFailure, UploadOutcome, UploadTask,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct Node {
    kind: EntryKind,
    size: u64,
    mtime: Option<DateTime<Utc>>,
    data: Vec<u8>,
}

pub struct MockProvider {
    fs: Mutex<BTreeMap<String, Node>>,
    /// 接下来 N 次上传注入网络错误，用于验证重试
    pub fail_uploads: AtomicU32,
    pub upload_count: AtomicU64,
    pub bytes_uploaded: AtomicU64,
}

impl Default for MockProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl MockProvider {
    pub fn new() -> Self {
        Self {
            fs: Mutex::new(BTreeMap::new()),
            fail_uploads: AtomicU32::new(0),
            upload_count: AtomicU64::new(0),
            bytes_uploaded: AtomicU64::new(0),
        }
    }

    pub fn files(&self) -> Vec<(String, u64)> {
        self.fs
            .lock()
            .iter()
            .filter(|(_, n)| n.kind == EntryKind::File)
            .map(|(p, n)| (p.clone(), n.size))
            .collect()
    }

    pub fn read(&self, path: &str) -> Option<Vec<u8>> {
        self.fs
            .lock()
            .get(path)
            .filter(|n| n.kind == EntryKind::File)
            .map(|n| n.data.clone())
    }

    pub fn seed(&self, path: &str, data: Vec<u8>) {
        let size = data.len() as u64;
        self.fs.lock().insert(
            path.to_string(),
            Node {
                kind: EntryKind::File,
                size,
                mtime: Some(Utc::now()),
                data,
            },
        );
    }

    pub fn exists(&self, path: &str) -> bool {
        self.fs.lock().contains_key(path)
    }

    fn insert_dir(&self, path: &str) {
        self.fs.lock().entry(path.to_string()).or_insert(Node {
            kind: EntryKind::Dir,
            size: 0,
            mtime: Some(Utc::now()),
            data: Vec::new(),
        });
    }
}

fn entry_of(path: &str, node: &Node) -> RemoteEntry {
    RemoteEntry {
        path: path.to_string(),
        kind: node.kind,
        size: node.size,
        modified: node.mtime,
        id: None,
    }
}

#[async_trait::async_trait]
impl StorageProvider for MockProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::Webdav
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            chunked_upload: true,
            max_simple_upload: 1024 * 1024,
            server_side_move: true,
            server_side_copy: true,
            rapid_upload: false,
            quota: true,
            ..Default::default()
        }
    }

    async fn quota(&self) -> PResult<Option<mysync_core::Quota>> {
        let used: u64 = self.fs.lock().values().map(|n| n.size).sum();
        Ok(Some(mysync_core::Quota {
            total: 1024 * 1024 * 1024 * 1024,
            used,
        }))
    }

    async fn stat(&self, path: &str) -> PResult<Option<RemoteEntry>> {
        let path = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        if path == "/" {
            return Ok(Some(RemoteEntry {
                path,
                kind: EntryKind::Dir,
                size: 0,
                modified: None,
                id: None,
            }));
        }
        Ok(self.fs.lock().get(&path).map(|n| entry_of(&path, n)))
    }

    async fn list(&self, path: &str) -> PResult<Vec<RemoteEntry>> {
        let dir = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let prefix = if dir == "/" {
            "/".to_string()
        } else {
            format!("{dir}/")
        };
        let fs = self.fs.lock();
        let mut out = Vec::new();
        for (p, n) in fs.iter() {
            if let Some(rest) = p.strip_prefix(&prefix) {
                if !rest.is_empty() && !rest.contains('/') {
                    out.push(entry_of(p, n));
                }
            }
        }
        if out.is_empty() && dir != "/" && !fs.contains_key(&dir) {
            return Err(ProviderError::NotFound(dir));
        }
        Ok(out)
    }

    async fn create_dir(&self, path: &str) -> PResult<()> {
        let path = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        self.insert_dir(&path);
        Ok(())
    }

    async fn create_exclusive(&self, path: &str, data: &[u8]) -> PResult<bool> {
        let mut fs = self.fs.lock();
        if fs.contains_key(path) {
            return Ok(false);
        }
        fs.insert(
            path.into(),
            Node {
                kind: EntryKind::File,
                size: data.len() as u64,
                mtime: Some(Utc::now()),
                data: data.to_vec(),
            },
        );
        Ok(true)
    }

    async fn delete(&self, path: &str) -> PResult<()> {
        let path = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let mut fs = self.fs.lock();
        if fs.remove(&path).is_none() {
            return Err(ProviderError::NotFound(path));
        }
        let prefix = format!("{path}/");
        fs.retain(|p, _| !p.starts_with(&prefix));
        Ok(())
    }

    async fn rename(&self, from: &str, to: &str) -> PResult<()> {
        let from = mysync_core::path::normalize_remote(from)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let to = mysync_core::path::normalize_remote(to)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let mut fs = self.fs.lock();
        let node = fs
            .remove(&from)
            .ok_or_else(|| ProviderError::NotFound(from.clone()))?;
        let prefix = format!("{from}/");
        let moved: Vec<(String, Node)> = fs
            .iter()
            .filter(|(p, _)| p.starts_with(&prefix))
            .map(|(p, n)| (p.clone(), n.clone()))
            .collect();
        for (p, n) in moved {
            fs.remove(&p);
            fs.insert(format!("{to}{}", &p[from.len()..]), n);
        }
        fs.insert(to, node);
        Ok(())
    }

    fn supports_atomic_publish(&self) -> bool {
        true
    }

    async fn rename_no_replace(&self, from: &str, to: &str) -> PResult<()> {
        let mut fs = self.fs.lock();
        if fs.contains_key(to) {
            return Err(ProviderError::Conflict(to.into()));
        }
        let node = fs
            .remove(from)
            .ok_or_else(|| ProviderError::NotFound(from.into()))?;
        fs.insert(to.into(), node);
        Ok(())
    }

    async fn copy(&self, from: &str, to: &str) -> PResult<()> {
        let from = mysync_core::path::normalize_remote(from)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let to = mysync_core::path::normalize_remote(to)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let mut fs = self.fs.lock();
        let node = fs
            .get(&from)
            .cloned()
            .ok_or_else(|| ProviderError::NotFound(from.clone()))?;
        let prefix = format!("{from}/");
        let children: Vec<(String, Node)> = fs
            .iter()
            .filter(|(p, _)| p.starts_with(&prefix))
            .map(|(p, n)| (p.clone(), n.clone()))
            .collect();
        for (p, n) in children {
            fs.insert(format!("{to}{}", &p[from.len()..]), n);
        }
        fs.insert(to, node);
        Ok(())
    }

    async fn upload(
        &self,
        task: UploadTask<'_>,
    ) -> std::result::Result<UploadOutcome, UploadFailure> {
        if task.cancel.is_cancelled() {
            return Err(UploadFailure::Failed(ProviderError::Cancelled));
        }
        if self.fail_uploads.load(Ordering::SeqCst) > 0 {
            self.fail_uploads.fetch_sub(1, Ordering::SeqCst);
            return Err(UploadFailure::Interrupted {
                reason: ProviderError::Network("注入的网络故障".into()),
                resume: ResumeState::default(),
            });
        }
        let path = mysync_core::path::normalize_remote(task.remote_path)
            .map_err(|e| UploadFailure::Failed(ProviderError::Local(e.to_string())))?;
        let data = task
            .source
            .read_range(0, task.size as usize)
            .await
            .map_err(UploadFailure::Failed)?;
        let size = data.len() as u64;
        task.observer.on_progress(size, size);
        self.fs.lock().insert(
            path.clone(),
            Node {
                kind: EntryKind::File,
                size,
                mtime: task.mtime.or(Some(Utc::now())),
                data,
            },
        );
        self.upload_count.fetch_add(1, Ordering::SeqCst);
        self.bytes_uploaded.fetch_add(size, Ordering::SeqCst);
        Ok(UploadOutcome {
            entry: RemoteEntry {
                path,
                kind: EntryKind::File,
                size,
                modified: task.mtime,
                id: None,
            },
            bytes_sent: size,
            upload_id: None,
        })
    }

    async fn download(
        &self,
        path: &str,
        dest: &Path,
        observer: &dyn TransferObserver,
        cancel: &CancellationToken,
    ) -> PResult<u64> {
        if cancel.is_cancelled() {
            return Err(ProviderError::Cancelled);
        }
        let data = self
            .fs
            .lock()
            .get(path)
            .filter(|n| n.kind == EntryKind::File)
            .map(|n| n.data.clone())
            .ok_or_else(|| ProviderError::NotFound(path.to_string()))?;
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| ProviderError::Local(e.to_string()))?;
        }
        tokio::fs::write(dest, &data)
            .await
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        observer.on_progress(data.len() as u64, data.len() as u64);
        Ok(data.len() as u64)
    }
}
