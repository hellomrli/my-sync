//! 文件读取源：支持按区间读取与流式读取，供分片上传/秒传计算共用。

use crate::error::{PResult, ProviderError};
use bytes::Bytes;
use futures::Stream;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

pub type ByteStream = Pin<Box<dyn Stream<Item = std::io::Result<Bytes>> + Send>>;

/// Providers depend on reopenable byte ranges, not ambient filesystem paths.
/// URI/remote implementations may stage content when random access is unavailable.
#[async_trait::async_trait]
pub trait ByteSource: Send + Sync {
    fn size(&self) -> u64;
    async fn read_range(&self, offset: u64, len: usize) -> PResult<Vec<u8>>;
    async fn stream_range(&self, offset: u64, len: u64) -> PResult<ByteStream>;
}

pub struct MemorySource(pub Bytes);

#[async_trait::async_trait]
impl ByteSource for MemorySource {
    fn size(&self) -> u64 {
        self.0.len() as u64
    }

    async fn read_range(&self, offset: u64, len: usize) -> PResult<Vec<u8>> {
        let start = offset.min(self.size()) as usize;
        let end = start.saturating_add(len).min(self.0.len());
        Ok(self.0[start..end].to_vec())
    }

    async fn stream_range(&self, offset: u64, len: u64) -> PResult<ByteStream> {
        let start = offset.min(self.size()) as usize;
        let end = offset.saturating_add(len).min(self.size()) as usize;
        let data = self.0.slice(start..end);
        Ok(Box::pin(futures::stream::once(async move { Ok(data) })))
    }
}

#[derive(Debug, Clone)]
pub struct FileSource {
    path: PathBuf,
    size: u64,
}

impl FileSource {
    pub fn open(path: impl Into<PathBuf>) -> PResult<Self> {
        let path = path.into();
        let meta = std::fs::metadata(&path)?;
        if !meta.is_file() {
            return Err(ProviderError::Local(format!(
                "{} 是目录，不是文件",
                path.display()
            )));
        }
        Ok(Self {
            path,
            size: meta.len(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// 读取 [offset, offset+len) 区间，越界自动截断。
    pub async fn read_range(&self, offset: u64, len: usize) -> PResult<Vec<u8>> {
        if offset >= self.size {
            return Ok(Vec::new());
        }
        let want = (len as u64).min(self.size - offset) as usize;
        let mut file = tokio::fs::File::open(&self.path).await?;
        file.seek(SeekFrom::Start(offset)).await?;
        let mut buf = vec![0u8; want];
        file.read_exact(&mut buf).await?;
        Ok(buf)
    }

    /// 从 offset 起流式读取 len 字节（len = u64::MAX 表示读到文件尾）。
    pub async fn stream_range(&self, offset: u64, len: u64) -> PResult<ByteStream> {
        let take = len.min(self.size.saturating_sub(offset));
        let mut file = tokio::fs::File::open(&self.path).await?;
        file.seek(SeekFrom::Start(offset)).await?;
        Ok(Box::pin(ReaderStream::new(file.take(take))))
    }

    pub fn same_file(&self, other: &Path) -> bool {
        self.path == other
    }
}

#[async_trait::async_trait]
impl ByteSource for FileSource {
    fn size(&self) -> u64 {
        self.size()
    }
    async fn read_range(&self, offset: u64, len: usize) -> PResult<Vec<u8>> {
        self.read_range(offset, len).await
    }
    async fn stream_range(&self, offset: u64, len: u64) -> PResult<ByteStream> {
        self.stream_range(offset, len).await
    }
}

/// Private, immutable upload input. The hash is computed over exactly the bytes
/// written to staging, so a later edit cannot mix revisions across upload parts.
pub struct StagedFile {
    _temporary: tempfile::TempPath,
    pub source: FileSource,
    pub hashes: crate::hash::FileHashes,
    pub modified: Option<std::time::SystemTime>,
}

impl StagedFile {
    pub async fn capture(
        path: &Path,
        directory: &Path,
        want_md5: bool,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> crate::Result<Self> {
        Self::capture_file(std::fs::File::open(path)?, directory, want_md5, cancel).await
    }

    pub async fn capture_file(
        mut input: std::fs::File,
        directory: &Path,
        want_md5: bool,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> crate::Result<Self> {
        let directory = directory.to_owned();
        let cancel = cancel.clone();
        tokio::task::spawn_blocking(move || {
            use md5::{Digest, Md5};
            use std::io::{Read, Write};
            std::fs::create_dir_all(&directory)?;
            let before = input.metadata()?;
            if !before.is_file() {
                return Err(crate::Error::Other(
                    "Upload source is not a regular file".into(),
                ));
            }
            let mut temp = tempfile::NamedTempFile::new_in(directory)?;
            let mut hash = blake3::Hasher::new();
            let mut md5 = want_md5.then(Md5::new);
            let mut buffer = vec![0; 1024 * 1024];
            let mut size = 0;
            loop {
                if cancel.is_cancelled() {
                    return Err(crate::Error::Cancelled);
                }
                let n = input.read(&mut buffer)?;
                if n == 0 {
                    break;
                }
                temp.write_all(&buffer[..n])?;
                hash.update(&buffer[..n]);
                if let Some(md5) = &mut md5 {
                    md5.update(&buffer[..n]);
                }
                size += n as u64;
            }
            let after = input.metadata()?;
            let mut changed = before.len() != size
                || before.len() != after.len()
                || before.modified().ok() != after.modified().ok();
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                changed |=
                    (before.ctime(), before.ctime_nsec()) != (after.ctime(), after.ctime_nsec());
            }
            if changed {
                return Err(crate::Error::Other(
                    "Source changed while staging; retry later".into(),
                ));
            }
            temp.as_file().sync_all()?;
            let temporary = temp.into_temp_path();
            let source = FileSource::open(temporary.to_path_buf())?;
            Ok(Self {
                _temporary: temporary,
                source,
                hashes: crate::hash::FileHashes {
                    blake3: hash.finalize().to_hex().to_string(),
                    md5: md5.map(|m| hex::encode(m.finalize())),
                },
                modified: before.modified().ok(),
            })
        })
        .await
        .map_err(|e| crate::Error::Other(format!("Staging worker failed: {e}")))?
    }
}
