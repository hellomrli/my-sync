//! 文件读取源：支持按区间读取与流式读取，供分片上传/秒传计算共用。

use crate::error::{PResult, ProviderError};
use bytes::Bytes;
use futures::Stream;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

#[derive(Debug, Clone)]
pub struct FileSource {
    path: PathBuf,
    size: u64,
}

impl FileSource {
    pub fn open(path: impl Into<PathBuf>) -> PResult<Self> {
        let path = path.into();
        let meta = std::fs::metadata(&path)?;
        if meta.is_dir() {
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
    pub async fn stream_range(
        &self,
        offset: u64,
        len: u64,
    ) -> PResult<impl Stream<Item = std::io::Result<Bytes>> + Send + 'static> {
        let take = len.min(self.size.saturating_sub(offset));
        let mut file = tokio::fs::File::open(&self.path).await?;
        file.seek(SeekFrom::Start(offset)).await?;
        Ok(ReaderStream::new(file.take(take)))
    }

    pub fn same_file(&self, other: &Path) -> bool {
        self.path == other
    }
}
