//! 哈希：一次读盘同时算 BLAKE3（本地身份）与 MD5（网盘秒传/校验用）。

use crate::{Error, Result};
use std::io::Read;
use std::path::Path;
use tokio_util::sync::CancellationToken;

const BUF: usize = 1024 * 1024;

#[derive(Debug, Clone, Default)]
pub struct FileHashes {
    pub blake3: String,
    pub md5: Option<String>,
}

/// 阻塞版本，调用方放在 `spawn_blocking` 里跑。
pub fn hash_file_blocking<F>(
    path: &Path,
    want_md5: bool,
    cancel: Option<&CancellationToken>,
    mut on_progress: F,
) -> Result<FileHashes>
where
    F: FnMut(u64),
{
    use md5::{Digest, Md5};

    let mut file = std::fs::File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut md5 = want_md5.then(Md5::new);
    let mut buf = vec![0u8; BUF];
    let mut total: u64 = 0;

    loop {
        if let Some(token) = cancel {
            if token.is_cancelled() {
                return Err(Error::Cancelled);
            }
        }
        let n = match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        };
        hasher.update(&buf[..n]);
        if let Some(m) = md5.as_mut() {
            m.update(&buf[..n]);
        }
        total += n as u64;
        on_progress(total);
    }

    Ok(FileHashes {
        blake3: hasher.finalize().to_hex().to_string(),
        md5: md5.map(|m| hex::encode(m.finalize())),
    })
}

pub async fn hash_file(
    path: &Path,
    want_md5: bool,
    cancel: Option<&CancellationToken>,
) -> Result<FileHashes> {
    let path = path.to_path_buf();
    let token = cancel.cloned();
    tokio::task::spawn_blocking(move || {
        hash_file_blocking(&path, want_md5, token.as_ref(), |_| {})
    })
    .await
    .map_err(|e| Error::Other(format!("哈希线程崩溃: {e}")))?
}

pub fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

pub fn md5_hex(bytes: &[u8]) -> String {
    use md5::{Digest, Md5};
    hex::encode(Md5::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn hashes_known_vectors() {
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(
            blake3_hex(b""),
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
    }

    #[test]
    fn file_hash_matches_memory_hash() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.bin");
        let data = vec![7u8; 3 * 1024 * 1024 + 17];
        std::fs::File::create(&path)
            .unwrap()
            .write_all(&data)
            .unwrap();
        let h = hash_file_blocking(&path, true, None, |_| {}).unwrap();
        assert_eq!(h.blake3, blake3_hex(&data));
        assert_eq!(h.md5.as_deref(), Some(md5_hex(&data).as_str()));
    }
}
