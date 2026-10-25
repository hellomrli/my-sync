//! OS-backed locks are released on process death. Never delete a live lock file.

use crate::{Error, Result};
use fs2::FileExt;
use std::fs::{File, OpenOptions};
use std::path::Path;

pub struct OperationLock(File);

impl OperationLock {
    pub fn acquire(directory: &Path, key: &str) -> Result<Self> {
        let file = Self::open(directory, key)?;
        file.try_lock_exclusive().map_err(|e| {
            Error::Other(format!(
                "Operation already running or lock unavailable: {e}"
            ))
        })?;
        Ok(Self(file))
    }

    /// Only for short synchronous read/modify/write operations; never across await.
    pub fn acquire_wait(directory: &Path, key: &str) -> Result<Self> {
        let file = Self::open(directory, key)?;
        FileExt::lock_exclusive(&file)?;
        Ok(Self(file))
    }

    fn open(directory: &Path, key: &str) -> Result<File> {
        std::fs::create_dir_all(directory)?;
        let name = crate::hash::blake3_hex(key.as_bytes());
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join(format!("{name}.lock")))?;
        Ok(file)
    }
}

impl Drop for OperationLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excludes_other_handles_and_releases() {
        let dir = tempfile::tempdir().unwrap();
        let first = OperationLock::acquire(dir.path(), "repository").unwrap();
        assert!(OperationLock::acquire(dir.path(), "repository").is_err());
        drop(first);
        assert!(OperationLock::acquire(dir.path(), "repository").is_ok());
    }
}
