use crate::{
    model::{Revision, Tree},
    path::portable,
    Error, Result,
};
use mysync_core::{local::LocalRoot, path, ContentHashes, FileSource, StorageProvider, UploadTask};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::BTreeSet,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use tempfile::NamedTempFile;
use tokio_util::sync::CancellationToken;

pub(crate) const META: &str = ".mysync-sync";
pub(crate) struct Quiet;
impl mysync_core::TransferObserver for Quiet {}

pub(crate) enum Storage {
    Local {
        root: PathBuf,
        cap: Arc<LocalRoot>,
    },
    Cloud {
        root: String,
        provider: Arc<dyn StorageProvider>,
    },
}

impl Storage {
    pub async fn check_root(&self) -> Result<()> {
        match self {
            Self::Local { root, .. } if !root.is_dir() => {
                Err(Error::Other("Local endpoint disappeared".into()))
            }
            Self::Cloud { root, provider } => {
                if provider
                    .stat(root)
                    .await?
                    .is_some_and(|entry| entry.is_dir())
                {
                    Ok(())
                } else {
                    Err(Error::Other(
                        "Cloud endpoint must be an existing directory".into(),
                    ))
                }
            }
            _ => Ok(()),
        }
    }
    pub fn local(root: PathBuf) -> Result<Self> {
        if !root.is_dir() {
            return Err(Error::Other("Local endpoint is unavailable".into()));
        }
        let cap = Arc::new(LocalRoot::open_existing(&root)?);
        Ok(Self::Local { root, cap })
    }

    pub async fn create_dir(&self, relative: &str) -> Result<()> {
        match self {
            Self::Local { cap, .. } => {
                cap.create_dir(relative)?;
            }
            Self::Cloud { root, provider } => {
                provider
                    .ensure_dir(&path::join_remote(root, relative)?)
                    .await?;
            }
        }
        Ok(())
    }

    pub async fn exists(&self, relative: &str) -> Result<bool> {
        Ok(match self {
            Self::Local { cap, .. } => cap.open_file(relative)?.is_some(),
            Self::Cloud { root, provider } => provider
                .stat(&path::join_remote(root, relative)?)
                .await?
                .is_some(),
        })
    }

    pub async fn read_json<T: DeserializeOwned>(
        &self,
        relative: &str,
        limit: u64,
        cancel: &CancellationToken,
    ) -> Result<Option<T>> {
        let size = match self {
            Self::Local { cap, .. } => cap
                .open_file(relative)?
                .map(|file| file.metadata())
                .transpose()?
                .map(|meta| meta.len()),
            Self::Cloud { root, provider } => provider
                .stat(&path::join_remote(root, relative)?)
                .await?
                .map(|entry| entry.size),
        };
        if size.is_none() {
            return Ok(None);
        }
        if size.is_some_and(|size| size > limit) {
            return Err(Error::Other("Metadata exceeds size limit".into()));
        }
        let temp = NamedTempFile::new()?;
        if !self.download(relative, temp.path(), cancel).await? {
            return Ok(None);
        }
        if temp.as_file().metadata()?.len() > limit {
            return Err(Error::Other("Metadata exceeds size limit".into()));
        }
        Ok(Some(serde_json::from_reader(temp.reopen()?)?))
    }

    pub async fn create_json<T: Serialize>(
        &self,
        relative: &str,
        value: &T,
        weak: bool,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let raw = serde_json::to_vec(value)?;
        match self {
            Self::Local { cap, .. } => {
                let mut temp = NamedTempFile::new()?;
                temp.write_all(&raw)?;
                temp.as_file().sync_all()?;
                Ok(cap.publish(relative, temp.path(), false)?)
            }
            Self::Cloud { root, provider } => {
                let remote = path::join_remote(root, relative)?;
                provider.ensure_dir(&path::parent_remote(&remote)).await?;
                match provider.create_exclusive(&remote, &raw).await {
                    Ok(created) => Ok(created),
                    Err(mysync_core::ProviderError::Unsupported(_)) if weak => {
                        if provider.stat(&remote).await?.is_some() {
                            return Ok(false);
                        }
                        let source = mysync_core::MemorySource(raw.clone().into());
                        let hashes = ContentHashes {
                            blake3: Some(mysync_core::hash::blake3_hex(&raw)),
                            md5: Some(mysync_core::hash::md5_hex(&raw)),
                            ..Default::default()
                        };
                        provider
                            .upload(UploadTask {
                                remote_path: &remote,
                                size: raw.len() as u64,
                                mtime: None,
                                hashes: &hashes,
                                source: &source,
                                resume: None,
                                observer: &Quiet,
                                cancel,
                            })
                            .await
                            .map_err(|e| e.into_error())?;
                        Ok(true)
                    }
                    Err(error) => Err(error.into()),
                }
            }
        }
    }

    pub async fn snapshot(&self, spool: &Path, cancel: &CancellationToken) -> Result<Tree> {
        let mut tree = Tree::default();
        let mut files = Vec::new();
        match self {
            Self::Local { cap, .. } => {
                let cap = cap.clone();
                let token = cancel.clone();
                let (found_files, dirs) = tokio::task::spawn_blocking(move || -> Result<_> {
                    let mut files = Vec::new();
                    let mut dirs = BTreeSet::new();
                    let mut pending = vec![String::new()];
                    while let Some(directory) = pending.pop() {
                        if token.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        for entry in cap.entries(&directory)? {
                            if directory.is_empty() && entry.name == META && entry.is_dir {
                                continue;
                            }
                            let rel = if directory.is_empty() {
                                entry.name
                            } else {
                                format!("{directory}/{}", entry.name)
                            };
                            portable(&rel)?;
                            if rel
                                .split('/')
                                .next()
                                .unwrap_or("")
                                .eq_ignore_ascii_case(META)
                            {
                                return Err(Error::Other(
                                    "Reserved metadata path is not a safe directory".into(),
                                ));
                            }
                            if entry.is_dir {
                                pending.push(rel.clone());
                                dirs.insert(rel);
                            } else {
                                files.push(rel);
                            }
                            if files.len() + dirs.len() > 100_000 {
                                return Err(Error::Other("Endpoint entry limit exceeded".into()));
                            }
                        }
                    }
                    Ok((files, dirs))
                })
                .await
                .map_err(|e| Error::Other(e.to_string()))??;
                files = found_files;
                tree.dirs = dirs;
            }
            Self::Cloud { root, provider } => {
                if !provider
                    .stat(root)
                    .await?
                    .is_some_and(|entry| entry.is_dir())
                {
                    return Err(Error::Other(
                        "Cloud endpoint is unavailable; select an existing directory".into(),
                    ));
                }
                let prefix = format!("{}/", root.trim_end_matches('/'));
                let mut pending = vec![root.clone()];
                let mut seen = BTreeSet::new();
                while let Some(dir) = pending.pop() {
                    if cancel.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    for entry in provider.list(&dir).await? {
                        if path::normalize_remote(&entry.path)? != entry.path
                            || path::parent_remote(&entry.path) != dir
                        {
                            return Err(Error::Other(
                                "Provider returned a non-child path; scan is incomplete".into(),
                            ));
                        }
                        let relative = entry
                            .path
                            .strip_prefix(&prefix)
                            .ok_or_else(|| Error::Other("Provider path escaped endpoint".into()))?;
                        if relative.eq_ignore_ascii_case(META) {
                            if relative != META || !entry.is_dir() {
                                return Err(Error::Other("Unsafe metadata path".into()));
                            }
                            continue;
                        }
                        portable(relative)?;
                        if !seen.insert(relative.to_string()) || seen.len() > 100_000 {
                            return Err(Error::Other(
                                "Duplicate or excessive provider entries".into(),
                            ));
                        }
                        if entry.is_dir() {
                            tree.dirs.insert(relative.into());
                            pending.push(entry.path);
                        } else {
                            files.push(relative.to_string());
                        }
                    }
                }
            }
        }
        for path in files {
            let revision = self
                .capture(&path, spool, cancel)
                .await?
                .ok_or_else(|| Error::Other(format!("File disappeared during scan: {path}")))?;
            tree.files.insert(path, revision);
        }
        Ok(tree)
    }

    pub async fn download(
        &self,
        relative: &str,
        dest: &Path,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        match self {
            Self::Local { cap, .. } => {
                let Some(mut input) = cap.open_file(relative)? else {
                    return Ok(false);
                };
                let dest = dest.to_owned();
                let cancel = cancel.clone();
                tokio::task::spawn_blocking(move || -> Result<bool> {
                    let before = input.metadata()?;
                    let mut output = std::fs::File::create(dest)?;
                    let mut buffer = vec![0; 1024 * 1024];
                    let mut size = 0;
                    loop {
                        if cancel.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        let n = input.read(&mut buffer)?;
                        if n == 0 {
                            break;
                        }
                        output.write_all(&buffer[..n])?;
                        size += n as u64;
                    }
                    let after = input.metadata()?;
                    let mut changed = before.len() != size
                        || before.len() != after.len()
                        || before.modified().ok() != after.modified().ok();
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        changed |= (before.ctime(), before.ctime_nsec())
                            != (after.ctime(), after.ctime_nsec());
                    }
                    if changed {
                        return Err(Error::Other("File changed during capture".into()));
                    }
                    output.sync_all()?;
                    Ok(true)
                })
                .await
                .map_err(|e| Error::Other(e.to_string()))?
            }
            Self::Cloud { root, provider } => {
                let remote = path::join_remote(root, relative)?;
                let Some(before) = provider.stat(&remote).await? else {
                    return Ok(false);
                };
                if before.is_dir() {
                    return Err(Error::Other("Expected file, found directory".into()));
                }
                provider.download(&remote, dest, &Quiet, cancel).await?;
                let after = provider
                    .stat(&remote)
                    .await?
                    .ok_or_else(|| Error::Other("Remote file disappeared".into()))?;
                if before.size != std::fs::metadata(dest)?.len()
                    || before.size != after.size
                    || before.modified != after.modified
                    || before.id != after.id
                {
                    return Err(Error::Other("Remote file changed during capture".into()));
                }
                Ok(true)
            }
        }
    }

    pub async fn capture(
        &self,
        relative: &str,
        spool: &Path,
        cancel: &CancellationToken,
    ) -> Result<Option<Revision>> {
        let temp = NamedTempFile::new_in(spool)?;
        if !self.download(relative, temp.path(), cancel).await? {
            return Ok(None);
        }
        let size = temp.as_file().metadata()?.len();
        let hash = mysync_core::hash::hash_file(temp.path(), false, Some(cancel))
            .await?
            .blake3;
        temp.as_file().sync_all()?;
        match temp.persist_noclobber(spool.join(&hash)) {
            Ok(_) => {}
            Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.error.into()),
        }
        #[cfg(unix)]
        std::fs::File::open(spool)?.sync_all()?;
        Ok(Some(Revision { hash, size }))
    }

    pub async fn archive(&self, relative: &str, archive: &str, weak: bool) -> Result<()> {
        match self {
            Self::Local { cap, .. } => cap.archive(relative, archive)?,
            Self::Cloud { root, provider } => {
                let from = path::join_remote(root, relative)?;
                let to = path::join_remote(root, archive)?;
                provider.ensure_dir(&path::parent_remote(&to)).await?;
                if provider.supports_atomic_publish() {
                    provider.rename_no_replace(&from, &to).await?;
                } else if weak && provider.capabilities().server_side_move {
                    if provider.stat(&to).await?.is_some() {
                        return Err(Error::Other("Archive already exists".into()));
                    }
                    provider.rename(&from, &to).await?;
                } else {
                    return Err(Error::Other("Backend cannot safely archive files".into()));
                }
            }
        }
        Ok(())
    }

    pub async fn publish(
        &self,
        relative: &str,
        revision: &Revision,
        temporary: &str,
        spool: &Path,
        weak: bool,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let source_path = spool.join(&revision.hash);
        let hashes = mysync_core::hash::hash_file(&source_path, true, Some(cancel)).await?;
        let source = FileSource::open(&source_path)?;
        if hashes.blake3 != revision.hash || source.size() != revision.size {
            return Err(Error::Other("Staged revision failed verification".into()));
        }
        match self {
            Self::Local { cap, .. } => {
                if !cap.publish(relative, &source_path, false)? {
                    return Err(Error::Other(
                        "Target appeared before publication; refusing overwrite".into(),
                    ));
                }
            }
            Self::Cloud { root, provider } => {
                if revision.size > provider.capabilities().max_file_size {
                    return Err(Error::Other("File exceeds destination limit".into()));
                }
                let remote = path::join_remote(root, relative)?;
                let temp = path::join_remote(root, temporary)?;
                provider.ensure_dir(&path::parent_remote(&temp)).await?;
                let hashes = ContentHashes {
                    blake3: Some(hashes.blake3),
                    md5: hashes.md5,
                    ..Default::default()
                };
                let outcome = provider
                    .upload(UploadTask {
                        remote_path: &temp,
                        size: revision.size,
                        mtime: None,
                        hashes: &hashes,
                        source: &source,
                        resume: None,
                        observer: &Quiet,
                        cancel,
                    })
                    .await
                    .map_err(|e| e.into_error())?;
                if outcome.entry.size != revision.size
                    || self.capture(temporary, spool, cancel).await?.as_ref() != Some(revision)
                {
                    return Err(Error::Other(
                        "Staged upload failed read-back verification".into(),
                    ));
                }
                provider.ensure_dir(&path::parent_remote(&remote)).await?;
                if provider.supports_atomic_publish() {
                    provider.rename_no_replace(&temp, &remote).await?;
                } else if weak {
                    if provider.stat(&remote).await?.is_some() {
                        return Err(Error::Other("Target appeared during publication".into()));
                    }
                    provider.rename(&temp, &remote).await?;
                } else {
                    return Err(Error::Other("Atomic publication is required".into()));
                }
            }
        }
        Ok(())
    }
}
