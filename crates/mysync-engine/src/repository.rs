//! Portable repository identity, exclusive writer claims and read-only imports.

use crate::{BackupEngine, EngineError, Result};
use chrono::Utc;
use mysync_core::{
    path, ContentHashes, Job, Manifest, MemorySource, RepositoryBinding, Snapshot, SnapshotStatus,
    StorageProvider, UploadTask,
};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepositoryDescriptor {
    pub schema: u32,
    pub binding: RepositoryBinding,
    /// No local path, credentials, or local account identity is exported.
    pub template: Job,
}

pub fn descriptor_path(root: &str) -> String {
    format!("{}/.mysync/repository.json", root.trim_end_matches('/'))
}

pub async fn read_json<T: serde::de::DeserializeOwned>(
    provider: &dyn StorageProvider,
    remote: &str,
    limit: u64,
    cancel: &CancellationToken,
) -> Result<T> {
    let entry = provider
        .stat(remote)
        .await?
        .ok_or_else(|| EngineError::Other(format!("Missing metadata: {remote}")))?;
    if entry.is_dir() || entry.size > limit {
        return Err(EngineError::Other(
            "Metadata size/type limit exceeded".into(),
        ));
    }
    let temp = tempfile::NamedTempFile::new()?;
    provider
        .download(remote, temp.path(), &crate::manifest::QuietObserver, cancel)
        .await?;
    let file = std::fs::File::open(temp.path())?;
    use std::io::Read;
    let mut raw = Vec::new();
    file.take(limit + 1).read_to_end(&mut raw)?;
    if raw.len() as u64 > limit {
        return Err(EngineError::Other("Metadata size limit exceeded".into()));
    }
    serde_json::from_slice(&raw).map_err(|e| EngineError::Other(format!("Invalid metadata: {e}")))
}

pub async fn write_json<T: Serialize>(
    provider: &dyn StorageProvider,
    remote: &str,
    value: &T,
    cancel: &CancellationToken,
) -> Result<()> {
    let raw = serde_json::to_vec(value).map_err(|e| EngineError::Other(e.to_string()))?;
    let hashes = ContentHashes {
        blake3: Some(mysync_core::hash::blake3_hex(&raw)),
        md5: Some(mysync_core::hash::md5_hex(&raw)),
        ..Default::default()
    };
    let source = MemorySource(raw.into());
    provider.ensure_dir(&path::parent_remote(remote)).await?;
    provider
        .upload(UploadTask {
            remote_path: remote,
            size: source.0.len() as u64,
            mtime: Some(Utc::now()),
            hashes: &hashes,
            source: &source,
            resume: None,
            observer: &crate::manifest::QuietObserver,
            cancel,
        })
        .await
        .map_err(|e| EngineError::Provider(e.into_error()))?;
    Ok(())
}

pub async fn ensure_owned(
    engine: &BackupEngine,
    job: &Job,
    provider: &dyn StorageProvider,
    cancel: &CancellationToken,
) -> Result<()> {
    let device = engine.db.device_id()?;
    let binding = job.repository.clone().unwrap_or_else(|| RepositoryBinding {
        id: mysync_core::hash::blake3_hex(format!("{device}:{}", job.id).as_bytes()),
        owner_device: device.clone(),
        read_only: false,
        isolated: false,
    });
    if binding.read_only || binding.owner_device != device {
        return Err(EngineError::Other(
            "Repository is read-only or owned by another device".into(),
        ));
    }
    if binding.isolated
        && (ulid::Ulid::from_string(&binding.id).is_err()
            || path::name_remote(&job.remote_root) != format!("mysync-{}", binding.id))
    {
        return Err(EngineError::Other(
            "Isolated repository must use its allocated unique directory".into(),
        ));
    }
    let remote = descriptor_path(&job.remote_root);
    if provider.stat(&remote).await?.is_none() {
        if job.repository.is_some()
            && (engine.db.count_entries(&job.id)? > 0
                || engine.db.latest_ok_snapshot(&job.id)?.is_some())
        {
            return Err(EngineError::Other("Known repository identity disappeared; refusing to initialize a replaced remote root".into()));
        }
        if !binding.isolated && engine.db.count_entries(&job.id)? == 0 {
            let has_data = match provider.list(&job.current_prefix()).await {
                Ok(entries) => !entries.is_empty(),
                Err(mysync_core::ProviderError::NotFound(_)) => false,
                Err(e) => return Err(e.into()),
            };
            if has_data {
                return Err(EngineError::Other(
                    "Existing data has no local baseline; import this repository read-only".into(),
                ));
            }
        }
        let mut template = job.clone();
        template.local_root = PathBuf::new();
        template.provider_id.clear();
        template.enabled = false;
        template.repository = Some(binding.clone());
        let descriptor = RepositoryDescriptor {
            schema: 1,
            binding: binding.clone(),
            template,
        };
        let raw = serde_json::to_vec(&descriptor).map_err(|e| EngineError::Other(e.to_string()))?;
        provider.ensure_dir(&job.meta_prefix()).await?;
        match provider.create_exclusive(&remote, &raw).await {
            Ok(_) => {}
            // A unique, locally allocated writer namespace does not need CAS.
            // Legacy shared paths must never emulate CAS with a check then put.
            Err(mysync_core::ProviderError::Unsupported(_)) if binding.isolated => {
                write_json(provider, &remote, &descriptor, cancel).await?;
            }
            Err(e) => return Err(e.into()),
        }
    }
    let actual: RepositoryDescriptor = read_json(provider, &remote, 1024 * 1024, cancel).await?;
    if actual.schema != 1
        || actual.binding.id != binding.id
        || actual.binding.owner_device != device
        || actual.template.id != job.id
        || actual.template.remote_root != job.remote_root
    {
        return Err(EngineError::Other(
            "Repository writer conflict; use a different namespace or import read-only".into(),
        ));
    }
    if job.repository.is_none() {
        let mut adopted = job.clone();
        adopted.repository = Some(binding);
        engine.db.upsert_job(&adopted)?;
    }
    Ok(())
}

pub async fn discover(
    provider: &dyn StorageProvider,
    root: &str,
    cancel: &CancellationToken,
) -> Result<Vec<RepositoryDescriptor>> {
    let root = path::normalize_remote(root)?;
    let mut candidates = vec![root.clone()];
    for child in provider.list(&root).await? {
        if child.is_dir() {
            candidates.push(child.path);
        }
        if candidates.len() > 10_000 {
            return Err(EngineError::Other("Too many repository candidates".into()));
        }
    }
    let mut out = Vec::new();
    for candidate in candidates {
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let path = descriptor_path(&candidate);
        if provider.stat(&path).await?.is_some()
            || provider
                .stat(&format!(
                    "{}/.mysync/snapshots",
                    candidate.trim_end_matches('/')
                ))
                .await?
                .is_some()
        {
            let descriptor = read_descriptor(provider, &candidate, cancel).await?;
            if descriptor.schema != 1 || descriptor.template.remote_root != candidate {
                return Err(EngineError::Other(
                    "Repository descriptor does not match its location".into(),
                ));
            }
            out.push(descriptor);
        }
    }
    Ok(out)
}

pub async fn import(
    engine: &BackupEngine,
    account_id: &str,
    root: &str,
    local_root: PathBuf,
    cancel: &CancellationToken,
) -> Result<Job> {
    let root = path::normalize_remote(root)?;
    let account = engine
        .db
        .get_account(account_id)?
        .ok_or_else(|| EngineError::AccountNotFound(account_id.into()))?;
    let _operation = engine.operation_lock(&account)?;
    let provider = (engine.factory)(&account)?;
    let descriptor = read_descriptor(provider.as_ref(), &root, cancel).await?;
    if descriptor.schema != 1 || descriptor.template.remote_root != root {
        return Err(EngineError::Other(
            "Repository descriptor does not match requested root".into(),
        ));
    }
    let mut job = descriptor.template;
    if engine.db.get_job(&job.id)?.is_some() {
        return Err(EngineError::Other("Job already exists locally".into()));
    }
    job.provider_id = account_id.into();
    job.local_root = local_root;
    job.enabled = false;
    let mut binding = descriptor.binding;
    binding.read_only = true;
    job.repository = Some(binding);
    let mut snapshots = Vec::new();
    let catalog = provider.list(&job.snapshots_prefix()).await?;
    if catalog.len() > 100_000 {
        return Err(EngineError::Other("Repository catalog is too large".into()));
    }
    for entry in catalog {
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        if entry.is_dir() || !entry.path.ends_with(".json") {
            continue;
        }
        let manifest: Manifest =
            read_json(provider.as_ref(), &entry.path, 64 * 1024 * 1024, cancel).await?;
        validate_manifest(&job, &manifest)?;
        if entry.path != format!("{}/{}.json", job.snapshots_prefix(), manifest.snapshot_id) {
            return Err(EngineError::Other(
                "Snapshot filename/identity mismatch".into(),
            ));
        }
        let json =
            serde_json::to_string(&manifest).map_err(|e| EngineError::Other(e.to_string()))?;
        let snap = Snapshot {
            id: manifest.snapshot_id,
            job_id: job.id.clone(),
            created_at: manifest.created_at,
            status: if manifest.stats.failed_files == 0 {
                SnapshotStatus::Ok
            } else {
                SnapshotStatus::Failed
            },
            trigger: manifest.trigger,
            stats: manifest.stats,
            manifest_remote: entry.path,
            error: None,
        };
        snapshots.push((snap, json));
    }
    engine.db.import_repository(&job, &snapshots)?;
    Ok(job)
}

async fn read_descriptor(
    provider: &dyn StorageProvider,
    root: &str,
    cancel: &CancellationToken,
) -> Result<RepositoryDescriptor> {
    let path = descriptor_path(root);
    if provider.stat(&path).await?.is_some() {
        return read_json(provider, &path, 1024 * 1024, cancel).await;
    }
    // Pre-identity repositories are importable for restore, never auto-adopted as
    // a writable repository on a new device.
    let catalog = provider.list(&format!("{root}/.mysync/snapshots")).await?;
    let entry = catalog
        .iter()
        .filter(|e| !e.is_dir() && e.path.ends_with(".json"))
        .max_by_key(|e| &e.path)
        .ok_or_else(|| {
            EngineError::Other("No portable descriptor or legacy manifests found".into())
        })?;
    let manifest: Manifest = read_json(provider, &entry.path, 64 * 1024 * 1024, cancel).await?;
    let binding = RepositoryBinding {
        id: format!("legacy-{}", mysync_core::hash::blake3_hex(root.as_bytes())),
        owner_device: String::new(),
        read_only: true,
        isolated: false,
    };
    let job = Job {
        id: manifest.job_id.clone(),
        name: manifest.job_name.clone(),
        provider_id: String::new(),
        local_root: PathBuf::new(),
        remote_root: root.into(),
        repository: Some(binding.clone()),
        filter: Default::default(),
        schedule: Default::default(),
        policy: Default::default(),
        enabled: false,
        created_at: manifest.created_at,
        updated_at: Utc::now(),
    };
    validate_manifest(&job, &manifest)?;
    Ok(RepositoryDescriptor {
        schema: 1,
        binding,
        template: job,
    })
}

pub fn validate_manifest(job: &Job, manifest: &Manifest) -> Result<()> {
    if manifest.schema != Manifest::SCHEMA
        || manifest.job_id != job.id
        || manifest.root != job.remote_root
        || ulid::Ulid::from_string(&manifest.snapshot_id).is_err()
    {
        return Err(EngineError::Other(
            "Invalid manifest schema or identity".into(),
        ));
    }
    let mut paths = std::collections::HashSet::new();
    for entry in &manifest.entries {
        path::portable_relative(&entry.path)?;
        let relative = path::safe_relative(&entry.path)?;
        if relative != entry.path
            || !paths.insert(relative.to_lowercase())
            || entry.kind != mysync_core::EntryKind::File
            || entry.remote != format!("{}/{}", job.current_prefix(), relative)
            || entry.blake3.len() != 64
            || !entry.blake3.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(EngineError::Other(
                "Invalid or duplicate manifest entry".into(),
            ));
        }
    }
    for directory in &manifest.dirs {
        path::portable_relative(directory)?;
        if !paths.insert(directory.to_lowercase()) {
            return Err(EngineError::Other(
                "Manifest file/directory name collision".into(),
            ));
        }
    }
    Ok(())
}
