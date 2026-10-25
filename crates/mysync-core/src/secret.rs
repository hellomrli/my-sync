//! 凭据存储。
//!
//! 默认实现落盘为 `secrets.json`（0600）。桌面端后续可换成系统钥匙串，
//! Android 端由 Kotlin 侧注入 Keystore 实现，trait 不变。

use crate::{Error, Result};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Secret(pub serde_json::Map<String, serde_json::Value>);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret([REDACTED])")
    }
}

impl Secret {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.as_str())
    }

    pub fn set(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.0
            .insert(key.into(), serde_json::Value::String(value.into()));
    }

    pub fn set_json(&mut self, key: impl Into<String>, value: serde_json::Value) {
        self.0.insert(key.into(), value);
    }

    pub fn remove(&mut self, key: &str) -> Option<serde_json::Value> {
        self.0.remove(key)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

pub trait SecretStore: Send + Sync {
    fn get(&self, account_id: &str) -> Result<Option<Secret>>;
    fn set(&self, account_id: &str, secret: &Secret) -> Result<()>;
    fn delete(&self, account_id: &str) -> Result<()>;
    fn patch(&self, account_id: &str, changes: &Secret) -> Result<()> {
        let mut secret = self.get(account_id)?.unwrap_or_default();
        secret.0.extend(changes.0.clone());
        self.set(account_id, &secret)
    }
}

#[derive(Serialize, Deserialize, Default)]
struct SecretFile {
    #[serde(default)]
    version: u32,
    #[serde(default)]
    accounts: HashMap<String, Secret>,
}

pub struct FileSecretStore {
    path: PathBuf,
}

impl FileSecretStore {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(parent)?;
        let path = parent.canonicalize()?.join(
            path.file_name()
                .ok_or_else(|| Error::Config("Invalid secret store path".into()))?,
        );
        Self::read(&path)?;
        Ok(Self { path })
    }

    fn read(path: &Path) -> Result<HashMap<String, Secret>> {
        Ok(if path.exists() {
            let raw = std::fs::read_to_string(path)?;
            if raw.trim().is_empty() {
                HashMap::new()
            } else {
                let file: SecretFile = serde_json::from_str(&raw)
                    .map_err(|e| Error::Config(format!("凭据文件损坏 {}: {e}", path.display())))?;
                file.accounts
            }
        } else {
            HashMap::new()
        })
    }

    fn flush(&self, map: &HashMap<String, Secret>) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = SecretFile {
            version: 1,
            accounts: map.clone(),
        };
        let raw = serde_json::to_string_pretty(&file)?;
        use std::io::Write;
        let parent = self.path.parent().unwrap_or(Path::new("."));
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        tmp.write_all(raw.as_bytes())?;
        tmp.as_file().sync_all()?;
        tmp.persist(&self.path).map_err(|e| e.error)?;
        #[cfg(unix)]
        std::fs::File::open(parent)?.sync_all()?;
        Ok(())
    }

    fn update(&self, edit: impl FnOnce(&mut HashMap<String, Secret>)) -> Result<()> {
        let parent = self.path.parent().unwrap_or(Path::new("."));
        let _lock = crate::lock::OperationLock::acquire_wait(
            &parent.join("secret-locks"),
            &self.path.to_string_lossy(),
        )?;
        let mut state = Self::read(&self.path)?;
        edit(&mut state);
        self.flush(&state)
    }
}

impl SecretStore for FileSecretStore {
    fn get(&self, account_id: &str) -> Result<Option<Secret>> {
        Ok(Self::read(&self.path)?.get(account_id).cloned())
    }

    fn set(&self, account_id: &str, secret: &Secret) -> Result<()> {
        self.update(|state| {
            state.insert(account_id.to_string(), secret.clone());
        })
    }

    fn delete(&self, account_id: &str) -> Result<()> {
        self.update(|state| {
            state.remove(account_id);
        })
    }

    fn patch(&self, account_id: &str, changes: &Secret) -> Result<()> {
        self.update(|state| {
            state
                .entry(account_id.into())
                .or_default()
                .0
                .extend(changes.0.clone());
        })
    }
}

/// 供测试与「不落盘」场景使用。
#[derive(Default)]
pub struct MemorySecretStore {
    state: RwLock<HashMap<String, Secret>>,
}

impl SecretStore for MemorySecretStore {
    fn get(&self, account_id: &str) -> Result<Option<Secret>> {
        Ok(self.state.read().get(account_id).cloned())
    }
    fn set(&self, account_id: &str, secret: &Secret) -> Result<()> {
        self.state.write().insert(account_id.into(), secret.clone());
        Ok(())
    }
    fn delete(&self, account_id: &str) -> Result<()> {
        self.state.write().remove(account_id);
        Ok(())
    }
    fn patch(&self, account_id: &str, changes: &Secret) -> Result<()> {
        self.state
            .write()
            .entry(account_id.into())
            .or_default()
            .0
            .extend(changes.0.clone());
        Ok(())
    }
}

pub fn default_secret_path(data_dir: &Path) -> PathBuf {
    data_dir.join("secrets.json")
}
