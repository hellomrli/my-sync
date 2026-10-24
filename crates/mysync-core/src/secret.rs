//! 凭据存储。
//!
//! 默认实现落盘为 `secrets.json`（0600）。桌面端后续可换成系统钥匙串，
//! Android 端由 Kotlin 侧注入 Keystore 实现，trait 不变。

use crate::{Error, Result};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Secret(pub serde_json::Map<String, serde_json::Value>);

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
    state: RwLock<HashMap<String, Secret>>,
}

impl FileSecretStore {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let state = if path.exists() {
            let raw = std::fs::read_to_string(&path)?;
            if raw.trim().is_empty() {
                HashMap::new()
            } else {
                let file: SecretFile = serde_json::from_str(&raw)
                    .map_err(|e| Error::Config(format!("凭据文件损坏 {}: {e}", path.display())))?;
                file.accounts
            }
        } else {
            HashMap::new()
        };
        Ok(Self {
            path,
            state: RwLock::new(state),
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
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, raw)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
        }
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

impl SecretStore for FileSecretStore {
    fn get(&self, account_id: &str) -> Result<Option<Secret>> {
        Ok(self.state.read().get(account_id).cloned())
    }

    fn set(&self, account_id: &str, secret: &Secret) -> Result<()> {
        let mut guard = self.state.write();
        guard.insert(account_id.to_string(), secret.clone());
        self.flush(&guard)
    }

    fn delete(&self, account_id: &str) -> Result<()> {
        let mut guard = self.state.write();
        guard.remove(account_id);
        self.flush(&guard)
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
}

pub fn default_secret_path(data_dir: &Path) -> PathBuf {
    data_dir.join("secrets.json")
}
