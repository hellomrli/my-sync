use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// 应用数据目录布局。三端共用同一套语义，只是根目录不同。
#[derive(Debug, Clone)]
pub struct AppPaths {
    pub data_dir: PathBuf,
}

impl AppPaths {
    /// 优先级：显式指定 > MYSYNC_HOME > 系统数据目录 > ./data
    pub fn resolve(explicit: Option<PathBuf>) -> Result<Self> {
        let data_dir = if let Some(p) = explicit {
            p
        } else if let Ok(env) = std::env::var("MYSYNC_HOME") {
            PathBuf::from(env)
        } else if let Some(dir) = dirs::data_dir() {
            dir.join("mysync")
        } else {
            PathBuf::from("./data")
        };
        Ok(Self { data_dir })
    }

    pub fn db_path(&self) -> PathBuf {
        self.data_dir.join("mysync.db")
    }

    pub fn secrets_path(&self) -> PathBuf {
        self.data_dir.join("secrets.json")
    }

    pub fn config_path(&self) -> PathBuf {
        self.data_dir.join("config.json")
    }

    /// 本地缓存的历史清单（快照小，直接落盘，离线也能看历史）
    pub fn manifests_dir(&self) -> PathBuf {
        self.data_dir.join("manifests")
    }

    pub fn log_dir(&self) -> PathBuf {
        self.data_dir.join("logs")
    }

    pub fn ensure(&self) -> Result<()> {
        for dir in [
            self.data_dir.clone(),
            self.manifests_dir(),
            self.log_dir(),
        ] {
            std::fs::create_dir_all(&dir)?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&self.data_dir, std::fs::Permissions::from_mode(0o700));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub default_parallel: usize,
    pub log_level: String,
    /// 全局限速（KB/s），0 = 不限
    pub bandwidth_limit_kbps: u32,
    /// 是否允许后台守护进程（桌面端开机自启用）
    pub daemon_enabled: bool,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            default_parallel: 3,
            log_level: "info".into(),
            bandwidth_limit_kbps: 0,
            daemon_enabled: false,
        }
    }
}

impl AppConfig {
    pub fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = std::fs::read_to_string(path)?;
        if raw.trim().is_empty() {
            return Ok(Self::default());
        }
        serde_json::from_str(&raw)
            .map_err(|e| Error::Config(format!("配置文件损坏 {}: {e}", path.display())))
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, serde_json::to_string_pretty(self)?)?;
        Ok(())
    }
}
