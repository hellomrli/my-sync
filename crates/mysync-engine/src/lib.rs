//! 备份引擎：扫描 → 差异计划 → 上传（含版本归档）→ 快照清单 → 清理。

pub mod engine;
pub mod manifest;
pub mod planner;
pub mod prune;
pub mod repository;
pub mod restore;
pub mod scanner;

#[cfg(test)]
mod tests;

use mysync_core::ProviderError;
use mysync_index::IndexError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("{0}")]
    Core(#[from] mysync_core::Error),
    #[error("{0}")]
    Index(#[from] IndexError),
    #[error("{0}")]
    Provider(#[from] ProviderError),
    #[error("任务不存在：{0}")]
    JobNotFound(String),
    #[error("网盘账户不存在：{0}")]
    AccountNotFound(String),
    #[error("IO 错误：{0}")]
    Io(#[from] std::io::Error),
    #[error("操作已取消")]
    Cancelled,
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, EngineError>;

pub use engine::{BackupEngine, ProviderFactory, RunOptions, RunReport};
pub use restore::{RestoreOptions, RestoreReport};
