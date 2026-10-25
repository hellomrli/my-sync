//! mysync-core —— 领域模型、网盘适配器契约、路径/哈希/密钥等基础设施。
//!
//! 这一层不依赖任何具体网盘，也不依赖数据库；引擎与各端外壳都只对着这里的 trait 编程。

pub mod auth;
pub mod config;
pub mod error;
pub mod event;
pub mod hash;
pub mod local;
pub mod lock;
pub mod model;
pub mod path;
pub mod provider;
pub mod secret;
pub mod source;
pub mod sync;
pub mod util;

pub use error::{Error, PResult, ProviderError, Result};
pub use event::{Event, EventSink, FileStatus, Phase};
pub use model::{
    AuthKind, BackupPolicy, DeleteMode, FilterRules, Job, Manifest, ManifestEntry, Maturity,
    ProviderAccount, ProviderKind, RepositoryBinding, RunStats, Schedule, Snapshot, SnapshotStatus,
    Trigger,
};
pub use provider::{
    Capabilities, ContentHashes, EntryKind, Quota, RemoteEntry, ResumeState, StorageProvider,
    TransferObserver, UploadFailure, UploadOutcome, UploadTask,
};
pub use secret::{Secret, SecretStore};
pub use source::{ByteSource, ByteStream, FileSource, MemorySource, StagedFile};
