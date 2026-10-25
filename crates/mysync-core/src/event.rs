use crate::model::{ProviderKind, RunStats};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Connect,
    Scan,
    Plan,
    Transfer,
    Manifest,
    Prune,
}

impl Phase {
    pub fn label(self) -> &'static str {
        match self {
            Phase::Connect => "连接网盘",
            Phase::Scan => "扫描本地",
            Phase::Plan => "比对差异",
            Phase::Transfer => "上传",
            Phase::Manifest => "写入快照",
            Phase::Prune => "清理旧版本",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileStatus {
    Uploaded,
    Restored,
    Skipped,
    Retired,
    Deleted,
    Failed,
    Rapid,
}

/// 引擎向外广播的事件。桌面端转成 Tauri event，Android 端转成回调/通知。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    JobStarted {
        job_id: String,
        job_name: String,
        snapshot_id: String,
        provider: ProviderKind,
    },
    Phase {
        job_id: String,
        phase: Phase,
    },
    ScanProgress {
        job_id: String,
        files: u64,
        bytes: u64,
    },
    PlanReady {
        job_id: String,
        uploads: u64,
        updates: u64,
        deletes: u64,
        skips: u64,
        bytes: u64,
    },
    FileStarted {
        job_id: String,
        path: String,
        size: u64,
        index: u64,
        total: u64,
    },
    FileProgress {
        job_id: String,
        path: String,
        sent: u64,
        total: u64,
    },
    FileFinished {
        job_id: String,
        path: String,
        status: FileStatus,
    },
    FileFailed {
        job_id: String,
        path: String,
        error: String,
    },
    SnapshotSaved {
        job_id: String,
        snapshot_id: String,
        remote: String,
    },
    Pruned {
        job_id: String,
        snapshots: u64,
        versions: u64,
    },
    JobFinished {
        job_id: String,
        stats: RunStats,
    },
    JobFailed {
        job_id: String,
        error: String,
    },
    Log {
        job_id: String,
        level: String,
        message: String,
    },
}

pub trait EventSink: Send + Sync {
    fn emit(&self, event: Event);
}

pub struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: Event) {}
}

/// 多路分发：桌面端同时写日志 + 推 UI 时用。
pub struct FanoutSink(pub Vec<std::sync::Arc<dyn EventSink>>);

impl EventSink for FanoutSink {
    fn emit(&self, event: Event) {
        for sink in &self.0 {
            sink.emit(event.clone());
        }
    }
}

/// 把事件塞进 channel，由 UI 层异步消费。
pub struct ChannelSink(pub tokio::sync::mpsc::UnboundedSender<Event>);

impl EventSink for ChannelSink {
    fn emit(&self, event: Event) {
        let _ = self.0.send(event);
    }
}
