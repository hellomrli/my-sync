use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskAdvertisement {
    pub id: String,
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Device {
    pub id: String,
    pub name: String,
    pub token_hash: String,
    pub revoked: bool,
    pub last_seen: Option<DateTime<Utc>>,
    pub tasks: Vec<TaskAdvertisement>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Run,
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandStatus {
    Queued,
    Delivered,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Rejected,
}

impl CommandStatus {
    pub fn terminal(self) -> bool {
        !matches!(self, Self::Queued | Self::Delivered | Self::Running)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CreateCommand {
    pub id: String,
    pub task_id: String,
    pub action: Action,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Command {
    pub device_id: String,
    pub request: CreateCommand,
    pub issued_at: DateTime<Utc>,
    pub status: CommandStatus,
    pub result: Option<CommandResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CommandResult {
    pub id: String,
    pub status: CommandStatus,
    /// Protocol codes only: never send local paths, provider errors or secrets.
    pub code: String,
    pub changed_files: u64,
    pub conflicts: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PollRequest {
    pub version: u32,
    pub tasks: Vec<TaskAdvertisement>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PollResponse {
    pub version: u32,
    pub commands: Vec<Command>,
}
