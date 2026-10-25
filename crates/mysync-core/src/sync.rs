//! Endpoint-pair sync is distinct from one-way, versioned backup jobs.

use crate::Schedule;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Device {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Dataset {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EndpointLocation {
    Local { root: PathBuf },
    Cloud { account_id: String, root: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Endpoint {
    pub id: String,
    pub device_id: String,
    pub location: EndpointLocation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Replica {
    pub id: String,
    pub dataset_id: String,
    pub endpoint: Endpoint,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Copy,
    Mirror,
    Bidirectional,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncTask {
    pub id: String,
    pub name: String,
    pub dataset: Dataset,
    pub owner_device: String,
    pub left: Replica,
    pub right: Replica,
    pub mode: SyncMode,
    pub schedule: Schedule,
    pub enabled: bool,
    /// Explicit opt-in for backends without atomic locks/publication. Such roots
    /// must not be concurrently modified by other devices or cloud clients.
    #[serde(default)]
    pub exclusive_access: bool,
    pub created_at: DateTime<Utc>,
}
