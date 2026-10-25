use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    pub hash: String,
    pub size: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Tree {
    pub files: BTreeMap<String, Revision>,
    pub dirs: BTreeSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tombstone {
    pub at: DateTime<Utc>,
    pub previous: Option<Revision>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PathState {
    pub left: Option<Revision>,
    pub right: Option<Revision>,
    pub tombstone: Option<Tombstone>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Baseline {
    pub schema: u32,
    pub task_id: String,
    pub generation: String,
    pub states: BTreeMap<String, PathState>,
}

impl Baseline {
    pub fn empty(task_id: &str) -> Self {
        Self {
            schema: 1,
            task_id: task_id.into(),
            generation: ulid::Ulid::new().to_string(),
            states: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Left,
    Right,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Operation {
    pub id: String,
    pub side: Side,
    pub path: String,
    pub before: Option<Revision>,
    pub after: Option<Revision>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Journal {
    pub schema: u32,
    pub task_id: String,
    pub task_fingerprint: String,
    pub operations: Vec<Operation>,
    pub next: usize,
    pub dirs_left: BTreeSet<String>,
    pub dirs_right: BTreeSet<String>,
    pub baseline: Baseline,
    pub conflicts: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncReport {
    pub task_id: String,
    pub generation: String,
    pub copied: u64,
    pub deleted: u64,
    pub conflicts: Vec<String>,
    pub dry_run: bool,
    pub recovered: bool,
}
