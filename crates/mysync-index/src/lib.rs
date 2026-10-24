//! 本地索引：任务、账户、文件状态、快照清单、断点续传会话。
//!
//! - 单连接 + Mutex、WAL；每传完一个文件立即落库，进程被杀后重跑只补未完成的部分；
//! - 清单同时存本地（离线可看历史）与网盘（换机可恢复）。

use chrono::{DateTime, Utc};
use mysync_core::{
    AuthKind, BackupPolicy, FilterRules, Job, ProviderAccount, ProviderKind, RunStats, Schedule,
    Snapshot, SnapshotStatus, Trigger,
};
use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum IndexError {
    #[error("数据库错误：{0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("JSON 错误：{0}")]
    Json(#[from] serde_json::Error),
    #[error("未找到：{0}")]
    NotFound(String),
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, IndexError>;

fn ts(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339()
}

fn parse_ts(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

pub fn mtime_to_ns(t: Option<std::time::SystemTime>) -> i64 {
    t.and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

pub fn ns_to_system_time(ns: i64) -> Option<std::time::SystemTime> {
    if ns <= 0 {
        None
    } else {
        Some(std::time::UNIX_EPOCH + std::time::Duration::from_nanos(ns as u64))
    }
}

/// 索引里的一行 = 「上次成功备份到网盘的样子」。
#[derive(Debug, Clone)]
pub struct EntryRow {
    pub path: String,
    pub size: u64,
    pub mtime_ns: i64,
    pub blake3: String,
    pub md5: Option<String>,
    pub remote: String,
    pub snapshot_id: String,
}

impl EntryRow {
    pub fn new(
        path: &str,
        size: u64,
        mtime: Option<std::time::SystemTime>,
        remote: &str,
        snapshot_id: &str,
        blake3: &str,
        md5: Option<&str>,
    ) -> Self {
        Self {
            path: path.to_string(),
            size,
            mtime_ns: mtime_to_ns(mtime),
            blake3: blake3.to_string(),
            md5: md5.map(str::to_string),
            remote: remote.to_string(),
            snapshot_id: snapshot_id.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadSession {
    pub job_id: String,
    pub path: String,
    pub size: u64,
    pub mtime_ns: i64,
    pub remote_path: String,
    pub upload_id: Option<String>,
    pub offset: u64,
    pub data: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

pub struct Db {
    conn: Mutex<Connection>,
}

impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| IndexError::Other(format!("创建数据目录失败: {e}")))?;
        }
        Self::init(Connection::open(path)?)
    }

    pub fn open_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        let db = Self {
            conn: Mutex::new(conn),
        };
        db.migrate()?;
        Ok(db)
    }

    fn migrate(&self) -> Result<()> {
        let conn = self.conn.lock();
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version >= 1 {
            return Ok(());
        }
        conn.execute_batch(
            r#"
            BEGIN;
            CREATE TABLE IF NOT EXISTS accounts (
                id TEXT PRIMARY KEY, kind TEXT NOT NULL, label TEXT NOT NULL,
                endpoint TEXT, extra TEXT NOT NULL DEFAULT 'null', auth TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, provider_id TEXT NOT NULL,
                local_root TEXT NOT NULL, remote_root TEXT NOT NULL, filter TEXT NOT NULL,
                schedule TEXT NOT NULL, policy TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS entries (
                job_id TEXT NOT NULL, path TEXT NOT NULL, size INTEGER NOT NULL,
                mtime_ns INTEGER NOT NULL, blake3 TEXT NOT NULL, md5 TEXT,
                remote TEXT NOT NULL, snapshot_id TEXT NOT NULL,
                PRIMARY KEY (job_id, path)
            );
            CREATE TABLE IF NOT EXISTS snapshots (
                id TEXT PRIMARY KEY, job_id TEXT NOT NULL, created_at TEXT NOT NULL,
                status TEXT NOT NULL, trigger TEXT NOT NULL, stats TEXT NOT NULL,
                manifest_remote TEXT NOT NULL DEFAULT '', manifest_json TEXT, error TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_snapshots_job ON snapshots(job_id, created_at DESC);
            CREATE TABLE IF NOT EXISTS upload_sessions (
                job_id TEXT NOT NULL, path TEXT NOT NULL, size INTEGER NOT NULL,
                mtime_ns INTEGER NOT NULL, remote_path TEXT NOT NULL, upload_id TEXT,
                offset INTEGER NOT NULL, data TEXT NOT NULL DEFAULT 'null',
                created_at TEXT NOT NULL, PRIMARY KEY (job_id, path)
            );
            PRAGMA user_version = 1;
            COMMIT;
            "#,
        )?;
        Ok(())
    }

    // ---------- accounts ----------
    pub fn upsert_account(&self, acc: &ProviderAccount) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO accounts(id, kind, label, endpoint, extra, auth, enabled, created_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(id) DO UPDATE SET label=excluded.label, endpoint=excluded.endpoint,
                extra=excluded.extra, auth=excluded.auth, enabled=excluded.enabled",
            params![
                acc.id,
                acc.kind.as_str(),
                acc.label,
                acc.endpoint,
                acc.extra.to_string(),
                serde_json::to_string(&acc.auth)?,
                acc.enabled as i32,
                ts(acc.created_at),
            ],
        )?;
        Ok(())
    }

    pub fn get_account(&self, id: &str) -> Result<Option<ProviderAccount>> {
        let conn = self.conn.lock();
        Ok(conn
            .query_row(
                "SELECT id, kind, label, endpoint, extra, auth, enabled, created_at FROM accounts WHERE id=?1",
                params![id],
                map_account,
            )
            .optional()?)
    }

    pub fn list_accounts(&self) -> Result<Vec<ProviderAccount>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT id, kind, label, endpoint, extra, auth, enabled, created_at FROM accounts ORDER BY created_at",
        )?;
        let rows = stmt.query_map([], map_account)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    pub fn delete_account(&self, id: &str) -> Result<()> {
        self.conn
            .lock()
            .execute("DELETE FROM accounts WHERE id=?1", params![id])?;
        Ok(())
    }

    // ---------- jobs ----------
    pub fn upsert_job(&self, job: &Job) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO jobs(id, name, provider_id, local_root, remote_root, filter, schedule, policy, enabled, created_at, updated_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
             ON CONFLICT(id) DO UPDATE SET name=excluded.name, provider_id=excluded.provider_id,
                local_root=excluded.local_root, remote_root=excluded.remote_root,
                filter=excluded.filter, schedule=excluded.schedule, policy=excluded.policy,
                enabled=excluded.enabled, updated_at=excluded.updated_at",
            params![
                job.id, job.name, job.provider_id, job.local_root.to_string_lossy(), job.remote_root,
                serde_json::to_string(&job.filter)?, serde_json::to_string(&job.schedule)?,
                serde_json::to_string(&job.policy)?, job.enabled as i32,
                ts(job.created_at), ts(job.updated_at),
            ],
        )?;
        Ok(())
    }

    pub fn get_job(&self, id: &str) -> Result<Option<Job>> {
        let conn = self.conn.lock();
        Ok(conn
            .query_row(
                "SELECT id, name, provider_id, local_root, remote_root, filter, schedule, policy, enabled, created_at, updated_at FROM jobs WHERE id=?1",
                params![id],
                map_job,
            )
            .optional()?)
    }

    pub fn list_jobs(&self) -> Result<Vec<Job>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT id, name, provider_id, local_root, remote_root, filter, schedule, policy, enabled, created_at, updated_at FROM jobs ORDER BY created_at",
        )?;
        let rows = stmt.query_map([], map_job)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn delete_job(&self, id: &str) -> Result<()> {
        let conn = self.conn.lock();
        for sql in [
            "DELETE FROM jobs WHERE id=?1",
            "DELETE FROM entries WHERE job_id=?1",
            "DELETE FROM snapshots WHERE job_id=?1",
            "DELETE FROM upload_sessions WHERE job_id=?1",
        ] {
            conn.execute(sql, params![id])?;
        }
        Ok(())
    }

    // ---------- entries ----------
    pub fn load_entries(&self, job_id: &str) -> Result<HashMap<String, EntryRow>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT path, size, mtime_ns, blake3, md5, remote, snapshot_id FROM entries WHERE job_id=?1",
        )?;
        let rows = stmt.query_map(params![job_id], |row| {
            Ok(EntryRow {
                path: row.get(0)?,
                size: row.get::<_, i64>(1)? as u64,
                mtime_ns: row.get(2)?,
                blake3: row.get(3)?,
                md5: row.get(4)?,
                remote: row.get(5)?,
                snapshot_id: row.get(6)?,
            })
        })?;
        let mut map = HashMap::new();
        for r in rows {
            let row = r?;
            map.insert(row.path.clone(), row);
        }
        Ok(map)
    }

    pub fn upsert_entry(&self, job_id: &str, row: &EntryRow) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO entries(job_id, path, size, mtime_ns, blake3, md5, remote, snapshot_id)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(job_id, path) DO UPDATE SET size=excluded.size, mtime_ns=excluded.mtime_ns,
                blake3=excluded.blake3, md5=excluded.md5, remote=excluded.remote,
                snapshot_id=excluded.snapshot_id",
            params![
                job_id, row.path, row.size as i64, row.mtime_ns, row.blake3,
                row.md5, row.remote, row.snapshot_id
            ],
        )?;
        Ok(())
    }

    pub fn touch_entry_mtime(&self, job_id: &str, path: &str, mtime_ns: i64) -> Result<()> {
        self.conn.lock().execute(
            "UPDATE entries SET mtime_ns=?3 WHERE job_id=?1 AND path=?2",
            params![job_id, path, mtime_ns],
        )?;
        Ok(())
    }

    pub fn delete_entry(&self, job_id: &str, path: &str) -> Result<()> {
        self.conn.lock().execute(
            "DELETE FROM entries WHERE job_id=?1 AND path=?2",
            params![job_id, path],
        )?;
        Ok(())
    }

    pub fn count_entries(&self, job_id: &str) -> Result<u64> {
        let n: i64 = self.conn.lock().query_row(
            "SELECT COUNT(*) FROM entries WHERE job_id=?1",
            params![job_id],
            |r| r.get(0),
        )?;
        Ok(n as u64)
    }

    // ---------- snapshots ----------
    pub fn insert_snapshot(&self, snap: &Snapshot) -> Result<()> {
        self.conn.lock().execute(
            "INSERT INTO snapshots(id, job_id, created_at, status, trigger, stats, manifest_remote, manifest_json, error)
             VALUES(?1,?2,?3,?4,?5,?6,?7,NULL,NULL)",
            params![
                snap.id, snap.job_id, ts(snap.created_at), snap.status.as_str(),
                snap.trigger.as_str(), serde_json::to_string(&snap.stats)?, snap.manifest_remote,
            ],
        )?;
        Ok(())
    }

    pub fn finish_snapshot(
        &self,
        id: &str,
        status: SnapshotStatus,
        stats: &RunStats,
        error: Option<&str>,
    ) -> Result<()> {
        self.conn.lock().execute(
            "UPDATE snapshots SET status=?2, stats=?3, error=?4 WHERE id=?1",
            params![id, status.as_str(), serde_json::to_string(stats)?, error],
        )?;
        Ok(())
    }

    pub fn save_manifest(&self, id: &str, manifest_json: &str, manifest_remote: &str) -> Result<()> {
        self.conn.lock().execute(
            "UPDATE snapshots SET manifest_json=?2, manifest_remote=?3 WHERE id=?1",
            params![id, manifest_json, manifest_remote],
        )?;
        Ok(())
    }

    pub fn get_snapshot(&self, id: &str) -> Result<Option<(Snapshot, Option<String>)>> {
        let conn = self.conn.lock();
        Ok(conn
            .query_row(
                "SELECT id, job_id, created_at, status, trigger, stats, manifest_remote, error, manifest_json
                 FROM snapshots WHERE id=?1",
                params![id],
                map_snapshot,
            )
            .optional()?)
    }

    pub fn list_snapshots(&self, job_id: &str, limit: u32) -> Result<Vec<Snapshot>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT id, job_id, created_at, status, trigger, stats, manifest_remote, error, manifest_json
             FROM snapshots WHERE job_id=?1 ORDER BY created_at DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![job_id, limit as i64], |row| {
            map_snapshot(row).map(|(s, _)| s)
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn latest_ok_snapshot(&self, job_id: &str) -> Result<Option<(Snapshot, Option<String>)>> {
        let conn = self.conn.lock();
        Ok(conn
            .query_row(
                "SELECT id, job_id, created_at, status, trigger, stats, manifest_remote, error, manifest_json
                 FROM snapshots WHERE job_id=?1 AND status='ok' ORDER BY created_at DESC LIMIT 1",
                params![job_id],
                map_snapshot,
            )
            .optional()?)
    }

    pub fn mark_stale_running(&self, job_id: &str) -> Result<u64> {
        let n = self.conn.lock().execute(
            "UPDATE snapshots SET status='failed', error=COALESCE(error,'上次运行被中断')
             WHERE job_id=?1 AND status='running'",
            params![job_id],
        )?;
        Ok(n as u64)
    }

    pub fn delete_snapshot(&self, id: &str) -> Result<()> {
        self.conn
            .lock()
            .execute("DELETE FROM snapshots WHERE id=?1", params![id])?;
        Ok(())
    }

    pub fn count_snapshots(&self, job_id: &str) -> Result<u64> {
        let n: i64 = self.conn.lock().query_row(
            "SELECT COUNT(*) FROM snapshots WHERE job_id=?1",
            params![job_id],
            |r| r.get(0),
        )?;
        Ok(n as u64)
    }

    pub fn prune_snapshots_keep(&self, job_id: &str, keep: u32) -> Result<Vec<String>> {
        let mut removed = Vec::new();
        let list = self.list_snapshots(job_id, 100_000)?;
        for snap in list.into_iter().skip(keep as usize) {
            self.conn
                .lock()
                .execute("DELETE FROM snapshots WHERE id=?1", params![snap.id])?;
            removed.push(snap.id);
        }
        Ok(removed)
    }

    // ---------- upload sessions ----------
    pub fn save_upload_session(&self, s: &UploadSession) -> Result<()> {
        self.conn.lock().execute(
            "INSERT INTO upload_sessions(job_id, path, size, mtime_ns, remote_path, upload_id, offset, data, created_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(job_id, path) DO UPDATE SET size=excluded.size, mtime_ns=excluded.mtime_ns,
                remote_path=excluded.remote_path, upload_id=excluded.upload_id,
                offset=excluded.offset, data=excluded.data, created_at=excluded.created_at",
            params![
                s.job_id, s.path, s.size as i64, s.mtime_ns, s.remote_path, s.upload_id,
                s.offset as i64, s.data.to_string(), ts(s.created_at),
            ],
        )?;
        Ok(())
    }

    pub fn load_upload_session(&self, job_id: &str, path: &str) -> Result<Option<UploadSession>> {
        let conn = self.conn.lock();
        Ok(conn
            .query_row(
                "SELECT job_id, path, size, mtime_ns, remote_path, upload_id, offset, data, created_at
                 FROM upload_sessions WHERE job_id=?1 AND path=?2",
                params![job_id, path],
                |row| {
                    let data: String = row.get(7)?;
                    Ok(UploadSession {
                        job_id: row.get(0)?,
                        path: row.get(1)?,
                        size: row.get::<_, i64>(2)? as u64,
                        mtime_ns: row.get(3)?,
                        remote_path: row.get(4)?,
                        upload_id: row.get(5)?,
                        offset: row.get::<_, i64>(6)? as u64,
                        data: serde_json::from_str(&data).unwrap_or(serde_json::Value::Null),
                        created_at: parse_ts(&row.get::<_, String>(8)?),
                    })
                },
            )
            .optional()?)
    }

    pub fn delete_upload_session(&self, job_id: &str, path: &str) -> Result<()> {
        self.conn.lock().execute(
            "DELETE FROM upload_sessions WHERE job_id=?1 AND path=?2",
            params![job_id, path],
        )?;
        Ok(())
    }

    pub fn clear_upload_sessions(&self, job_id: &str) -> Result<()> {
        self.conn
            .lock()
            .execute("DELETE FROM upload_sessions WHERE job_id=?1", params![job_id])?;
        Ok(())
    }

    // ---------- meta ----------
    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        self.conn.lock().execute(
            "INSERT INTO meta(key, value) VALUES(?1, ?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .lock()
            .query_row("SELECT value FROM meta WHERE key=?1", params![key], |r| r.get(0))
            .optional()?)
    }
}

fn map_account(row: &rusqlite::Row<'_>) -> rusqlite::Result<ProviderAccount> {
    let kind: String = row.get(1)?;
    Ok(ProviderAccount {
        id: row.get(0)?,
        kind: ProviderKind::parse(&kind).unwrap_or(ProviderKind::Webdav),
        label: row.get(2)?,
        endpoint: row.get(3)?,
        extra: serde_json::from_str(&row.get::<_, String>(4)?).unwrap_or(serde_json::Value::Null),
        auth: serde_json::from_str(&row.get::<_, String>(5)?).unwrap_or(AuthKind::Basic),
        enabled: row.get::<_, i32>(6)? != 0,
        created_at: parse_ts(&row.get::<_, String>(7)?),
    })
}

fn map_job(row: &rusqlite::Row<'_>) -> rusqlite::Result<Job> {
    Ok(Job {
        id: row.get(0)?,
        name: row.get(1)?,
        provider_id: row.get(2)?,
        local_root: row.get::<_, String>(3)?.into(),
        remote_root: row.get(4)?,
        filter: serde_json::from_str::<FilterRules>(&row.get::<_, String>(5)?).unwrap_or_default(),
        schedule: serde_json::from_str(&row.get::<_, String>(6)?).unwrap_or(Schedule::Manual),
        policy: serde_json::from_str(&row.get::<_, String>(7)?)
            .unwrap_or_else(|_| BackupPolicy::default()),
        enabled: row.get::<_, i32>(8)? != 0,
        created_at: parse_ts(&row.get::<_, String>(9)?),
        updated_at: parse_ts(&row.get::<_, String>(10)?),
    })
}

fn map_snapshot(row: &rusqlite::Row<'_>) -> rusqlite::Result<(Snapshot, Option<String>)> {
    Ok((
        Snapshot {
            id: row.get(0)?,
            job_id: row.get(1)?,
            created_at: parse_ts(&row.get::<_, String>(2)?),
            status: SnapshotStatus::parse(&row.get::<_, String>(3)?),
            trigger: Trigger::parse(&row.get::<_, String>(4)?),
            stats: serde_json::from_str(&row.get::<_, String>(5)?).unwrap_or_default(),
            manifest_remote: row.get(6)?,
            error: row.get(7)?,
        },
        row.get(8).ok(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_job() -> Job {
        Job {
            id: "job1".into(),
            name: "文档".into(),
            provider_id: "acc1".into(),
            local_root: "/tmp/docs".into(),
            remote_root: "/backup/docs".into(),
            filter: FilterRules::default(),
            schedule: Schedule::Interval { minutes: 60 },
            policy: BackupPolicy::default(),
            enabled: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn job_roundtrip() {
        let db = Db::open_memory().unwrap();
        db.upsert_job(&sample_job()).unwrap();
        let got = db.get_job("job1").unwrap().unwrap();
        assert_eq!(got.name, "文档");
        assert_eq!(got.schedule, Schedule::Interval { minutes: 60 });
    }

    #[test]
    fn snapshot_and_entries() {
        let db = Db::open_memory().unwrap();
        let snap = Snapshot {
            id: "s1".into(),
            job_id: "job1".into(),
            created_at: Utc::now(),
            status: SnapshotStatus::Running,
            trigger: Trigger::Manual,
            stats: RunStats::default(),
            manifest_remote: String::new(),
            error: None,
        };
        db.insert_snapshot(&snap).unwrap();
        assert_eq!(db.mark_stale_running("job1").unwrap(), 1);
        db.finish_snapshot("s1", SnapshotStatus::Ok, &RunStats::default(), None)
            .unwrap();
        let list = db.list_snapshots("job1", 10).unwrap();
        assert_eq!(list.len(), 1);

        let row = EntryRow::new("a/b.txt", 3, None, "/x/current/a/b.txt", "s1", "h", None);
        db.upsert_entry("job1", &row).unwrap();
        assert_eq!(db.load_entries("job1").unwrap()["a/b.txt"].size, 3);
        db.delete_entry("job1", "a/b.txt").unwrap();
        assert!(db.load_entries("job1").unwrap().is_empty());
    }
}
