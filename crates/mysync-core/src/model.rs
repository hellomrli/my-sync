use crate::provider::EntryKind;
use chrono::{DateTime, Datelike, Days, Duration, Local, LocalResult, NaiveTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// 网盘种类。新增网盘 = 新增一个 enum 分支 + 一个适配器文件。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    /// 通用 WebDAV：协议标准、可自建、也是自动化测试的基准实现。
    Webdav,
    /// 夸克网盘（非官方接口，Cookie 认证）。
    Quark,
    /// 迅雷云盘（非官方接口，Refresh Token 认证）。
    Xunlei,
    /// 中国联通云盘（非官方接口，Access/Refresh Token 认证）。
    Wopan,
    /// Google Drive（官方 OAuth2 + 可续传上传）。
    GoogleDrive,
}

impl ProviderKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ProviderKind::Webdav => "webdav",
            ProviderKind::Quark => "quark",
            ProviderKind::Xunlei => "xunlei",
            ProviderKind::Wopan => "wopan",
            ProviderKind::GoogleDrive => "google",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s.trim().to_ascii_lowercase().as_str() {
            "webdav" => ProviderKind::Webdav,
            "quark" | "夸克" => ProviderKind::Quark,
            "xunlei" | "迅雷" => ProviderKind::Xunlei,
            "wopan" | "联通" | "unicom" => ProviderKind::Wopan,
            "google" | "gdrive" | "google_drive" => ProviderKind::GoogleDrive,
            _ => return None,
        })
    }

    pub fn display_name(self) -> &'static str {
        match self {
            ProviderKind::Webdav => "WebDAV",
            ProviderKind::Quark => "夸克网盘",
            ProviderKind::Xunlei => "迅雷云盘",
            ProviderKind::Wopan => "联通云盘",
            ProviderKind::GoogleDrive => "Google Drive",
        }
    }

    pub fn all() -> &'static [ProviderKind] {
        &[
            ProviderKind::Quark,
            ProviderKind::Xunlei,
            ProviderKind::Wopan,
            ProviderKind::GoogleDrive,
            ProviderKind::Webdav,
        ]
    }

    /// 成熟度直接暴露给 UI：避免用户以为「非官方接口」和官方接口一样稳定。
    pub fn maturity(self) -> Maturity {
        match self {
            ProviderKind::GoogleDrive => Maturity::Official,
            ProviderKind::Webdav => Maturity::Official,
            ProviderKind::Quark | ProviderKind::Xunlei | ProviderKind::Wopan => {
                Maturity::Unofficial
            }
        }
    }

    pub fn auth_kind(self) -> AuthKind {
        match self {
            ProviderKind::Webdav => AuthKind::Basic,
            ProviderKind::Quark => AuthKind::Cookie,
            ProviderKind::Xunlei | ProviderKind::Wopan => AuthKind::Token,
            ProviderKind::GoogleDrive => AuthKind::OAuth,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Maturity {
    /// 官方公开 API
    Official,
    /// 逆向/非公开接口：随时可能失效
    Unofficial,
}

impl Maturity {
    pub fn label(self) -> &'static str {
        match self {
            Maturity::Official => "官方接口",
            Maturity::Unofficial => "实验性（非官方接口）",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthKind {
    None,
    Basic,
    OAuth,
    Cookie,
    Token,
}

/// 一个已登录的网盘账户。敏感信息不在这里，放 SecretStore。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderAccount {
    pub id: String,
    pub kind: ProviderKind,
    pub label: String,
    /// WebDAV 的 base url；留空用各家默认。
    #[serde(default)]
    pub endpoint: Option<String>,
    /// 网盘侧的根目录 ID / family id / drive id 等（ID 型网盘用）。
    #[serde(default)]
    pub extra: serde_json::Value,
    pub auth: AuthKind,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
}

impl ProviderAccount {
    pub fn new(kind: ProviderKind, label: impl Into<String>) -> Self {
        Self {
            id: ulid::Ulid::new().to_string(),
            kind,
            label: label.into(),
            endpoint: None,
            extra: serde_json::Value::Null,
            auth: kind.auth_kind(),
            enabled: true,
            created_at: Utc::now(),
        }
    }
}

/// 过滤规则。patterns 采用 gitignore 风格（相对任务根目录）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilterRules {
    #[serde(default)]
    pub excludes: Vec<String>,
    #[serde(default)]
    pub includes: Vec<String>,
    /// 0 或 None = 不限制
    #[serde(default)]
    pub max_file_size: Option<u64>,
    #[serde(default)]
    pub follow_symlinks: bool,
    /// 默认跳过隐藏文件（.git、.DS_Store 这类）
    #[serde(default = "default_true")]
    pub skip_hidden: bool,
}

fn default_true() -> bool {
    true
}

impl Default for FilterRules {
    fn default() -> Self {
        Self {
            excludes: Vec::new(),
            includes: Vec::new(),
            max_file_size: None,
            follow_symlinks: false,
            skip_hidden: true,
        }
    }
}

/// 计划。时间统一按本机时区解释。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[derive(Default)]
pub enum Schedule {
    #[default]
    Manual,
    Interval {
        minutes: u32,
    },
    Daily {
        hour: u32,
        minute: u32,
    },
    Weekly {
        weekday: u32,
        hour: u32,
        minute: u32,
    },
}

impl Schedule {
    pub fn describe(&self) -> String {
        match self {
            Schedule::Manual => "仅手动".into(),
            Schedule::Interval { minutes } => {
                if minutes % 60 == 0 {
                    format!("每 {} 小时", minutes / 60)
                } else {
                    format!("每 {minutes} 分钟")
                }
            }
            Schedule::Daily { hour, minute } => format!("每天 {hour:02}:{minute:02}"),
            Schedule::Weekly {
                weekday,
                hour,
                minute,
            } => {
                let names = ["一", "二", "三", "四", "五", "六", "日"];
                let w = names
                    .get((*weekday as usize).clamp(1, 7) - 1)
                    .unwrap_or(&"?");
                format!("每周{w} {hour:02}:{minute:02}")
            }
        }
    }

    /// 解析命令行/UI 传入的计划字符串：
    /// `manual` / `30m` / `2h` / `daily:03:30` / `weekly:1,03:30`
    pub fn parse(s: &str) -> std::result::Result<Self, String> {
        let s = s.trim();
        if s.is_empty() || s.eq_ignore_ascii_case("manual") {
            return Ok(Schedule::Manual);
        }
        if let Some(rest) = s.strip_prefix("daily:") {
            let (h, m) = rest
                .split_once(':')
                .ok_or_else(|| "daily 格式应为 daily:HH:MM".to_string())?;
            return Schedule::Daily {
                hour: h.trim().parse().map_err(|_| "小时不合法".to_string())?,
                minute: m.trim().parse().map_err(|_| "分钟不合法".to_string())?,
            }
            .validated();
        }
        if let Some(rest) = s.strip_prefix("weekly:") {
            let (w, hm) = rest
                .split_once(',')
                .ok_or_else(|| "weekly 格式应为 weekly:1,03:30".to_string())?;
            let (h, m) = hm
                .split_once(':')
                .ok_or_else(|| "weekly 时间应为 HH:MM".to_string())?;
            return Schedule::Weekly {
                weekday: w.trim().parse().map_err(|_| "星期不合法".to_string())?,
                hour: h.trim().parse().map_err(|_| "小时不合法".to_string())?,
                minute: m.trim().parse().map_err(|_| "分钟不合法".to_string())?,
            }
            .validated();
        }
        if let Some(h) = s.strip_suffix('h') {
            return Schedule::Interval {
                minutes: h
                    .trim()
                    .parse::<u32>()
                    .map_err(|_| "小时数不合法".to_string())?
                    .checked_mul(60)
                    .ok_or_else(|| "小时数溢出".to_string())?,
            }
            .validated();
        }
        if let Some(m) = s.strip_suffix('m') {
            return Schedule::Interval {
                minutes: m
                    .trim()
                    .parse::<u32>()
                    .map_err(|_| "分钟数不合法".to_string())?,
            }
            .validated();
        }
        Err(format!(
            "无法识别的计划 `{s}`，可用：manual / 30m / 2h / daily:03:30 / weekly:1,03:30"
        ))
    }

    fn validated(self) -> std::result::Result<Self, String> {
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> std::result::Result<(), String> {
        let valid = match self {
            Self::Manual => true,
            Self::Interval { minutes } => *minutes > 0,
            Self::Daily { hour, minute } => *hour < 24 && *minute < 60,
            Self::Weekly {
                weekday,
                hour,
                minute,
            } => (1..=7).contains(weekday) && *hour < 24 && *minute < 60,
        };
        if valid {
            Ok(())
        } else {
            Err("Invalid schedule range".into())
        }
    }

    /// Calendar schedules follow wall-clock time, not fixed 24-hour durations.
    pub fn next_after(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.next_after_in(now, &Local)
    }

    pub fn next_after_in<T: TimeZone>(
        &self,
        now: DateTime<Utc>,
        zone: &T,
    ) -> Option<DateTime<Utc>> {
        self.validate().ok()?;
        let (hour, minute, weekday) = match self {
            Self::Manual => return None,
            Self::Interval { minutes } => {
                return now.checked_add_signed(Duration::minutes(*minutes as i64))
            }
            Self::Daily { hour, minute } => (*hour, *minute, None),
            Self::Weekly {
                weekday,
                hour,
                minute,
            } => (*hour, *minute, Some(*weekday)),
        };
        let date = now.with_timezone(zone).date_naive();
        let time = NaiveTime::from_hms_opt(hour, minute, 0)?;
        for days in 0..=14 {
            let day = date.checked_add_days(Days::new(days))?;
            if weekday.is_some_and(|w| day.weekday().number_from_monday() != w) {
                continue;
            }
            // Skip nonexistent local times. On a repeated hour select the first
            // occurrence strictly after now; never stop scheduling at DST changes.
            let candidates = match zone.from_local_datetime(&day.and_time(time)) {
                LocalResult::None => continue,
                LocalResult::Single(a) => vec![a.with_timezone(&Utc)],
                LocalResult::Ambiguous(a, b) => vec![a.with_timezone(&Utc), b.with_timezone(&Utc)],
            };
            if let Some(at) = candidates.into_iter().filter(|at| *at > now).min() {
                return Some(at);
            }
        }
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum DeleteMode {
    /// 本地删除后，网盘旧版本进 `.mysync/versions`，不真删（默认，最安全）
    #[default]
    Versioned,
    /// 本地删除后，网盘也删
    Mirror,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupPolicy {
    pub delete_mode: DeleteMode,
    /// 保留多少个快照（清单），0 = 不清理
    pub keep_snapshots: u32,
    /// 保留多少天的历史版本，0 = 不按时间清理
    pub keep_version_days: u32,
    /// 上传后是否回读校验（慢，但能发现静默截断）
    pub verify_after_upload: bool,
    /// 并行上传数
    pub parallel: usize,
    /// 单文件超过该大小则跳过（0 = 不限）
    pub skip_larger_than: u64,
}

impl Default for BackupPolicy {
    fn default() -> Self {
        Self {
            delete_mode: DeleteMode::Versioned,
            keep_snapshots: 30,
            keep_version_days: 90,
            verify_after_upload: true,
            parallel: 3,
            skip_larger_than: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub name: String,
    pub provider_id: String,
    pub local_root: PathBuf,
    /// 网盘内任务根目录，如 `/backups/laptop`；任务数据都落在它下面。
    pub remote_root: String,
    #[serde(default)]
    pub repository: Option<RepositoryBinding>,
    pub filter: FilterRules,
    pub schedule: Schedule,
    pub policy: BackupPolicy,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepositoryBinding {
    pub id: String,
    pub owner_device: String,
    #[serde(default)]
    pub read_only: bool,
    /// Weak storage APIs use a randomly allocated, device-owned directory.
    #[serde(default)]
    pub isolated: bool,
}

impl Job {
    /// 可见镜像目录：用户能直接在网盘 App 里浏览/下载到最新一份文件。
    pub fn current_prefix(&self) -> String {
        format!("{}/current", self.remote_root.trim_end_matches('/'))
    }

    pub fn meta_prefix(&self) -> String {
        format!("{}/.mysync", self.remote_root.trim_end_matches('/'))
    }

    pub fn snapshots_prefix(&self) -> String {
        format!("{}/snapshots", self.meta_prefix())
    }

    pub fn versions_prefix(&self) -> String {
        format!("{}/versions", self.meta_prefix())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotStatus {
    Running,
    Ok,
    Failed,
    Cancelled,
}

impl SnapshotStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            SnapshotStatus::Running => "running",
            SnapshotStatus::Ok => "ok",
            SnapshotStatus::Failed => "failed",
            SnapshotStatus::Cancelled => "cancelled",
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "ok" => SnapshotStatus::Ok,
            "failed" => SnapshotStatus::Failed,
            "cancelled" => SnapshotStatus::Cancelled,
            _ => SnapshotStatus::Running,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Trigger {
    Manual,
    Scheduled,
    Retry,
}

impl Trigger {
    pub fn as_str(self) -> &'static str {
        match self {
            Trigger::Manual => "manual",
            Trigger::Scheduled => "scheduled",
            Trigger::Retry => "retry",
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "scheduled" => Trigger::Scheduled,
            "retry" => Trigger::Retry,
            _ => Trigger::Manual,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunStats {
    pub scanned_files: u64,
    pub scanned_bytes: u64,
    pub uploaded_files: u64,
    pub uploaded_bytes: u64,
    pub skipped_files: u64,
    pub retired_versions: u64,
    pub deleted_remote: u64,
    pub failed_files: u64,
    pub duration_ms: u64,
}

impl RunStats {
    pub fn summary(&self) -> String {
        format!(
            "扫描 {} 个文件 / {}，上传 {}，跳过 {}，历史版本 {}，失败 {}，用时 {}",
            self.scanned_files,
            crate::util::human_bytes(self.scanned_bytes),
            self.uploaded_files,
            self.skipped_files,
            self.retired_versions,
            self.failed_files,
            crate::util::human_duration(self.duration_ms),
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub id: String,
    pub job_id: String,
    pub created_at: DateTime<Utc>,
    pub status: SnapshotStatus,
    pub trigger: Trigger,
    pub stats: RunStats,
    /// 清单在网盘上的路径
    pub manifest_remote: String,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestEntry {
    /// 相对任务根目录，'/' 分隔，不带前导 '/'
    pub path: String,
    pub kind: EntryKind,
    pub size: u64,
    pub mtime: Option<DateTime<Utc>>,
    /// 内容哈希（恢复时的校验依据，也是历史版本的目录名）
    pub blake3: String,
    #[serde(default)]
    pub md5: Option<String>,
    /// 该版本内容在网盘上的位置，固定为 `<remote_root>/current/<path>`
    pub remote: String,
}

/// 清单是不可变历史：恢复时靠 blake3 去 `.mysync/versions/<blake3>/<path>` 找旧内容，
/// 因此不需要重写历史清单，也不会因为「覆盖」而破坏旧快照。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub schema: u32,
    pub snapshot_id: String,
    pub job_id: String,
    pub job_name: String,
    #[serde(default)]
    pub device: String,
    pub created_at: DateTime<Utc>,
    pub trigger: Trigger,
    pub root: String,
    pub entries: Vec<ManifestEntry>,
    #[serde(default)]
    pub dirs: Vec<String>,
    /// 本次运行中在本地已删除、并已归档到 versions 的路径
    #[serde(default)]
    pub deleted: Vec<String>,
    pub stats: RunStats,
}

impl Manifest {
    pub const SCHEMA: u32 = 1;
}

#[cfg(test)]
mod schedule_tests {
    use super::*;

    #[test]
    fn rejects_out_of_range_and_overflow() {
        for input in [
            "0m",
            "0h",
            "4294967295h",
            "daily:24:00",
            "daily:12:60",
            "weekly:0,03:00",
            "weekly:8,12:00",
        ] {
            assert!(Schedule::parse(input).is_err(), "{input}");
        }
        assert_eq!(
            Schedule::parse("2h").unwrap(),
            Schedule::Interval { minutes: 120 }
        );
    }

    #[test]
    fn wall_clock_daily_and_weekly_survive_dst() {
        let zone = chrono_tz::America::New_York;
        let now = Utc.with_ymd_and_hms(2026, 3, 7, 13, 0, 0).unwrap();
        let daily = Schedule::Daily { hour: 9, minute: 0 };
        let today = daily.next_after_in(now, &zone).unwrap();
        assert_eq!(today, Utc.with_ymd_and_hms(2026, 3, 7, 14, 0, 0).unwrap());
        assert_eq!(
            daily.next_after_in(today, &zone).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 8, 13, 0, 0).unwrap()
        );
        let weekly = Schedule::Weekly {
            weekday: 7,
            hour: 9,
            minute: 0,
        };
        assert_eq!(
            weekly.next_after_in(now, &zone).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 8, 13, 0, 0).unwrap()
        );
        let gap = Schedule::Daily {
            hour: 2,
            minute: 30,
        };
        assert_eq!(
            gap.next_after_in(Utc.with_ymd_and_hms(2026, 3, 8, 5, 0, 0).unwrap(), &zone)
                .unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 9, 6, 30, 0).unwrap()
        );
    }
}
