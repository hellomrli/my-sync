//! mysync 命令行：不依赖 UI 即可完成配置、备份、恢复与守护调度。

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration, Utc};
use clap::{Args, Parser, Subcommand};
use mysync_core::{
    path as core_path, util, BackupPolicy, DeleteMode, Event, EventSink, FilterRules, Job,
    ProviderAccount, ProviderKind, Schedule, Trigger,
};
use mysync_engine::{engine::ProviderFactory, restore, BackupEngine, RestoreOptions, RunOptions};
use mysync_index::Db;
use mysync_providers::{credential_fields, extra_fields, ProviderDeps};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(name = "mysync", version, about = "多端网盘备份：版本化快照 · 断点续传 · 可回溯恢复")]
struct Cli {
    /// 数据目录（默认 ~/.local/share/mysync 或 MYSYNC_HOME）
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// 初始化数据目录与数据库
    Init,
    /// 网盘账户
    Provider {
        #[command(subcommand)]
        cmd: ProviderCmd,
    },
    /// 备份任务
    Job {
        #[command(subcommand)]
        cmd: JobCmd,
    },
    /// 快照
    Snapshot {
        #[command(subcommand)]
        cmd: SnapshotCmd,
    },
    /// 常驻调度
    Daemon {
        /// 只跑一轮（到期的任务）然后退出
        #[arg(long)]
        once: bool,
    },
    /// 环境自检
    Doctor,
}

#[derive(Subcommand)]
enum ProviderCmd {
    /// 添加网盘账户
    Add(ProviderAdd),
    /// 列出账户
    List,
    /// 删除账户（含凭据）
    Remove { id: String },
    /// 连通性测试
    Test { id: String },
    /// 查看某类网盘需要填哪些字段
    Schema { kind: String },
}

#[derive(Args)]
struct ProviderAdd {
    /// quark | xunlei | wopan | google | webdav
    #[arg(long)]
    kind: String,
    #[arg(long)]
    label: String,
    /// WebDAV 服务地址
    #[arg(long)]
    endpoint: Option<String>,
    /// 凭据字段，可重复：--secret cookie=... --secret username=...
    #[arg(long = "secret", value_name = "KEY=VALUE")]
    secrets: Vec<String>,
    /// 非敏感字段，可重复：--extra root_fid=0
    #[arg(long = "extra", value_name = "KEY=VALUE")]
    extras: Vec<String>,
}

#[derive(Subcommand)]
enum JobCmd {
    /// 新建备份任务
    Add(JobAdd),
    List,
    Remove { id: String },
    /// 立即执行
    Run {
        id: String,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        verify_remote: bool,
        #[arg(long)]
        quiet: bool,
    },
    /// 从快照恢复
    Restore {
        id: String,
        /// 快照 ID；省略 = 最近一次成功快照
        #[arg(long)]
        snapshot: Option<String>,
        /// 恢复到哪个目录（默认原地覆盖任务目录，危险）
        #[arg(long)]
        to: Option<PathBuf>,
        /// 只恢复某个子目录
        #[arg(long = "path")]
        only: Option<String>,
        #[arg(long)]
        overwrite: bool,
    },
}

#[derive(Args)]
struct JobAdd {
    #[arg(long)]
    name: String,
    #[arg(long)]
    provider: String,
    #[arg(long)]
    local: PathBuf,
    /// 网盘内目录，如 /backups/laptop
    #[arg(long)]
    remote: String,
    /// manual | 30m | 2h | daily:03:30 | weekly:1,03:30
    #[arg(long, default_value = "manual")]
    schedule: String,
    /// 排除规则（gitignore 语法），可重复
    #[arg(long = "exclude")]
    excludes: Vec<String>,
    /// 只备份匹配的路径，可重复
    #[arg(long = "include")]
    includes: Vec<String>,
    #[arg(long, default_value = "versioned")]
    delete_mode: String,
    #[arg(long, default_value_t = 30)]
    keep_snapshots: u32,
    #[arg(long, default_value_t = 3)]
    parallel: usize,
}

#[derive(Subcommand)]
enum SnapshotCmd {
    List { job: String },
    /// 打印某快照的清单摘要
    Show { snapshot: String },
}

// ---------------- 进度输出 ----------------

struct CliSink {
    quiet: bool,
    bar: Mutex<Option<indicatif::ProgressBar>>,
    done: AtomicU64,
}

impl CliSink {
    fn new(quiet: bool) -> Self {
        Self {
            quiet,
            bar: Mutex::new(None),
            done: AtomicU64::new(0),
        }
    }
}

impl EventSink for CliSink {
    fn emit(&self, event: Event) {
        match event {
            Event::Phase { phase, .. } => {
                if !self.quiet {
                    println!("\n== {} ==", phase.label());
                }
            }
            Event::ScanProgress { files, bytes, .. } => {
                if !self.quiet {
                    println!("扫描到 {files} 个文件 / {}", util::human_bytes(bytes));
                }
            }
            Event::PlanReady {
                uploads,
                updates,
                deletes,
                skips,
                bytes,
                ..
            } => {
                if !self.quiet {
                    println!(
                        "计划：新增 {uploads}，更新 {updates}，删除 {deletes}，跳过 {skips}，待传 {}",
                        util::human_bytes(bytes)
                    );
                    let bar = indicatif::ProgressBar::new(uploads + updates);
                    bar.set_style(
                        indicatif::ProgressStyle::with_template(
                            "{spinner} [{bar:32}] {pos}/{len} {msg}",
                        )
                        .unwrap()
                        .progress_chars("=> "),
                    );
                    *self.bar.lock().unwrap() = Some(bar);
                }
            }
            Event::FileFinished { path, status, .. } => {
                self.done.fetch_add(1, Ordering::Relaxed);
                if let Some(bar) = self.bar.lock().unwrap().as_ref() {
                    bar.inc(1);
                    bar.set_message(shorten(&path, 42));
                } else if !self.quiet {
                    println!("  ✓ {path} ({status:?})");
                }
            }
            Event::FileFailed { path, error, .. } => {
                if let Some(bar) = self.bar.lock().unwrap().as_ref() {
                    bar.inc(1);
                    bar.println(format!("  ✗ {path}: {error}"));
                } else if !self.quiet {
                    println!("  ✗ {path}: {error}");
                }
            }
            Event::SnapshotSaved { snapshot_id, .. } => {
                if !self.quiet {
                    println!("快照 {snapshot_id} 已写入网盘");
                }
            }
            Event::Pruned {
                snapshots, versions, ..
            } => {
                if !self.quiet && (snapshots > 0 || versions > 0) {
                    println!("清理：{snapshots} 个旧快照，{versions} 组旧版本");
                }
            }
            Event::JobFinished { stats, .. } => {
                if let Some(bar) = self.bar.lock().unwrap().take() {
                    bar.finish_and_clear();
                }
                if !self.quiet {
                    println!("\n完成：{}", stats.summary());
                }
            }
            Event::JobFailed { error, .. } => {
                if let Some(bar) = self.bar.lock().unwrap().take() {
                    bar.finish_and_clear();
                }
                eprintln!("任务失败：{error}");
            }
            Event::Log { level, message, .. } => {
                if !self.quiet && level != "debug" {
                    eprintln!("[{level}] {message}");
                }
            }
            _ => {}
        }
    }
}

fn shorten(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        format!("…{}", s.chars().rev().take(n - 1).collect::<String>().chars().rev().collect::<String>())
    }
}

// ---------------- 组装 ----------------

struct Ctx {
    paths: mysync_core::config::AppPaths,
    db: Arc<Db>,
    secrets: Arc<dyn mysync_core::SecretStore>,
    engine: BackupEngine,
}

fn build_ctx(data_dir: Option<PathBuf>) -> Result<Ctx> {
    let paths = mysync_core::config::AppPaths::resolve(data_dir)?;
    paths.ensure()?;
    let cfg = mysync_core::config::AppConfig::load(&paths.config_path())?;
    let db = Arc::new(Db::open(&paths.db_path()).context("打开数据库失败")?);
    let store = mysync_core::secret::FileSecretStore::open(paths.secrets_path())?;
    let secrets: Arc<dyn mysync_core::SecretStore> = Arc::new(store);

    let deps = Arc::new(ProviderDeps::new(secrets.clone()));
    let factory: ProviderFactory = Arc::new(move |acc: &ProviderAccount| {
        mysync_providers::build(acc, &deps)
    });
    let engine = BackupEngine::new(
        db.clone(),
        secrets.clone(),
        factory,
        paths.data_dir.clone(),
    );
    let _ = cfg;
    Ok(Ctx {
        paths,
        db,
        secrets,
        engine,
    })
}

fn parse_kv(items: &[String]) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for item in items {
        let (k, v) = item
            .split_once('=')
            .with_context(|| format!("`{item}` 不是 KEY=VALUE"))?;
        out.push((k.trim().to_string(), v.to_string()));
    }
    Ok(out)
}

fn parse_schedule(s: &str) -> Result<Schedule> {
    Schedule::parse(s).map_err(|e| anyhow::anyhow!(e))
}

fn parse_kind(s: &str) -> Result<ProviderKind> {
    ProviderKind::parse(s).with_context(|| {
        format!(
            "不认识的网盘 `{s}`，可用：{}",
            ProviderKind::all()
                .iter()
                .map(|k| k.as_str())
                .collect::<Vec<_>>()
                .join(" / ")
        )
    })
}

// ---------------- main ----------------

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Init => {
            let ctx = build_ctx(cli.data_dir)?;
            println!("数据目录：{}", ctx.paths.data_dir.display());
            println!("数据库：  {}", ctx.paths.db_path().display());
            println!("凭据：    {}", ctx.paths.secrets_path().display());
            println!("初始化完成。下一步：mysync provider add --kind quark --label 我的夸克 --secret cookie=...");
        }
        Cmd::Provider { cmd } => provider_cmd(build_ctx(cli.data_dir)?, cmd).await?,
        Cmd::Job { cmd } => job_cmd(build_ctx(cli.data_dir)?, cmd).await?,
        Cmd::Snapshot { cmd } => snapshot_cmd(build_ctx(cli.data_dir)?, cmd)?,
        Cmd::Daemon { once } => daemon(cli.data_dir, once).await?,
        Cmd::Doctor => doctor(build_ctx(cli.data_dir)?)?,
    }
    Ok(())
}

async fn provider_cmd(ctx: Ctx, cmd: ProviderCmd) -> Result<()> {
    match cmd {
        ProviderCmd::Schema { kind } => {
            let kind = parse_kind(&kind)?;
            println!("{}（{}）", kind.display_name(), kind.maturity().label());
            println!("\n凭据字段：");
            for f in credential_fields(kind) {
                println!(
                    "  --secret {}=<{}>{}{}",
                    f.key,
                    f.label,
                    if f.required { " *必填" } else { "" },
                    if f.help.is_empty() { String::new() } else { format!("  // {}", f.help) }
                );
            }
            println!("\n其它字段：");
            for f in extra_fields(kind) {
                let flag = if f.key == "endpoint" { "--endpoint" } else { "--extra" };
                println!("  {flag} {}=<{}>  // {}", f.key, f.label, f.help);
            }
        }
        ProviderCmd::Add(a) => {
            let kind = parse_kind(&a.kind)?;
            let mut account = ProviderAccount::new(kind, a.label.clone());
            account.endpoint = a.endpoint.clone();
            let mut extra = serde_json::Map::new();
            for (k, v) in parse_kv(&a.extras)? {
                extra.insert(k, serde_json::Value::String(v));
            }
            account.extra = serde_json::Value::Object(extra);
            for (k, v) in parse_kv(&a.secrets)? {
                let mut secret = ctx
                    .secrets
                    .get(&account.id)?
                    .unwrap_or_default();
                secret.set(k, v);
                ctx.secrets.set(&account.id, &secret)?;
            }
            let secret = ctx.secrets.get(&account.id)?.unwrap_or_default();
            if let Err(missing) = mysync_providers::validate_credentials(&account, &secret) {
                eprintln!("警告：以下必填项为空 —— {}", missing.join("、"));
            }
            ctx.db.upsert_account(&account)?;
            println!("已添加 {}（{}），账户 ID：{}", account.label, kind.display_name(), account.id);
            println!("下一步：mysync provider test {}", account.id);
        }
        ProviderCmd::List => {
            let accounts = ctx.db.list_accounts()?;
            if accounts.is_empty() {
                println!("还没有网盘账户。用 `mysync provider add` 添加。");
                return Ok(());
            }
            println!("{:<28} {:<12} {:<10} {}", "ID", "类型", "状态", "名称");
            for a in accounts {
                println!(
                    "{:<28} {:<12} {:<10} {}",
                    a.id,
                    a.kind.as_str(),
                    if a.enabled { "启用" } else { "停用" },
                    a.label
                );
            }
        }
        ProviderCmd::Remove { id } => {
            ctx.db.delete_account(&id)?;
            ctx.secrets.delete(&id)?;
            println!("已删除账户 {id}（凭据一并清除）");
        }
        ProviderCmd::Test { id } => {
            let account = ctx
                .db
                .get_account(&id)?
                .with_context(|| format!("账户不存在: {id}"))?;
            let provider = (ctx.engine.factory)(&account)?;
            let caps = provider.capabilities();
            println!("{} / {}（{}）", account.label, account.kind.display_name(), account.kind.maturity().label());
            println!("能力：{}", if caps.badges().is_empty() { "基础".into() } else { caps.badges().join(" · ") });
            if let Some(q) = provider.quota().await? {
                println!("容量：{} / {}", util::human_bytes(q.used), util::human_bytes(q.total));
            }
            let entries = provider.list("/").await?;
            println!("根目录：{} 项", entries.len());
            for e in entries.iter().take(10) {
                println!("  {}{}", e.path, if e.is_dir() { "/" } else { "" });
            }
        }
    }
    Ok(())
}

async fn job_cmd(ctx: Ctx, cmd: JobCmd) -> Result<()> {
    match cmd {
        JobCmd::Add(a) => {
            let local = a.local.canonicalize().context("本地目录不存在")?;
            if !local.is_dir() {
                bail!("--local 必须是目录");
            }
            let remote = core_path::normalize_remote(&a.remote)?;
            if remote == "/" {
                bail!("--remote 不能是网盘根目录，请指定一个子目录（如 /backups/laptop）");
            }
            ctx.db
                .get_account(&a.provider)?
                .with_context(|| format!("网盘账户不存在: {}", a.provider))?;
            let now = Utc::now();
            let job = Job {
                id: ulid::Ulid::new().to_string(),
                name: a.name,
                provider_id: a.provider,
                local_root: local,
                remote_root: remote,
                filter: FilterRules {
                    excludes: a.excludes,
                    includes: a.includes,
                    ..Default::default()
                },
                schedule: parse_schedule(&a.schedule)?,
                policy: BackupPolicy {
                    delete_mode: if a.delete_mode == "mirror" {
                        DeleteMode::Mirror
                    } else {
                        DeleteMode::Versioned
                    },
                    keep_snapshots: a.keep_snapshots,
                    parallel: a.parallel,
                    ..Default::default()
                },
                enabled: true,
                created_at: now,
                updated_at: now,
            };
            ctx.db.upsert_job(&job)?;
            println!("已创建任务「{}」，ID：{}", job.name, job.id);
            println!("计划：{}", job.schedule.describe());
            println!("试跑：mysync job run {} --dry-run", job.id);
        }
        JobCmd::List => {
            let jobs = ctx.db.list_jobs()?;
            if jobs.is_empty() {
                println!("还没有任务。");
                return Ok(());
            }
            println!("{:<28} {:<14} {:<16} {}", "ID", "名称", "计划", "本地目录");
            for j in jobs {
                println!(
                    "{:<28} {:<14} {:<16} {}",
                    j.id,
                    j.name,
                    j.schedule.describe(),
                    j.local_root.display()
                );
            }
        }
        JobCmd::Remove { id } => {
            ctx.db.delete_job(&id)?;
            println!("已删除任务 {id}（网盘上的历史数据不会自动删除）");
        }
        JobCmd::Run {
            id,
            dry_run,
            verify_remote,
            quiet,
        } => {
            let sink = Arc::new(CliSink::new(quiet));
            let cancel = CancellationToken::new();
            let c = cancel.clone();
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                c.cancel();
            });
            let report = ctx
                .engine
                .run(
                    &id,
                    RunOptions {
                        trigger: Trigger::Manual,
                        dry_run,
                        verify_remote,
                        cancel,
                        ..Default::default()
                    },
                    sink,
                )
                .await?;
            println!(
                "\n结果：{:?} · {}",
                report.status,
                if report.dry_run { "（干跑，未写入）" } else { "" }
            );
            if !report.failures.is_empty() {
                println!("失败 {} 个：", report.failures.len());
                for (p, e) in report.failures.iter().take(20) {
                    println!("  {p}: {e}");
                }
                std::process::exit(2);
            }
        }
        JobCmd::Restore {
            id,
            snapshot,
            to,
            only,
            overwrite,
        } => {
            let sink = Arc::new(CliSink::new(false));
            let report = restore::restore(
                &ctx.engine,
                &id,
                RestoreOptions {
                    snapshot_id: snapshot,
                    dest: to.unwrap_or_default(),
                    only,
                    overwrite,
                    verify: true,
                    cancel: CancellationToken::new(),
                },
                sink,
            )
            .await?;
            println!("{}", restore::summarize(&report));
            if !report.failed.is_empty() {
                for (p, e) in report.failed.iter().take(20) {
                    println!("  ✗ {p}: {e}");
                }
                std::process::exit(2);
            }
        }
    }
    Ok(())
}

fn snapshot_cmd(ctx: Ctx, cmd: SnapshotCmd) -> Result<()> {
    match cmd {
        SnapshotCmd::List { job } => {
            let list = ctx.db.list_snapshots(&job, 50)?;
            if list.is_empty() {
                println!("没有快照。");
                return Ok(());
            }
            println!("{:<30} {:<22} {:<10} {}", "快照", "时间", "状态", "摘要");
            for s in list {
                println!(
                    "{:<30} {:<22} {:<10} {}",
                    s.id,
                    s.created_at.format("%Y-%m-%d %H:%M:%S"),
                    format!("{:?}", s.status),
                    s.stats.summary()
                );
            }
        }
        SnapshotCmd::Show { snapshot } => {
            let (snap, json) = ctx
                .db
                .get_snapshot(&snapshot)?
                .with_context(|| format!("快照不存在: {snapshot}"))?;
            println!("快照 {} · {:?} · {}", snap.id, snap.status, snap.created_at);
            println!("{}", snap.stats.summary());
            if let Some(json) = json {
                let manifest: mysync_core::Manifest = serde_json::from_str(&json)?;
                println!("文件 {} 个，目录 {} 个，删除 {} 个", manifest.entries.len(), manifest.dirs.len(), manifest.deleted.len());
                for e in manifest.entries.iter().take(20) {
                    println!("  {:<50} {:>10}  {}", e.path, util::human_bytes(e.size), &e.blake3[..8.min(e.blake3.len())]);
                }
            }
        }
    }
    Ok(())
}

/// 到期时间：interval 以「上次运行」为锚，daily/weekly 以当前时刻为锚。
fn next_due(job: &Job, last: Option<DateTime<Utc>>, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if !job.enabled {
        return None;
    }
    match &job.schedule {
        Schedule::Manual => None,
        Schedule::Interval { minutes } => {
            Some(last.unwrap_or(now) + Duration::minutes((*minutes).max(1) as i64))
        }
        _ => job.schedule.next_after(last.unwrap_or(now)),
    }
}

async fn daemon(data_dir: Option<PathBuf>, once: bool) -> Result<()> {
    let ctx = build_ctx(data_dir)?;
    let cancel = CancellationToken::new();
    let c = cancel.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        c.cancel();
    });
    println!("守护进程启动，Ctrl-C 退出。");
    loop {
        let now = Utc::now();
        let mut earliest: Option<DateTime<Utc>> = None;
        for job in ctx.db.list_jobs()? {
            let last = ctx
                .db
                .latest_ok_snapshot(&job.id)?
                .map(|(s, _)| s.created_at);
            let due = next_due(&job, last, now);
            let Some(due) = due else { continue };
            if due <= now {
                println!("\n[{}] 开始任务「{}」", now.format("%H:%M:%S"), job.name);
                let sink = Arc::new(CliSink::new(false));
                match ctx
                    .engine
                    .run(
                        &job.id,
                        RunOptions {
                            trigger: Trigger::Scheduled,
                            cancel: cancel.clone(),
                            ..Default::default()
                        },
                        sink,
                    )
                    .await
                {
                    Ok(r) => println!("任务「{}」结束：{:?}", job.name, r.status),
                    Err(e) => eprintln!("任务「{}」失败：{e}", job.name),
                }
            } else if earliest.map(|e| due < e).unwrap_or(true) {
                earliest = Some(due);
            }
        }
        if once {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Ok(());
        }
        let sleep = earliest
            .map(|e| (e - Utc::now()).to_std().unwrap_or_default())
            .unwrap_or(std::time::Duration::from_secs(60))
            .min(std::time::Duration::from_secs(60));
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            _ = tokio::time::sleep(sleep.max(std::time::Duration::from_millis(200))) => {}
        }
    }
}

fn doctor(ctx: Ctx) -> Result<()> {
    println!("MySync 自检");
    println!("数据目录：{}", ctx.paths.data_dir.display());
    println!("数据库：  {}（存在：{}）", ctx.paths.db_path().display(), ctx.paths.db_path().exists());
    let accounts = ctx.db.list_accounts()?;
    let jobs = ctx.db.list_jobs()?;
    println!("账户 {} 个，任务 {} 个", accounts.len(), jobs.len());
    for a in accounts {
        println!(
            "  · {} / {}（{}）",
            a.label,
            a.kind.display_name(),
            a.kind.maturity().label()
        );
    }
    for j in jobs {
        let snaps = ctx.db.count_snapshots(&j.id)?;
        let last = ctx.db.latest_ok_snapshot(&j.id)?;
        println!(
            "  · {} → {}（快照 {}，最近成功：{}）",
            j.name,
            j.remote_root,
            snaps,
            last.map(|(s, _)| s.created_at.format("%Y-%m-%d %H:%M").to_string())
                .unwrap_or_else(|| "从未".into())
        );
    }
    println!("\n网盘支持：");
    for k in ProviderKind::all() {
        println!("  {:<12} {}", k.as_str(), k.maturity().label());
    }
    Ok(())
}
