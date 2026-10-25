//! mysync 命令行：不依赖 UI 即可完成配置、备份、恢复与守护调度。

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use mysync_core::{util, Event, EventSink, ProviderKind, Trigger};
use mysync_engine::{restore, RestoreOptions, RunOptions};
use mysync_providers::{credential_fields, extra_fields};
use mysync_runtime::{AddAccountInput, CreateJobInput, Runtime};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(
    name = "mysync",
    version,
    about = "多端网盘备份：版本化快照 · 断点续传 · 可回溯恢复"
)]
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
    /// 两端同步（本地/网盘/网盘到网盘）
    Sync {
        #[command(subcommand)]
        cmd: SyncCmd,
    },
    /// 发现及只读导入远端备份仓库
    Repository {
        #[command(subcommand)]
        cmd: RepositoryCmd,
    },
    /// 可选控制中枢与工作台（不传输文件）
    Hub {
        #[command(subcommand)]
        cmd: HubCmd,
    },
    /// 授权当前终端接受中枢命令
    Agent {
        #[command(subcommand)]
        cmd: AgentCmd,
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
    /// 创建同步端点目录（不启动任何任务）
    Mkdir { id: String, path: String },
}

#[derive(Subcommand)]
enum SyncCmd {
    Add {
        #[arg(long)]
        name: String,
        /// local:/absolute/path 或 cloud:ACCOUNT_ID:/folder
        #[arg(long)]
        left: String,
        #[arg(long)]
        right: String,
        /// 加入其它终端已建立的数据集 ID
        #[arg(long)]
        dataset: Option<String>,
        #[arg(long, default_value = "bidirectional")]
        mode: String,
        #[arg(long, default_value = "manual")]
        schedule: String,
        /// 弱接口必须保证运行时无其它客户端/终端写入
        #[arg(long)]
        exclusive_access: bool,
    },
    List,
    Run {
        id: String,
        #[arg(long)]
        dry_run: bool,
    },
    Status {
        id: String,
    },
    Remove {
        id: String,
    },
    /// 将未完成日志和暂存内容保留到 recovery 后，允许重新规划
    Replan {
        id: String,
        #[arg(long)]
        preserve_and_replan: bool,
    },
    /// 查看云端数据集 ID 和写锁（side: left 或 right）
    Inspect {
        id: String,
        #[arg(long, default_value = "right")]
        side: String,
    },
    /// 只有已停止旧执行节点才能解除崩溃遗留锁
    Unlock {
        id: String,
        #[arg(long, default_value = "right")]
        side: String,
        #[arg(long)]
        writer_id: String,
        #[arg(long)]
        fenced: bool,
    },
}

#[derive(Subcommand)]
enum RepositoryCmd {
    Discover {
        account: String,
        #[arg(long, default_value = "/")]
        root: String,
    },
    Import {
        account: String,
        #[arg(long)]
        root: String,
        #[arg(long)]
        to: PathBuf,
    },
}

#[derive(Subcommand)]
enum HubCmd {
    Serve {
        #[arg(long, default_value = "127.0.0.1:8787")]
        bind: std::net::SocketAddr,
        #[arg(long)]
        admin_token_file: Option<PathBuf>,
        /// 非回环监听必须置于 HTTPS 反向代理/安全专网之后
        #[arg(long)]
        behind_tls_proxy: bool,
    },
}

#[derive(Subcommand)]
enum AgentCmd {
    Configure {
        #[arg(long)]
        url: String,
        #[arg(long)]
        token_file: PathBuf,
        #[arg(long = "allow")]
        allowed_tasks: Vec<String>,
        #[arg(long)]
        allow_insecure_http: bool,
    },
    Run,
    Status,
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
    Remove {
        id: String,
    },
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
    List {
        job: String,
    },
    /// 打印某快照的清单摘要
    Show {
        snapshot: String,
    },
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
                snapshots,
                versions,
                ..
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
            Event::Log { level, message, .. } if !self.quiet && level != "debug" => {
                eprintln!("[{level}] {message}");
            }
            _ => {}
        }
    }
}

fn shorten(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        format!(
            "…{}",
            s.chars()
                .rev()
                .take(n - 1)
                .collect::<String>()
                .chars()
                .rev()
                .collect::<String>()
        )
    }
}

// ---------------- 组装 ----------------

type Ctx = Runtime;

fn build_ctx(data_dir: Option<PathBuf>) -> Result<Ctx> {
    Ok(Runtime::open(data_dir)?)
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
        Cmd::Sync { cmd } => sync_cmd(build_ctx(cli.data_dir)?, cmd).await?,
        Cmd::Repository { cmd } => repository_cmd(build_ctx(cli.data_dir)?, cmd).await?,
        Cmd::Hub { cmd } => hub_cmd(build_ctx(cli.data_dir)?, cmd).await?,
        Cmd::Agent { cmd } => agent_cmd(build_ctx(cli.data_dir)?, cmd).await?,
        Cmd::Daemon { once } => daemon(cli.data_dir, once).await?,
        Cmd::Doctor => doctor(build_ctx(cli.data_dir)?)?,
    }
    Ok(())
}

async fn provider_cmd(ctx: Ctx, cmd: ProviderCmd) -> Result<()> {
    match cmd {
        ProviderCmd::Mkdir { id, path } => {
            let path = mysync_core::path::normalize_remote(&path)?;
            let (_lock, provider) = ctx.provider(&id)?;
            provider.ensure_dir(&path).await?;
            println!("目录已就绪：{path}");
        }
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
                    if f.help.is_empty() {
                        String::new()
                    } else {
                        format!("  // {}", f.help)
                    }
                );
            }
            println!("\n其它字段：");
            for f in extra_fields(kind) {
                let flag = if f.key == "endpoint" {
                    "--endpoint"
                } else {
                    "--extra"
                };
                println!("  {flag} {}=<{}>  // {}", f.key, f.label, f.help);
            }
        }
        ProviderCmd::Add(a) => {
            let kind = parse_kind(&a.kind)?;
            let account = ctx.add_account(AddAccountInput {
                kind: a.kind,
                label: a.label,
                endpoint: a.endpoint,
                secrets: parse_kv(&a.secrets)?.into_iter().collect(),
                extras: parse_kv(&a.extras)?.into_iter().collect(),
            })?;
            println!(
                "已添加 {}（{}），账户 ID：{}",
                account.label,
                kind.display_name(),
                account.id
            );
            println!("下一步：mysync provider test {}", account.id);
        }
        ProviderCmd::List => {
            let accounts = ctx.db.list_accounts()?;
            if accounts.is_empty() {
                println!("还没有网盘账户。用 `mysync provider add` 添加。");
                return Ok(());
            }
            println!("{:<28} {:<12} {:<10} 名称", "ID", "类型", "状态");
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
            ctx.delete_account(&id)?;
            println!("已删除账户 {id}（凭据一并清除）");
        }
        ProviderCmd::Test { id } => {
            let account = ctx
                .db
                .get_account(&id)?
                .with_context(|| format!("账户不存在: {id}"))?;
            let (_lock, provider) = ctx.provider(&id)?;
            let caps = provider.capabilities();
            println!(
                "{} / {}（{}）",
                account.label,
                account.kind.display_name(),
                account.kind.maturity().label()
            );
            println!(
                "能力：{}",
                if caps.badges().is_empty() {
                    "基础".into()
                } else {
                    caps.badges().join(" · ")
                }
            );
            if let Some(q) = provider.quota().await? {
                println!(
                    "容量：{} / {}",
                    util::human_bytes(q.used),
                    util::human_bytes(q.total)
                );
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
            let job = ctx.create_job(CreateJobInput {
                name: a.name,
                provider_id: a.provider,
                local_root: a.local.to_string_lossy().into_owned(),
                remote_root: a.remote,
                schedule: a.schedule,
                excludes: a.excludes,
                includes: a.includes,
                delete_mode: a.delete_mode,
                keep_snapshots: a.keep_snapshots,
                parallel: a.parallel,
            })?;
            println!("仓库独立目录：{}", job.remote_root);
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
            println!("{:<28} {:<14} {:<16} 本地目录", "ID", "名称", "计划");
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
            ctx.delete_job(&id)?;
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
                .run_backup(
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
                if report.dry_run {
                    "（干跑，未写入）"
                } else {
                    ""
                }
            );
            if report.status != mysync_core::SnapshotStatus::Ok {
                println!("失败 {} 个：", report.failures.len());
                for (p, e) in report.failures.iter().take(20) {
                    println!("  {p}: {e}");
                }
                bail!("任务没有成功完成");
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
            let report = ctx
                .restore(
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
                bail!("任务没有成功完成");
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
            println!("{:<30} {:<22} {:<10} 摘要", "快照", "时间", "状态");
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
                println!(
                    "文件 {} 个，目录 {} 个，删除 {} 个",
                    manifest.entries.len(),
                    manifest.dirs.len(),
                    manifest.deleted.len()
                );
                for e in manifest.entries.iter().take(20) {
                    println!(
                        "  {:<50} {:>10}  {}",
                        e.path,
                        util::human_bytes(e.size),
                        &e.blake3[..8.min(e.blake3.len())]
                    );
                }
            }
        }
    }
    Ok(())
}

async fn daemon(data_dir: Option<PathBuf>, once: bool) -> Result<()> {
    let ctx = build_ctx(data_dir)?;
    let cancel = CancellationToken::new();
    let c = cancel.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        c.cancel();
    });
    let sink = Arc::new(CliSink::new(false));
    if once {
        let results = ctx.run_due(sink, cancel).await?;
        println!("{}", serde_json::to_string_pretty(&results)?);
        if results
            .iter()
            .any(|r| r.status != mysync_runtime::RunStatus::Ok)
        {
            bail!("到期任务未全部成功");
        }
    } else {
        println!("守护进程启动，Ctrl-C 退出。");
        ctx.serve_scheduler(sink, cancel).await;
    }
    Ok(())
}

fn doctor(ctx: Ctx) -> Result<()> {
    println!("MySync 自检");
    println!("设备 ID：{}", ctx.db.device_id()?);
    println!("数据目录：{}", ctx.paths.data_dir.display());
    println!(
        "数据库：  {}（存在：{}）",
        ctx.paths.db_path().display(),
        ctx.paths.db_path().exists()
    );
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

fn interrupt_token() -> CancellationToken {
    let token = CancellationToken::new();
    let cancel = token.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        cancel.cancel();
    });
    token
}

fn endpoint(input: &str) -> Result<mysync_core::sync::EndpointLocation> {
    use mysync_core::sync::EndpointLocation;
    if let Some(root) = input.strip_prefix("local:") {
        return Ok(EndpointLocation::Local { root: root.into() });
    }
    if let Some((account_id, root)) = input
        .strip_prefix("cloud:")
        .and_then(|rest| rest.split_once(':'))
    {
        return Ok(EndpointLocation::Cloud {
            account_id: account_id.into(),
            root: root.into(),
        });
    }
    bail!("端点格式：local:/目录 或 cloud:账户ID:/目录")
}

fn cloud_side(task: &mysync_core::sync::SyncTask, side: &str) -> Result<(String, String)> {
    let replica = match side {
        "left" => &task.left,
        "right" => &task.right,
        _ => bail!("side 应为 left 或 right"),
    };
    match &replica.endpoint.location {
        mysync_core::sync::EndpointLocation::Cloud { account_id, root } => {
            Ok((account_id.clone(), root.clone()))
        }
        _ => bail!("该端点不是网盘端点；本地文件锁会在进程退出后自动释放"),
    }
}

async fn sync_cmd(ctx: Ctx, cmd: SyncCmd) -> Result<()> {
    match cmd {
        SyncCmd::Add {
            name,
            left,
            right,
            dataset,
            mode,
            schedule,
            exclusive_access,
        } => {
            let mode = match mode.as_str() {
                "copy" => mysync_core::sync::SyncMode::Copy,
                "mirror" => mysync_core::sync::SyncMode::Mirror,
                "bidirectional" => mysync_core::sync::SyncMode::Bidirectional,
                _ => bail!("mode 应为 copy / mirror / bidirectional"),
            };
            let task = ctx.create_sync_task(mysync_runtime::CreateSyncInput {
                name,
                dataset_id: dataset,
                left: endpoint(&left)?,
                right: endpoint(&right)?,
                mode,
                schedule,
                exclusive_access,
            })?;
            println!("{}", serde_json::to_string_pretty(&task)?);
            println!("先预览：mysync sync run {} --dry-run", task.id);
        }
        SyncCmd::List => println!("{}", serde_json::to_string_pretty(&ctx.list_sync_tasks()?)?),
        SyncCmd::Run { id, dry_run } => {
            let report = ctx
                .run_sync(
                    &id,
                    mysync_runtime::SyncOptions {
                        dry_run,
                        cancel: interrupt_token(),
                    },
                    Arc::new(CliSink::new(false)),
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        SyncCmd::Status { id } => {
            let task = ctx.sync_task(&id)?;
            let baseline = ctx
                .db
                .get_document::<mysync_sync::model::Baseline>("sync_baseline", &id)?;
            let journal = ctx
                .db
                .get_document::<mysync_sync::model::Journal>("sync_journal", &id)?;
            let runs = ctx
                .db
                .list_runs::<mysync_runtime::RunRecord>(Some(&id), 10)?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &serde_json::json!({"task": task, "baseline": baseline, "pending": journal, "runs": runs})
                )?
            );
        }
        SyncCmd::Remove { id } => ctx.delete_sync_task(&id)?,
        SyncCmd::Replan {
            id,
            preserve_and_replan,
        } => {
            if !preserve_and_replan {
                bail!("必须显式指定 --preserve-and-replan；它保留日志/暂存文件后重新比较两端");
            }
            println!("保留位置：{:?}", ctx.replan_sync(&id)?);
        }
        SyncCmd::Inspect { id, side } => {
            let (account, root) = cloud_side(&ctx.sync_task(&id)?, &side)?;
            let (_lock, provider) = ctx.provider(&account)?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &mysync_sync::inspect_cloud(provider, &root, &interrupt_token()).await?
                )?
            );
        }
        SyncCmd::Unlock {
            id,
            side,
            writer_id,
            fenced,
        } => {
            if !fenced {
                bail!("请先停止旧执行节点及其上传，再显式指定 --fenced；绝不能只因超时抢锁");
            }
            let _task = ctx.task_lock(&id)?;
            let (account, root) = cloud_side(&ctx.sync_task(&id)?, &side)?;
            let (_lock, provider) = ctx.provider(&account)?;
            mysync_sync::unlock_cloud(provider, &root, &writer_id).await?;
            println!("已解除指定写锁；下一次运行会重放本机未完成日志。");
        }
    }
    Ok(())
}

async fn repository_cmd(ctx: Ctx, cmd: RepositoryCmd) -> Result<()> {
    let cancel = interrupt_token();
    match cmd {
        RepositoryCmd::Discover { account, root } => {
            let (_lock, provider) = ctx.provider(&account)?;
            let repositories =
                mysync_engine::repository::discover(provider.as_ref(), &root, &cancel).await?;
            println!("{}", serde_json::to_string_pretty(&repositories)?);
        }
        RepositoryCmd::Import { account, root, to } => {
            let _config = ctx.task_lock("configuration")?;
            let job = mysync_engine::repository::import(&ctx.engine, &account, &root, to, &cancel)
                .await?;
            println!(
                "只读导入任务 {}；不会接管写入。恢复：mysync job restore {} --to <目录>",
                job.id, job.id
            );
        }
    }
    Ok(())
}

async fn hub_cmd(ctx: Ctx, cmd: HubCmd) -> Result<()> {
    match cmd {
        HubCmd::Serve {
            bind,
            admin_token_file,
            behind_tls_proxy,
        } => {
            if !bind.ip().is_loopback() && !behind_tls_proxy {
                bail!("非回环监听需 --behind-tls-proxy；请在 HTTPS 反向代理或安全专网之后部署");
            }
            let _lock = ctx.task_lock("hub-service")?;
            let token_path =
                admin_token_file.unwrap_or_else(|| ctx.paths.data_dir.join("hub-admin.token"));
            let token = mysync_hub::ensure_admin_token(&token_path)?;
            let db = Arc::new(mysync_index::Db::open(&ctx.paths.data_dir.join("hub.db"))?);
            let hub = mysync_hub::server::Hub::new(db, &token)?;
            println!(
                "工作台：http://{bind}\n管理员令牌文件：{}\n此服务不接收文件数据或网盘凭据。",
                token_path.display()
            );
            mysync_hub::server::serve(hub, bind, interrupt_token()).await?;
        }
    }
    Ok(())
}

async fn agent_cmd(ctx: Ctx, cmd: AgentCmd) -> Result<()> {
    match cmd {
        AgentCmd::Configure {
            url,
            token_file,
            allowed_tasks,
            allow_insecure_http,
        } => {
            let token = std::fs::read_to_string(token_file)?;
            let config = mysync_hub::agent::AgentConfig {
                url,
                device_id: ctx.db.device_id()?,
                allowed_tasks,
                allow_insecure_http,
            };
            mysync_hub::agent::configure(&ctx, config, token.trim())?;
            println!("已保存本地授权。启动执行节点：mysync agent run");
        }
        AgentCmd::Status => {
            let config: Option<mysync_hub::agent::AgentConfig> =
                ctx.db.get_document("hub_agent_config", "self")?;
            println!("{}", serde_json::to_string_pretty(&config)?);
        }
        AgentCmd::Run => {
            let cancel = interrupt_token();
            let agent = mysync_hub::agent::Agent::load(ctx.clone(), cancel.clone())?
                .context("请先运行 agent configure")?;
            let scheduler = ctx.clone();
            let schedule_cancel = cancel.clone();
            let handle = tokio::spawn(async move {
                scheduler
                    .serve_scheduler(Arc::new(CliSink::new(false)), schedule_cancel)
                    .await;
            });
            agent.serve().await?;
            cancel.cancel();
            handle.await?;
        }
    }
    Ok(())
}
