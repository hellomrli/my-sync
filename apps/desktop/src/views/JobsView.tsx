import { useEffect, useState } from "react";
import { open } from "@tauri-apps/plugin-dialog";
import {
  api,
  formatBytes,
  relTime,
  runStatusLabel,
  type Account,
  type CreateJobInput,
  type DeviceSummary,
  type Job,
  type Notify,
  type RemoteEntry,
} from "../api";
import type { Live } from "../App";
import { Badge, Empty, Field, Modal, Progress } from "../components/ui";
import RepositoryImport from "./RepositoryImport";

interface Props {
  jobs: Job[];
  live: Record<string, Live>;
  summary: DeviceSummary | null;
  accounts: Account[];
  onRun: (job: Job, dryRun?: boolean) => void;
  onCancel: (job: Job) => void;
  onDetail: (id: string) => void;
  onChanged: () => void;
  notify: Notify;
}

export default function JobsView(props: Props) {
  const [creating, setCreating] = useState(false);
  const [importing, setImporting] = useState(false);

  return (
    <div className="stack">
      <section className="summary-band">
        <div className="summary-item">
          <span className="summary-label">任务</span>
          <strong>{props.summary?.jobs ?? props.jobs.length}</strong>
        </div>
        <div className="summary-item">
          <span className="summary-label">快照</span>
          <strong>{props.summary?.snapshots ?? 0}</strong>
        </div>
        <div className="summary-item">
          <span className="summary-label">最近备份</span>
          <strong>{relTime(props.summary?.lastRun)}</strong>
        </div>
        <div className="summary-item wide">
          <span className="summary-label">保护策略</span>
          <strong className="muted-strong">改动/删除的旧文件进 .mysync/versions，可随时回溯</strong>
        </div>
      </section>

      <div className="section-head">
        <h2>任务列表</h2>
        <div className="section-actions">
          <button className="btn btn-ghost" onClick={() => setImporting(true)}>从网盘导入历史</button>
          <button className="btn btn-primary" onClick={() => setCreating(true)}>
            ＋ 新建任务
          </button>
        </div>
      </div>

      {props.jobs.length === 0 ? (
        <Empty
          title="还没有备份任务"
          hint={
            props.accounts.length === 0
              ? "先到「网盘账户」添加一个网盘，再回来创建任务。"
              : "选择一个本地文件夹，设定计划，剩下的交给 MySync。"
          }
          action={
            <button className="btn btn-primary" onClick={() => setCreating(true)}>
              创建第一个任务
            </button>
          }
        />
      ) : (
        <div className="job-grid">
          {props.jobs.map((job) => (
            <JobCard
              key={job.id}
              job={job}
              live={props.live[job.id]}
              onRun={props.onRun}
              onCancel={props.onCancel}
              onDetail={props.onDetail}
            />
          ))}
        </div>
      )}

      {creating && (
        <NewJobModal
          accounts={props.accounts}
          onClose={() => setCreating(false)}
          onCreated={() => {
            setCreating(false);
            props.onChanged();
            props.notify("ok", "任务已创建，建议先「试运行」看一遍计划");
          }}
          notify={props.notify}
        />
      )}
      {importing && <RepositoryImport accounts={props.accounts} notify={props.notify} onClose={() => setImporting(false)} onImported={() => { setImporting(false); props.onChanged(); }} />}
    </div>
  );
}

function JobCard(props: {
  job: Job;
  live?: Live;
  onRun: (job: Job, dryRun?: boolean) => void;
  onCancel: (job: Job) => void;
  onDetail: (id: string) => void;
}) {
  const { job, live } = props;
  const running = live?.running ?? false;
  const status = live?.run?.status ?? job.lastSnapshot?.status;
  const pct =
    live && live.total > 0
      ? ((live.index - 1 + (live.size ? Math.min(1, live.sent / live.size) : 0)) / live.total) * 100
      : 0;

  return (
    <article className={`job-card ${running ? "running" : ""}`}>
      <header className="job-card-head">
        <div className="job-title" title={job.name}>
          {job.name}
        </div>
        {running ? (
          <Badge tone="info">运行中</Badge>
        ) : job.readOnly ? <Badge tone="info">只读历史</Badge> : !job.localExists ? (
          <Badge tone="err">目录丢失</Badge>
        ) : status === "cancelled" ? (
          <Badge tone="muted">已取消</Badge>
        ) : status === "interrupted" ? (
          <Badge tone="warn">执行中断</Badge>
        ) : status === "failed" ? (
          <Badge tone="warn">上次有失败</Badge>
        ) : job.lastSnapshot ? (
          <Badge tone="ok">已保护</Badge>
        ) : (
          <Badge tone="muted">未备份</Badge>
        )}
      </header>

      <div className="job-paths">
        <span className="path-chip" title={job.localRoot}>
          {shortPath(job.localRoot)}
        </span>
        <span className="arrow">→</span>
        <span className="path-chip remote" title={job.remoteRoot}>
          {job.remoteRoot}
        </span>
      </div>

      <div className="job-meta">
        <span>{job.providerLabel}</span>
        <span className="sep">·</span>
        <span>{job.scheduleText}</span>
        <span className="sep">·</span>
        <span>{job.deleteMode === "versioned" ? "保留历史" : "镜像删除"}</span>
      </div>

      {running ? (
        <div className="live-block">
          <div className="live-line">
            <span className="live-phase">{live?.phase ?? "准备"}</span>
            <span className="live-count">
              {live?.total ? `${Math.min(live.index, live.total)}/${live.total}` : ""}
            </span>
          </div>
          <Progress value={pct} indeterminate={!live?.total} />
          {live?.current && <div className="live-current">{live.current}</div>}
        </div>
      ) : job.lastSnapshot ? (
        <div className="job-last">
          <div className="job-last-main">
            {relTime(job.lastSnapshot.createdAt)} · {job.lastSnapshot.totalFiles} 个文件 /{" "}
            {formatBytes(job.lastSnapshot.uploadedBytes)}
          </div>
          <div className="job-last-sub">{job.lastSnapshot.summary}</div>
        </div>
      ) : (
        <div className="job-last muted">尚未执行过备份</div>
      )}
      {!running && live?.run && <p className={status === "failed" || status === "interrupted" ? "error-text" : "muted"}>
        最近{live.run.kind === "restore" ? "恢复" : "运行"}：{runStatusLabel(live.run.status)}{live.run.error ? ` · ${live.run.error}` : ""}
      </p>}

      <footer className="job-card-foot">
        {running ? (
          <button className="btn btn-ghost" onClick={() => props.onCancel(job)}>
            取消
          </button>
        ) : (
          <button
            className="btn btn-primary"
            onClick={() => props.onRun(job)}
            disabled={!job.localExists || job.readOnly}
          >
            立即备份
          </button>
        )}
        <button className="btn btn-ghost" onClick={() => props.onRun(job, true)} disabled={running || job.readOnly}>
          试运行
        </button>
        <button className="btn btn-ghost" onClick={() => props.onDetail(job.id)}>
          快照 {job.snapshotCount > 0 ? `(${job.snapshotCount})` : ""}
        </button>
      </footer>
    </article>
  );
}

function shortPath(p: string): string {
  const home = p.replace(/^\/home\/[^/]+/, "~").replace(/^\/Users\/[^/]+/, "~");
  return home.length > 34 ? `…${home.slice(-33)}` : home;
}

// ---------------- 新建任务 ----------------

function NewJobModal(props: {
  accounts: Account[];
  onClose: () => void;
  onCreated: () => void;
  notify: Notify;
}) {
  const [name, setName] = useState("");
  const [providerId, setProviderId] = useState(props.accounts[0]?.id ?? "");
  const [localRoot, setLocalRoot] = useState("");
  const [remoteRoot, setRemoteRoot] = useState("");
  const [mode, setMode] = useState<"manual" | "interval" | "daily" | "weekly">("manual");
  const [hours, setHours] = useState(6);
  const [dailyTime, setDailyTime] = useState("03:30");
  const [weeklyDay, setWeeklyDay] = useState(1);
  const [weeklyTime, setWeeklyTime] = useState("03:30");
  const [excludes, setExcludes] = useState("");
  const [deleteMode, setDeleteMode] = useState<"versioned" | "mirror">("versioned");
  const [parallel, setParallel] = useState(3);
  const [pickerOpen, setPickerOpen] = useState(false);
  const [busy, setBusy] = useState(false);

  const schedule =
    mode === "manual"
      ? "manual"
      : mode === "interval"
        ? `${hours}h`
        : mode === "daily"
          ? `daily:${dailyTime}`
          : `weekly:${weeklyDay},${weeklyTime}`;

  const account = props.accounts.find((a) => a.id === providerId);

  async function pickLocal() {
    const dir = await open({ directory: true, multiple: false, title: "选择要备份的文件夹" });
    if (typeof dir === "string") {
      setLocalRoot(dir);
      if (!name) setName(dir.split(/[\\/]/).filter(Boolean).pop() ?? "备份任务");
    }
  }

  async function submit() {
    if (!name.trim()) return props.notify("err", "请填写任务名称");
    if (!providerId) return props.notify("err", "请选择网盘账户");
    if (!localRoot) return props.notify("err", "请选择本地文件夹");
    if (!remoteRoot) return props.notify("err", "请选择网盘目录");
    setBusy(true);
    try {
      const input: CreateJobInput = {
        name,
        providerId,
        localRoot,
        remoteRoot,
        schedule,
        excludes: excludes
          .split(/[\n,]/)
          .map((s) => s.trim())
          .filter(Boolean),
        includes: [],
        deleteMode,
        keepSnapshots: 30,
        parallel,
      };
      await api.createJob(input);
      props.onCreated();
    } catch (e) {
      props.notify("err", String(e));
    } finally {
      setBusy(false);
    }
  }

  if (props.accounts.length === 0) {
    return (
      <Modal title="新建任务" onClose={props.onClose}>
        <Empty title="还没有可用的网盘" hint="先到「网盘账户」页添加一个网盘。" />
      </Modal>
    );
  }

  return (
    <Modal
      title="新建备份任务"
      subtitle="本地 → 网盘，按计划生成版本化快照"
      onClose={props.onClose}
      wide
      footer={
        <>
          <button className="btn btn-ghost" onClick={props.onClose}>
            取消
          </button>
          <button className="btn btn-primary" onClick={submit} disabled={busy}>
            {busy ? "创建中…" : "创建任务"}
          </button>
        </>
      }
    >
      <div className="form-grid">
        <Field label="任务名称" required>
          <input
            className="input"
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder="例如：笔记本文档"
          />
        </Field>

        <Field label="网盘账户" required>
          <select className="input" value={providerId} onChange={(e) => setProviderId(e.target.value)}>
            {props.accounts.map((a) => (
              <option key={a.id} value={a.id}>
                {a.label} · {a.kindLabel}
              </option>
            ))}
          </select>
        </Field>
      </div>

      <div className="form-grid">
        <Field label="本地文件夹" required hint="只备份这个目录下的内容">
          <div className="input-row">
            <input
              className="input mono"
              value={localRoot}
              onChange={(e) => setLocalRoot(e.target.value)}
              placeholder="选择或粘贴路径"
            />
            <button className="btn btn-ghost" onClick={pickLocal}>
              选择…
            </button>
          </div>
        </Field>

        <Field label="网盘目录" required hint="任务数据会写在该目录下的 current/ 与 .mysync/">
          <div className="input-row">
            <input
              className="input mono"
              value={remoteRoot}
              onChange={(e) => setRemoteRoot(e.target.value)}
              placeholder="/backups/laptop"
            />
            <button
              className="btn btn-ghost"
              onClick={() => setPickerOpen(true)}
              disabled={!account}
            >
              浏览…
            </button>
          </div>
        </Field>
      </div>

      <div className="form-grid">
        <Field label="备份计划">
          <div className="seg">
            {(
              [
                ["manual", "手动"],
                ["interval", "每隔几小时"],
                ["daily", "每天"],
                ["weekly", "每周"],
              ] as const
            ).map(([k, label]) => (
              <button
                key={k}
                className={`seg-item ${mode === k ? "active" : ""}`}
                onClick={() => setMode(k)}
              >
                {label}
              </button>
            ))}
          </div>
          <div className="schedule-extra">
            {mode === "interval" && (
              <label className="inline-field">
                每
                <input
                  className="input tiny"
                  type="number"
                  min={1}
                  max={168}
                  value={hours}
                  onChange={(e) => setHours(Math.max(1, Number(e.target.value)))}
                />
                小时
              </label>
            )}
            {mode === "daily" && (
              <label className="inline-field">
                每天
                <input
                  className="input tiny"
                  type="time"
                  value={dailyTime}
                  onChange={(e) => setDailyTime(e.target.value)}
                />
              </label>
            )}
            {mode === "weekly" && (
              <label className="inline-field">
                每周
                <select
                  className="input tiny"
                  value={weeklyDay}
                  onChange={(e) => setWeeklyDay(Number(e.target.value))}
                >
                  {["一", "二", "三", "四", "五", "六", "日"].map((d, i) => (
                    <option key={d} value={i + 1}>
                      周{d}
                    </option>
                  ))}
                </select>
                <input
                  className="input tiny"
                  type="time"
                  value={weeklyTime}
                  onChange={(e) => setWeeklyTime(e.target.value)}
                />
              </label>
            )}
            <span className="schedule-preview">将写入：{schedule}</span>
          </div>
        </Field>

        <Field label="删除策略" hint="本机删除后，网盘旧版本是否保留">
          <div className="seg">
            <button
              className={`seg-item ${deleteMode === "versioned" ? "active" : ""}`}
              onClick={() => setDeleteMode("versioned")}
            >
              保留历史版本（推荐）
            </button>
            <button
              className={`seg-item ${deleteMode === "mirror" ? "active" : ""}`}
              onClick={() => setDeleteMode("mirror")}
            >
              镜像删除
            </button>
          </div>
        </Field>
      </div>

      <div className="form-grid">
        <Field label="排除规则" hint="每行一条，gitignore 语法，例如 node_modules、*.tmp、.git">
          <textarea
            className="input textarea mono"
            rows={4}
            value={excludes}
            onChange={(e) => setExcludes(e.target.value)}
            placeholder={"node_modules\n.git\n*.tmp\n.DS_Store"}
          />
        </Field>

        <Field label="并行上传数" hint="网络差时调小；1–8">
          <input
            className="input"
            type="number"
            min={1}
            max={8}
            value={parallel}
            onChange={(e) => setParallel(Math.max(1, Math.min(8, Number(e.target.value))))}
          />
          <div className="hint-block">
            快照保留：最近 30 份。旧版本按内容哈希存放，恢复时自动定位。
          </div>
        </Field>
      </div>

      {pickerOpen && account && (
        <RemotePicker
          accountId={account.id}
          initial={remoteRoot || "/"}
          onClose={() => setPickerOpen(false)}
          onPick={(p) => {
            setRemoteRoot(p);
            setPickerOpen(false);
          }}
        />
      )}
    </Modal>
  );
}

// ---------------- 网盘目录选择 ----------------

function RemotePicker(props: {
  accountId: string;
  initial: string;
  onClose: () => void;
  onPick: (path: string) => void;
}) {
  const [path, setPath] = useState(props.initial);
  const [entries, setEntries] = useState<RemoteEntry[]>([]);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setErr(null);
    api
      .browseRemote(props.accountId, path)
      .then((list) => alive && setEntries(list))
      .catch((e) => alive && setErr(String(e)))
      .finally(() => alive && setLoading(false));
    return () => {
      alive = false;
    };
  }, [path, props.accountId]);

  const segments = path.split("/").filter(Boolean);

  return (
    <div className="modal-overlay nested" onMouseDown={(e) => e.target === e.currentTarget && props.onClose()}>
      <div className="modal compact">
        <header className="modal-head">
          <div>
            <h2>选择网盘目录</h2>
            <div className="crumbs">
              <button className="crumb" onClick={() => setPath("/")}>
                根目录
              </button>
              {segments.map((s, i) => (
                <span key={`${s}-${i}`} className="crumb-wrap">
                  <span className="crumb-sep">/</span>
                  <button className="crumb" onClick={() => setPath("/" + segments.slice(0, i + 1).join("/"))}>
                    {s}
                  </button>
                </span>
              ))}
            </div>
          </div>
          <button className="icon-btn" onClick={props.onClose}>
            ×
          </button>
        </header>
        <div className="modal-body picker-body">
          {path !== "/" && (
            <button
              className="picker-row up"
              onClick={() => setPath("/" + segments.slice(0, -1).join("/"))}
            >
              ↩ 上一级
            </button>
          )}
          {loading && <div className="picker-hint">读取中…</div>}
          {err && <div className="picker-error">{err}</div>}
          {!loading &&
            entries
              .filter((e) => e.kind === "dir")
              .map((e) => (
                <button key={e.path} className="picker-row" onClick={() => setPath(e.path)}>
                  <span className="folder-icon">▸</span>
                  {e.name}
                </button>
              ))}
          {!loading && !err && entries.filter((e) => e.kind === "dir").length === 0 && (
            <div className="picker-hint">这个目录下没有子文件夹</div>
          )}
        </div>
        <footer className="modal-foot">
          <span className="picker-path mono">{path}</span>
          <button className="btn btn-primary" onClick={() => props.onPick(path)}>
            选择此目录
          </button>
        </footer>
      </div>
    </div>
  );
}
