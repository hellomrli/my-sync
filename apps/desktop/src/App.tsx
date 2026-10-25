import { useEffect, useMemo, useState } from "react";
import { listen } from "@tauri-apps/api/event";
import {
  api,
  RunFailure,
  type Account,
  type DeviceSummary,
  type EngineEvent,
  type Job,
  type RuntimeRun,
} from "./api";
import JobsView from "./views/JobsView";
import ProvidersView from "./views/ProvidersView";
import SettingsView from "./views/SettingsView";
import JobDetail from "./views/JobDetail";
import SyncView from "./views/SyncView";

export interface Live {
  running: boolean;
  run?: RuntimeRun;
  phase?: string;
  plan?: { uploads: number; updates: number; deletes: number; skips: number; bytes: number };
  index: number;
  total: number;
  current?: string;
  sent: number;
  size: number;
  log: string[];
  error?: string;
}

export type ToastKind = "ok" | "err" | "info";
export interface Toast {
  id: number;
  kind: ToastKind;
  text: string;
}

const PHASE_LABEL: Record<string, string> = {
  connect: "连接网盘",
  scan: "扫描本地",
  plan: "比对差异",
  transfer: "上传中",
  manifest: "写入快照",
  prune: "清理旧版本",
};

const EMPTY_LIVE: Live = {
  running: false,
  index: 0,
  total: 0,
  sent: 0,
  size: 0,
  log: [],
};

export default function App() {
  const [view, setView] = useState<"jobs" | "sync" | "providers" | "settings">("jobs");
  const [jobs, setJobs] = useState<Job[]>([]);
  const [accounts, setAccounts] = useState<Account[]>([]);
  const [summary, setSummary] = useState<DeviceSummary | null>(null);
  const [live, setLive] = useState<Record<string, Live>>({});
  const [detailId, setDetailId] = useState<string | null>(null);
  const [toasts, setToasts] = useState<Toast[]>([]);
  const [loading, setLoading] = useState(true);

  const notify = (kind: ToastKind, text: string) => {
    const id = Date.now() + Math.random();
    setToasts((prev) => [...prev, { id, kind, text }]);
    window.setTimeout(() => setToasts((prev) => prev.filter((t) => t.id !== id)), 4200);
  };

  async function refresh() {
    try {
      const [j, a, s, runs] = await Promise.all([
        api.listJobs(),
        api.listAccounts(),
        api.deviceSummary(),
        api.listRuns(),
      ]);
      setJobs(j);
      setAccounts(a);
      setSummary(s);
      setLive(old => {
        const next = { ...old };
        const seen = new Set<string>();
        for (const run of runs) {
          if (seen.has(run.task_id)) continue;
          seen.add(run.task_id);
          next[run.task_id] = { ...(old[run.task_id] ?? EMPTY_LIVE), running: run.status === "running", run, error: run.error ?? undefined };
        }
        return next;
      });
    } catch (e) {
      notify("err", String(e));
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    refresh();
    const timer = window.setInterval(refresh, 5000);
    return () => window.clearInterval(timer);
  }, []);

  useEffect(() => {
    const unlisten = listen<EngineEvent>("mysync://event", (evt) => {
      const ev = evt.payload;
      if (!("job_id" in ev)) return;
      const id = ev.job_id;
      if (ev.type === "job_started") {
        setLive((prev) => ({
          ...prev,
          [id]: { ...EMPTY_LIVE, running: true, phase: "准备", log: [] },
        }));
        return;
      }
      setLive((prev) => applyEvent(prev, ev));
      if (ev.type === "job_finished" || ev.type === "job_failed") {
        refresh();
      }
    });
    return () => {
      unlisten.then((f) => f());
    };
  }, []);

  const detailJob = useMemo(() => jobs.find((j) => j.id === detailId) ?? null, [jobs, detailId]);

  const runJob = async (job: Job, dryRun = false) => {
    notify("info", dryRun ? `试运行「${job.name}」` : `开始备份「${job.name}」`);
    try {
      const report = await api.runJob(job.id, dryRun, false);
      if (report.status !== "ok") notify("err", `${report.status}：${report.summary}`);
      else notify("ok", dryRun ? `试运行完成：${report.summary}` : `完成：${report.summary}`);
    } catch (e) {
      if (e instanceof RunFailure && e.status === "cancelled") notify("info", "任务已取消");
      else notify("err", `运行失败：${e}`);
    } finally {
      setLive((prev) => ({
        ...prev,
        [job.id]: { ...(prev[job.id] ?? EMPTY_LIVE), running: false },
      }));
      refresh();
    }
  };

  const cancelJob = async (job: Job) => {
    try {
      await api.cancelJob(job.id);
      notify("info", "已请求取消，正在收尾…");
    } catch (e) {
      notify("err", String(e));
    }
  };

  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark" />
          <div>
            <div className="brand-name">MySync</div>
            <div className="brand-sub">多端网盘备份</div>
          </div>
        </div>

        <nav className="nav">
          <NavItem active={view === "jobs"} onClick={() => setView("jobs")} icon={<IconBackup />}>
            备份任务
            {jobs.filter((j) => live[j.id]?.running).length > 0 && <span className="dot" />}
          </NavItem>
          <NavItem active={view === "sync"} onClick={() => setView("sync")} icon={<IconBackup />}>双向同步</NavItem>
          <NavItem active={view === "providers"} onClick={() => setView("providers")} icon={<IconCloud />}>
            网盘账户
            <span className="nav-count">{accounts.length}</span>
          </NavItem>
          <NavItem active={view === "settings"} onClick={() => setView("settings")} icon={<IconGear />}>
            设置与帮助
          </NavItem>
        </nav>

        <div className="sidebar-foot">
          <div className="device-chip">
            <span className={`pulse ${summary?.lastRun ? "on" : ""}`} />
            <div>
              <div className="device-name">{summary?.device ?? "本机"}</div>
              <div className="device-sub">
                {summary ? `${summary.jobs} 个任务 · ${summary.snapshots} 份快照` : "加载中…"}
              </div>
            </div>
          </div>
        </div>
      </aside>

      <main className="main">
        <header className="topbar">
          <div>
            <h1>
              {view === "jobs" ? "备份任务" : view === "sync" ? "端点同步" : view === "providers" ? "网盘账户" : "设置与帮助"}
            </h1>
            <p className="topbar-sub">
              {view === "jobs"
                ? "版本化增量备份：本地删除不会误删网盘历史"
                : view === "sync" ? "两端共同基线 · 冲突保留 · 中断重放" : view === "providers"
                  ? "四家首批网盘 + WebDAV 通用协议"
                  : "数据目录、接口状态与已知限制"}
            </p>
          </div>
          <div className="topbar-actions">
            {view === "jobs" && (
              <button className="btn btn-ghost" onClick={refresh}>
                刷新
              </button>
            )}
          </div>
        </header>

        <div className="content">
          {loading ? (
            <div className="empty">正在读取本地索引…</div>
          ) : view === "jobs" ? (
            <JobsView
              jobs={jobs}
              accounts={accounts}
              live={live}
              summary={summary}
              onRun={runJob}
              onCancel={cancelJob}
              onDetail={setDetailId}
              onChanged={refresh}
              notify={notify}
            />
          ) : view === "sync" ? (
            <SyncView accounts={accounts} notify={notify} />
          ) : view === "providers" ? (
            <ProvidersView accounts={accounts} onChanged={refresh} notify={notify} />
          ) : (
            <SettingsView summary={summary} notify={notify} />
          )}
        </div>
      </main>

      {detailJob && (
        <JobDetail
          job={detailJob}
          live={live[detailJob.id]}
          onClose={() => setDetailId(null)}
          onRun={runJob}
          onChanged={refresh}
          notify={notify}
        />
      )}

      <div className="toast-host">
        {toasts.map((t) => (
          <div key={t.id} className={`toast ${t.kind}`}>
            {t.text}
          </div>
        ))}
      </div>
    </div>
  );
}

function NavItem(props: {
  active: boolean;
  onClick: () => void;
  icon: React.ReactNode;
  children: React.ReactNode;
}) {
  return (
    <button className={`nav-item ${props.active ? "active" : ""}`} onClick={props.onClick}>
      <span className="nav-icon">{props.icon}</span>
      <span className="nav-label">{props.children}</span>
    </button>
  );
}

const IconBackup = () => (
  <svg viewBox="0 0 20 20" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="1.6">
    <path d="M4 6.5A2.5 2.5 0 0 1 6.5 4h7A2.5 2.5 0 0 1 16 6.5v7a2.5 2.5 0 0 1-2.5 2.5h-7A2.5 2.5 0 0 1 4 13.5z" />
    <path d="M10 7v6M7.5 10.5 10 13l2.5-2.5" />
  </svg>
);
const IconCloud = () => (
  <svg viewBox="0 0 20 20" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="1.6">
    <path d="M6 14.5a3 3 0 0 1-.4-5.98A4 4 0 0 1 13.4 8.1 3.25 3.25 0 0 1 14 14.5z" />
  </svg>
);
const IconGear = () => (
  <svg viewBox="0 0 20 20" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="1.6">
    <circle cx="10" cy="10" r="2.6" />
    <path d="M10 3v1.6M10 15.4V17M3 10h1.6M15.4 10H17M4.9 4.9l1.2 1.2M13.9 13.9l1.2 1.2M15.1 4.9l-1.2 1.2M6.1 13.9l-1.2 1.2" />
  </svg>
);

function applyEvent(prev: Record<string, Live>, ev: EngineEvent): Record<string, Live> {
  if (ev.type === "job_started") {
    return { ...prev, [ev.job_id]: { ...EMPTY_LIVE, running: true, phase: "准备", log: [] } };
  }
  const id = ev.job_id;
  const cur = prev[id] ?? EMPTY_LIVE;
  switch (ev.type) {
    case "phase":
      return { ...prev, [id]: { ...cur, phase: PHASE_LABEL[ev.phase] ?? ev.phase } };
    case "scan_progress":
      return { ...prev, [id]: { ...cur, phase: `扫描 ${ev.files} 个文件`, size: ev.bytes } };
    case "plan_ready":
      return {
        ...prev,
        [id]: {
          ...cur,
          plan: {
            uploads: ev.uploads,
            updates: ev.updates,
            deletes: ev.deletes,
            skips: ev.skips,
            bytes: ev.bytes,
          },
          total: ev.uploads + ev.updates,
        },
      };
    case "file_started":
      return {
        ...prev,
        [id]: { ...cur, index: ev.index, total: ev.total, current: ev.path, sent: 0, size: ev.size },
      };
    case "file_progress":
      return { ...prev, [id]: { ...cur, current: ev.path, sent: ev.sent, size: ev.total || cur.size } };
    case "file_finished":
      return prev;
    case "file_failed":
      return { ...prev, [id]: { ...cur, log: [...cur.log.slice(-200), `✗ ${ev.path}：${ev.error}`] } };
    case "snapshot_saved":
      return { ...prev, [id]: { ...cur, phase: "快照已写入" } };
    case "job_finished":
      return { ...prev, [id]: { ...cur, running: false, phase: "完成", sent: cur.size } };
    case "job_failed":
      return { ...prev, [id]: { ...cur, running: false, error: ev.error } };
    case "log":
      return { ...prev, [id]: { ...cur, log: [...cur.log.slice(-200), ev.message] } };
    default:
      return prev;
  }
}
