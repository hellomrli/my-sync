import { invoke } from "@tauri-apps/api/core";

export type Maturity = "official" | "unofficial";

export interface Account {
  id: string;
  kind: string;
  kindLabel: string;
  maturity: Maturity;
  maturityLabel: string;
  label: string;
  endpoint: string | null;
  enabled: boolean;
  createdAt: string;
}

export interface Field {
  key: string;
  label: string;
  secret: boolean;
  required: boolean;
  placeholder: string;
  help: string;
}

export interface Schema {
  kind: string;
  displayName: string;
  maturity: Maturity;
  maturityLabel: string;
  credentialFields: Field[];
  extraFields: Field[];
}

export interface Snapshot {
  id: string;
  createdAt: string;
  status: "running" | "ok" | "failed" | "cancelled";
  trigger: string;
  summary: string;
  uploadedFiles: number;
  uploadedBytes: number;
  failedFiles: number;
  totalFiles: number;
  manifestRemote: string;
}

export interface Job {
  id: string;
  name: string;
  providerId: string;
  providerLabel: string;
  providerKind: string;
  localRoot: string;
  remoteRoot: string;
  schedule: string;
  scheduleText: string;
  enabled: boolean;
  deleteMode: "versioned" | "mirror";
  parallel: number;
  localExists: boolean;
  snapshotCount: number;
  lastSnapshot: Snapshot | null;
  readOnly: boolean;
}

export interface RemoteEntry {
  path: string;
  name: string;
  kind: "dir" | "file";
  size: number;
}

export interface ProviderTest {
  ok: boolean;
  message: string;
  capabilities: string[];
  quotaUsed: number | null;
  quotaTotal: number | null;
  entries: RemoteEntry[];
}

export interface Failure {
  path: string;
  error: string;
}

export interface RunReport {
  snapshotId: string;
  status: string;
  summary: string;
  uploadedFiles: number;
  uploadedBytes: number;
  failedFiles: number;
  durationMs: number;
  failures: Failure[];
}

export interface RestoreReport {
  snapshotId: string;
  files: number;
  bytes: number;
  skipped: number;
  failedFiles: number;
  message: string;
}

export interface AppInfo {
  version: string;
  dataDir: string;
  dbPath: string;
  deviceId: string;
}

export type EndpointLocation = { kind: "local"; root: string } | { kind: "cloud"; account_id: string; root: string };
export type SyncMode = "copy" | "mirror" | "bidirectional";
export interface SyncTask {
  id: string;
  name: string;
  dataset: { id: string; name: string };
  left: { endpoint: { location: EndpointLocation } };
  right: { endpoint: { location: EndpointLocation } };
  mode: SyncMode;
  exclusive_access: boolean;
}
export interface SyncInput {
  name: string;
  datasetId: string | null;
  left: EndpointLocation;
  right: EndpointLocation;
  mode: SyncMode;
  schedule: string;
  exclusiveAccess: boolean;
}
export interface RuntimeRun {
  id: string;
  task_id: string;
  kind: "backup" | "restore" | "sync";
  status: "running" | "ok" | "failed" | "cancelled" | "interrupted";
  started_at: string;
  finished_at: string | null;
  error: string | null;
}

export function runStatusLabel(status: RuntimeRun["status"]): string {
  return { running: "运行中", ok: "已完成", failed: "失败", cancelled: "已取消", interrupted: "执行中断" }[status];
}

export class RunFailure extends Error {
  constructor(message: string, readonly status?: RuntimeRun["status"]) { super(message); }
}

export interface SyncReport {
  copied: number;
  deleted: number;
  conflicts: string[];
  dry_run: boolean;
  recovered: boolean;
}
export interface Repository {
  binding: { id: string; owner_device: string; read_only: boolean };
  template: { id: string; name: string; remote_root: string };
}
export interface AgentStatus {
  running: boolean;
  config: { url: string; device_id: string; allowed_tasks: string[] } | null;
}

export interface DeviceSummary {
  jobs: number;
  snapshots: number;
  lastRun: string | null;
  device: string;
}

export interface CreateJobInput {
  name: string;
  providerId: string;
  localRoot: string;
  remoteRoot: string;
  schedule: string;
  excludes: string[];
  includes: string[];
  deleteMode: "versioned" | "mirror";
  keepSnapshots: number;
  parallel: number;
}

export interface AddAccountInput {
  kind: string;
  label: string;
  endpoint: string | null;
  secrets: Record<string, string>;
  extras: Record<string, string>;
}

// ---- 引擎事件（Rust enum，字段为 snake_case）----
export type EngineEvent =
  | { type: "job_started"; job_id: string; job_name: string; snapshot_id: string; provider: string }
  | { type: "phase"; job_id: string; phase: string }
  | { type: "scan_progress"; job_id: string; files: number; bytes: number }
  | {
      type: "plan_ready";
      job_id: string;
      uploads: number;
      updates: number;
      deletes: number;
      skips: number;
      bytes: number;
    }
  | { type: "file_started"; job_id: string; path: string; size: number; index: number; total: number }
  | { type: "file_progress"; job_id: string; path: string; sent: number; total: number }
  | { type: "file_finished"; job_id: string; path: string; status: string }
  | { type: "file_failed"; job_id: string; path: string; error: string }
  | { type: "snapshot_saved"; job_id: string; snapshot_id: string; remote: string }
  | { type: "pruned"; job_id: string; snapshots: number; versions: number }
  | { type: "job_finished"; job_id: string; stats: Record<string, number> }
  | { type: "job_failed"; job_id: string; error: string }
  | { type: "log"; job_id: string; level: string; message: string };

const pendingRuns = new Map<string, string>();

function newRunId(): string {
  const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
  let time = BigInt(Date.now()), prefix = "";
  for (let i = 0; i < 10; i++) { prefix = alphabet[Number(time & 31n)] + prefix; time >>= 5n; }
  return prefix + Array.from(crypto.getRandomValues(new Uint8Array(16)), b => alphabet[b & 31]).join("");
}

async function runTask<T>(taskId: string, command: string, args: Record<string, unknown>): Promise<T> {
  if (pendingRuns.has(taskId)) throw new Error("该任务已在本窗口运行");
  const runId = newRunId();
  // The ID exists before native dispatch, so even an immediate cancel is durable.
  pendingRuns.set(taskId, runId);
  try { return await invoke<T>(command, { ...args, runId }); }
  catch (error) {
    const run = await invoke<RuntimeRun[]>("list_runs", { taskId })
      .then(runs => runs.find(run => run.id === runId)).catch(() => undefined);
    throw new RunFailure(String(error), run?.status);
  }
  finally { pendingRuns.delete(taskId); }
}

export const api = {
  listRuns: (taskId?: string) => invoke<RuntimeRun[]>("list_runs", { taskId: taskId ?? null }),
  listSyncTasks: () => invoke<SyncTask[]>("list_sync_tasks"),
  createSyncTask: (input: SyncInput) => invoke<SyncTask>("create_sync_task", { input }),
  runSyncTask: (id: string, dryRun = false) => runTask<SyncReport>(id, "run_sync_task", { id, dryRun }),
  deleteSyncTask: (id: string) => invoke<void>("delete_sync_task", { id }),
  discoverRepositories: (accountId: string, root: string) => invoke<Repository[]>("discover_repositories", { accountId, root }),
  importRepository: (accountId: string, root: string, dest: string) => invoke<string>("import_repository", { accountId, root, dest }),
  agentStatus: () => invoke<AgentStatus>("agent_status"),
  configureAgent: (url: string, token: string, allowedTasks: string[]) => invoke<void>("configure_agent", { url, token, allowedTasks }),
  startAgent: () => invoke<void>("agent_start"),
  stopAgent: () => invoke<void>("agent_stop"),
  mkdirRemote: (accountId: string, path: string) => invoke<void>("mkdir_remote", { accountId, path }),
  appInfo: () => invoke<AppInfo>("app_info"),
  deviceSummary: () => invoke<DeviceSummary>("device_summary"),
  providerKinds: () => invoke<Schema[]>("provider_kinds"),
  schema: (kind: string) => invoke<Schema>("schema", { kind }),
  listAccounts: () => invoke<Account[]>("list_accounts"),
  addAccount: (input: AddAccountInput) => invoke<Account>("add_account", { input }),
  deleteAccount: (id: string) => invoke<void>("delete_account", { id }),
  testAccount: (id: string) => invoke<ProviderTest>("test_account", { id }),
  browseRemote: (accountId: string, path: string) =>
    invoke<RemoteEntry[]>("browse_remote", { accountId, path }),
  listJobs: () => invoke<Job[]>("list_jobs"),
  createJob: (input: CreateJobInput) => invoke<Job>("create_job", { input }),
  deleteJob: (id: string) => invoke<void>("delete_job", { id }),
  listSnapshots: (jobId: string, limit = 50) =>
    invoke<Snapshot[]>("list_snapshots", { jobId, limit }),
  runJob: (jobId: string, dryRun = false, verifyRemote = false) =>
    runTask<RunReport>(jobId, "run_job", { jobId, dryRun, verifyRemote }),
  cancelJob: (jobId: string) => pendingRuns.has(jobId)
    ? invoke<void>("cancel_run", { runId: pendingRuns.get(jobId) })
    : invoke<void>("cancel_job", { jobId }),
  restoreSnapshot: (args: {
    jobId: string;
    snapshotId: string | null;
    dest: string;
    only?: string | null;
    overwrite: boolean;
  }) => runTask<RestoreReport>(args.jobId, "restore_snapshot", args),
};

export function formatBytes(n: number): string {
  if (!n) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB", "PB"];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

export function relTime(iso: string | null | undefined): string {
  if (!iso) return "从未";
  const t = new Date(iso).getTime();
  if (Number.isNaN(t)) return "—";
  const diff = Date.now() - t;
  if (diff < 60_000) return "刚刚";
  if (diff < 3_600_000) return `${Math.floor(diff / 60_000)} 分钟前`;
  if (diff < 86_400_000) return `${Math.floor(diff / 3_600_000)} 小时前`;
  if (diff < 7 * 86_400_000) return `${Math.floor(diff / 86_400_000)} 天前`;
  return new Date(t).toLocaleDateString("zh-CN");
}

export type Notify = (kind: "ok" | "err" | "info", text: string) => void;
