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

export const api = {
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
    invoke<RunReport>("run_job", { jobId, dryRun, verifyRemote }),
  cancelJob: (jobId: string) => invoke<void>("cancel_job", { jobId }),
  restoreSnapshot: (args: {
    jobId: string;
    snapshotId: string | null;
    dest: string;
    only?: string | null;
    overwrite: boolean;
  }) => invoke<RestoreReport>("restore_snapshot", args),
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
