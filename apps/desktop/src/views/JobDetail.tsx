import { useCallback, useEffect, useState } from "react";
import { open } from "@tauri-apps/plugin-dialog";
import { api, formatBytes, RunFailure, type Job, type Notify, type Snapshot } from "../api";
import type { Live } from "../App";
import { Badge, Field, Modal, Progress } from "../components/ui";

interface Props {
  job: Job;
  live?: Live;
  onClose: () => void;
  onRun: (job: Job, dryRun?: boolean) => void;
  onChanged: () => void;
  notify: Notify;
}

export default function JobDetail(props: Props) {
  const { job } = props;
  const [snapshots, setSnapshots] = useState<Snapshot[]>([]);
  const [restoring, setRestoring] = useState<Snapshot | null>(null);
  const [confirmDelete, setConfirmDelete] = useState(false);
  const [loading, setLoading] = useState(true);

  const load = useCallback(async () => {
    setLoading(true);
    try {
      const list = await api.listSnapshots(job.id, 100);
      setSnapshots(list);
    } catch (e) {
      props.notify("err", String(e));
    } finally {
      setLoading(false);
    }
  }, [job.id]);

  useEffect(() => {
    load();
  }, [load]);

  useEffect(() => {
    if (!props.live?.running) load();
  }, [props.live?.running, load]);

  const running = props.live?.running ?? false;
  const pct =
    props.live && props.live.total > 0
      ? ((props.live.index - 1 + (props.live.size ? Math.min(1, props.live.sent / props.live.size) : 0)) /
          props.live.total) *
        100
      : 0;

  async function removeJob() {
    try {
      await api.deleteJob(job.id);
      props.notify("ok", "任务已删除（网盘上的历史数据未动）");
      props.onChanged();
      props.onClose();
    } catch (e) {
      props.notify("err", String(e));
    }
  }

  return (
    <Modal
      title={job.name}
      subtitle={`${job.localRoot}  →  ${job.remoteRoot}`}
      onClose={props.onClose}
      wide
      footer={
        <>
          <button className="btn btn-danger-ghost" onClick={() => setConfirmDelete(true)}>
            删除任务
          </button>
          <span className="grow" />
          <button className="btn btn-ghost" onClick={() => props.onRun(job, true)} disabled={running || job.readOnly}>
            试运行
          </button>
          <button className="btn btn-primary" onClick={() => props.onRun(job)} disabled={running || job.readOnly}>
            {running ? "正在备份…" : "立即备份"}
          </button>
        </>
      }
    >
      <div className="detail-meta">
        <Meta label="网盘" value={job.providerLabel} />
        <Meta label="计划" value={job.scheduleText} />
        <Meta label="策略" value={job.deleteMode === "versioned" ? "保留历史版本" : "镜像删除"} />
        <Meta label="并行" value={`${job.parallel}`} />
      </div>

      {running && (
        <div className="live-panel">
          <div className="live-line">
            <span className="live-phase">{props.live?.phase ?? "准备"}</span>
            <span className="live-count">
              {props.live?.total ? `${Math.min(props.live.index, props.live.total)}/${props.live.total}` : ""}
            </span>
          </div>
          <Progress value={pct} indeterminate={!props.live?.total} />
          <div className="live-current">{props.live?.current ?? "正在扫描本地文件…"}</div>
          {(props.live?.log.length ?? 0) > 0 && (
            <pre className="live-log">{props.live!.log.slice(-8).join("\n")}</pre>
          )}
        </div>
      )}

      <div className="section-head tight">
        <h3>历史快照</h3>
        <span className="muted">共 {snapshots.length} 份 · 恢复时自动区分当前/历史版本</span>
      </div>

      {loading ? (
        <div className="muted pad">读取中…</div>
      ) : snapshots.length === 0 ? (
        <div className="muted pad">还没有快照。点「立即备份」跑一次。</div>
      ) : (
        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>时间</th>
                <th>状态</th>
                <th className="num">文件</th>
                <th className="num">上传</th>
                <th>摘要</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {snapshots.map((s) => (
                <tr key={s.id}>
                  <td className="mono nowrap">{s.createdAt}</td>
                  <td>
                    <Badge
                      tone={
                        s.status === "ok"
                          ? "ok"
                          : s.status === "failed"
                            ? "err"
                            : s.status === "running"
                              ? "info"
                              : "muted"
                      }
                    >
                      {statusLabel(s.status)}
                    </Badge>
                  </td>
                  <td className="num">{s.totalFiles}</td>
                  <td className="num">{formatBytes(s.uploadedBytes)}</td>
                  <td className="summary-cell" title={s.summary}>
                    {s.summary}
                  </td>
                  <td className="right">
                    <button
                      className="btn btn-ghost small"
                      disabled={s.status !== "ok"}
                      onClick={() => setRestoring(s)}
                    >
                      恢复
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {restoring && (
        <RestoreDialog
          job={job}
          snapshot={restoring}
          onClose={() => setRestoring(null)}
          notify={props.notify}
        />
      )}

      {confirmDelete && (
        <div className="modal-overlay nested" onMouseDown={(e) => e.target === e.currentTarget && setConfirmDelete(false)}>
          <div className="modal compact">
            <header className="modal-head">
              <h2>删除任务？</h2>
              <button className="icon-btn" onClick={() => setConfirmDelete(false)}>
                ×
              </button>
            </header>
            <div className="modal-body">
              <p>任务配置与本地索引会被删除。</p>
              <p className="warn-text">
                网盘上的 <code>{job.remoteRoot}</code> 不会被删除——需要的话请到网盘里手动清理。
              </p>
            </div>
            <footer className="modal-foot">
              <button className="btn btn-ghost" onClick={() => setConfirmDelete(false)}>
                取消
              </button>
              <button className="btn btn-danger" onClick={removeJob}>
                确认删除
              </button>
            </footer>
          </div>
        </div>
      )}
    </Modal>
  );
}

function Meta({ label, value }: { label: string; value: string }) {
  return (
    <div className="meta-item">
      <span>{label}</span>
      <strong>{value}</strong>
    </div>
  );
}

function statusLabel(s: Snapshot["status"]) {
  return s === "ok" ? "成功" : s === "failed" ? "有失败" : s === "running" ? "运行中" : "已取消";
}

function RestoreDialog(props: {
  job: Job;
  snapshot: Snapshot;
  onClose: () => void;
  notify: Notify;
}) {
  const [dest, setDest] = useState("");
  const [only, setOnly] = useState("");
  const [overwrite, setOverwrite] = useState(false);
  const [busy, setBusy] = useState(false);

  async function pick() {
    const dir = await open({ directory: true, multiple: false, title: "恢复到哪个目录" });
    if (typeof dir === "string") setDest(dir);
  }

  async function run() {
    if (!dest) return props.notify("err", "请选择恢复目录");
    setBusy(true);
    try {
      const rep = await api.restoreSnapshot({
        jobId: props.job.id,
        snapshotId: props.snapshot.id,
        dest,
        only: only.trim() || null,
        overwrite,
      });
      props.notify(rep.failedFiles > 0 ? "err" : "ok", rep.message);
      props.onClose();
    } catch (e) {
      props.notify(e instanceof RunFailure && e.status === "cancelled" ? "info" : "err", String(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="modal-overlay nested">
      <div className="modal compact">
        <header className="modal-head">
          <div>
            <h2>恢复快照</h2>
            <p>
              {props.snapshot.createdAt} · {props.snapshot.totalFiles} 个文件
            </p>
          </div>
          <button className="icon-btn" onClick={props.onClose} disabled={busy}>
            ×
          </button>
        </header>
        <div className="modal-body">
          <Field label="恢复到" hint="不会写入原备份目录，除非你手动选它" required>
            <div className="input-row">
              <input className="input mono" value={dest} onChange={(e) => setDest(e.target.value)} placeholder="选择目录" />
              <button className="btn btn-ghost" onClick={pick}>
                选择…
              </button>
            </div>
          </Field>
          <Field label="只恢复子目录（可选）" hint="例如 photos/2024；留空 = 全部">
            <input className="input mono" value={only} onChange={(e) => setOnly(e.target.value)} placeholder="docs/photos" />
          </Field>
          <label className="checkline">
            <input type="checkbox" checked={overwrite} onChange={(e) => setOverwrite(e.target.checked)} />
            覆盖目标目录中已存在的同名文件
          </label>
          <div className="hint-block">
            恢复会校验 BLAKE3；被改过或删除的文件会自动从 <code>.mysync/versions</code> 取旧内容。
          </div>
        </div>
        <footer className="modal-foot">
          <button className="btn btn-ghost" onClick={() => {
            if (!busy) { props.onClose(); return; }
            api.cancelJob(props.job.id).then(() => props.notify("info", "已请求停止恢复，正在收尾…")).catch(e => props.notify("err", String(e)));
          }}>
            {busy ? "停止恢复" : "关闭"}
          </button>
          <button className="btn btn-primary" onClick={run} disabled={busy}>
            {busy ? "恢复中…" : "开始恢复"}
          </button>
        </footer>
      </div>
    </div>
  );
}
