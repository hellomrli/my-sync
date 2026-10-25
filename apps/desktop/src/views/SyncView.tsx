import { useEffect, useState } from "react";
import { open } from "@tauri-apps/plugin-dialog";
import { api, RunFailure, runStatusLabel, type Account, type EndpointLocation, type Notify, type RuntimeRun, type SyncInput, type SyncTask } from "../api";
import { Badge, Empty, Field, Modal } from "../components/ui";

export default function SyncView({ accounts, notify }: { accounts: Account[]; notify: Notify }) {
  const [tasks, setTasks] = useState<SyncTask[]>([]);
  const [runs, setRuns] = useState<RuntimeRun[]>([]);
  const [creating, setCreating] = useState(false);
  const [busy, setBusy] = useState<string[]>([]);
  async function refresh() {
    const [tasks, runs] = await Promise.all([api.listSyncTasks(), api.listRuns()]);
    setTasks(tasks); setRuns(runs);
  }
  useEffect(() => {
    refresh().catch(e => notify("err", String(e)));
    const timer = window.setInterval(() => refresh().catch(() => {}), 3000);
    return () => window.clearInterval(timer);
  }, []);
  async function run(task: SyncTask, dryRun: boolean) {
    setBusy(old => [...old, task.id]);
    try {
      const report = await api.runSyncTask(task.id, dryRun);
      notify(report.conflicts.length ? "info" : "ok", `${dryRun ? "预览" : "同步完成"}：复制 ${report.copied}，删除 ${report.deleted}，保留冲突 ${report.conflicts.length}${report.recovered ? "（已重放未完成日志）" : ""}`);
    } catch (e) { notify(e instanceof RunFailure && e.status === "cancelled" ? "info" : "err", String(e)); }
    finally { setBusy(old => old.filter(id => id !== task.id)); await refresh(); }
  }
  return <div className="stack">
    <section className="panel"><h2>从一份备份，到两端协作</h2><p className="muted">双向同步比较两端共同基线；两边都改过的文件会保留冲突副本。先预览，再执行。这里不依赖工作台。</p><p className="muted">WebDAV 支持多终端写锁。其它接口需显式选择独占访问：运行期间不能有其它客户端同时写入。端点历史与删除标记不自动清理。</p></section>
    <div className="section-head"><h2>同步关系</h2><button className="btn btn-primary" onClick={() => setCreating(true)}>＋ 新建同步</button></div>
    {!tasks.length ? <Empty title="连接两个端点" hint="本地 ↔ 网盘、网盘 ↔ 网盘，或两个本地目录。网盘端点目录须已存在。" /> : <div className="job-grid">{tasks.map(task => {
      const last = runs.find(r => r.task_id === task.id);
      const running = busy.includes(task.id) || last?.status === "running";
      return <article key={task.id} className={`job-card ${running ? "running" : ""}`}>
        <header className="job-card-head"><div className="job-title">{task.name}</div><Badge tone={running ? "info" : last?.status === "ok" ? "ok" : last ? "warn" : "muted"}>{running ? "运行中" : last ? runStatusLabel(last.status) : "未运行"}</Badge></header>
        <div className="job-paths"><span className="path-chip" title={task.left.endpoint.location.root}>{task.left.endpoint.location.root}</span><span className="arrow">{task.mode === "bidirectional" ? "↔" : "→"}</span><span className="path-chip remote" title={task.right.endpoint.location.root}>{task.right.endpoint.location.root}</span></div>
        <p className="muted">{task.mode === "bidirectional" ? "双向 · 冲突保留" : task.mode === "copy" ? "单向复制 · 不传播删除" : "单向镜像 · 传播删除"}{task.exclusive_access ? " · 独占访问" : ""}</p>
        <p className="muted">数据集 <code>{task.dataset.id}</code></p>
        {last?.error && <p className="error-text">{last.error}</p>}
        <div className="row-actions">
          <button className="btn btn-ghost" disabled={running} onClick={() => run(task, true)}>预览</button>
          <button className="btn btn-primary" disabled={running} onClick={() => run(task, false)}>同步</button>
          {running && <button className="btn btn-ghost" onClick={() => api.cancelJob(task.id).then(() => notify("info", "正在取消…")).catch(e => notify("err", String(e)))}>取消</button>}
          <button className="btn btn-ghost danger" disabled={running} onClick={async () => {
            if (!confirm("仅移除本机同步关系，不删除端点文件、基线或历史。继续？")) return;
            try { await api.deleteSyncTask(task.id); await refresh(); } catch (e) { notify("err", String(e)); }
          }}>移除</button>
        </div>
      </article>;
    })}</div>}
    {creating && <SyncForm accounts={accounts} notify={notify} onClose={() => setCreating(false)} onCreated={async () => { setCreating(false); await refresh(); }} />}
  </div>;
}

function SyncForm({ accounts, notify, onClose, onCreated }: { accounts: Account[]; notify: Notify; onClose: () => void; onCreated: () => void }) {
  const [input, setInput] = useState<SyncInput>({ name: "", datasetId: null, left: { kind: "local", root: "" },
    right: accounts[0] ? { kind: "cloud", account_id: accounts[0].id, root: "/mysync-shared" } : { kind: "local", root: "" }, mode: "bidirectional", schedule: "manual", exclusiveAccess: false });
  const [saving, setSaving] = useState(false);
  const patch = (value: Partial<SyncInput>) => setInput(old => ({ ...old, ...value }));
  return <Modal title="新建同步关系" subtitle="每个关系绑定一个执行节点；加入已有数据集时填相同的数据集 ID。" onClose={onClose} wide>
    <form className="stack" onSubmit={async event => { event.preventDefault(); setSaving(true); try { await api.createSyncTask(input); onCreated(); } catch (e) { notify("err", String(e)); } finally { setSaving(false); } }}>
      <Field label="名称" required><input value={input.name} maxLength={80} onChange={e => patch({ name: e.target.value })} required /></Field>
      <div className="form-grid"><EndpointEditor label="左端" accounts={accounts} value={input.left} onChange={left => patch({ left })} notify={notify} /><EndpointEditor label="右端" accounts={accounts} value={input.right} onChange={right => patch({ right })} notify={notify} /></div>
      <div className="form-grid"><Field label="模式"><select value={input.mode} onChange={e => patch({ mode: e.target.value as SyncInput["mode"] })}><option value="bidirectional">双向同步（保留冲突）</option><option value="copy">左 → 右复制（不删除）</option><option value="mirror">左 → 右镜像（含删除）</option></select></Field><Field label="计划" hint="manual / 30m / 2h / daily:03:30"><input value={input.schedule} onChange={e => patch({ schedule: e.target.value })} /></Field></div>
      <Field label="加入数据集 ID（可选）" hint="第一台终端留空自动生成；其它终端填同一个 ID。"><input value={input.datasetId ?? ""} onChange={e => patch({ datasetId: e.target.value.trim() || null })} /></Field>
      <label className="check"><input type="checkbox" checked={input.exclusiveAccess} onChange={e => patch({ exclusiveAccess: e.target.checked })} />弱接口独占访问：我保证运行期间没有其它终端或客户端写入这些目录</label>
      <div className="row-actions"><button className="btn btn-primary" disabled={saving}>{saving ? "创建中…" : "创建关系"}</button><button className="btn btn-ghost" type="button" onClick={onClose}>取消</button></div>
    </form>
  </Modal>;
}

function EndpointEditor({ label, accounts, value, onChange, notify }: { label: string; accounts: Account[]; value: EndpointLocation; onChange: (value: EndpointLocation) => void; notify: Notify }) {
  return <div className="stack">
    <Field label={`${label}位置`}><select value={value.kind === "local" ? "local" : value.account_id} onChange={e => onChange(e.target.value === "local" ? { kind: "local", root: "" } : { kind: "cloud", account_id: e.target.value, root: "/mysync-shared" })}><option value="local">本地目录</option>{accounts.map(a => <option key={a.id} value={a.id}>{a.label} · {a.kindLabel}</option>)}</select></Field>
    <Field label="目录" required><input value={value.root} onChange={e => onChange({ ...value, root: e.target.value })} required /></Field>
    <button className="btn btn-ghost" type="button" onClick={async () => {
      try {
        if (value.kind === "local") { const root = await open({ directory: true, multiple: false }); if (typeof root === "string") onChange({ ...value, root }); }
        else if (confirm(`在网盘创建目录 ${value.root}？已有目录不会清空。`)) { await api.mkdirRemote(value.account_id, value.root); notify("ok", "目录已就绪"); }
      } catch (e) { notify("err", String(e)); }
    }}>{value.kind === "local" ? "选择本地目录" : "创建网盘目录"}</button>
  </div>;
}
