import { useEffect, useState } from "react";
import { api, type AgentStatus, type Notify } from "../api";
import { Field } from "../components/ui";

export default function HubSettings({ notify }: { notify: Notify }) {
  const [status, setStatus] = useState<AgentStatus | null>(null);
  const [device, setDevice] = useState("");
  const [url, setUrl] = useState("http://127.0.0.1:8787");
  const [token, setToken] = useState("");
  const [tasks, setTasks] = useState<{ id: string; name: string }[]>([]);
  const [allowed, setAllowed] = useState<string[]>([]);
  const [busy, setBusy] = useState(false);
  async function refresh() { setStatus(await api.agentStatus()); }
  useEffect(() => {
    Promise.all([api.agentStatus(), api.appInfo(), api.listJobs(), api.listSyncTasks()]).then(([s, info, jobs, sync]) => {
      setStatus(s); setDevice(info.deviceId); setTasks([...jobs.filter(j => !j.readOnly), ...sync]);
      if (s.config) { setUrl(s.config.url); setAllowed(s.config.allowed_tasks); }
    }).catch(e => notify("err", String(e)));
    const timer = window.setInterval(() => refresh().catch(() => {}), 3000);
    return () => window.clearInterval(timer);
  }, []);
  async function act(action: () => Promise<unknown>) {
    setBusy(true); try { await action(); await refresh(); } catch (e) { notify("err", String(e)); } finally { setBusy(false); }
  }
  return <section className="panel stack">
    <h2>可选工作台</h2><p className="muted">不用服务端也能正常同步。工作台仅能运行下方由你授权的任务，不接收网盘凭据、文件内容或本地路径。手机可通过浏览器使用工作台。</p>
    <div className="kv"><span>配对设备 ID</span><code>{device || "…"}</code></div>
    <p className="muted">先在工作台登记此设备 ID，取得设备令牌。已有节点可在工作台轮换令牌或重新配对；请先停止轮询，再用新令牌保存本地授权并重新启动，旧命令不会自动重放。远程地址必须是 HTTPS。桌面关闭后不会转派任务到另一台设备。</p>
    <form className="stack" onSubmit={e => { e.preventDefault(); act(async () => { await api.configureAgent(url, token, allowed); setToken(""); notify("ok", "授权已保存，可以启动执行节点"); }); }}>
      <div className="form-grid"><Field label="工作台 URL"><input value={url} onChange={e => setUrl(e.target.value)} required disabled={status?.running} /></Field><Field label="设备令牌（不是管理员令牌）"><input type="password" autoComplete="off" value={token} onChange={e => setToken(e.target.value)} required disabled={status?.running} /></Field></div>
      <div className="stack"><strong>允许远程运行的本地任务</strong>{tasks.map(task => <label className="check" key={task.id}><input type="checkbox" checked={allowed.includes(task.id)} disabled={status?.running} onChange={e => setAllowed(old => e.target.checked ? [...old, task.id] : old.filter(id => id !== task.id))} />{task.name} <code>{task.id}</code></label>)}{!tasks.length && <p className="muted">先创建备份或同步任务，再为它授权。</p>}</div>
      <div className="row-actions"><button className="btn btn-primary" disabled={busy || status?.running}>保存本地授权</button><button type="button" className="btn btn-ghost" disabled={busy || !status?.config || status.running} onClick={() => act(api.startAgent)}>启动</button><button type="button" className="btn btn-ghost" disabled={busy || !status?.running} onClick={() => act(api.stopAgent)}>停止轮询</button><span className="muted">{status?.running ? "本机轮询已启动（连通性详见工作台心跳）" : "未运行"}</span></div>
    </form>
  </section>;
}
