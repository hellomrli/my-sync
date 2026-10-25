import { useState } from "react";
import { open } from "@tauri-apps/plugin-dialog";
import { api, type Account, type Notify, type Repository } from "../api";
import { Field, Modal } from "../components/ui";

export default function RepositoryImport({ accounts, notify, onClose, onImported }: { accounts: Account[]; notify: Notify; onClose: () => void; onImported: () => void }) {
  const [account, setAccount] = useState(accounts[0]?.id ?? "");
  const [root, setRoot] = useState("/backups");
  const [dest, setDest] = useState("");
  const [found, setFound] = useState<Repository[] | null>(null);
  const [busy, setBusy] = useState(false);
  return <Modal title="从网盘发现历史仓库" subtitle="无需原设备数据库。导入只读快照目录，不接管写入，也不会立即下载文件。" onClose={onClose}>
    <div className="stack">
      <Field label="网盘账户"><select value={account} onChange={e => { setAccount(e.target.value); setFound(null); }}>{accounts.map(a => <option key={a.id} value={a.id}>{a.label}</option>)}</select></Field>
      <Field label="仓库或其上一级目录"><input value={root} onChange={e => { setRoot(e.target.value); setFound(null); }} /></Field>
      <button className="btn btn-primary" disabled={busy || !account} onClick={async () => { setBusy(true); try { setFound(await api.discoverRepositories(account, root)); } catch (e) { notify("err", String(e)); } finally { setBusy(false); } }}>查找仓库</button>
      <Field label="默认恢复目录"><input value={dest} onChange={e => setDest(e.target.value)} /></Field>
      <button className="btn btn-ghost" onClick={async () => { const dir = await open({ directory: true, multiple: false }); if (typeof dir === "string") setDest(dir); }}>选择目录</button>
      {found?.length === 0 && <p className="muted">此目录与直接子目录中未发现仓库。</p>}
      {found?.map(repo => <section className="panel" key={repo.template.remote_root}><strong>{repo.template.name}</strong><p><code>{repo.template.remote_root}</code></p><button className="btn btn-primary" disabled={busy || !dest.trim()} onClick={async () => {
        setBusy(true); try { await api.importRepository(account, repo.template.remote_root, dest); notify("ok", "只读历史已导入；在任务快照中选择恢复"); onImported(); } catch (e) { notify("err", String(e)); } finally { setBusy(false); }
      }}>只读导入</button></section>)}
    </div>
  </Modal>;
}
