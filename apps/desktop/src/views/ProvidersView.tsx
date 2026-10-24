import { useEffect, useState } from "react";
import { api, type Account, type Notify, type ProviderTest, type Schema } from "../api";
import { Badge, Empty, Field, Modal } from "../components/ui";

const KIND_DESC: Record<string, string> = {
  quark: "Cookie 登录 · 上传走夸克 OSS 分片",
  xunlei: "Refresh Token · 需从客户端抓包获取",
  wopan: "Access Token · 由联通云盘令牌工具生成",
  google: "官方 OAuth2 · 可续传上传",
  webdav: "通用协议 · 坚果云 / Nextcloud / 自建",
};

interface Props {
  accounts: Account[];
  onChanged: () => void;
  notify: Notify;
}

export default function ProvidersView(props: Props) {
  const [schemas, setSchemas] = useState<Schema[]>([]);
  const [adding, setAdding] = useState(false);
  const [testing, setTesting] = useState<string | null>(null);
  const [results, setResults] = useState<Record<string, ProviderTest>>({});
  const [confirmId, setConfirmId] = useState<string | null>(null);

  useEffect(() => {
    api.providerKinds().then(setSchemas).catch(() => {});
  }, []);

  async function test(id: string) {
    setTesting(id);
    try {
      const r = await api.testAccount(id);
      setResults((prev) => ({ ...prev, [id]: r }));
      props.notify(r.ok ? "ok" : "err", r.message);
    } catch (e) {
      props.notify("err", String(e));
    } finally {
      setTesting(null);
    }
  }

  async function remove(id: string) {
    try {
      await api.deleteAccount(id);
      setConfirmId(null);
      props.onChanged();
      props.notify("ok", "账户已删除，凭据已清除");
    } catch (e) {
      props.notify("err", String(e));
    }
  }

  return (
    <div className="stack">
      <div className="notice">
        <strong>接口状态说明</strong>
        <p>
          夸克、迅雷、联通云盘没有面向个人开发者的公开网盘 API，走的是网页端 Cookie/Token
          接口，属于<strong>实验性适配</strong>：可能随官方改版失效，请勿用于唯一备份。
          Google Drive 与 WebDAV 为官方协议。
        </p>
      </div>

      <div className="section-head">
        <h2>已连接</h2>
        <div className="section-actions">
          <button className="btn btn-primary" onClick={() => setAdding(true)} disabled={!schemas.length}>
            ＋ 添加网盘
          </button>
        </div>
      </div>

      {props.accounts.length === 0 ? (
        <Empty
          title="还没有连接网盘"
          hint="添加后即可选择目录、设定计划开始备份。"
          action={
            <button className="btn btn-primary" onClick={() => setAdding(true)}>
              添加第一个网盘
            </button>
          }
        />
      ) : (
        <div className="account-grid">
          {props.accounts.map((a) => {
            const r = results[a.id];
            return (
              <article key={a.id} className="account-card">
                <header>
                  <div>
                    <div className="account-name">{a.label}</div>
                    <div className="account-kind">{a.kindLabel}</div>
                  </div>
                  <Badge tone={a.maturity === "official" ? "ok" : "warn"}>
                    {a.maturity === "official" ? "官方" : "实验性"}
                  </Badge>
                </header>

                {a.endpoint && <div className="account-endpoint mono">{a.endpoint}</div>}
                <div className="account-state">
                  <span className={`pulse ${a.enabled ? "on" : ""}`} />
                  {a.enabled ? "已启用" : "已停用"}
                  <span className="sep">·</span>
                  添加于 {new Date(a.createdAt).toLocaleDateString("zh-CN")}
                </div>

                {r && (
                  <div className={`test-result ${r.ok ? "ok" : "err"}`}>
                    <div>{r.message}</div>
                    {r.capabilities.length > 0 && (
                      <div className="caps">
                        {r.capabilities.map((c) => (
                          <span key={c} className="cap">
                            {c}
                          </span>
                        ))}
                      </div>
                    )}
                    {r.quotaTotal != null && r.quotaUsed != null && (
                      <div className="quota">
                        {formatGB(r.quotaUsed)} / {formatGB(r.quotaTotal)}
                      </div>
                    )}
                  </div>
                )}

                <footer>
                  <button className="btn btn-ghost small" onClick={() => test(a.id)} disabled={testing === a.id}>
                    {testing === a.id ? "测试中…" : "测试连接"}
                  </button>
                  <button className="btn btn-danger-ghost small" onClick={() => setConfirmId(a.id)}>
                    移除
                  </button>
                </footer>
              </article>
            );
          })}
        </div>
      )}

      {adding && (
        <AddAccountModal
          schemas={schemas}
          onClose={() => setAdding(false)}
          onCreated={() => {
            setAdding(false);
            props.onChanged();
            props.notify("ok", "网盘已添加");
          }}
          notify={props.notify}
        />
      )}

      {confirmId && (
        <div className="modal-overlay nested" onMouseDown={(e) => e.target === e.currentTarget && setConfirmId(null)}>
          <div className="modal compact">
            <header className="modal-head">
              <h2>移除网盘账户？</h2>
              <button className="icon-btn" onClick={() => setConfirmId(null)}>
                ×
              </button>
            </header>
            <div className="modal-body">
              <p>本地保存的 Cookie / Token 会一并删除。</p>
              <p className="warn-text">已创建的备份任务会失去网盘，需要重新指定。</p>
            </div>
            <footer className="modal-foot">
              <button className="btn btn-ghost" onClick={() => setConfirmId(null)}>
                取消
              </button>
              <button className="btn btn-danger" onClick={() => remove(confirmId)}>
                确认移除
              </button>
            </footer>
          </div>
        </div>
      )}
    </div>
  );
}

function formatGB(n: number): string {
  const gb = n / 1024 / 1024 / 1024;
  return gb >= 1 ? `${gb.toFixed(1)} GB` : `${(n / 1024 / 1024).toFixed(0)} MB`;
}

function AddAccountModal(props: {
  schemas: Schema[];
  onClose: () => void;
  onCreated: () => void;
  notify: Notify;
}) {
  const [kind, setKind] = useState(props.schemas[0]?.kind ?? "");
  const [label, setLabel] = useState("");
  const [endpoint, setEndpoint] = useState("");
  const [values, setValues] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);

  const schema = props.schemas.find((s) => s.kind === kind);
  const extraFields = schema?.extraFields.filter((f) => f.key !== "endpoint") ?? [];

  function update(key: string, v: string) {
    setValues((prev) => ({ ...prev, [key]: v }));
  }

  async function submit() {
    if (!schema) return;
    if (!label.trim()) return props.notify("err", "请填写账户名称");
    for (const f of schema.credentialFields) {
      if (f.required && !values[f.key]?.trim()) return props.notify("err", `请填写${f.label}`);
    }
    setBusy(true);
    try {
      const secrets: Record<string, string> = {};
      for (const f of schema.credentialFields) {
        if (values[f.key]?.trim()) secrets[f.key] = values[f.key].trim();
      }
      const extras: Record<string, string> = {};
      for (const f of extraFields) {
        if (values[f.key]?.trim()) extras[f.key] = values[f.key].trim();
      }
      await api.addAccount({
        kind,
        label: label.trim(),
        endpoint: endpoint.trim() || null,
        secrets,
        extras,
      });
      props.onCreated();
    } catch (e) {
      props.notify("err", String(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <Modal
      title="添加网盘"
      subtitle="凭据只保存在本机（0600 权限），不会上传到任何服务器"
      onClose={props.onClose}
      wide
      footer={
        <>
          <button className="btn btn-ghost" onClick={props.onClose}>
            取消
          </button>
          <button className="btn btn-primary" onClick={submit} disabled={busy}>
            {busy ? "保存中…" : "保存"}
          </button>
        </>
      }
    >
      <div className="kind-grid">
        {props.schemas.map((s) => (
          <button
            key={s.kind}
            className={`kind-card ${kind === s.kind ? "active" : ""}`}
            onClick={() => {
              setKind(s.kind);
              setValues({});
            }}
          >
            <div className="kind-head">
              <span>{s.displayName}</span>
              <Badge tone={s.maturity === "official" ? "ok" : "warn"}>
                {s.maturity === "official" ? "官方" : "实验性"}
              </Badge>
            </div>
            <div className="kind-desc">{KIND_DESC[s.kind] ?? ""}</div>
          </button>
        ))}
      </div>

      {schema && (
        <>
          <div className="form-grid">
            <Field label="账户名称" required hint="用于区分多个网盘账号">
              <input
                className="input"
                value={label}
                onChange={(e) => setLabel(e.target.value)}
                placeholder={`我的${schema.displayName}`}
              />
            </Field>
            {schema.extraFields.some((f) => f.key === "endpoint") && (
              <Field label="服务地址" required hint="WebDAV 根地址，例如 https://dav.jianguoyun.com/dav/">
                <input
                  className="input mono"
                  value={endpoint}
                  onChange={(e) => setEndpoint(e.target.value)}
                  placeholder="https://"
                />
              </Field>
            )}
          </div>

          <div className="form-grid">
            {schema.credentialFields.map((f) => (
              <Field key={f.key} label={f.label} required={f.required} hint={f.help}>
                <input
                  className="input mono"
                  type={f.secret ? "password" : "text"}
                  value={values[f.key] ?? ""}
                  onChange={(e) => update(f.key, e.target.value)}
                  placeholder={f.placeholder}
                  autoComplete="off"
                />
              </Field>
            ))}
            {extraFields.map((f) => (
              <Field key={f.key} label={f.label} required={f.required} hint={f.help}>
                <input
                  className="input mono"
                  value={values[f.key] ?? ""}
                  onChange={(e) => update(f.key, e.target.value)}
                  placeholder={f.placeholder}
                />
              </Field>
            ))}
          </div>

          {schema.kind === "google" && (
            <div className="hint-block">
              Google 需要一个「桌面应用」类型的 OAuth 客户端。图形化登录流程尚未接入，
              目前可粘贴已有的 access/refresh token；`mysync` 命令行后续会提供 `account login google`。
            </div>
          )}
          {(schema.kind === "quark" || schema.kind === "xunlei" || schema.kind === "wopan") && (
            <div className="hint-block warn">
              非官方接口：Cookie/Token 有过期与失效风险，失效后需重新粘贴。请勿把它作为唯一备份。
            </div>
          )}
        </>
      )}
    </Modal>
  );
}
