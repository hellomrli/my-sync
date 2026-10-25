import { useEffect, useState } from "react";
import { api, type AppInfo, type DeviceSummary, type Notify } from "../api";
import HubSettings from "./HubSettings";

export default function SettingsView(props: { summary: DeviceSummary | null; notify: Notify }) {
  const [info, setInfo] = useState<AppInfo | null>(null);

  useEffect(() => {
    api.appInfo().then(setInfo).catch(() => {});
  }, []);

  return (
    <div className="stack settings">
      <HubSettings notify={props.notify} />
      <section className="panel">
        <h2>本机数据</h2>
        <div className="kv">
          <span>设备</span>
          <strong>{props.summary?.device ?? "—"}</strong>
        </div>
        <div className="kv">
          <span>数据目录</span>
          <code>{info?.dataDir ?? "…"}</code>
        </div>
        <div className="kv">
          <span>索引数据库</span>
          <code>{info?.dbPath ?? "…"}</code>
        </div>
        <div className="kv">
          <span>版本</span>
          <strong>v{info?.version ?? "0.1.0"}</strong>
        </div>
        <div className="row-actions">
          <button
            className="btn btn-ghost"
            onClick={() => {
              if (!info) return;
              navigator.clipboard
                ?.writeText(info.dataDir)
                .then(() => props.notify("ok", "路径已复制"))
                .catch(() => props.notify("info", info.dataDir));
            }}
          >
            复制数据目录
          </button>
        </div>
        <p className="muted">
          凭据保存在数据目录的 <code>secrets.json</code>（0600）。桌面端后续会切换到系统钥匙串。
        </p>
      </section>

      <section className="panel">
        <h2>网盘接口状态</h2>
        <div className="matrix">
          {[
            ["夸克网盘", "Cookie", "实验性", "上传分片依赖夸克 OSS，需真实账号联调"],
            ["迅雷云盘", "Refresh Token", "实验性", "需要抓包获取 client_id/secret 与 refresh_token"],
            ["联通云盘", "Access Token", "实验性", "dispatcher + AES-CBC 参数加密，来自社区 SDK"],
            ["Google Drive", "OAuth2", "官方", "可续传上传；图形化 OAuth 登录待接入"],
            ["WebDAV", "Basic / Bearer", "官方", "坚果云、Nextcloud、自建均可用"],
          ].map(([name, auth, level, note]) => (
            <div className="matrix-row" key={name}>
              <div className="matrix-name">{name}</div>
              <div className="matrix-auth">{auth}</div>
              <div>
                <span className={`level ${level === "官方" ? "ok" : "warn"}`}>{level}</span>
              </div>
              <div className="matrix-note">{note}</div>
            </div>
          ))}
        </div>
      </section>

      <section className="panel">
        <h2>备份语义（重要）</h2>
        <ul className="rules">
          <li>
            网盘结构：<code>current/</code> 是最新镜像，可直接在网盘 App 里浏览；
            <code>.mysync/snapshots/</code> 存每次快照清单；
            <code>.mysync/versions/&lt;内容哈希&gt;/</code> 存被覆盖或删除的旧内容。
          </li>
          <li>判断是否重传：先比大小 + 修改时间，再比 BLAKE3；内容没变就不传。</li>
          <li>删除策略默认「保留历史」：本机删了，网盘旧版本仍在，可回溯恢复。</li>
          <li>恢复时若目标版本已被覆盖，会自动从 <code>versions/</code> 取旧内容并校验哈希。</li>
          <li>断点续传：分片型网盘中断后保留 upload_id，下一轮接着传；WebDAV 为整文件重传。</li>
        </ul>
      </section>

      <section className="panel">
        <h2>已知限制</h2>
        <ul className="rules muted-list">
          <li>非官方接口随时可能失效；失效后适配器会明确报「接口错误」，不会静默漏备份。</li>
          <li>Google Drive 的 OAuth 图形登录尚未接入，需要手动粘贴 token。</li>
          <li>Android 端（Kotlin + WorkManager）骨架已就绪，构建需要 Android SDK/NDK。</li>
          <li>清单为 JSON；超大目录（10 万+ 文件）会偏大，后续会加压缩。</li>
        </ul>
      </section>
    </div>
  );
}
