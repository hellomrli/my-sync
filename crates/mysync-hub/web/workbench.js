"use strict";
let token = "";
let devices = [];
let polling = false;
const $ = (selector) => document.querySelector(selector);
const message = (text) => { $("#message").textContent = text; };
const node = (tag, text, className) => {
  const el = document.createElement(tag);
  if (text !== undefined) el.textContent = text;
  if (className) el.className = className;
  return el;
};
async function api(path, data) {
  const response = await fetch(path, {
    method: data === undefined ? "GET" : "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    ...(data === undefined ? {} : { body: JSON.stringify(data) }),
  });
  if (!response.ok) {
    const detail = await response.json().catch(() => ({}));
    throw new Error(detail.error || `HTTP ${response.status}`);
  }
  return response.json();
}
function ulid() {
  const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
  let time = BigInt(Date.now()), prefix = "";
  for (let i = 0; i < 10; i++) { prefix = alphabet[Number(time & 31n)] + prefix; time >>= 5n; }
  return prefix + Array.from(crypto.getRandomValues(new Uint8Array(16)), b => alphabet[b & 31]).join("");
}
function button(text, action, className = "secondary") {
  const el = node("button", text, className);
  el.type = "button";
  el.onclick = async () => {
    el.disabled = true;
    try { message(""); await action(); await refresh(); }
    catch (error) { message(error.message); }
    finally { el.disabled = false; }
  };
  return el;
}
function renderDevices() {
  $("#count").textContent = String(devices.length).padStart(2, "0");
  const grid = $("#devices"); grid.replaceChildren();
  if (!devices.length) grid.append(node("p", "尚无节点。配对终端后，在终端本地授权任务并启动 agent。", "muted"));
  for (const device of devices) {
    const online = !device.revoked && device.last_seen && Date.now() - new Date(device.last_seen).getTime() < 20000;
    const card = node("article", undefined, `device ${online ? "" : "offline"}`);
    const head = node("div", undefined, "device-head");
    head.append(node("h3", device.name), node("span", device.revoked ? "已撤销" : online ? "● 在线" : "○ 离线", online ? "online" : "muted"));
    card.append(head, node("p", device.id, "device-id"));
    if (!device.tasks.length) card.append(node("p", "等待终端发布本地授权任务…", "muted"));
    for (const task of device.tasks) {
      const item = node("div", undefined, "task");
      const title = node("div", undefined, "task-title");
      title.append(node("strong", task.name), node("span", task.kind, "muted"));
      const actions = node("div", undefined, "actions");
      const send = (action, dry_run) => api(`/api/devices/${device.id}/commands`, { id: ulid(), task_id: task.id, action, dry_run });
      if (!device.revoked) actions.append(button("预览", () => send("run", true)), button(online ? "执行" : "排队执行", () => send("run", false)), button("取消", () => send("cancel", false)));
      item.append(title, actions); card.append(item);
    }
    if (!device.revoked) card.append(button("撤销节点", async () => {
      if (confirm("撤销后将拒绝此节点的新请求。离线或已在运行的任务仍需在终端本地停止。继续？")) await api(`/api/devices/${device.id}/revoke`, {});
    }, "secondary danger"));
    grid.append(card);
  }
}
function renderCommands(commands) {
  const rows = $("#commands"); rows.replaceChildren();
  if (!commands.length) { const row = node("tr"), cell = node("td", "还没有命令记录。"); cell.colSpan = 5; row.append(cell); rows.append(row); }
  for (const command of commands) {
    const device = devices.find(d => d.id === command.device_id);
    const task = device?.tasks.find(t => t.id === command.request.task_id);
    const row = node("tr");
    row.append(node("td", new Date(command.issued_at).toLocaleString()), node("td", `${device?.name || command.device_id} / ${task?.name || command.request.task_id}`), node("td", command.request.action === "cancel" ? "取消" : command.request.dry_run ? "预览" : "执行"));
    const status = node("td"); status.append(node("span", command.status, `status ${command.status}`));
    row.append(status, node("td", command.result ? `${command.result.changed_files} / ${command.result.conflicts}` : "—"));
    rows.append(row);
  }
}
async function refresh() {
  if (!token || polling) return;
  polling = true;
  try {
    const [nextDevices, commands] = await Promise.all([api("/api/devices"), api("/api/commands")]);
    if (!token) return;
    devices = nextDevices;
    renderDevices(); renderCommands(commands);
    $("#updated").textContent = `更新于 ${new Date().toLocaleTimeString()}`;
    $("#workspace").hidden = false; $("#login").hidden = true;
  } finally { polling = false; }
}
$("#login-form").onsubmit = async event => {
  event.preventDefault(); token = $("#admin-token").value.trim();
  try { await refresh(); $("#admin-token").value = ""; message(""); }
  catch (error) { token = ""; message(error.message); }
};
$("#logout").onclick = () => { token = ""; devices = []; $("#workspace").hidden = true; $("#login").hidden = false; $("#enrollment").textContent = ""; message(""); };
$("#refresh").onclick = () => refresh().catch(error => message(error.message));
$("#enroll-form").onsubmit = async event => {
  event.preventDefault();
  const data = new FormData(event.target);
  try {
    const result = await api("/api/devices", { id: data.get("id").trim(), name: data.get("name").trim() });
    $("#enrollment").hidden = false;
    $("#enrollment").textContent = `设备令牌（仅显示一次，请安全保存到终端 token 文件）：\n${result.token}\n\n设备：${result.id}\n然后在终端执行 mysync agent configure --url <工作台URL> --token-file <文件> --allow <本地任务ID>`;
    event.target.reset(); await refresh();
  } catch (error) { message(error.message); }
};
setInterval(() => refresh().catch(error => message(`连接暂不可用：${error.message}`)), 5000);
