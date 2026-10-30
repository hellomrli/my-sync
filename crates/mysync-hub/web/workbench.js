"use strict";
let token = "";
let devices = [];
let session = 0;
let polling = null;
let enrollmentDevice = "";
const $ = (selector) => document.querySelector(selector);
const message = (text) => { $("#message").textContent = text; };
const node = (tag, text, className) => {
  const el = document.createElement(tag);
  if (text !== undefined) el.textContent = text;
  if (className) el.className = className;
  return el;
};
async function api(path, data) {
  const requestSession = session;
  const response = await fetch(path, {
    method: data === undefined ? "GET" : "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    ...(data === undefined ? {} : { body: JSON.stringify(data) }),
  });
  const result = await response.json().catch(error => {
    if (response.ok) throw error;
    return {};
  });
  if (!token || requestSession !== session) throw new Error("会话已结束，请重新连接");
  if (!response.ok) {
    throw new Error(result.error || `HTTP ${response.status}`);
  }
  return result;
}
function clearEnrollment() {
  enrollmentDevice = "";
  $("#enrollment").textContent = "";
  $("#enrollment-panel").hidden = true;
}
function showEnrollment(result, title) {
  enrollmentDevice = result.id;
  $("#enrollment-title").textContent = title;
  $("#enrollment").textContent = `设备令牌（仅显示一次，请安全保存到终端 token 文件）：\n${result.token}\n\n设备：${result.id}\n先停止终端 agent，再执行 mysync agent configure --url <工作台URL> --token-file <文件> --allow <本地任务ID>\n确认本地授权列表后重新启动 agent；旧命令不会自动重放。`;
  $("#enrollment-panel").hidden = false;
  $("#dismiss-enrollment").focus();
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
    const actionSession = session;
    el.disabled = true;
    try { message(""); await action(); await refresh(); }
    catch (error) { if (actionSession === session) message(error.message); }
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
    const access = node("div", undefined, "actions device-access");
    access.append(button(device.revoked ? "重新配对" : "轮换令牌", async () => {
      if (!confirm(`${device.revoked ? "重新配对此节点" : "轮换此节点的设备令牌"}后，旧令牌立即失效，未完成的旧命令不再派发。请先在终端停止 agent；此操作无法停止离线或已开始的传输。继续？`)) return;
      clearEnrollment();
      const result = await api(`/api/devices/${device.id}/rotate-token`, { reactivate: device.revoked });
      showEnrollment(result, device.revoked ? "重新配对令牌" : "令牌已轮换");
    }));
    if (!device.revoked) access.append(button("撤销节点", async () => {
      if (!confirm("撤销后将拒绝此节点的新请求，未完成的旧命令不再派发。离线或已在运行的任务仍需在终端本地停止。继续？")) return;
      await api(`/api/devices/${device.id}/revoke`, {});
      if (enrollmentDevice === device.id) clearEnrollment();
    }, "secondary danger"));
    card.append(access);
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
    const reset = command.result?.code === "device_revoked" ? "设备授权已撤销" : command.result?.code === "credentials_rotated" ? "设备令牌已更换" : "";
    if (reset) status.append(node("div", reset, "muted"));
    row.append(status, node("td", reset ? (command.status === "rejected" ? "未派发" : "未确认，请检查终端") : command.result ? `${command.result.changed_files} / ${command.result.conflicts}` : "—"));
    rows.append(row);
  }
}
async function refresh() {
  if (!token || polling === session) return;
  const requestSession = session;
  polling = requestSession;
  try {
    const [nextDevices, commands] = await Promise.all([api("/api/devices"), api("/api/commands")]);
    if (!token || requestSession !== session) return;
    devices = nextDevices;
    renderDevices(); renderCommands(commands);
    $("#updated").textContent = `更新于 ${new Date().toLocaleTimeString()}`;
    $("#workspace").hidden = false; $("#login").hidden = true;
  } finally { if (polling === requestSession) polling = null; }
}
$("#login-form").onsubmit = async event => {
  event.preventDefault(); token = $("#admin-token").value.trim();
  const loginSession = ++session;
  try { await refresh(); $("#admin-token").value = ""; message(""); }
  catch (error) { if (loginSession === session) { token = ""; message(error.message); } }
};
$("#logout").onclick = () => { ++session; token = ""; devices = []; $("#workspace").hidden = true; $("#login").hidden = false; clearEnrollment(); message(""); };
$("#dismiss-enrollment").onclick = clearEnrollment;
$("#refresh").onclick = () => {
  const requestSession = session;
  refresh().catch(error => { if (requestSession === session) message(error.message); });
};
$("#enroll-form").onsubmit = async event => {
  event.preventDefault();
  const actionSession = session;
  const data = new FormData(event.target);
  const submit = $("#enroll-form button");
  submit.disabled = true;
  try {
    const result = await api("/api/devices", { id: data.get("id").trim(), name: data.get("name").trim() });
    showEnrollment(result, "设备配对令牌");
    event.target.reset(); await refresh();
  } catch (error) { if (actionSession === session) message(error.message); }
  finally { submit.disabled = false; }
};
setInterval(() => {
  const requestSession = session;
  refresh().catch(error => { if (requestSession === session) message(`连接暂不可用：${error.message}`); });
}, 5000);
