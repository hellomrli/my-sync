#!/usr/bin/env node
// Requires playwright; see docs/acceptance.md for an isolated installation.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, mkdir, readFile, rm } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const { chromium } = await import(process.env.PLAYWRIGHT_MODULE || "playwright");
const root = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const temp = await mkdtemp(path.join(os.tmpdir(), "mysync-workbench-"));
const binary = process.env.MYSYNC_BINARY || path.join(root, "target/debug/mysync");
const reservation = net.createServer();
await new Promise(resolve => reservation.listen(0, "127.0.0.1", resolve));
const port = reservation.address().port;
await new Promise(resolve => reservation.close(resolve));
const url = `http://127.0.0.1:${port}`;
const hub = spawn(binary, ["--data-dir", temp, "hub", "serve", "--bind", `127.0.0.1:${port}`], { stdio: "ignore" });
let browser;
const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const id = () => "01" + Array.from(randomBytes(24), b => alphabet[b & 31]).join("");
try {
  let ready = false;
  for (let attempt = 0; attempt < 100; attempt++) {
    ready = await fetch(`${url}/health`).then(r => r.ok).catch(() => false);
    if (ready) break;
    if (hub.exitCode !== null) throw new Error("Hub exited before becoming ready");
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  assert(ready, "Hub did not become ready");
  const admin = (await readFile(path.join(temp, "hub-admin.token"), "utf8")).trim();
  async function api(route, token = admin, body) {
    const response = await fetch(`${url}${route}`, { method: body === undefined ? "GET" : "POST", headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    assert(response.ok, `HTTP ${response.status} on ${route}`);
    assert(response.headers.get("content-security-policy")?.includes("frame-ancestors 'none'"));
    return response.json();
  }
  browser = await chromium.launch({ headless: true, ...(process.env.CHROME ? { executablePath: process.env.CHROME } : {}) });
  const context = await browser.newContext({ viewport: { width: 1280, height: 900 } });
  const page = await context.newPage();
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.goto(url);
  await page.locator("#admin-token").fill(admin);
  await page.locator("#login-form button").click();
  await page.locator("#workspace").waitFor({ state: "visible" });
  await page.locator(".enroll summary").click();
  const device = id(), task = id();
  await page.locator("input[name=id]").fill(device);
  await page.locator("input[name=name]").fill("Browser test node");
  await page.locator("#enroll-form button").click();
  await page.locator("#enrollment").waitFor({ state: "visible" });
  const enrollment = await page.locator("#enrollment").innerText();
  let token = enrollment.split("\n")[1].trim();
  assert(token.length >= 32);
  const unsafeName = '<img src=x onerror="window.injected=true">';
  const advertisement = { version: 1, tasks: [{ id: task, name: unsafeName, kind: "sync" }] };
  const pollRoute = `/agent/v1/devices/${device}/poll`;
  async function assertOldTokenRejected(oldToken) {
    const response = await fetch(`${url}${pollRoute}`, { method: "POST", headers: { Authorization: `Bearer ${oldToken}`, "Content-Type": "application/json" }, body: JSON.stringify(advertisement) });
    assert.equal(response.status, 401);
  }
  await api(pollRoute, token, advertisement);
  await page.locator("#refresh").click();
  await page.locator(".task-title strong").filter({ hasText: unsafeName }).waitFor();
  assert.equal(await page.locator(".task img").count(), 0);
  await page.locator(".task button").nth(0).click();
  await page.locator("#commands .status.queued").waitFor();
  const commands = await api("/api/commands");
  assert.equal(commands.length, 1);
  assert.equal(commands[0].request.dry_run, true);
  assert.deepEqual(Object.keys(commands[0].request).sort(), ["action", "dry_run", "id", "task_id"]);
  await api(`/agent/v1/devices/${device}/result`, token, { id: commands[0].request.id, status: "succeeded", code: "completed", changed_files: 2, conflicts: 1 });
  await page.locator("#refresh").click();
  await page.locator("#commands .status.succeeded").waitFor();

  await page.locator(".task button").nth(1).click();
  await page.locator("#commands .status.queued").waitFor();
  const pending = (await api(pollRoute, token, advertisement)).commands[0];
  await api(`/agent/v1/devices/${device}/result`, token, { id: pending.request.id, status: "running", code: "running", changed_files: 0, conflicts: 0 });
  await page.locator("#refresh").click();
  await page.locator("#commands .status.running").waitFor();
  page.once("dialog", dialog => dialog.accept());
  await page.getByRole("button", { name: "轮换令牌", exact: true }).click();
  await page.getByRole("heading", { name: "令牌已轮换", exact: true }).waitFor();
  const oldToken = token;
  token = (await page.locator("#enrollment").innerText()).split("\n")[1].trim();
  assert.notEqual(token, oldToken);
  await assertOldTokenRejected(oldToken);
  let registered = (await api("/api/devices"))[0];
  assert.equal(registered.id, device);
  assert.equal(registered.last_seen, null);
  assert.deepEqual(registered.tasks, []);
  const retired = (await api("/api/commands")).find(command => command.request.id === pending.request.id);
  assert.equal(retired.status, "failed");
  assert.equal(retired.result.code, "credentials_rotated");
  await page.getByText("未确认，请检查终端", { exact: true }).waitFor();
  assert.deepEqual((await api(pollRoute, token, advertisement)).commands, []);
  await page.locator("#refresh").click();
  await page.locator(".task-title strong").filter({ hasText: unsafeName }).waitFor();
  assert.equal(await page.evaluate(() => localStorage.length + sessionStorage.length), 0);
  assert.equal(await page.evaluate(() => window.injected), undefined);
  const output = process.env.MYSYNC_SCREENSHOTS || path.join(temp, "screenshots");
  await mkdir(output, { recursive: true });
  // Remove the one-time secret, rather than only collapsing it for screenshots.
  await page.locator("#dismiss-enrollment").click();
  assert.equal(await page.locator("#enrollment").textContent(), "");
  await page.locator(".enroll summary").click();
  await page.screenshot({ path: path.join(output, "workbench-desktop.png"), fullPage: true, animations: "disabled" });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.screenshot({ path: path.join(output, "workbench-mobile.png"), fullPage: true, animations: "disabled" });
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), "Mobile page overflows horizontally");
  page.once("dialog", dialog => dialog.accept());
  await page.locator(".device .danger").click();
  await page.getByText("已撤销", { exact: true }).waitFor();
  assert.equal((await api("/api/devices"))[0].revoked, true);
  await assertOldTokenRejected(token);
  page.once("dialog", dialog => dialog.accept());
  await page.getByRole("button", { name: "重新配对", exact: true }).click();
  await page.getByRole("heading", { name: "重新配对令牌", exact: true }).waitFor();
  const repairedToken = (await page.locator("#enrollment").innerText()).split("\n")[1].trim();
  assert.notEqual(repairedToken, token);
  await assertOldTokenRejected(token);
  token = repairedToken;
  registered = (await api("/api/devices"))[0];
  assert.equal(registered.id, device);
  assert.equal(registered.name, "Browser test node");
  assert.equal(registered.revoked, false);
  assert.deepEqual((await api(pollRoute, token, advertisement)).commands, []);
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1), "Pairing token panel overflows on mobile");
  await page.locator("#dismiss-enrollment").click();

  // A credential response that arrives after logout must not repopulate the DOM.
  let responseReady, releaseResponse;
  const received = new Promise(resolve => { responseReady = resolve; });
  const release = new Promise(resolve => { releaseResponse = resolve; });
  await page.route("**/api/devices/*/rotate-token", async route => {
    const response = await route.fetch();
    responseReady();
    await release;
    await route.fulfill({ response });
  });
  page.once("dialog", dialog => dialog.accept());
  await page.getByRole("button", { name: "轮换令牌", exact: true }).click();
  await received;
  await page.locator("#logout").click();
  releaseResponse();
  await page.waitForFunction(() => !document.querySelector(".device-access button").disabled);
  await page.locator("#login").waitFor({ state: "visible" });
  assert.equal(await page.locator("#enrollment").textContent(), "");
  assert.equal(await page.locator("#enrollment-panel").isVisible(), false);
  await page.locator("#admin-token").fill(admin);
  await page.locator("#login-form button").click();
  await page.locator("#workspace").waitFor({ state: "visible" });
  assert.equal(await page.locator("#enrollment-panel").isVisible(), false);
  assert.equal(await page.locator(".device").count(), 1);
  await page.locator("#logout").click();
  assert.equal(await page.evaluate(() => localStorage.length + sessionStorage.length), 0);
  assert.deepEqual(errors, []);
  console.log("Workbench browser acceptance passed: enrollment, safe rendering, command/results, token rotation, mobile layout, revocation/re-pairing and in-flight logout isolation.");
} finally {
  await browser?.close();
  if (hub.exitCode === null) {
    hub.kill("SIGINT");
    await new Promise(resolve => hub.once("exit", resolve));
  }
  await rm(temp, { recursive: true, force: true });
}
