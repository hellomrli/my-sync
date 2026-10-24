//! 夸克网盘（**非官方接口**，Cookie 认证）。
//!
//! 接口依据：公开整理的 Quark API 手册 + 社区实现（alist 的 quark driver 等）。
//! 字段名/端点均来自这些社区文档，**不是夸克官方公开 API**，随时可能改版；因此所有
//! 解析都走「缺失即默认值 + 失败即明确错误」的路线，绝不静默成功。
//!
//! 状态：**未联调**——需要真实 Cookie 才能验证。
//!
//! 架构说明：夸克是 ID 型网盘（接口只认 fid），而 [`StorageProvider`] 契约是路径型。
//! 本适配器内部维护 `path → fid` 缓存（仅目录）与「父目录 fid → 子项列表」缓存，
//! 对外仍按路径工作：路径逐段解析，目录缺失时按需创建。

use crate::common::{from_unix, http_status_error, ji64, jstr, ju64, retry};
use chrono::Utc;
use mysync_core::path::{name_remote, normalize_remote, parent_remote};
use mysync_core::{
    Capabilities, EntryKind, PResult, ProviderAccount, ProviderError, ProviderKind, RemoteEntry,
    Secret, StorageProvider, TransferObserver, UploadFailure, UploadOutcome, UploadTask,
};
use parking_lot::Mutex;
use reqwest::{Method, RequestBuilder};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

/// 非官方 PC 端接口前缀（社区文档）。
const BASE: &str = "https://drive-pc.quark.cn/1/clouddrive";

/// 单分片上传上限。超过这个大小需要 OSS 分片 + CompleteMultipartUpload，
/// 参数无法从现有社区文档可靠确认，因此直接明确报 Unsupported（见 `upload`）。
const SIMPLE_MAX: u64 = 5 * 1024 * 1024;

/// OSS 直传使用的 UA：必须与 `auth_meta` 里签名的那一行完全一致。
const OSS_UA: &str = "aliyun-sdk-js/1.0.0";

/// 目录列表缓存有效期。备份/对账时同一父目录会被反复列出，短 TTL 能显著省请求。
const LIST_TTL: Duration = Duration::from_secs(30);

/// 列表分页大小（社区文档约定 100）。
const PAGE_SIZE: usize = 100;

/// 单个响应最多翻多少页，防止接口异常时死循环。
const MAX_PAGES: u32 = 1000;

/// 夸克目录项的解析结果。
#[derive(Debug, Clone)]
struct QuarkItem {
    fid: String,
    name: String,
    is_dir: bool,
    size: u64,
    /// 服务端 `updated_at`，毫秒时间戳（社区文档）。
    updated_ms: i64,
}

/// 一个目录的子项缓存。
struct CachedList {
    at: Instant,
    items: Vec<QuarkItem>,
}

pub struct QuarkProvider {
    http: reqwest::Client,
    /// 浏览器登录后完整的 Cookie 头（敏感，任何日志/错误信息里都不能带）。
    cookie: String,
    /// 账户 `extra.root_fid`，默认 "0" = 网盘根目录。
    root_fid: String,
    /// 目录 path → fid。只缓存目录：文件 fid 会随覆盖上传变化，缓存它容易误判类型。
    ids: Mutex<HashMap<String, String>>,
    /// 目录 fid → 子项列表。
    lists: Mutex<HashMap<String, CachedList>>,
}

pub fn new(
    account: &ProviderAccount,
    secret: Secret,
    http: reqwest::Client,
) -> PResult<Arc<dyn StorageProvider>> {
    let cookie = secret
        .get("cookie")
        .map(str::trim)
        .filter(|c| !c.is_empty())
        .ok_or_else(|| {
            ProviderError::AuthExpired("夸克网盘缺少 Cookie，请在账户设置里重新登录".into())
        })?;
    // extra 里的 root_fid 允许是字符串或数字，jstr 两种都吃。
    let root_fid = jstr(&account.extra, "root_fid")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "0".to_string());

    Ok(Arc::new(QuarkProvider {
        http,
        cookie: cookie.to_string(),
        root_fid,
        ids: Mutex::new(HashMap::new()),
        lists: Mutex::new(HashMap::new()),
    }))
}

impl QuarkProvider {
    // ---------------------------------------------------------------- 请求层

    /// 组装带公共 query / 公共头的请求。
    ///
    /// 所有请求都必须带 `pr=ucpro&fr=pc&uc_param_str=&__t=<ms>&__dt=1000`，
    /// 这是社区文档里 PC 端接口的固定参数。
    fn request(&self, method: Method, endpoint: &str, query: &[(&str, String)]) -> RequestBuilder {
        let ts = Utc::now().timestamp_millis();
        let mut q: Vec<(&str, String)> = vec![
            ("pr", "ucpro".to_string()),
            ("fr", "pc".to_string()),
            ("uc_param_str", String::new()),
            ("__t", ts.to_string()),
            ("__dt", "1000".to_string()),
        ];
        q.extend(query.iter().cloned());

        self.http
            .request(method, format!("{BASE}{endpoint}"))
            .query(&q)
            .header("origin", "https://pan.quark.cn")
            .header("referer", "https://pan.quark.cn/")
            .header("content-type", "application/json")
            .header("cookie", &self.cookie)
    }

    /// 调一次接口并解包 `{status, code, message, data}`。
    /// 网络错误/5xx/429 走 common::retry 退避重试；业务错误立即返回。
    async fn api(
        &self,
        method: Method,
        endpoint: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> PResult<Value> {
        // 元数据请求没有外部取消令牌（trait 也不给），这里用一个不会被取消的令牌，
        // 只借用 retry 的退避逻辑。上传/下载的长传输另行处理取消。
        let cancel = CancellationToken::new();
        retry(3, &cancel, || async {
            let mut rb = self.request(method.clone(), endpoint, query);
            if let Some(body) = body {
                rb = rb.json(body);
            }
            self.send_once(rb, endpoint).await
        })
        .await
    }

    async fn send_once(&self, rb: RequestBuilder, label: &str) -> PResult<Value> {
        let resp = rb.send().await.map_err(net_err)?;
        let status = resp.status();
        let text = resp.text().await.map_err(net_err)?;
        if !status.is_success() {
            return Err(api_status_error(status.as_u16(), label, &text));
        }
        parse_envelope(label, &text)
    }

    // ---------------------------------------------------------------- 缓存

    fn remember(&self, path: &str, fid: &str) {
        let mut ids = self.ids.lock();
        // 缓存只是加速，过大时直接清空重来，避免长跑任务内存无界增长。
        if ids.len() > 50_000 {
            ids.clear();
        }
        ids.insert(path.to_string(), fid.to_string());
    }

    fn forget(&self, path: &str) {
        self.ids.lock().remove(path);
    }

    fn forget_subtree(&self, path: &str) {
        if path == "/" {
            return;
        }
        let prefix = format!("{path}/");
        let mut ids = self.ids.lock();
        ids.retain(|k, _| k != path && !k.starts_with(&prefix));
    }

    fn forget_list(&self, fid: &str) {
        self.lists.lock().remove(fid);
    }

    // ---------------------------------------------------------------- 列表 / 解析

    /// 列出一个目录的全部子项（自动翻页，带 30s 缓存）。
    async fn list_items(&self, fid: &str) -> PResult<Vec<QuarkItem>> {
        {
            let lists = self.lists.lock();
            if let Some(cached) = lists.get(fid) {
                if cached.at.elapsed() < LIST_TTL {
                    return Ok(cached.items.clone());
                }
            }
        }

        let mut page: u32 = 1;
        let mut items: Vec<QuarkItem> = Vec::new();
        // 第一页的 metadata._total 才是有效总数；只有一页时接口可能不带 metadata。
        let mut total: Option<u64> = None;

        loop {
            let query = vec![
                ("pdir_fid", fid.to_string()),
                ("_page", page.to_string()),
                ("_size", PAGE_SIZE.to_string()),
                ("_fetch_total", "1".to_string()),
                ("_sort", "file_name:asc".to_string()),
                ("fetch_all_file", "1".to_string()),
            ];
            let data = self.api(Method::GET, "/file/sort", &query, None).await?;
            let list = data
                .get("list")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let got = list.len();
            for raw in &list {
                items.push(parse_item(raw));
            }

            if total.is_none() {
                total = data
                    .get("metadata")
                    .and_then(|m| m.get("_total"))
                    .and_then(Value::as_u64);
            }

            let done = got == 0
                || total
                    .map(|t| items.len() as u64 >= t)
                    .unwrap_or(got < PAGE_SIZE);
            if done {
                break;
            }
            page += 1;
            if page > MAX_PAGES {
                return Err(ProviderError::remote(
                    "too_many_pages",
                    format!("夸克目录 {fid} 分页超过 {MAX_PAGES} 页，已中止"),
                ));
            }
            if items.len() > 1_000_000 {
                return Err(ProviderError::remote(
                    "too_many_entries",
                    format!("夸克目录 {fid} 子项超过 100 万，已中止"),
                ));
            }
        }

        {
            let mut lists = self.lists.lock();
            if lists.len() > 4096 {
                lists.clear();
            }
            lists.insert(
                fid.to_string(),
                CachedList {
                    at: Instant::now(),
                    items: items.clone(),
                },
            );
        }
        Ok(items)
    }

    /// 逐段解析目录路径，返回 fid。
    ///
    /// - `create = false`：任一段不存在 → `Ok(None)`（不创建）；
    /// - `create = true`：缺失的目录逐级创建（`create_dir` / 上传父目录用）。
    ///
    /// 中途遇到同名**文件**时报 Conflict，避免把文件当目录继续往下走。
    async fn resolve_dir(&self, path: &str, create: bool) -> PResult<Option<String>> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Ok(Some(self.root_fid.clone()));
        }

        let mut parent_fid = self.root_fid.clone();
        let mut acc = String::new();
        for seg in normalized[1..].split('/') {
            acc.push('/');
            acc.push_str(seg);

            if let Some(fid) = self.ids.lock().get(&acc).cloned() {
                parent_fid = fid;
                continue;
            }

            let items = self.list_items(&parent_fid).await?;
            match items.iter().find(|i| i.name == seg) {
                Some(item) if item.is_dir => {
                    self.remember(&acc, &item.fid);
                    parent_fid = item.fid.clone();
                }
                Some(_) => {
                    return Err(ProviderError::Conflict(format!(
                        "{acc} 已存在且不是目录"
                    )))
                }
                None if create => {
                    let fid = self.create_child_dir(&parent_fid, seg).await?;
                    self.remember(&acc, &fid);
                    // 父目录多了一个子项，旧列表作废。
                    self.forget_list(&parent_fid);
                    parent_fid = fid;
                }
                None => return Ok(None),
            }
        }
        Ok(Some(parent_fid))
    }

    /// 在父目录里按名字查一个项（文件或目录）。列表缓存命中时零额外请求。
    async fn lookup_item(&self, path: &str) -> PResult<Option<QuarkItem>> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Ok(Some(QuarkItem {
                fid: self.root_fid.clone(),
                name: "/".to_string(),
                is_dir: true,
                size: 0,
                updated_ms: 0,
            }));
        }

        let (parent, name) = split_path(&normalized);
        let parent_fid = match self.resolve_dir(&parent, false).await? {
            Some(fid) => fid,
            None => return Ok(None),
        };
        let items = self.list_items(&parent_fid).await?;
        Ok(items.into_iter().find(|i| i.name == name))
    }

    /// 强制刷新父目录后再查一次。
    ///
    /// 用在「查错就会造成覆盖/误删」的场景（覆盖上传、删除、重命名）：列表缓存
    /// 只活 30s，但刚好在窗口内被外部删除/新建的项会被漏判，这里多花一次
    /// list 请求换取正确性。
    async fn lookup_item_fresh(&self, path: &str) -> PResult<Option<QuarkItem>> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return self.lookup_item(&normalized).await;
        }
        let (parent, _) = split_path(&normalized);
        if let Some(parent_fid) = self.resolve_dir(&parent, false).await? {
            self.forget_list(&parent_fid);
        }
        self.lookup_item(&normalized).await
    }

    // ---------------------------------------------------------------- 变更操作

    async fn create_child_dir(&self, parent_fid: &str, name: &str) -> PResult<String> {
        let body = json!({
            "pdir_fid": parent_fid,
            "file_name": name,
            "dir_init_lock": false,
        });
        let data = self.api(Method::POST, "/file", &[], Some(&body)).await?;
        jstr(&data, "fid")
            .filter(|f| !f.is_empty())
            .ok_or_else(|| ProviderError::remote("no_fid", format!("夸克创建目录 {name} 未返回 fid")))
    }

    async fn delete_item(&self, fid: &str, label: &str) -> PResult<()> {
        let body = json!({
            "action_type": 2,
            "filelist": [fid],
            "exclude_fids": [],
        });
        let data = self.api(Method::POST, "/file/delete", &[], Some(&body)).await?;
        self.poll_task(&data, label).await
    }

    async fn move_item(&self, fid: &str, to_pdir_fid: &str, label: &str) -> PResult<()> {
        let body = json!({
            "action_type": 1,
            "to_pdir_fid": to_pdir_fid,
            "filelist": [fid],
            "exclude_fids": [],
        });
        let data = self.api(Method::POST, "/file/move", &[], Some(&body)).await?;
        self.poll_task(&data, label).await
    }

    /// 同目录改名。
    ///
    /// 移动接口（/file/move）只换父目录、不带新文件名，无法完成改名。这里用
    /// `POST /file/rename {fid, file_name}`——该端点同样来自社区实现（alist 的
    /// quark driver），不在主流程文档里；若夸克改版，会以明确的 Remote 错误上报。
    async fn rename_in_place(&self, fid: &str, new_name: &str) -> PResult<()> {
        let body = json!({
            "fid": fid,
            "file_name": new_name,
        });
        self.api(Method::POST, "/file/rename", &[], Some(&body))
            .await?;
        Ok(())
    }

    /// 删除 / 移动都是异步任务：接口先回 task_id，再轮询 `/task` 到 status=2。
    async fn poll_task(&self, data: &Value, label: &str) -> PResult<()> {
        match jstr(data, "task_id") {
            Some(id) if !id.is_empty() => self.wait_task(&id, label).await,
            // 部分操作同步完成，没有 task_id，直接算成功。
            _ => Ok(()),
        }
    }

    async fn wait_task(&self, task_id: &str, label: &str) -> PResult<()> {
        const MAX_POLLS: u32 = 40;
        for _ in 0..MAX_POLLS {
            let query = vec![
                ("task_id", task_id.to_string()),
                ("retry_index", "0".to_string()),
            ];
            let data = self.api(Method::GET, "/task", &query, None).await?;
            match ji64(&data, "status") {
                2 => return Ok(()),
                3 => {
                    let msg = jstr(&data, "message").unwrap_or_else(|| "任务失败".to_string());
                    return Err(ProviderError::remote(
                        "task_failed",
                        format!("夸克 {label} 任务失败：{msg}"),
                    ));
                }
                _ => tokio::time::sleep(Duration::from_millis(400)).await,
            }
        }
        Err(ProviderError::remote_retryable(
            "task_timeout",
            format!("夸克 {label} 任务 {task_id} 在预期时间内未完成"),
        ))
    }

    // ---------------------------------------------------------------- 上传

    /// 把文件流式 PUT 到 OSS，返回 OSS 的响应。进度按实际读出的字节上报。
    async fn put_oss(
        &self,
        task: &UploadTask<'_>,
        url: String,
        oss_date: &str,
        auth_key: &str,
    ) -> std::result::Result<reqwest::Response, UploadFailure> {
        use futures::StreamExt;

        let stream = task
            .source
            .stream_range(0, task.size)
            .await
            .map_err(UploadFailure::Failed)?;

        let counter = Arc::new(AtomicU64::new(0));
        let counter2 = counter.clone();
        let token = task.cancel.clone();
        let body_stream = stream.map(move |item| {
            if token.is_cancelled() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "已取消",
                ));
            }
            if let Ok(bytes) = &item {
                counter2.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            }
            item
        });

        let rb = self
            .http
            .put(url)
            .header("authorization", auth_key)
            .header("content-type", "application/octet-stream")
            .header("x-oss-date", oss_date)
            .header("x-oss-user-agent", OSS_UA)
            // 显式给长度：流式 body 默认用 chunked，OSS 对分片 PUT 更认 Content-Length。
            .header("content-length", task.size.to_string())
            .body(reqwest::Body::wrap_stream(body_stream));

        let send = rb.send();
        futures::pin_mut!(send);
        let mut ticker = tokio::time::interval(Duration::from_millis(120));

        loop {
            tokio::select! {
                _ = task.cancel.cancelled() => {
                    return Err(UploadFailure::Failed(ProviderError::Cancelled));
                }
                _ = ticker.tick() => {
                    let sent = counter.load(Ordering::Relaxed).min(task.size);
                    task.observer.on_progress(sent, task.size);
                }
                resp = &mut send => {
                    if task.cancel.is_cancelled() {
                        return Err(UploadFailure::Failed(ProviderError::Cancelled));
                    }
                    return resp.map_err(|e| UploadFailure::Failed(net_err(e)));
                }
            }
        }
    }
}

// -------------------------------------------------------------------- 纯函数

fn normalize(path: &str) -> PResult<String> {
    normalize_remote(path).map_err(|e| ProviderError::Local(e.to_string()))
}

/// "/a/b.txt" → ("/a", "b.txt")；根目录不要传进来。
fn split_path(path: &str) -> (String, String) {
    (
        parent_remote(path),
        name_remote(path).to_string(),
    )
}

fn child_path(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

/// 夸克列表项字段：fid / file_name / dir / size / updated_at（社区文档）。
fn parse_item(v: &Value) -> QuarkItem {
    QuarkItem {
        fid: jstr(v, "fid").unwrap_or_default(),
        name: jstr(v, "file_name").unwrap_or_default(),
        is_dir: truthy(v.get("dir")),
        size: ju64(v, "size"),
        updated_ms: ji64(v, "updated_at"),
    }
}

/// 社区接口里布尔字段偶尔以 0/1 或字符串出现，统一兜一下。
fn truthy(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        Some(Value::String(s)) => s == "true" || s == "1",
        _ => false,
    }
}

fn to_entry(item: &QuarkItem, path: String) -> RemoteEntry {
    RemoteEntry {
        path,
        kind: if item.is_dir {
            EntryKind::Dir
        } else {
            EntryKind::File
        },
        size: item.size,
        modified: from_unix(item.updated_ms),
        id: Some(item.fid.clone()),
    }
}

/// 解析统一响应信封：`{"status":200,"code":0,"message":"","data":...}`。
/// code != 0 一律视为失败；status 非 0/200 也视为失败（有些网关会直接回 4xx/5xx 语义）。
fn parse_envelope(label: &str, text: &str) -> PResult<Value> {
    if text.trim().is_empty() {
        return Ok(Value::Null);
    }
    let v: Value = serde_json::from_str(text).map_err(|e| {
        ProviderError::remote("bad_json", format!("夸克 {label} 响应不是合法 JSON：{e}"))
    })?;

    let status = ji64(&v, "status");
    let code = ji64(&v, "code");
    let message = jstr(&v, "message").unwrap_or_default();
    if (status != 0 && status != 200) || code != 0 {
        return Err(map_quark_error(label, status, code, &message));
    }
    Ok(v.get("data").cloned().unwrap_or(Value::Null))
}

/// 业务错误码 → ProviderError。
///
/// 31001/31003/31004 是社区文档里常见的「未登录 / 登录失效」；其余按关键字兜底，
/// 未覆盖的错误统一作为不可重试的 Remote 上报，避免瞎重试。
fn map_quark_error(label: &str, status: i64, code: i64, message: &str) -> ProviderError {
    let detail = if message.is_empty() {
        format!("夸克 {label} 返回错误码 {code}（status={status}）")
    } else {
        message.to_string()
    };
    let lowered = detail.to_lowercase();

    let auth = matches!(code, 401 | 31001 | 31003 | 31004)
        || status == 401
        || status == 403
        || lowered.contains("cookie")
        || detail.contains("未登录")
        || detail.contains("登录失效");
    if auth {
        return ProviderError::AuthExpired(detail);
    }
    if matches!(code, 429) || detail.contains("频繁") || detail.contains("限流") {
        return ProviderError::RateLimited(detail);
    }
    if detail.contains("空间不足") || detail.contains("容量不足") || detail.contains("已满") {
        return ProviderError::QuotaExceeded(detail);
    }
    if status >= 500 || matches!(code, 500..=599) {
        return ProviderError::remote_retryable(code.to_string(), detail);
    }
    ProviderError::remote(code.to_string(), detail)
}

/// HTTP 层错误映射：先走 common::http_status_error，再把 403 归为登录失效。
/// 夸克的 Cookie 过期/风控经常表现为 403，提示「重新登录」比「无权限」更可操作。
fn api_status_error(status: u16, label: &str, body: &str) -> ProviderError {
    match http_status_error(status, label, body) {
        ProviderError::Forbidden(msg) => ProviderError::AuthExpired(msg),
        other => other,
    }
}

fn net_err(e: reqwest::Error) -> ProviderError {
    if e.is_timeout() {
        ProviderError::Network("夸克请求超时".into())
    } else if e.is_connect() {
        ProviderError::Network(format!("连接夸克失败：{e}"))
    } else if e.is_body() || e.is_decode() {
        ProviderError::Network(format!("传输中断：{e}"))
    } else {
        ProviderError::Network(e.to_string())
    }
}

/// OSS 直传的签名串。格式来自社区实现，换行和大小写都必须精确。
fn build_auth_meta(oss_date: &str) -> String {
    format!(
        "PUT\n\napplication/octet-stream\n{oss_date}\nx-oss-date:{oss_date}\nx-oss-user-agent:{OSS_UA}"
    )
}

/// `https://{bucket}.pds.quark.cn/{obj_key}?partNumber=1&uploadId={upload_id}`
fn oss_url(bucket: &str, obj_key: &str, upload_id: &str) -> PResult<String> {
    let mut url = url::Url::parse(&format!("https://{bucket}.pds.quark.cn/")).map_err(|e| {
        ProviderError::remote(
            "bad_oss_url",
            format!("夸克上传域名非法（bucket={bucket}）：{e}"),
        )
    })?;
    url.set_path(&format!("/{}", obj_key.trim_start_matches('/')));
    url.query_pairs_mut()
        .append_pair("partNumber", "1")
        .append_pair("uploadId", upload_id);
    Ok(url.to_string())
}

fn check_upload_cancel(task: &UploadTask<'_>) -> std::result::Result<(), UploadFailure> {
    if task.cancel.is_cancelled() {
        Err(UploadFailure::Failed(ProviderError::Cancelled))
    } else {
        Ok(())
    }
}

/// `upload/pre` 的关键字段缺一不可，缺了就别再往下走。
fn need_str(
    v: &Value,
    key: &str,
    label: &str,
) -> std::result::Result<String, UploadFailure> {
    jstr(v, key)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            UploadFailure::Failed(ProviderError::remote(
                "bad_upload_pre",
                format!("夸克 {label} 未返回 {key}，无法继续上传"),
            ))
        })
}

// -------------------------------------------------------------------- trait

#[async_trait::async_trait]
impl StorageProvider for QuarkProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::Quark
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            // 分片上传尚未实现，见 upload()。
            chunked_upload: false,
            max_simple_upload: SIMPLE_MAX,
            max_file_size: SIMPLE_MAX,
            server_side_move: true,
            // 复制端点不在社区文档的可靠范围内，copy() 明确报 Unsupported。
            server_side_copy: false,
            rapid_upload: false,
            needs_md5: false,
            quota: false,
        }
    }

    async fn stat(&self, path: &str) -> PResult<Option<RemoteEntry>> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Ok(Some(RemoteEntry {
                path: "/".to_string(),
                kind: EntryKind::Dir,
                size: 0,
                modified: None,
                id: Some(self.root_fid.clone()),
            }));
        }

        let item = match self.lookup_item(&normalized).await? {
            Some(item) => item,
            // 缓存里没有时强制刷新一次再判「不存在」，避免 30s 窗口内误报。
            None => match self.lookup_item_fresh(&normalized).await? {
                Some(item) => item,
                None => return Ok(None),
            },
        };

        // 路径解析只给出 fid；stat 再用 /file 拉一次最新元数据（大小、时间可能刚变）。
        let query = vec![("fids", item.fid.clone())];
        let data = self.api(Method::GET, "/file", &query, None).await?;
        let fresh = data
            .get("list")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .cloned();
        match fresh {
            Some(raw) => Ok(Some(to_entry(&parse_item(&raw), normalized))),
            None => {
                // 列表与 /file 之间被删掉了。
                self.forget(&normalized);
                Ok(None)
            }
        }
    }

    async fn list(&self, path: &str) -> PResult<Vec<RemoteEntry>> {
        let normalized = normalize(path)?;
        let fid = match self.resolve_dir(&normalized, false).await? {
            Some(fid) => fid,
            None => return Err(ProviderError::NotFound(normalized)),
        };

        let items = self.list_items(&fid).await?;
        Ok(items
            .iter()
            .filter(|i| !i.name.is_empty() && !i.fid.is_empty())
            .map(|i| to_entry(i, child_path(&normalized, &i.name)))
            .collect())
    }

    async fn create_dir(&self, path: &str) -> PResult<()> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Ok(());
        }
        // 幂等：已存在的目录直接命中缓存，只有缺失的段才会真正建。
        self.resolve_dir(&normalized, true).await?;
        Ok(())
    }

    async fn delete(&self, path: &str) -> PResult<()> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Err(ProviderError::Unsupported(
                "拒绝删除夸克网盘根目录".to_string(),
            ));
        }

        let (parent, _) = split_path(&normalized);
        let parent_fid = self.resolve_dir(&parent, false).await?;

        // 幂等：不存在就当已删除；用 fresh 避免缓存窗口内误判成「不存在」。
        let item = match self.lookup_item_fresh(&normalized).await? {
            Some(item) => item,
            None => return Ok(()),
        };

        self.delete_item(&item.fid, &normalized).await?;
        self.forget_subtree(&normalized);
        if let Some(fid) = parent_fid {
            self.forget_list(&fid);
        }
        if item.is_dir {
            self.forget_list(&item.fid);
        }
        Ok(())
    }

    async fn rename(&self, from: &str, to: &str) -> PResult<()> {
        let from = normalize(from)?;
        let to = normalize(to)?;
        if from == to {
            return Ok(());
        }
        if from == "/" || to == "/" {
            return Err(ProviderError::Unsupported(
                "没有重命名夸克根目录的语义".to_string(),
            ));
        }

        let src = self
            .lookup_item_fresh(&from)
            .await?
            .ok_or_else(|| ProviderError::NotFound(from.clone()))?;

        let (from_parent, _) = split_path(&from);
        let (to_parent, to_name) = split_path(&to);

        let from_parent_fid = self
            .resolve_dir(&from_parent, false)
            .await?
            .ok_or_else(|| ProviderError::NotFound(from_parent.clone()))?;
        let to_parent_fid = self
            .resolve_dir(&to_parent, true)
            .await?
            .ok_or_else(|| {
                ProviderError::remote(
                    "no_target_parent",
                    format!("无法解析夸克目标目录 {to_parent}"),
                )
            })?;

        // 目标已存在时按「覆盖」语义处理，与 WebDAV 的 Overwrite: T 保持一致。
        if let Some(existing) = self.lookup_item_fresh(&to).await? {
            if existing.fid == src.fid {
                return Ok(());
            }
            self.delete_item(&existing.fid, &to).await?;
            self.forget_subtree(&to);
            self.forget_list(&to_parent_fid);
        }

        if from_parent_fid == to_parent_fid {
            if to_name != src.name {
                self.rename_in_place(&src.fid, &to_name).await?;
            }
        } else {
            // 夸克没有「移动 + 改名」的合并接口：先在同目录改名，再移动到目标目录。
            // 若第二步失败，文件会以新名字留在原目录（返回错误，不做静默回滚）。
            if to_name != src.name {
                self.rename_in_place(&src.fid, &to_name).await?;
            }
            self.move_item(&src.fid, &to_parent_fid, &to).await?;
        }

        self.forget_subtree(&from);
        self.forget_subtree(&to);
        self.forget_list(&from_parent_fid);
        self.forget_list(&to_parent_fid);
        if src.is_dir {
            self.forget_list(&src.fid);
        }
        Ok(())
    }

    async fn copy(&self, _from: &str, _to: &str) -> PResult<()> {
        // 社区文档里没有可靠、稳定的服务端复制端点；不编造参数。
        Err(ProviderError::Unsupported(
            "夸克非官方接口未提供可靠的复制端点，需要复制请改用「下载后上传」".to_string(),
        ))
    }

    async fn upload(
        &self,
        task: UploadTask<'_>,
    ) -> std::result::Result<UploadOutcome, UploadFailure> {
        check_upload_cancel(&task)?;
        if task.size > SIMPLE_MAX {
            // 大文件需要 OSS 分片（4MB/片 + CompleteMultipartUpload），参数无法确认，
            // 明确报 Unsupported 而不是假装成功或猜参数。
            return Err(UploadFailure::Failed(ProviderError::Unsupported(format!(
                "夸克大文件分片上传尚未实现（单文件上限 {} MB，当前 {} 字节）",
                SIMPLE_MAX / (1024 * 1024),
                task.size
            ))));
        }

        let normalized = normalize_remote(task.remote_path)
            .map_err(|e| UploadFailure::Failed(ProviderError::Local(e.to_string())))?;
        if normalized == "/" {
            return Err(UploadFailure::Failed(ProviderError::Local(
                "上传目标不能是网盘根目录".to_string(),
            )));
        }
        let (parent_path, file_name) = split_path(&normalized);

        let parent_fid = self
            .resolve_dir(&parent_path, true)
            .await
            .map_err(UploadFailure::Failed)?
            .ok_or_else(|| {
                UploadFailure::Failed(ProviderError::remote(
                    "no_parent_fid",
                    format!("无法解析夸克目录 {parent_path}"),
                ))
            })?;

        // 同名目标按覆盖处理：先删旧文件。同名目录不删（删目录代价太大），直接冲突。
        if let Some(existing) = self
            .lookup_item_fresh(&normalized)
            .await
            .map_err(UploadFailure::Failed)?
        {
            if existing.is_dir {
                return Err(UploadFailure::Failed(ProviderError::Conflict(format!(
                    "{normalized} 已存在同名目录，拒绝覆盖"
                ))));
            }
            self.delete_item(&existing.fid, &normalized)
                .await
                .map_err(UploadFailure::Failed)?;
            self.forget_subtree(&normalized);
            self.forget_list(&parent_fid);
        }

        check_upload_cancel(&task)?;
        task.observer.on_progress(0, task.size);

        let now_ms = Utc::now().timestamp_millis();
        let updated_at = task
            .mtime
            .map(|m| m.timestamp_millis())
            .unwrap_or(now_ms);
        let pre_body = json!({
            "ccp_hash_update": true,
            "parallel_upload": true,
            "pdir_fid": parent_fid.clone(),
            "dir_name": "",
            "size": task.size,
            "file_name": file_name,
            "format_type": "application/octet-stream",
            "l_updated_at": updated_at,
            "l_created_at": now_ms,
        });
        let pre = self
            .api(Method::POST, "/file/upload/pre", &[], Some(&pre_body))
            .await
            .map_err(UploadFailure::Failed)?;
        check_upload_cancel(&task)?;

        let task_id = need_str(&pre, "task_id", "upload/pre")?;
        let upload_id = need_str(&pre, "upload_id", "upload/pre")?;
        let obj_key = need_str(&pre, "obj_key", "upload/pre")?;
        let bucket = need_str(&pre, "bucket", "upload/pre")?;
        // auth_info 可能是字符串也可能是对象，原样回传，不做类型假设。
        let auth_info = pre.get("auth_info").cloned().unwrap_or(Value::Null);

        // 有 md5/sha1 就先报给服务端（服务端可用于校验，也可能触发秒传）。
        let mut hash_body = json!({ "task_id": task_id.clone() });
        let mut has_hash = false;
        if let Some(md5) = task.hashes.md5.as_deref().filter(|s| !s.is_empty()) {
            hash_body["md5"] = json!(md5);
            has_hash = true;
        }
        if let Some(sha1) = task.hashes.sha1.as_deref().filter(|s| !s.is_empty()) {
            hash_body["sha1"] = json!(sha1);
            has_hash = true;
        }
        if has_hash {
            self.api(Method::POST, "/file/update/hash", &[], Some(&hash_body))
                .await
                .map_err(UploadFailure::Failed)?;
            check_upload_cancel(&task)?;
        }

        // OSS 直传签名：auth_meta 里的日期必须和 PUT 的 x-oss-date 完全一致。
        let oss_date = httpdate::fmt_http_date(std::time::SystemTime::now());
        let auth_body = json!({
            "task_id": task_id.clone(),
            "auth_info": auth_info,
            "auth_meta": build_auth_meta(&oss_date),
        });
        let auth = self
            .api(Method::POST, "/file/upload/auth", &[], Some(&auth_body))
            .await
            .map_err(UploadFailure::Failed)?;
        let auth_key = need_str(&auth, "auth_key", "upload/auth")?;
        check_upload_cancel(&task)?;

        let url = oss_url(&bucket, &obj_key, &upload_id).map_err(UploadFailure::Failed)?;
        let resp = self.put_oss(&task, url, &oss_date, &auth_key).await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(UploadFailure::Failed(http_status_error(
                status.as_u16(),
                &normalized,
                &body,
            )));
        }
        check_upload_cancel(&task)?;

        let finish_body = json!({
            "task_id": task_id,
            "obj_key": obj_key,
        });
        let finish = self
            .api(Method::POST, "/file/upload/finish", &[], Some(&finish_body))
            .await
            .map_err(UploadFailure::Failed)?;

        task.observer.on_progress(task.size, task.size);
        self.forget_subtree(&normalized);
        self.forget_list(&parent_fid);

        // 以服务端为准构造 entry；拿不到就退回本地信息（调用方仍可 stat 复核）。
        let entry = match self.lookup_item(&normalized).await {
            Ok(Some(item)) => to_entry(&item, normalized.clone()),
            _ => RemoteEntry {
                path: normalized.clone(),
                kind: EntryKind::File,
                size: task.size,
                modified: task.mtime.or_else(|| Some(Utc::now())),
                id: jstr(&finish, "fid").filter(|s| !s.is_empty()),
            },
        };
        Ok(UploadOutcome {
            entry,
            bytes_sent: task.size,
            // 单分片上传没有可续传的 upload_id；断点续传状态留空。
            upload_id: None,
        })
    }

    async fn download(
        &self,
        path: &str,
        dest: &Path,
        observer: &dyn TransferObserver,
        cancel: &CancellationToken,
    ) -> PResult<u64> {
        let normalized = normalize(path)?;
        if cancel.is_cancelled() {
            return Err(ProviderError::Cancelled);
        }

        let item = self
            .lookup_item(&normalized)
            .await?
            .ok_or_else(|| ProviderError::NotFound(normalized.clone()))?;
        if item.is_dir {
            return Err(ProviderError::Conflict(format!(
                "{normalized} 是目录，不能下载"
            )));
        }

        let body = json!({ "fids": [item.fid.clone()] });
        let data = self
            .api(Method::POST, "/file/download", &[], Some(&body))
            .await?;
        let url = data
            .as_array()
            .and_then(|a| a.first())
            .and_then(|v| jstr(v, "download_url"))
            .filter(|u| !u.is_empty())
            .ok_or_else(|| {
                ProviderError::remote(
                    "no_download_url",
                    format!(
                        "夸克未返回 {normalized} 的下载地址（可能被风控；此时带 Cookie 直连同样会失败）"
                    ),
                )
            })?;

        // 下载地址是 CDN 域名，仍然带 Cookie + referer，兼容需要鉴权的返回。
        let resp = self
            .http
            .get(&url)
            .header("cookie", &self.cookie)
            .header("referer", "https://pan.quark.cn/")
            .send()
            .await
            .map_err(net_err)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(http_status_error(status.as_u16(), &normalized, &body));
        }

        let total = resp.content_length().unwrap_or(item.size);
        if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| ProviderError::Local(e.to_string()))?;
        }
        let mut file = tokio::fs::File::create(dest)
            .await
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let mut stream = resp.bytes_stream();
        use futures::StreamExt;
        let mut written: u64 = 0;

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(ProviderError::Cancelled);
                }
                chunk = stream.next() => {
                    match chunk {
                        Some(Ok(bytes)) => {
                            file.write_all(&bytes)
                                .await
                                .map_err(|e| ProviderError::Local(e.to_string()))?;
                            written += bytes.len() as u64;
                            observer.on_progress(written, total.max(written));
                        }
                        Some(Err(e)) => return Err(net_err(e)),
                        None => break,
                    }
                }
            }
        }
        file.flush()
            .await
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_success_envelope() {
        let data = parse_envelope(
            "/file/sort",
            r#"{"status":200,"code":0,"message":"","data":{"list":[]}}"#,
        )
        .unwrap();
        assert!(data.get("list").is_some());
    }

    #[test]
    fn maps_auth_error_code() {
        let err = parse_envelope(
            "/file/sort",
            r#"{"status":200,"code":31001,"message":"请先登录"}"#,
        )
        .unwrap_err();
        assert!(matches!(err, ProviderError::AuthExpired(_)));
    }

    #[test]
    fn maps_http_403_to_auth_expired() {
        assert!(matches!(
            api_status_error(403, "/file/sort", "forbidden"),
            ProviderError::AuthExpired(_)
        ));
    }

    #[test]
    fn parses_item_fields() {
        let v = json!({
            "fid": "fid-1",
            "file_name": "a.txt",
            "dir": false,
            "size": 12,
            "updated_at": 1_600_000_000_000i64
        });
        let item = parse_item(&v);
        assert_eq!(item.fid, "fid-1");
        assert_eq!(item.name, "a.txt");
        assert!(!item.is_dir);
        assert_eq!(item.size, 12);
        assert!(item.updated_ms > 0);
    }

    #[test]
    fn builds_oss_url_with_encoding() {
        let url = oss_url("bucket-1", "dir/a b.bin", "up=1").unwrap();
        assert!(url.starts_with("https://bucket-1.pds.quark.cn/"));
        assert!(url.contains("partNumber=1"));
        assert!(url.contains("uploadId=up%3D1"));
        assert!(url.contains("a%20b.bin"));
    }

    #[test]
    fn builds_auth_meta_exactly() {
        let meta = build_auth_meta("Wed, 21 Oct 2015 07:28:00 GMT");
        assert_eq!(
            meta,
            "PUT\n\napplication/octet-stream\nWed, 21 Oct 2015 07:28:00 GMT\n\
             x-oss-date:Wed, 21 Oct 2015 07:28:00 GMT\nx-oss-user-agent:aliyun-sdk-js/1.0.0"
        );
    }
}
