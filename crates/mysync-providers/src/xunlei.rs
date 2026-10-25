//! 迅雷云盘适配器（**非官方接口**，Refresh Token 认证）。
//!
//! 接口依据：alist / OpenList 的 thunder 驱动与公开抓包参数整理，
//! 字段名按 `https://api-pan.xunlei.com/drive/v1` 的抓包结果书写；迅雷随时可能改动，
//! 因此所有「结构不确定」的地方都选择**明确报错**而不是猜测。
//!
//! 认证流程：
//! 1. 用 `refresh_token` + `client_id` / `client_secret` 调 xluser 换 `access_token`；
//! 2. 之后所有请求带 `Authorization: Bearer <access_token>`；
//! 3. 401 时丢掉缓存并刷新一次，仍失败才判定登录失效。
//!
//! 路径模型：迅雷只认 ID。适配器内部维护「目录路径 → 目录 ID」缓存，
//! 逐段用列表接口按名字解析父目录，缺失时按需创建；文件不缓存 ID，一律按
//! 父目录 + 名字定位，避免把文件 ID 当成目录 ID 传给写接口。
//!
//! 状态：**未联调**（无真实账号）；上传分片参数拿不到就直接 `Unsupported`。

use crate::common::{from_unix, http_status_error, jstr, ju64, parse_rfc3339};
use chrono::{DateTime, Utc};
use futures::{pin_mut, StreamExt};
use mysync_core::path::{join_remote, name_remote, normalize_remote, parent_remote};
use mysync_core::{
    Capabilities, EntryKind, PResult, ProviderAccount, ProviderError, ProviderKind, RemoteEntry,
    ResumeState, Secret, StorageProvider, TransferObserver, UploadFailure, UploadOutcome,
    UploadTask,
};
use parking_lot::Mutex;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

/// 迅雷云盘 API 根地址（非官方接口）
const API_BASE: &str = "https://api-pan.xunlei.com/drive/v1";
/// 令牌刷新地址（xluser 域，非官方接口）
const TOKEN_URL: &str = "https://xluser-ssl.xunlei.com/v1/auth/token";
/// access token 提前刷新窗口，避免请求刚发出就过期
const TOKEN_MARGIN: Duration = Duration::from_secs(120);
/// 小文件整块读进内存再 PUT（能算准 Content-Length）；大文件流式传，避免吃内存
const MEMORY_THRESHOLD: u64 = 32 * 1024 * 1024;
/// 分页防御上限：服务端 page_token 异常时不至于死循环
const MAX_PAGES: usize = 1000;

/// 令牌状态：access / refresh 都可能被服务端轮换，集中放一把锁里。
struct TokenState {
    access: Option<String>,
    expires_at: Option<Instant>,
    refresh: String,
}

pub struct XunleiProvider {
    http: reqwest::Client,
    credentials: crate::common::CredentialWriter,
    client_id: String,
    client_secret: String,
    /// 根目录 ID；空串 = 迅雷「我的云盘」根（根目录的 parent_id 就是空串）
    root_id: String,
    tokens: Mutex<TokenState>,
    /// 刷新串行化：并发 401 时只打一次令牌接口
    refresh_lock: tokio::sync::Mutex<()>,
    /// path → 文件夹 ID 缓存（只缓存目录；目录 ID 才能安全地当 parent_id 用）
    dir_ids: Mutex<HashMap<String, String>>,
}

pub fn new(
    account: &ProviderAccount,
    secret: Secret,
    http: reqwest::Client,
    credentials: crate::common::CredentialWriter,
) -> PResult<Arc<dyn StorageProvider>> {
    let refresh = secret
        .get("refresh_token")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ProviderError::Unsupported("迅雷缺少 refresh_token，请重新抓取登录凭据".into())
        })?
        .to_string();
    let client_id = secret
        .get("client_id")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ProviderError::Unsupported("迅雷缺少 client_id".into()))?
        .to_string();
    let client_secret = secret
        .get("client_secret")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ProviderError::Unsupported("迅雷缺少 client_secret".into()))?
        .to_string();

    // extra.root_folder_id 可空 = 根目录；兼容数字与字符串两种写法
    let root_id = account
        .extra
        .get("root_folder_id")
        .and_then(|v| {
            v.as_str()
                .map(str::to_string)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        })
        .map(|s| s.trim().to_string())
        .unwrap_or_default();

    Ok(Arc::new(XunleiProvider {
        http,
        credentials,
        client_id,
        client_secret,
        root_id,
        tokens: Mutex::new(TokenState {
            access: None,
            expires_at: None,
            refresh,
        }),
        refresh_lock: tokio::sync::Mutex::new(()),
        dir_ids: Mutex::new(HashMap::new()),
    }))
}

impl XunleiProvider {
    // ---------- 缓存 ----------

    fn cache_get(&self, path: &str) -> Option<String> {
        self.dir_ids.lock().get(path).cloned()
    }

    fn cache_put(&self, path: &str, id: &str) {
        if id.is_empty() || path == "/" {
            return;
        }
        self.dir_ids.lock().insert(path.to_string(), id.to_string());
    }

    /// 删除某路径及其所有后代的缓存（文件被删/目录被移走后，旧 ID 全部作废）
    fn cache_drop_prefix(&self, path: &str) {
        let mut map = self.dir_ids.lock();
        if path == "/" {
            map.clear();
            return;
        }
        map.remove(path);
        let prefix = format!("{path}/");
        map.retain(|key, _| !key.starts_with(&prefix));
    }

    // ---------- 令牌 ----------

    /// 拿一个可用的 access token；过期或没有就刷新。
    async fn token(&self) -> PResult<String> {
        {
            let state = self.tokens.lock();
            if let Some(access) = &state.access {
                let still_valid = state
                    .expires_at
                    .map(|exp| exp > Instant::now() + TOKEN_MARGIN)
                    .unwrap_or(true);
                if still_valid {
                    return Ok(access.clone());
                }
            }
        }
        self.refresh().await
    }

    /// 用 refresh_token 换 access_token（非官方接口）。
    ///
    /// 网络层失败保留 `Network`（可重试）；令牌被拒 / 响应不合法则统一按
    /// `AuthExpired("refresh token 失效")` 处理，提示用户重新登录。
    async fn refresh(&self) -> PResult<String> {
        let _gate = self.refresh_lock.lock().await;

        // 等锁期间可能已被别的任务刷新过，直接复用
        {
            let state = self.tokens.lock();
            if let Some(access) = &state.access {
                if state
                    .expires_at
                    .map(|exp| exp > Instant::now() + TOKEN_MARGIN)
                    .unwrap_or(false)
                {
                    return Ok(access.clone());
                }
            }
        }

        let refresh_token = self.tokens.lock().refresh.clone();
        if refresh_token.is_empty() {
            return Err(ProviderError::AuthExpired(
                "迅雷 refresh token 缺失，请重新登录".into(),
            ));
        }

        let payload = json!({
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
        });
        let resp = self
            .http
            .post(TOKEN_URL)
            .json(&payload)
            .send()
            .await
            .map_err(net_err)?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            tracing::warn!("迅雷 refresh token 刷新被拒：HTTP {}", status.as_u16());
            return Err(ProviderError::AuthExpired("refresh token 失效".into()));
        }
        let value: Value = serde_json::from_str(&text)
            .map_err(|_| ProviderError::AuthExpired("refresh token 失效".into()))?;
        let access = jstr(&value, "access_token")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ProviderError::AuthExpired("refresh token 失效".into()))?;
        let new_refresh = jstr(&value, "refresh_token").filter(|s| !s.is_empty());
        let expires_in = ju64(&value, "expires_in");
        // expires_in 缺失时按 1 小时估算；真过期了 401 兜底会再刷一次
        let ttl = if expires_in == 0 { 3600 } else { expires_in };
        self.credentials.save(&access, new_refresh.as_deref())?;

        {
            let mut state = self.tokens.lock();
            state.access = Some(access.clone());
            state.expires_at = Some(Instant::now() + Duration::from_secs(ttl));
            if let Some(rotated) = new_refresh {
                state.refresh = rotated;
            }
        }
        Ok(access)
    }

    /// 只有「当前缓存的 token 正是刚被拒的那个」时才清空，避免把并发刷新出来的新 token 干掉。
    fn invalidate_token(&self, used: &str) {
        let mut state = self.tokens.lock();
        if state.access.as_deref() == Some(used) {
            state.access = None;
            state.expires_at = None;
        }
    }

    // ---------- HTTP ----------

    /// 带 Bearer 的请求；401 时刷新一次再重试，第二次仍 401 视为登录失效。
    async fn api(
        &self,
        method: Method,
        url: String,
        body: Option<&Value>,
    ) -> PResult<reqwest::Response> {
        let mut last: Option<ProviderError> = None;
        for _ in 0..2 {
            let token = self.token().await?;
            let mut rb = self
                .http
                .request(method.clone(), url.as_str())
                .bearer_auth(&token);
            if let Some(payload) = body {
                rb = rb.json(payload);
            }
            let resp = rb.send().await.map_err(net_err)?;
            if resp.status() != StatusCode::UNAUTHORIZED {
                return Ok(resp);
            }
            self.invalidate_token(&token);
            last = Some(ProviderError::AuthExpired(format!(
                "迅雷接口 401（已尝试刷新令牌）：{url}"
            )));
        }
        Err(last.unwrap_or_else(|| ProviderError::AuthExpired("迅雷接口认证失败".into())))
    }

    /// 调接口并把响应解析成 JSON；空响应体（DELETE / PATCH 常见）返回 Null。
    async fn json_call(
        &self,
        method: Method,
        url: String,
        body: Option<Value>,
        path: &str,
    ) -> PResult<Value> {
        let resp = self.api(method, url, body.as_ref()).await?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(http_status_error(status.as_u16(), path, &text));
        }
        if text.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&text)
            .map_err(|e| ProviderError::remote("bad_json", format!("迅雷响应不是合法 JSON：{e}")))
    }

    // ---------- 列表 / 解析 ----------

    /// 列出某目录 ID 下的全部直接子项（自动翻页）。
    async fn list_children(&self, dir_id: &str, path: &str) -> PResult<Vec<XlFile>> {
        let mut out = Vec::new();
        let mut page_token: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut url = format!("{API_BASE}/files?parent_id={}&filters=", enc(dir_id));
            if let Some(token) = &page_token {
                url.push_str("&page_token=");
                url.push_str(&enc(token));
            }
            let value = self.json_call(Method::GET, url, None, path).await?;
            if let Some(items) = value.get("files").and_then(Value::as_array) {
                for item in items {
                    match parse_file(item) {
                        Some(file) => out.push(file),
                        None => tracing::warn!("迅雷列表里有无法解析的条目，已跳过"),
                    }
                }
            }
            match jstr(&value, "next_page_token").filter(|s| !s.is_empty()) {
                Some(next) => page_token = Some(next),
                None => return Ok(out),
            }
        }
        Err(ProviderError::remote(
            "too_many_pages",
            format!("迅雷目录 {path} 分页超过 {MAX_PAGES} 页，已中止"),
        ))
    }

    async fn find_child(
        &self,
        parent_id: &str,
        name: &str,
        parent_path: &str,
    ) -> PResult<Option<XlFile>> {
        Ok(self
            .list_children(parent_id, parent_path)
            .await?
            .into_iter()
            .find(|f| f.name == name))
    }

    /// 路径 → 目录 ID。`create_missing` 为 true 时逐段补建缺失目录。
    async fn dir_id(&self, path: &str, create_missing: bool) -> PResult<String> {
        let normalized = remote_path(path)?;
        if normalized == "/" {
            return Ok(self.root_id.clone());
        }
        if let Some(id) = self.cache_get(&normalized) {
            return Ok(id);
        }

        let mut parent_id = self.root_id.clone();
        let mut current = String::new();
        for segment in normalized.trim_start_matches('/').split('/') {
            current.push('/');
            current.push_str(segment);
            if let Some(id) = self.cache_get(&current) {
                parent_id = id;
                continue;
            }
            let parent_path = parent_remote(&current);
            match self.find_child(&parent_id, segment, &parent_path).await? {
                Some(file) if file.is_dir() => {
                    parent_id = file.id.clone();
                    self.cache_put(&current, &file.id);
                }
                Some(_) => {
                    return Err(ProviderError::Conflict(format!(
                        "{current} 在迅雷上已存在且不是目录"
                    )))
                }
                None if create_missing => {
                    parent_id = self.create_folder(&parent_id, segment, &current).await?;
                }
                None => return Err(ProviderError::NotFound(current)),
            }
        }
        Ok(parent_id)
    }

    /// 建目录（非官方接口：POST /files，kind=drive#folder）。
    async fn create_folder(&self, parent_id: &str, name: &str, path: &str) -> PResult<String> {
        let body = json!({
            "name": name,
            "parent_id": parent_id,
            "kind": "drive#folder",
        });
        let created = self
            .json_call(Method::POST, format!("{API_BASE}/files"), Some(body), path)
            .await?;
        if let Some(id) = extract_id(&created) {
            self.cache_put(path, &id);
            return Ok(id);
        }
        // 响应结构不确定：没带 id 就再列一次父目录按名字找
        if let Some(file) = self.find_child(parent_id, name, path).await? {
            self.cache_put(path, &file.id);
            return Ok(file.id);
        }
        Err(ProviderError::remote(
            "bad_response",
            format!("迅雷在 {path} 建目录后没有返回 id，接口可能已变更"),
        ))
    }

    /// GET /files/{id}：详情（改时间、下载直链都从这里来）。
    async fn get_file_json(&self, id: &str, path: &str) -> PResult<Value> {
        self.json_call(
            Method::GET,
            format!("{API_BASE}/files/{}", enc(id)),
            None,
            path,
        )
        .await
    }

    /// 按逻辑路径找一个文件/目录（不创建任何东西）。
    async fn lookup(&self, want: &str) -> PResult<Option<XlFile>> {
        // 缓存里只有目录：用详情接口确认并顺手拿到 modified_time
        if let Some(id) = self.cache_get(want) {
            match self.get_file_json(&id, want).await {
                Ok(value) => {
                    let file = parse_file(&value).ok_or_else(|| {
                        ProviderError::remote(
                            "bad_file",
                            format!("迅雷返回的 {want} 详情缺少 id，接口可能已变更"),
                        )
                    })?;
                    return Ok(Some(file));
                }
                // 缓存过期（远端已删）：清掉再按名字重新找
                Err(ProviderError::NotFound(_)) => self.cache_drop_prefix(want),
                Err(e) => return Err(e),
            }
        }

        let name = name_remote(want).to_string();
        if name.is_empty() {
            return Ok(None);
        }
        let parent = parent_remote(want);
        let parent_id = match self.dir_id(&parent, false).await {
            Ok(id) => id,
            // 父目录不存在（或父路径其实是文件）：按「不存在」处理
            Err(ProviderError::NotFound(_)) | Err(ProviderError::Conflict(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let found = self.find_child(&parent_id, &name, &parent).await?;
        if let Some(file) = &found {
            if file.is_dir() {
                self.cache_put(want, &file.id);
            }
        }
        Ok(found)
    }

    /// 删除一个 ID（幂等：404 视为已删）。
    async fn delete_id(&self, id: &str, path: &str) -> PResult<()> {
        let resp = self
            .api(
                Method::DELETE,
                format!("{API_BASE}/files/{}", enc(id)),
                None,
            )
            .await?;
        let status = resp.status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        Err(http_status_error(status.as_u16(), path, &body))
    }

    // ---------- 上传 ----------

    /// 把整个文件 PUT 到迅雷给的 endpoint。
    ///
    /// 迅雷的分片协议参数结构不稳定，这里只做「一次 PUT 传完」：
    /// 小文件用 `read_range` 整块读（能算 Content-Length），大文件流式读，
    /// 两者都回报进度并响应取消。
    async fn put_object(&self, task: &UploadTask<'_>, url: &str) -> Result<(), UploadFailure> {
        if task.size <= MEMORY_THRESHOLD {
            let data = task
                .source
                .read_range(0, task.size as usize)
                .await
                .map_err(UploadFailure::Failed)?;
            task.observer.on_progress(data.len() as u64, task.size);
            let request = self
                .http
                .put(url)
                .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
                .body(data)
                .send();
            pin_mut!(request);
            let resp = tokio::select! {
                _ = task.cancel.cancelled() => return Err(cancelled_upload()),
                resp = &mut request => resp.map_err(|e| UploadFailure::Failed(net_err(e)))?,
            };
            return finish_upload(resp, task.remote_path).await;
        }

        let stream = task
            .source
            .stream_range(0, u64::MAX)
            .await
            .map_err(UploadFailure::Failed)?;
        let counter = Arc::new(AtomicU64::new(0));
        let counted = counter.clone();
        let token = task.cancel.clone();
        let body_stream = stream.map(move |item| {
            if token.is_cancelled() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "已取消",
                ));
            }
            if let Ok(bytes) = &item {
                counted.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            }
            item
        });

        let request = self
            .http
            .put(url)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(reqwest::Body::wrap_stream(body_stream))
            .send();
        pin_mut!(request);
        let mut ticker = tokio::time::interval(Duration::from_millis(120));
        let resp = loop {
            tokio::select! {
                _ = task.cancel.cancelled() => return Err(cancelled_upload()),
                _ = ticker.tick() => {
                    let sent = counter.load(Ordering::Relaxed).min(task.size);
                    task.observer.on_progress(sent, task.size);
                }
                resp = &mut request => {
                    break resp.map_err(|e| UploadFailure::Failed(net_err(e)))?;
                }
            }
        };
        finish_upload(resp, task.remote_path).await
    }
}

// ---------- 纯函数助手 ----------

fn remote_path(input: &str) -> PResult<String> {
    normalize_remote(input).map_err(|e| ProviderError::Local(e.to_string()))
}

/// 查询串/路径片段编码。ID 与 page_token 里常有 `+ / =`，必须编码。
fn enc(value: &str) -> String {
    use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
    utf8_percent_encode(value, NON_ALPHANUMERIC).to_string()
}

/// 迅雷 file 对象。字段缺失很常见，尽量容错，但 id 必须有。
#[derive(Debug, Clone)]
struct XlFile {
    id: String,
    name: String,
    kind: String,
    size: u64,
    modified: Option<DateTime<Utc>>,
}

impl XlFile {
    fn is_dir(&self) -> bool {
        self.kind == "drive#folder"
    }
}

fn parse_file(value: &Value) -> Option<XlFile> {
    let id = jstr(value, "id").filter(|s| !s.is_empty())?;
    let name = jstr(value, "name").unwrap_or_default();
    let kind = jstr(value, "kind").unwrap_or_else(|| "drive#file".into());
    let size = ju64(value, "size");
    // modified_time 有的是 RFC3339，有的是秒/毫秒时间戳
    let modified = jstr(value, "modified_time").and_then(|raw| {
        parse_rfc3339(&raw).or_else(|| raw.parse::<i64>().ok().and_then(from_unix))
    });
    Some(XlFile {
        id,
        name,
        kind,
        size,
        modified,
    })
}

/// 建文件/建目录的响应可能直接给 id，也可能包在 file / data 里。
fn extract_id(value: &Value) -> Option<String> {
    jstr(value, "id")
        .or_else(|| value.get("file").and_then(|f| jstr(f, "id")))
        .or_else(|| value.get("data").and_then(|d| jstr(d, "id")))
        .filter(|s| !s.is_empty())
}

/// 下载直链可能在顶层，也可能包在 file 里。
fn download_link(value: &Value) -> Option<String> {
    jstr(value, "web_content_link")
        .or_else(|| value.get("file").and_then(|f| jstr(f, "web_content_link")))
        .filter(|s| !s.is_empty())
}

fn to_entry(path: String, file: &XlFile) -> RemoteEntry {
    RemoteEntry {
        path,
        kind: if file.is_dir() {
            EntryKind::Dir
        } else {
            EntryKind::File
        },
        size: if file.is_dir() { 0 } else { file.size },
        modified: file.modified,
        id: Some(file.id.clone()).filter(|s| !s.is_empty()),
    }
}

fn cancelled_upload() -> UploadFailure {
    UploadFailure::Interrupted {
        reason: ProviderError::Cancelled,
        resume: ResumeState::default(),
    }
}

/// 上传 PUT 的状态码检查：统一走 common 的状态码映射（401→AuthExpired 等）。
async fn finish_upload(resp: reqwest::Response, path: &str) -> Result<(), UploadFailure> {
    let status = resp.status();
    if status.is_success() {
        return Ok(());
    }
    let body = resp.text().await.unwrap_or_default();
    Err(UploadFailure::Failed(http_status_error(
        status.as_u16(),
        path,
        &body,
    )))
}

fn net_err(e: reqwest::Error) -> ProviderError {
    if e.is_timeout() {
        ProviderError::Network("请求超时".into())
    } else if e.is_connect() {
        ProviderError::Network(format!("连接失败: {e}"))
    } else if e.is_body() || e.is_decode() {
        ProviderError::Network(format!("传输中断: {e}"))
    } else {
        ProviderError::Network(e.to_string())
    }
}

// ---------- StorageProvider ----------

#[async_trait::async_trait]
impl StorageProvider for XunleiProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::Xunlei
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            // 分片续传协议参数结构不稳定，本轮只做单次 PUT
            chunked_upload: false,
            max_simple_upload: u64::MAX,
            max_file_size: u64::MAX,
            // 改名/移动走 PATCH /files/{id}
            server_side_move: true,
            // 迅雷云盘接口未暴露复制
            server_side_copy: false,
            rapid_upload: false,
            needs_md5: false,
            // /drive/v1/about 未纳入接口事实，暂不查询容量
            quota: false,
        }
    }

    async fn stat(&self, path: &str) -> PResult<Option<RemoteEntry>> {
        let want = remote_path(path)?;
        if want == "/" {
            return Ok(Some(RemoteEntry {
                path: "/".to_string(),
                kind: EntryKind::Dir,
                size: 0,
                modified: None,
                // 迅雷根目录本身就是空 parent_id，没有 ID 可给
                id: Some(self.root_id.clone()).filter(|s| !s.is_empty()),
            }));
        }
        let found = self.lookup(&want).await?;
        Ok(found.map(|file| to_entry(want, &file)))
    }

    async fn list(&self, path: &str) -> PResult<Vec<RemoteEntry>> {
        let want = remote_path(path)?;
        let dir_id = self.dir_id(&want, false).await?;
        let children = self.list_children(&dir_id, &want).await?;
        let mut out = Vec::with_capacity(children.len());
        for child in children {
            let child_path = match join_remote(&want, &child.name) {
                Ok(p) => p,
                Err(e) => {
                    // 迅雷文件名可能带控制字符/反斜杠，无法映射成合法远端路径
                    tracing::warn!("迅雷条目 {} 无法映射成远端路径（{e}），已跳过", child.name);
                    continue;
                }
            };
            if child.is_dir() {
                self.cache_put(&child_path, &child.id);
            }
            out.push(to_entry(child_path, &child));
        }
        Ok(out)
    }

    async fn create_dir(&self, path: &str) -> PResult<()> {
        let want = remote_path(path)?;
        if want == "/" {
            return Ok(());
        }
        let name = name_remote(&want).to_string();
        let parent = parent_remote(&want);
        // 逐段补建父目录，保证 create_dir 在任意深度都幂等
        let parent_id = self.dir_id(&parent, true).await?;
        if let Some(existing) = self.find_child(&parent_id, &name, &parent).await? {
            if existing.is_dir() {
                self.cache_put(&want, &existing.id);
                return Ok(());
            }
            return Err(ProviderError::Conflict(format!("{want} 已存在且不是目录")));
        }
        self.create_folder(&parent_id, &name, &want).await?;
        Ok(())
    }

    async fn delete(&self, path: &str) -> PResult<()> {
        let want = remote_path(path)?;
        if want == "/" {
            // 保护：绝不把「删除根」当成清空网盘
            return Err(ProviderError::Unsupported("拒绝删除迅雷云盘根目录".into()));
        }
        let Some(entry) = self.lookup(&want).await? else {
            // 契约要求幂等：已经不存在就当成功
            self.cache_drop_prefix(&want);
            return Ok(());
        };
        self.delete_id(&entry.id, &want).await?;
        self.cache_drop_prefix(&want);
        Ok(())
    }

    async fn rename(&self, from: &str, to: &str) -> PResult<()> {
        let from = remote_path(from)?;
        let to = remote_path(to)?;
        if from == to {
            return Ok(());
        }
        if from == "/" || to == "/" {
            return Err(ProviderError::Unsupported(
                "不能重命名或移动迅雷云盘根目录".into(),
            ));
        }
        let src = self
            .lookup(&from)
            .await?
            .ok_or_else(|| ProviderError::NotFound(from.clone()))?;

        let to_parent = parent_remote(&to);
        let to_name = name_remote(&to).to_string();
        let to_parent_id = self.dir_id(&to_parent, false).await?;
        let from_parent = parent_remote(&from);
        let from_parent_id = self.dir_id(&from_parent, false).await?;

        // 目标同名项先删掉（覆盖语义，与 WebDAV Overwrite: T 一致）
        if let Some(dst) = self.find_child(&to_parent_id, &to_name, &to_parent).await? {
            if dst.id != src.id {
                self.delete_id(&dst.id, &to).await?;
                self.cache_drop_prefix(&to);
            }
        }

        let mut body = json!({ "name": to_name });
        if from_parent_id != to_parent_id {
            body["parent_id"] = json!(to_parent_id);
        }
        self.json_call(
            Method::PATCH,
            format!("{API_BASE}/files/{}", enc(&src.id)),
            Some(body),
            &from,
        )
        .await?;

        // 旧路径及其后代的缓存全部作废
        self.cache_drop_prefix(&from);
        self.cache_drop_prefix(&to);
        if src.is_dir() {
            self.cache_put(&to, &src.id);
        }
        Ok(())
    }

    async fn copy(&self, _from: &str, _to: &str) -> PResult<()> {
        // 非官方接口里没有复制能力：不假装成功，交给引擎回退成「下载 + 上传」
        Err(ProviderError::Unsupported(
            "迅雷云盘接口未提供复制能力".into(),
        ))
    }

    async fn upload(
        &self,
        task: UploadTask<'_>,
    ) -> std::result::Result<UploadOutcome, UploadFailure> {
        if task.cancel.is_cancelled() {
            return Err(UploadFailure::Failed(ProviderError::Cancelled));
        }
        let want = remote_path(task.remote_path).map_err(UploadFailure::Failed)?;
        let name = name_remote(&want).to_string();
        if name.is_empty() {
            return Err(UploadFailure::Failed(ProviderError::Unsupported(
                "目标路径缺少文件名".into(),
            )));
        }
        let parent = parent_remote(&want);
        let parent_id = self
            .dir_id(&parent, true)
            .await
            .map_err(UploadFailure::Failed)?;

        // 迅雷同一目录不允许同名文件并存：先删旧的，再建新的（覆盖语义）
        match self
            .find_child(&parent_id, &name, &parent)
            .await
            .map_err(UploadFailure::Failed)?
        {
            Some(existing) if existing.is_dir() => {
                return Err(UploadFailure::Failed(ProviderError::Conflict(format!(
                    "{want} 已存在且是目录"
                ))))
            }
            Some(existing) => {
                self.delete_id(&existing.id, &want)
                    .await
                    .map_err(UploadFailure::Failed)?;
            }
            None => {}
        }

        // 1) 申请上传：POST /files（非官方接口，UPLOAD_TYPE_RESUMABLE）
        let create = json!({
            "name": name.clone(),
            "parent_id": parent_id.clone(),
            "size": task.size,
            "kind": "drive#file",
            "upload_type": "UPLOAD_TYPE_RESUMABLE",
        });
        let created = self
            .json_call(
                Method::POST,
                format!("{API_BASE}/files"),
                Some(create),
                &want,
            )
            .await
            .map_err(UploadFailure::Failed)?;
        let file_id = extract_id(&created);

        // 2) 拿 upload_params；结构不确定，顶层和 file 里都认
        let params = created
            .get("upload_params")
            .or_else(|| created.get("file").and_then(|f| f.get("upload_params")));
        let endpoint = params
            .and_then(|p| jstr(p, "endpoint"))
            .filter(|s| !s.is_empty());
        let Some(endpoint) = endpoint else {
            // 不编造分片协议：清掉刚建的空壳记录，然后明确报错
            if let Some(id) = &file_id {
                let _ = self.delete_id(id, &want).await;
            }
            return Err(UploadFailure::Failed(ProviderError::Unsupported(
                "迅雷上传参数未在响应中出现，接口可能已变更".into(),
            )));
        };
        let upload_url = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
            endpoint
        } else {
            format!("https://api-pan.xunlei.com{endpoint}")
        };

        // 3) PUT 上传内容；失败/取消都清掉空壳，避免留下 0 字节文件
        if let Err(e) = self.put_object(&task, &upload_url).await {
            if let Some(id) = &file_id {
                let _ = self.delete_id(id, &want).await;
            }
            return Err(e);
        }

        // 4) 回查校验：PUT 2xx 不等于真的落盘，以列表里的大小为准
        match self.find_child(&parent_id, &name, &parent).await {
            Ok(Some(file)) if task.size == 0 || file.size == task.size => {
                task.observer.on_progress(task.size, task.size);
                let upload_id = Some(file.id.clone()).filter(|s| !s.is_empty());
                Ok(UploadOutcome {
                    entry: to_entry(want, &file),
                    bytes_sent: task.size,
                    upload_id,
                })
            }
            Ok(Some(file)) => Err(UploadFailure::Failed(ProviderError::Remote {
                code: "upload_incomplete".into(),
                message: format!(
                    "迅雷上传后云端大小 {} 与本地 {} 不一致，接口可能已变更",
                    file.size, task.size
                ),
                retryable: false,
            })),
            Ok(None) => Err(UploadFailure::Failed(ProviderError::Remote {
                code: "upload_not_visible".into(),
                message: "迅雷上传请求成功，但目录里查不到该文件，接口可能已变更".into(),
                // 可能是列表延迟，允许引擎重试一次
                retryable: true,
            })),
            Err(e) => Err(UploadFailure::Failed(e)),
        }
    }

    async fn download(
        &self,
        path: &str,
        dest: &Path,
        observer: &dyn TransferObserver,
        cancel: &CancellationToken,
    ) -> PResult<u64> {
        let want = remote_path(path)?;
        if want == "/" {
            return Err(ProviderError::Unsupported("不能下载根目录".into()));
        }
        let file = self
            .lookup(&want)
            .await?
            .ok_or_else(|| ProviderError::NotFound(want.clone()))?;
        if file.is_dir() {
            return Err(ProviderError::Unsupported(format!(
                "{want} 是目录，不能下载"
            )));
        }

        // 1) 详情拿 web_content_link
        let detail = self.get_file_json(&file.id, &want).await?;
        let link = download_link(&detail).ok_or_else(|| {
            ProviderError::remote(
                "no_download_link",
                format!("迅雷未返回 {want} 的下载直链（可能被限速或违规拦截）"),
            )
        })?;

        // 2) 直链自带签名，**不能**再带 Authorization，否则预签名校验会失败
        let resp = self.http.get(link.as_str()).send().await.map_err(net_err)?;
        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            // 直链有过期时间，过期后通常就是 404
            return Err(ProviderError::NotFound(format!(
                "{want}（下载直链已失效，请重试）"
            )));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(http_status_error(status.as_u16(), &want, &body));
        }

        let total = resp
            .content_length()
            .filter(|n| *n > 0)
            .unwrap_or(file.size);
        if let Some(parent_dir) = dest.parent() {
            tokio::fs::create_dir_all(parent_dir)
                .await
                .map_err(|e| ProviderError::Local(e.to_string()))?;
        }
        let mut out = tokio::fs::File::create(dest)
            .await
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let mut stream = resp.bytes_stream();
        let mut written: u64 = 0;

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(ProviderError::Cancelled);
                }
                chunk = stream.next() => {
                    match chunk {
                        Some(Ok(bytes)) => {
                            out.write_all(&bytes)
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
        out.flush()
            .await
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        Ok(written)
    }

    /// 覆盖默认实现：一次解析完路径即可，避免逐段调用 create_dir 的 O(n²) 列表请求。
    async fn ensure_dir(&self, path: &str) -> PResult<()> {
        let want = remote_path(path)?;
        if want == "/" {
            return Ok(());
        }
        self.dir_id(&want, true).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_folder_and_file() {
        let folder: Value = serde_json::from_str(
            r#"{"id":"f1","name":"备份","kind":"drive#folder","modified_time":"2024-01-02T03:04:05Z"}"#,
        )
        .unwrap();
        let parsed = parse_file(&folder).unwrap();
        assert!(parsed.is_dir());
        assert_eq!(parsed.id, "f1");
        assert!(parsed.modified.is_some());

        let file: Value = serde_json::from_str(
            r#"{"id":"x2","name":"a.txt","kind":"drive#file","size":"12","modified_time":1700000000}"#,
        )
        .unwrap();
        let parsed = parse_file(&file).unwrap();
        assert!(!parsed.is_dir());
        assert_eq!(parsed.size, 12);
        assert!(parsed.modified.is_some());
    }

    #[test]
    fn extracts_id_from_wrapped_response() {
        let wrapped: Value = serde_json::from_str(r#"{"file":{"id":"abc"}}"#).unwrap();
        assert_eq!(extract_id(&wrapped).as_deref(), Some("abc"));
        assert!(extract_id(&json!({})).is_none());
        assert!(extract_id(&json!({"id": ""})).is_none());
    }

    #[test]
    fn extracts_download_link_from_wrapper() {
        let value: Value =
            serde_json::from_str(r#"{"file":{"web_content_link":"https://x/y"}}"#).unwrap();
        assert_eq!(download_link(&value).as_deref(), Some("https://x/y"));
        assert!(download_link(&json!({})).is_none());
    }

    #[test]
    fn encodes_opaque_ids() {
        assert_eq!(enc("a+b/c="), "a%2Bb%2Fc%3D");
    }
}
