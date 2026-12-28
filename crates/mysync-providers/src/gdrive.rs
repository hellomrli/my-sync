//! Google Drive 适配器（官方 Drive API v3 + OAuth2 + 可续传上传）。
//!
//! 设计要点：
//! 1. Drive 是 ID 型 API：这里用 `Mutex<HashMap<路径, 目录 ID>>` 把路径翻译成 ID。
//!    缓存**只存目录**——只有目录能作为后续查询的 parent，把文件 ID 缓存进来会污染
//!    `ensure_dir_chain` 的类型判断。
//! 2. 所有「目录可能不存在」的语义都走 `ensure_dir_chain`（查不到就建），
//!    因此 `create_dir` / `upload` 都可以安全重入。
//! 3. Drive 的 `name` 不唯一，且上传接口没有覆盖语义：建目录前先按 name 查询；
//!    上传同名文件时先删除旧文件。
//! 4. access_token 过期（401）时用 refresh_token 换新，并且只重试一次。

use crate::common::{http_status_error, jstr, ju64, parse_rfc3339};
use chrono::Utc;
use futures::StreamExt;
use mysync_core::path::{name_remote, normalize_remote, parent_remote};
use mysync_core::{
    Capabilities, EntryKind, PResult, ProviderAccount, ProviderError, ProviderKind, Quota,
    RemoteEntry, ResumeState, Secret, StorageProvider, TransferObserver, UploadFailure,
    UploadOutcome, UploadTask,
};
use reqwest::header::{HeaderValue, LOCATION};
use reqwest::{RequestBuilder, StatusCode};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

/// Drive API v3 根地址。
const API_BASE: &str = "https://www.googleapis.com/drive/v3";
/// 上传专用根地址。
const UPLOAD_BASE: &str = "https://www.googleapis.com/upload/drive/v3";
/// OAuth2 token 端点。
const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";

/// Google 用来标记文件夹的 mimeType。
const FOLDER_MIME: &str = "application/vnd.google-apps.folder";
/// 备份场景统一按二进制流上传。
const DEFAULT_MIME: &str = "application/octet-stream";

/// 可续传分片大小：官方要求必须是 256 KiB 的倍数，这里取 8 MiB。
const CHUNK_SIZE: u64 = 8 * 1024 * 1024;
/// 列表分页大小（Drive 上限 1000）。
const PAGE_SIZE: &str = "1000";
/// 单目录列举上限；达到上限说明列表不完整，必须报错而不是返回部分结果。
const MAX_LIST_ENTRIES: usize = 1_000_000;
/// 列表 / 详情用到的字段集合，避免 Drive 返回整份元数据。
const LIST_FIELDS: &str = "nextPageToken,files(id,name,mimeType,size,modifiedTime)";
const FILE_FIELDS: &str = "id,name,size,modifiedTime,mimeType";

/// token 提前 60 秒视为过期，避免刚好卡在边界上打到 401。
const TOKEN_SKEW: Duration = Duration::from_secs(60);

pub struct GdriveProvider {
    http: reqwest::Client,
    credentials: crate::common::CredentialWriter,
    /// 账户配置的逻辑根目录 ID（`root` 表示「我的云端硬盘」）。
    root_id: String,
    client_id: Option<String>,
    client_secret: Option<String>,
    refresh_token: parking_lot::RwLock<Option<String>>,
    /// access_token 与过期时刻；刷新时用 tokio Mutex 串行化，避免并发刷新风暴。
    token: Mutex<TokenState>,
    /// 路径 → 目录 ID 缓存。
    ids: Mutex<HashMap<String, String>>,
}

#[derive(Default)]
struct TokenState {
    access_token: Option<String>,
    /// None = 过期时间未知（例如调用方直接给的静态 token），先用着，401 再刷。
    expires_at: Option<Instant>,
}

enum SessionProbe {
    /// 服务端已收完并返回了最终文件元数据。
    Complete(Value),
    /// 服务端已接收的字节数。
    Incomplete(u64),
}

pub fn new(
    account: &ProviderAccount,
    secret: Secret,
    http: reqwest::Client,
    credentials: crate::common::CredentialWriter,
) -> PResult<Arc<dyn StorageProvider>> {
    // 凭据按约定从 secret 读取；client_id / client_secret 额外兼容 UI 放在 extra 的写法。
    let read_secret = |key: &str| {
        secret
            .get(key)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let access_token = read_secret("access_token");
    let refresh_token = read_secret("refresh_token");
    let client_id = read_secret("client_id").or_else(|| pick_extra(account, "client_id"));
    let client_secret =
        read_secret("client_secret").or_else(|| pick_extra(account, "client_secret"));

    if access_token.is_none() && refresh_token.is_none() {
        return Err(ProviderError::Unsupported(
            "Google Drive 缺少 OAuth 凭据：请提供 access_token 或 refresh_token".into(),
        ));
    }

    let root_id = pick_extra(account, "root_folder_id").unwrap_or_else(|| "root".to_string());
    let mut ids = HashMap::new();
    ids.insert("/".to_string(), root_id.clone());

    Ok(Arc::new(GdriveProvider {
        http,
        credentials,
        root_id,
        client_id,
        client_secret,
        refresh_token: parking_lot::RwLock::new(refresh_token),
        token: Mutex::new(TokenState {
            access_token,
            expires_at: None,
        }),
        ids: Mutex::new(ids),
    }))
}

impl GdriveProvider {
    // ------------------------------------------------------------------
    // 认证
    // ------------------------------------------------------------------

    /// 取可用的 access_token。`force` = true 表示无条件用 refresh_token 换新。
    ///
    /// 注意：这里刻意在持锁期间做网络请求——并发任务会排队复用同一个新 token，
    /// 而不是各自刷新一次把 refresh_token 打出风控。
    async fn access_token(&self, force: bool) -> PResult<String> {
        let mut state = self.token.lock().await;
        if !force {
            if let Some(token) = state.access_token.clone() {
                let still_valid = state
                    .expires_at
                    .map(|deadline| deadline > Instant::now())
                    .unwrap_or(true);
                if still_valid {
                    return Ok(token);
                }
            }
        }

        let refresh_token = self.refresh_token.read().clone().ok_or_else(|| {
            ProviderError::AuthExpired(
                "Google Drive access_token 已失效，且没有配置 refresh_token".into(),
            )
        })?;
        let client_id = self.client_id.as_deref().ok_or_else(|| {
            ProviderError::AuthExpired("Google Drive 缺少 client_id，无法刷新 access_token".into())
        })?;
        let client_secret = self.client_secret.as_deref().ok_or_else(|| {
            ProviderError::AuthExpired(
                "Google Drive 缺少 client_secret，无法刷新 access_token".into(),
            )
        })?;

        let resp = self
            .http
            .post(TOKEN_URL)
            .form(&[
                ("client_id", client_id),
                ("client_secret", client_secret),
                ("refresh_token", refresh_token.as_str()),
                ("grant_type", "refresh_token"),
            ])
            .send()
            .await
            .map_err(net_err)?;
        let status = resp.status();
        let body = resp.text().await.map_err(net_err)?;
        if !status.is_success() {
            // invalid_grant / 凭据被吊销：统一按「需要重新授权」上报。
            return Err(ProviderError::AuthExpired(format!(
                "Google Drive 刷新 token 失败（HTTP {}）：{}",
                status.as_u16(),
                snippet(&body, 200)
            )));
        }
        let value: Value = serde_json::from_str(&body).map_err(|e| {
            ProviderError::remote("bad_json", format!("Google Drive token 响应解析失败: {e}"))
        })?;
        let token = value
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .ok_or_else(|| {
                ProviderError::remote("bad_token", "Google Drive token 响应缺少 access_token")
            })?
            .to_string();
        let expires_in = value
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(3600);
        // expires_in 太小时不至于每次请求都刷新；至少缓存 30 秒。
        let ttl = Duration::from_secs(expires_in)
            .saturating_sub(TOKEN_SKEW)
            .max(Duration::from_secs(30));

        let rotated = value
            .get("refresh_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        self.credentials.save(&token, rotated)?;
        if let Some(refresh) = rotated {
            *self.refresh_token.write() = Some(refresh.into());
        }
        state.access_token = Some(token.clone());
        state.expires_at = Some(Instant::now() + ttl);
        Ok(token)
    }

    /// 发一个带 `Authorization: Bearer` 的请求；401 时刷新一次再重试。
    /// 闭包每次收到 token 后重新构造请求，所以 body 必须可重建（JSON / Bytes）。
    async fn send_authed<F>(&self, mut build: F) -> PResult<reqwest::Response>
    where
        F: FnMut(&str) -> RequestBuilder,
    {
        let token = self.access_token(false).await?;
        let resp = build(&token).send().await.map_err(net_err)?;
        if resp.status() != StatusCode::UNAUTHORIZED {
            return Ok(resp);
        }
        let token = self.access_token(true).await?;
        build(&token).send().await.map_err(net_err)
    }

    // ------------------------------------------------------------------
    // 路径 ↔ ID
    // ------------------------------------------------------------------

    async fn cached_id(&self, path: &str) -> Option<String> {
        self.ids.lock().await.get(path).cloned()
    }

    async fn cache_put(&self, path: &str, id: &str) {
        self.ids
            .lock()
            .await
            .insert(path.to_string(), id.to_string());
    }

    /// 删除缓存中 path 本身及其所有子孙（用于删除 / 移动后失效）。
    async fn invalidate(&self, path: &str) {
        let mut ids = self.ids.lock().await;
        let prefix = format!("{}/", path.trim_end_matches('/'));
        ids.retain(|key, _| key != path && !key.starts_with(&prefix));
    }

    /// 在 parent 下按名字查一个子项。Drive 的 name 不唯一，取第一个即可。
    /// 父目录已不存在（404）时按「查不到」处理，方便调用方按缺省路径继续。
    async fn find_child(&self, parent_id: &str, name: &str) -> PResult<Option<Value>> {
        let q = format!(
            "'{}' in parents and name='{}' and trashed=false",
            escape_query(parent_id),
            escape_query(name)
        );
        let resp = self
            .send_authed(|access| {
                self.http
                    .get(format!("{API_BASE}/files"))
                    .bearer_auth(access)
                    .query(&[
                        ("q", q.as_str()),
                        ("fields", "files(id,name,mimeType,size,modifiedTime)"),
                        ("pageSize", "10"),
                    ])
            })
            .await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let value = parse_json_response(resp, name).await?;
        Ok(value
            .get("files")
            .and_then(Value::as_array)
            .and_then(|files| files.first())
            .cloned())
    }

    /// 按 ID 取详情（stat / 判断类型用）。
    async fn get_file(&self, id: &str, label: &str) -> PResult<Value> {
        let resp = self
            .send_authed(|access| {
                self.http
                    .get(format!("{API_BASE}/files/{id}"))
                    .bearer_auth(access)
                    .query(&[("fields", FILE_FIELDS)])
            })
            .await?;
        parse_json_response(resp, label).await
    }

    /// 解析绝对路径，返回命中项的 ID；中间任一层不存在返回 None。
    /// 逐段查询，目录命中即写缓存（只缓存目录，见文件头说明）。
    async fn resolve(&self, path: &str) -> PResult<Option<String>> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Ok(Some(self.root_id.clone()));
        }
        if let Some(id) = self.cached_id(&normalized).await {
            return Ok(Some(id));
        }

        let segments: Vec<&str> = normalized[1..].split('/').collect();
        let mut parent_id = self.root_id.clone();
        let mut current = String::new();
        for (index, segment) in segments.iter().enumerate() {
            current.push('/');
            current.push_str(segment);
            if let Some(id) = self.cached_id(&current).await {
                parent_id = id;
                continue;
            }
            match self.find_child(&parent_id, segment).await? {
                Some(file) => {
                    let id = file_id(&file)?;
                    if is_folder(&file) {
                        self.cache_put(&current, &id).await;
                    } else if index + 1 != segments.len() {
                        // 中间层是文件，这个路径不可能存在
                        return Ok(None);
                    }
                    parent_id = id;
                }
                None => return Ok(None),
            }
        }
        Ok(Some(parent_id))
    }

    /// 逐段确保目录存在（查不到就建），返回最终目录 ID。幂等。
    async fn ensure_dir_chain(&self, path: &str) -> PResult<String> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Ok(self.root_id.clone());
        }
        if let Some(id) = self.cached_id(&normalized).await {
            return Ok(id);
        }

        let mut parent_id = self.root_id.clone();
        let mut current = String::new();
        for segment in normalized[1..].split('/') {
            current.push('/');
            current.push_str(segment);
            if let Some(id) = self.cached_id(&current).await {
                parent_id = id;
                continue;
            }
            match self.find_child(&parent_id, segment).await? {
                Some(file) => {
                    if !is_folder(&file) {
                        return Err(ProviderError::Conflict(format!(
                            "{current} 已存在且不是文件夹"
                        )));
                    }
                    let id = file_id(&file)?;
                    self.cache_put(&current, &id).await;
                    parent_id = id;
                }
                None => {
                    let id = self.create_folder(&parent_id, segment, &current).await?;
                    self.cache_put(&current, &id).await;
                    parent_id = id;
                }
            }
        }
        Ok(parent_id)
    }

    /// 建一个文件夹。调用方已用 name 查过重名，这里直接 create。
    async fn create_folder(&self, parent_id: &str, name: &str, label: &str) -> PResult<String> {
        let metadata = json!({
            "name": name,
            "mimeType": FOLDER_MIME,
            "parents": [parent_id],
        });
        let resp = self
            .send_authed(|access| {
                self.http
                    .post(format!("{API_BASE}/files"))
                    .bearer_auth(access)
                    .query(&[("fields", "id,mimeType")])
                    .json(&metadata)
            })
            .await?;
        let value = parse_json_response(resp, label).await?;
        file_id(&value)
    }

    /// 列出某目录下的全部子项（自动翻页）。
    /// 任一页失败（含中途 404）、游标重复或达到上限时返回错误，
    /// 不把已经收到的部分条目当作完整列表。
    async fn list_raw(&self, parent_id: &str) -> PResult<Vec<Value>> {
        let q = format!("'{parent_id}' in parents and trashed=false");
        collect_pages(parent_id, |page_token| {
            let q = q.clone();
            async move {
                let resp = self
                    .send_authed(|access| {
                        let mut builder = self
                            .http
                            .get(format!("{API_BASE}/files"))
                            .bearer_auth(access)
                            .query(&[
                                ("q", q.as_str()),
                                ("fields", LIST_FIELDS),
                                ("pageSize", PAGE_SIZE),
                            ]);
                        if let Some(token) = &page_token {
                            builder = builder.query(&[("pageToken", token.as_str())]);
                        }
                        builder
                    })
                    .await?;
                // 中途 404 等 HTTP 错误经 `?` 向上传播，不能返回已收到的部分条目。
                parse_json_response(resp, parent_id).await
            }
        })
        .await
    }

    /// 按 ID 删除单个条目；404 视为已删除（幂等）。
    async fn delete_one(&self, id: &str, path: &str) -> PResult<()> {
        let resp = self
            .send_authed(|access| {
                self.http
                    .delete(format!("{API_BASE}/files/{id}"))
                    .bearer_auth(access)
            })
            .await?;
        let status = resp.status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        Err(http_status_error(status.as_u16(), path, &body))
    }

    /// 递归删除：Drive 的 DELETE 只能删空文件夹，必须自底向上清空。
    async fn delete_tree(&self, id: &str, path: &str, depth: usize) -> PResult<()> {
        if depth > 64 {
            return Err(ProviderError::remote(
                "too_deep",
                format!("{path} 层级过深，已停止递归删除"),
            ));
        }
        for file in self.list_raw(id).await? {
            let child_id = file_id(&file)?;
            let name = jstr(&file, "name").unwrap_or_else(|| child_id.clone());
            let child_path = join_remote_path(path, &name);
            if is_folder(&file) {
                Box::pin(self.delete_tree(&child_id, &child_path, depth + 1)).await?;
            } else {
                self.delete_one(&child_id, &child_path).await?;
            }
        }
        self.delete_one(id, path).await?;
        self.invalidate(path).await;
        Ok(())
    }

    /// 上传 / 覆盖前的清理：Drive 允许重名，先删掉同名文件；同名文件夹直接报冲突。
    async fn prepare_target(&self, parent_id: &str, name: &str, path: &str) -> PResult<()> {
        if let Some(existing) = self.find_child(parent_id, name).await? {
            if is_folder(&existing) {
                return Err(ProviderError::Conflict(format!(
                    "{path} 已存在同名文件夹，拒绝覆盖"
                )));
            }
            let existing_id = file_id(&existing)?;
            self.delete_one(&existing_id, path).await?;
        }
        self.invalidate(path).await;
        Ok(())
    }

    // ------------------------------------------------------------------
    // 可续传上传
    // ------------------------------------------------------------------

    /// 开启一个可续传会话，返回 session URL（响应头 Location）。
    async fn start_session(
        &self,
        parent_id: &str,
        name: &str,
        size: u64,
        label: &str,
    ) -> PResult<String> {
        let metadata = json!({
            "name": name,
            "parents": [parent_id],
            "mimeType": DEFAULT_MIME,
        });
        let resp = self
            .send_authed(|access| {
                self.http
                    .post(format!("{UPLOAD_BASE}/files"))
                    .bearer_auth(access)
                    .query(&[
                        ("uploadType", "resumable"),
                        ("fields", "id,name,size,modifiedTime,mimeType"),
                    ])
                    .header("X-Upload-Content-Type", DEFAULT_MIME)
                    .header("X-Upload-Content-Length", size.to_string())
                    .json(&metadata)
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(http_status_error(status.as_u16(), label, &body));
        }
        resp.headers()
            .get(LOCATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
            .ok_or_else(|| {
                ProviderError::remote(
                    "missing_location",
                    "Google Drive 未返回可续传会话地址（Location）",
                )
            })
    }

    /// 询问会话的服务端进度（`Content-Range: bytes */total`）。
    async fn probe_session(&self, session: &str, total: u64) -> PResult<SessionProbe> {
        let resp = self
            .http
            .put(session)
            .header("Content-Range", format!("bytes */{total}"))
            .header("Content-Length", "0")
            .body(Vec::new())
            .send()
            .await
            .map_err(net_err)?;
        let status = resp.status();
        if status == StatusCode::OK || status == StatusCode::CREATED {
            let value = parse_json_response(resp, "续传会话").await?;
            return Ok(SessionProbe::Complete(value));
        }
        if status == StatusCode::PERMANENT_REDIRECT {
            let received = range_received(resp.headers().get("range")).unwrap_or(0);
            return Ok(SessionProbe::Incomplete(received.min(total)));
        }
        let code = status.as_u16();
        let body = resp.text().await.unwrap_or_default();
        Err(http_status_error(code, "续传会话", &body))
    }

    /// 0 字节文件走 multipart 简单上传（可续传协议对空文件不友好）。
    async fn upload_empty(&self, parent_id: &str, name: &str, label: &str) -> PResult<Value> {
        let boundary = format!("mysync-{}", ulid::Ulid::new());
        let metadata = json!({
            "name": name,
            "parents": [parent_id],
            "mimeType": DEFAULT_MIME,
        })
        .to_string();
        // multipart/related：第一段 JSON 元数据，第二段空的二进制内容
        let body = format!(
            "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n\
             {metadata}\r\n--{boundary}\r\nContent-Type: {mime}\r\n\r\n\r\n\
             --{boundary}--\r\n",
            boundary = boundary,
            metadata = metadata,
            mime = DEFAULT_MIME,
        )
        .into_bytes();
        let content_type = format!("multipart/related; boundary={boundary}");
        let resp = self
            .send_authed(|access| {
                self.http
                    .post(format!("{UPLOAD_BASE}/files"))
                    .bearer_auth(access)
                    .query(&[
                        ("uploadType", "multipart"),
                        ("fields", "id,name,size,modifiedTime,mimeType"),
                    ])
                    .header("Content-Type", content_type.as_str())
                    .body(body.clone())
            })
            .await?;
        parse_json_response(resp, label).await
    }

    /// 用服务端返回的元数据组装 RemoteEntry；缺 size 时回落到任务里的大小。
    async fn outcome_entry(&self, path: &str, task: &UploadTask<'_>, file: &Value) -> RemoteEntry {
        let mut entry = entry_from_file(file, path.to_string());
        entry.kind = EntryKind::File;
        let reported = ju64(file, "size");
        entry.size = if reported > 0 { reported } else { task.size };
        if entry.modified.is_none() {
            entry.modified = task.mtime.or_else(|| Some(Utc::now()));
        }
        entry
    }
}

// ----------------------------------------------------------------------
// StorageProvider 实现
// ----------------------------------------------------------------------

#[async_trait::async_trait]
impl StorageProvider for GdriveProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::GoogleDrive
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            chunked_upload: true,
            // 官方简单上传（multipart）上限 5 MB；这里只用于 0 字节文件
            max_simple_upload: 5 * 1024 * 1024,
            max_file_size: u64::MAX,
            server_side_move: true,
            server_side_copy: true,
            rapid_upload: false,
            needs_md5: false,
            quota: true,
        }
    }

    async fn quota(&self) -> PResult<Option<Quota>> {
        let resp = self
            .send_authed(|access| {
                self.http
                    .get(format!("{API_BASE}/about"))
                    .bearer_auth(access)
                    .query(&[("fields", "storageQuota(limit,usage)")])
            })
            .await?;
        let value = parse_json_response(resp, "/about").await?;
        let storage = value.get("storageQuota").cloned().unwrap_or(Value::Null);
        let total = ju64(&storage, "limit");
        if total == 0 {
            // 没有 limit：无上限账户，UI 不展示容量
            return Ok(None);
        }
        Ok(Some(Quota {
            total,
            used: ju64(&storage, "usage"),
        }))
    }

    async fn stat(&self, path: &str) -> PResult<Option<RemoteEntry>> {
        let normalized = normalize(path)?;
        let Some(id) = self.resolve(&normalized).await? else {
            return Ok(None);
        };
        let meta = match self.get_file(&id, &normalized).await {
            Ok(meta) => meta,
            Err(ProviderError::NotFound(_)) => {
                // 缓存里的 ID 已经失效
                self.invalidate(&normalized).await;
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        Ok(Some(entry_from_file(&meta, normalized)))
    }

    async fn list(&self, path: &str) -> PResult<Vec<RemoteEntry>> {
        let normalized = normalize(path)?;
        let Some(dir_id) = self.resolve(&normalized).await? else {
            // 目录不存在：与 WebDAV 参考实现一致，按空目录返回
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for file in self.list_raw(&dir_id).await? {
            let Some(name) = jstr(&file, "name") else {
                continue;
            };
            let child_path = join_remote_path(&normalized, &name);
            let entry = entry_from_file(&file, child_path);
            if entry.is_dir() {
                if let Some(id) = &entry.id {
                    self.cache_put(&entry.path, id).await;
                }
            }
            out.push(entry);
        }
        Ok(out)
    }

    async fn create_dir(&self, path: &str) -> PResult<()> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Ok(());
        }
        self.ensure_dir_chain(&normalized).await.map(|_| ())
    }

    async fn delete(&self, path: &str) -> PResult<()> {
        let normalized = normalize(path)?;
        if normalized == "/" {
            return Err(ProviderError::Unsupported(
                "拒绝删除 Google Drive 的根目录".into(),
            ));
        }
        let Some(id) = self.resolve(&normalized).await? else {
            // 幂等：本来就不存在
            return Ok(());
        };
        let meta = match self.get_file(&id, &normalized).await {
            Ok(meta) => meta,
            Err(ProviderError::NotFound(_)) => {
                self.invalidate(&normalized).await;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        if is_folder(&meta) {
            self.delete_tree(&id, &normalized, 0).await
        } else {
            self.delete_one(&id, &normalized).await?;
            self.invalidate(&normalized).await;
            Ok(())
        }
    }

    async fn rename(&self, from: &str, to: &str) -> PResult<()> {
        let from_path = normalize(from)?;
        let to_path = normalize(to)?;
        if from_path == to_path {
            return Ok(());
        }
        if from_path == "/" || to_path == "/" {
            return Err(ProviderError::Unsupported(
                "Google Drive 不支持移动或重命名根目录".into(),
            ));
        }

        let Some(moved_id) = self.resolve(&from_path).await? else {
            return Err(ProviderError::NotFound(from_path));
        };
        let from_parent = parent_remote(&from_path);
        let to_parent = parent_remote(&to_path);
        let from_parent_id = match self.resolve(&from_parent).await? {
            Some(id) => id,
            None => return Err(ProviderError::NotFound(from_parent)),
        };
        // 目标父目录不存在就建，rename 不因缺目录失败
        let to_parent_id = self.ensure_dir_chain(&to_parent).await?;
        let to_name = name_remote(&to_path).to_string();

        // 目标同名条目先删掉，语义对齐 WebDAV 的 Overwrite: T
        if let Some(existing) = self.find_child(&to_parent_id, &to_name).await? {
            let existing_id = file_id(&existing)?;
            if existing_id == moved_id {
                return Ok(());
            }
            if is_folder(&existing) {
                self.delete_tree(&existing_id, &to_path, 0).await?;
            } else {
                self.delete_one(&existing_id, &to_path).await?;
            }
        }

        // PATCH /files/{id}?addParents=<new>&removeParents=<old>，body 里改名
        let mut query: Vec<(&str, String)> = vec![("fields", "id,name,mimeType".to_string())];
        if from_parent_id != to_parent_id {
            query.push(("addParents", to_parent_id.clone()));
            query.push(("removeParents", from_parent_id.clone()));
        }
        let body = json!({ "name": to_name });
        let resp = self
            .send_authed(|access| {
                self.http
                    .patch(format!("{API_BASE}/files/{moved_id}"))
                    .bearer_auth(access)
                    .query(&query)
                    .json(&body)
            })
            .await?;
        let value = parse_json_response(resp, &to_path).await?;

        self.invalidate(&from_path).await;
        // 只缓存目录（见文件头说明）
        if is_folder(&value) {
            self.cache_put(&to_path, &moved_id).await;
        }
        Ok(())
    }

    async fn copy(&self, from: &str, to: &str) -> PResult<()> {
        let from_path = normalize(from)?;
        let to_path = normalize(to)?;
        if from_path == to_path {
            return Ok(());
        }
        let Some(source_id) = self.resolve(&from_path).await? else {
            return Err(ProviderError::NotFound(from_path));
        };
        let meta = self.get_file(&source_id, &from_path).await?;
        if is_folder(&meta) {
            // 官方 files.copy 不支持文件夹，需递归复制
            return Err(ProviderError::Unsupported(
                "Google Drive 不支持在服务端复制文件夹".into(),
            ));
        }

        let to_parent = parent_remote(&to_path);
        let to_parent_id = self.ensure_dir_chain(&to_parent).await?;
        let to_name = name_remote(&to_path).to_string();
        if let Some(existing) = self.find_child(&to_parent_id, &to_name).await? {
            let existing_id = file_id(&existing)?;
            if existing_id == source_id {
                return Ok(());
            }
            if is_folder(&existing) {
                self.delete_tree(&existing_id, &to_path, 0).await?;
            } else {
                self.delete_one(&existing_id, &to_path).await?;
            }
        }

        let body = json!({ "name": to_name, "parents": [to_parent_id] });
        let resp = self
            .send_authed(|access| {
                self.http
                    .post(format!("{API_BASE}/files/{source_id}/copy"))
                    .bearer_auth(access)
                    .query(&[("fields", "id,name,size,modifiedTime,mimeType")])
                    .json(&body)
            })
            .await?;
        parse_json_response(resp, &to_path).await?;
        Ok(())
    }

    async fn upload(
        &self,
        task: UploadTask<'_>,
    ) -> std::result::Result<UploadOutcome, UploadFailure> {
        if task.cancel.is_cancelled() {
            return Err(UploadFailure::Failed(ProviderError::Cancelled));
        }
        let remote = normalize(task.remote_path).map_err(UploadFailure::Failed)?;
        if remote == "/" {
            return Err(UploadFailure::Failed(ProviderError::Local(
                "上传目标不能是根目录".into(),
            )));
        }
        let name = name_remote(&remote).to_string();
        if name.is_empty() {
            return Err(UploadFailure::Failed(ProviderError::Local(
                "上传目标缺少文件名".into(),
            )));
        }
        let parent_path = parent_remote(&remote);
        let parent_id = self
            .ensure_dir_chain(&parent_path)
            .await
            .map_err(UploadFailure::Failed)?;

        // 空文件：multipart 简单上传，避免可续传协议在 0 字节上的边界问题
        if task.size == 0 {
            self.prepare_target(&parent_id, &name, &remote)
                .await
                .map_err(UploadFailure::Failed)?;
            let file = self
                .upload_empty(&parent_id, &name, &remote)
                .await
                .map_err(UploadFailure::Failed)?;
            task.observer.on_progress(0, 0);
            let entry = self.outcome_entry(&remote, &task, &file).await;
            return Ok(UploadOutcome {
                entry,
                bytes_sent: 0,
                upload_id: None,
            });
        }

        // 断点：session URL 在 ResumeState.data["session"] 里
        let mut session: Option<String> = task
            .resume
            .and_then(|resume| resume.data.get("session"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let mut offset = task.resume.map(|resume| resume.offset).unwrap_or(0);
        if session.is_none() {
            offset = 0;
        }
        offset = offset.min(task.size);

        // 有断点时先问服务端实际收了多少，避免本地偏移与远端不一致
        if let Some(url) = session.clone() {
            match self.probe_session(&url, task.size).await {
                Ok(SessionProbe::Complete(file)) => {
                    task.observer.on_progress(task.size, task.size);
                    let entry = self.outcome_entry(&remote, &task, &file).await;
                    return Ok(UploadOutcome {
                        entry,
                        bytes_sent: 0,
                        upload_id: None,
                    });
                }
                Ok(SessionProbe::Incomplete(received)) => {
                    offset = received.min(task.size);
                }
                Err(e) if session_expired(&e) => {
                    // 会话过期：丢弃断点，从 0 重来
                    session = None;
                    offset = 0;
                }
                Err(e) if e.is_retryable() => {
                    return Err(interrupted(&url, offset, e));
                }
                Err(e) => return Err(UploadFailure::Failed(e)),
            }
        }

        let session_url = match session {
            Some(url) => url,
            None => {
                // 全新上传：Drive 没有覆盖语义，先删掉同名旧文件
                self.prepare_target(&parent_id, &name, &remote)
                    .await
                    .map_err(UploadFailure::Failed)?;
                self.start_session(&parent_id, &name, task.size, &remote)
                    .await
                    .map_err(UploadFailure::Failed)?
            }
        };
        task.observer.on_progress(offset, task.size);

        task.observer
            .on_checkpoint(&resume_state(&session_url, offset))
            .map_err(UploadFailure::Failed)?;

        let mut bytes_sent: u64 = 0;
        while offset < task.size {
            // 每片之前检查取消
            if task.cancel.is_cancelled() {
                return Err(interrupted(&session_url, offset, ProviderError::Cancelled));
            }
            let len = CHUNK_SIZE.min(task.size - offset);
            let chunk = task
                .source
                .read_range(offset, len as usize)
                .await
                .map_err(UploadFailure::Failed)?;
            if chunk.is_empty() {
                return Err(UploadFailure::Failed(ProviderError::Local(format!(
                    "本地文件在偏移 {offset} 处读取为空，可能已被截断"
                ))));
            }
            let chunk_len = chunk.len() as u64;
            let end = offset + chunk_len - 1;
            let content_range = format!("bytes {offset}-{end}/{}", task.size);

            let send = self
                .http
                .put(&session_url)
                .header("Content-Range", content_range)
                .body(chunk)
                .send();
            tokio::pin!(send);
            let resp = tokio::select! {
                _ = task.cancel.cancelled() => {
                    return Err(interrupted(&session_url, offset, ProviderError::Cancelled));
                }
                result = &mut send => match result {
                    Ok(resp) => resp,
                    // 网络中断：带上断点，下一轮先探测服务端进度
                    Err(e) => return Err(interrupted(&session_url, offset, net_err(e))),
                },
            };

            let status = resp.status();
            if status == StatusCode::OK || status == StatusCode::CREATED {
                bytes_sent += chunk_len;
                let file = parse_json_response(resp, &remote)
                    .await
                    .map_err(UploadFailure::Failed)?;
                task.observer.on_progress(task.size, task.size);
                let entry = self.outcome_entry(&remote, &task, &file).await;
                return Ok(UploadOutcome {
                    entry,
                    bytes_sent,
                    upload_id: None,
                });
            }
            if status == StatusCode::PERMANENT_REDIRECT {
                // 308：分片已收下，继续下一片
                bytes_sent += chunk_len;
                let previous = offset;
                offset += chunk_len;
                // 以服务端 Range 头为准，避免重试后本地偏移偏小
                if let Some(received) = range_received(resp.headers().get("range")) {
                    offset = received.min(task.size);
                }
                if offset <= previous {
                    return Err(UploadFailure::Failed(ProviderError::remote(
                        "no_progress",
                        format!("Google Drive 未确认已接收的分片（偏移 {previous}）"),
                    )));
                }
                task.observer.on_progress(offset, task.size);
                task.observer
                    .on_checkpoint(&resume_state(&session_url, offset))
                    .map_err(UploadFailure::Failed)?;
                continue;
            }

            // 其余状态按状态码映射；可重试错误带断点返回
            let code = status.as_u16();
            let body = resp.text().await.unwrap_or_default();
            let err = http_status_error(code, &remote, &body);
            if err.is_retryable() {
                return Err(interrupted(&session_url, offset, err));
            }
            return Err(UploadFailure::Failed(err));
        }

        Err(UploadFailure::Failed(ProviderError::remote(
            "incomplete_upload",
            "上传流程结束但服务端没有返回最终文件信息",
        )))
    }

    async fn download(
        &self,
        path: &str,
        dest: &Path,
        observer: &dyn TransferObserver,
        cancel: &CancellationToken,
    ) -> PResult<u64> {
        let normalized = normalize(path)?;
        let Some(id) = self.resolve(&normalized).await? else {
            return Err(ProviderError::NotFound(normalized));
        };
        let resp = self
            .send_authed(|access| {
                self.http
                    .get(format!("{API_BASE}/files/{id}"))
                    .bearer_auth(access)
                    .query(&[("alt", "media")])
            })
            .await?;
        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Err(ProviderError::NotFound(normalized));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(http_status_error(status.as_u16(), &normalized, &body));
        }

        let total = resp.content_length().unwrap_or(0);
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| ProviderError::Local(e.to_string()))?;
        }
        let mut file = tokio::fs::File::create(dest)
            .await
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let mut stream = resp.bytes_stream();
        let mut written: u64 = 0;

        loop {
            tokio::select! {
                _ = cancel.cancelled() => return Err(ProviderError::Cancelled),
                chunk = stream.next() => match chunk {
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
        file.flush()
            .await
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        Ok(written)
    }
}

// ----------------------------------------------------------------------
// 工具函数
// ----------------------------------------------------------------------

fn normalize(path: &str) -> PResult<String> {
    normalize_remote(path).map_err(|e| ProviderError::Local(e.to_string()))
}

/// 从 account.extra 读取非空字符串（root_folder_id，以及 UI 兼容的 client_id）。
fn pick_extra(account: &ProviderAccount, key: &str) -> Option<String> {
    account
        .extra
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Drive 查询串（`q=`）里的字符串字面量转义：只处理反斜杠与单引号。
fn escape_query(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 8);
    for ch in value.chars() {
        match ch {
            '\\' | '\'' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn is_folder(file: &Value) -> bool {
    file.get("mimeType").and_then(Value::as_str) == Some(FOLDER_MIME)
}

fn file_id(file: &Value) -> PResult<String> {
    jstr(file, "id")
        .filter(|id| !id.is_empty())
        .ok_or_else(|| ProviderError::remote("bad_json", "Google Drive 响应缺少文件 id"))
}

fn entry_from_file(file: &Value, path: String) -> RemoteEntry {
    RemoteEntry {
        path,
        kind: if is_folder(file) {
            EntryKind::Dir
        } else {
            EntryKind::File
        },
        size: ju64(file, "size"),
        modified: file
            .get("modifiedTime")
            .and_then(Value::as_str)
            .and_then(parse_rfc3339),
        id: jstr(file, "id"),
    }
}

fn join_remote_path(parent: &str, name: &str) -> String {
    if parent.is_empty() || parent == "/" {
        format!("/{name}")
    } else {
        format!("{}/{name}", parent.trim_end_matches('/'))
    }
}

/// 解析 `Range: bytes=0-524287`，返回服务端已接收字节数（结束偏移 + 1）。
fn range_received(value: Option<&HeaderValue>) -> Option<u64> {
    let text = value?.to_str().ok()?;
    let (_, span) = text.split_once('=')?;
    let (_, end) = span.split_once('-')?;
    end.trim().parse::<u64>().ok().map(|end| end + 1)
}

fn resume_state(session: &str, offset: u64) -> ResumeState {
    ResumeState {
        upload_id: Some(session.to_string()),
        offset,
        data: json!({ "session": session }),
    }
}

fn interrupted(session: &str, offset: u64, reason: ProviderError) -> UploadFailure {
    UploadFailure::Interrupted {
        reason,
        resume: resume_state(session, offset),
    }
}

/// 会话已失效（404 / 410）：可以丢弃断点重新开会话。
fn session_expired(error: &ProviderError) -> bool {
    match error {
        ProviderError::NotFound(_) => true,
        ProviderError::Remote { code, .. } => code == "404" || code == "410",
        _ => false,
    }
}

async fn parse_json_response(resp: reqwest::Response, path: &str) -> PResult<Value> {
    let status = resp.status();
    let body = resp.text().await.map_err(net_err)?;
    if !status.is_success() {
        return Err(http_status_error(status.as_u16(), path, &body));
    }
    serde_json::from_str(&body)
        .map_err(|e| ProviderError::remote("bad_json", format!("Google Drive 响应解析失败: {e}")))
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

fn snippet(body: &str, limit: usize) -> String {
    body.chars().take(limit).collect()
}

/// 逐页收集 Drive 列表。任一页失败、游标重复（含循环）或达到上限均返回错误，
/// 绝不用已收到的部分条目冒充完整目录列表。
async fn collect_pages<F, Fut>(parent_id: &str, mut fetch: F) -> PResult<Vec<Value>>
where
    F: FnMut(Option<String>) -> Fut,
    Fut: std::future::Future<Output = PResult<Value>>,
{
    let mut out: Vec<Value> = Vec::new();
    let mut page_token: Option<String> = None;
    let mut seen_tokens: HashSet<String> = HashSet::new();
    loop {
        let value = fetch(page_token.clone()).await?;
        if let Some(files) = value.get("files").and_then(Value::as_array) {
            out.extend(files.iter().cloned());
        }
        let next = value
            .get("nextPageToken")
            .and_then(Value::as_str)
            .map(str::to_string);
        let Some(next) = next else {
            return Ok(out);
        };
        // 游标没变，或回到更早用过的游标 = 服务端异常，列表不完整。
        if page_token.as_deref() == Some(next.as_str()) || !seen_tokens.insert(next.clone()) {
            return Err(ProviderError::remote(
                "incomplete_listing",
                format!(
                    "Google Drive 目录 {parent_id} 返回重复分页游标，只收到 {} 条，列表不完整",
                    out.len()
                ),
            ));
        }
        if out.len() >= MAX_LIST_ENTRIES {
            return Err(ProviderError::remote(
                "too_many_entries",
                format!(
                    "Google Drive 目录 {parent_id} 条目达到 {MAX_LIST_ENTRIES} 上限，列表不完整"
                ),
            ));
        }
        page_token = Some(next);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_query_literals() {
        assert_eq!(escape_query("O'Brien"), "O\\'Brien");
        assert_eq!(escape_query("a\\b"), "a\\\\b");
        assert_eq!(escape_query("普通 名字"), "普通 名字");
    }

    #[test]
    fn maps_drive_file_to_entry() {
        let folder = json!({
            "id": "dir-1",
            "name": "备份",
            "mimeType": FOLDER_MIME,
            "modifiedTime": "2024-05-01T00:00:00.000Z"
        });
        let entry = entry_from_file(&folder, "/备份".into());
        assert!(entry.is_dir());
        assert_eq!(entry.id.as_deref(), Some("dir-1"));
        assert_eq!(entry.size, 0);
        assert!(entry.modified.is_some());

        let file = json!({
            "id": "file-1",
            "name": "a.bin",
            "mimeType": "application/octet-stream",
            "size": "123"
        });
        let entry = entry_from_file(&file, "/a.bin".into());
        assert!(!entry.is_dir());
        assert_eq!(entry.size, 123);
        assert!(entry.modified.is_none());
    }

    #[test]
    fn parses_range_header() {
        let value = HeaderValue::from_static("bytes=0-8388607");
        assert_eq!(range_received(Some(&value)), Some(8 * 1024 * 1024));
        assert_eq!(range_received(None), None);
    }

    #[test]
    fn joins_child_paths() {
        assert_eq!(join_remote_path("/", "a"), "/a");
        assert_eq!(join_remote_path("/a", "b"), "/a/b");
        assert_eq!(join_remote_path("/a/", "b"), "/a/b");
    }

    #[test]
    fn keeps_session_in_resume_state() {
        let resume = resume_state("https://upload.example/session", 42);
        assert_eq!(resume.offset, 42);
        assert_eq!(
            resume.data.get("session").and_then(Value::as_str),
            Some("https://upload.example/session")
        );
        assert!(resume.upload_id.is_some());
    }

    #[tokio::test]
    async fn pagination_failure_does_not_return_partial_listing() {
        let result = collect_pages("dir-1", |token: Option<String>| async move {
            match token.as_deref() {
                None => Ok(json!({
                    "files": [{"id": "a", "name": "a.txt"}],
                    "nextPageToken": "page-2",
                })),
                Some("page-2") => Err(ProviderError::NotFound("dir-1".into())),
                Some(other) => panic!("意外的分页游标: {other}"),
            }
        })
        .await;

        assert!(matches!(result, Err(ProviderError::NotFound(_))));
    }

    #[tokio::test]
    async fn repeated_page_token_is_not_a_complete_listing() {
        let result = collect_pages("dir-1", |token: Option<String>| async move {
            match token.as_deref() {
                None => Ok(json!({
                    "files": [{"id": "a", "name": "a.txt"}],
                    "nextPageToken": "loop",
                })),
                Some("loop") => Ok(json!({
                    "files": [{"id": "b", "name": "b.txt"}],
                    "nextPageToken": "loop",
                })),
                Some(other) => panic!("意外的分页游标: {other}"),
            }
        })
        .await;

        match result {
            Err(ProviderError::Remote { code, message, .. }) => {
                assert_eq!(code, "incomplete_listing");
                assert!(message.contains("重复分页游标"), "{message}");
            }
            _ => panic!("重复游标必须返回不完整列表错误"),
        }
    }

    #[tokio::test]
    async fn cycling_page_tokens_are_rejected() {
        let result = collect_pages("dir-1", |token: Option<String>| async move {
            match token.as_deref() {
                None => Ok(json!({
                    "files": [{"id": "a"}],
                    "nextPageToken": "t1",
                })),
                Some("t1") => Ok(json!({
                    "files": [{"id": "b"}],
                    "nextPageToken": "t2",
                })),
                Some("t2") => Ok(json!({
                    "files": [{"id": "c"}],
                    "nextPageToken": "t1",
                })),
                Some(other) => panic!("意外的分页游标: {other}"),
            }
        })
        .await;

        match result {
            Err(ProviderError::Remote { code, .. }) => assert_eq!(code, "incomplete_listing"),
            _ => panic!("循环游标必须返回不完整列表错误"),
        }
    }

    #[tokio::test]
    async fn pagination_collects_all_pages() {
        let values = collect_pages("dir-1", |token: Option<String>| async move {
            match token.as_deref() {
                None => Ok(json!({
                    "files": [{"id": "a"}, {"id": "b"}],
                    "nextPageToken": "page-2",
                })),
                Some("page-2") => Ok(json!({
                    "files": [{"id": "c"}],
                })),
                Some(other) => panic!("意外的分页游标: {other}"),
            }
        })
        .await
        .unwrap();
        assert_eq!(values.len(), 3);
    }
}
