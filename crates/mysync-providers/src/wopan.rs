//! 中国联通云盘（非官方接口，Access / Refresh Token 认证）。
//!
//! **非官方接口，来自 wopan-sdk-go 逆向**：接口随时可能变更，失败时返回明确错误，
//! 绝不假装成功。状态：**未联调**（没有真实账号，参数与流程以 wopan-sdk-go 为准）。
//!
//! 统一入口：`POST https://panservice.mail.wo.cn/{channel}/dispatcher`
//! - 文件操作 `channel = "wohome"`，令牌刷新 `channel = "api-user"`；
//! - 业务参数 JSON 用 AES-128-CBC + PKCS7 加密后 base64 放进 `body.param`，
//!   key 取 access_token 前 16 字节，iv 固定为 `wNSOYIB1k1DjY5lA`；
//! - header 里带 md5 签名，响应 `RSP.RSP_CODE != "0000"` 即失败，
//!   `RSP.DATA` 可能是明文对象，也可能是「去引号后再 AES 解密」的字符串。
//!
//! 上传走 `upload2C` multipart 接口，固定 8 MiB 分片；下载先换 downloadUrl 再流式拉取。
//! 网盘是 ID 型：本文件用 `path -> dirId` 缓存把引擎的路径语义翻译成 ID 操作，
//! 逐段解析目录（QueryAllFiles 按名字匹配），不存在则 CreateDirectory。

use crate::common::{from_unix, http_status_error, jstr, ju64, parse_rfc3339};
use aes::cipher::{block_padding::Pkcs7, BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use chrono::{DateTime, FixedOffset, Local, NaiveDateTime, TimeZone, Utc};
use md5::{Digest, Md5};
use mysync_core::{
    path, Capabilities, EntryKind, PResult, ProviderAccount, ProviderError, ProviderKind,
    RemoteEntry, ResumeState, Secret, StorageProvider, TransferObserver, UploadFailure,
    UploadOutcome, UploadTask,
};
use parking_lot::{Mutex, RwLock};
use rand::Rng;
use reqwest::multipart::{Form, Part};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

const DISPATCHER_BASE: &str = "https://panservice.mail.wo.cn";
const UPLOAD_URL: &str = "https://tjupload.pan.wo.cn/openapi/client/upload2C";
const ORIGIN: &str = "https://pan.wo.cn";
const REFERER: &str = "https://pan.wo.cn/";
const CHANNEL_FILE: &str = "wohome";
const CHANNEL_USER: &str = "api-user";
const CLIENT_ID: &str = "1001000021";
/// 刷新令牌接口固定使用的客户端密钥（wopan-sdk-go 内置常量）。
const REFRESH_CLIENT_SECRET: &str = "XFmi9GS2hzk98jGX";
/// upload2C 的渠道标识。
const UPLOAD_CHANNEL: &str = "wocloud";
/// 联通云盘固定 IV（wopan-sdk-go 内置）。
const AES_IV: &[u8; 16] = b"wNSOYIB1k1DjY5lA";
const PAGE_SIZE: u32 = 50;
/// 单目录最多翻页数，防止服务端忽略 pageNum 时死循环。
const MAX_PAGES: u32 = 2_000;
/// 上传分片大小：8 MiB。
const PART_SIZE: u64 = 8 * 1024 * 1024;

pub struct WopanProvider {
    http: reqwest::Client,
    credentials: crate::common::CredentialWriter,
    /// 当前 access_token（刷新后原地替换）
    token: RwLock<String>,
    refresh_token: RwLock<Option<String>>,
    /// 家庭云 ID；个人云为 None
    family_id: Option<String>,
    /// 逻辑根目录对应的网盘目录 ID（extra.root_folder_id，默认 "0"）
    root_id: String,
    /// 目录缓存：规范化路径 -> 目录 ID。文件不进缓存，stat 每次走父目录解析。
    dir_cache: Mutex<HashMap<String, String>>,
    /// 串行化令牌刷新，避免并发重复刷
    refresh_lock: tokio::sync::Mutex<()>,
    /// 令牌代数：用于判断「别人已经刷新过了」
    token_gen: AtomicU64,
}

pub fn new(
    account: &ProviderAccount,
    secret: Secret,
    http: reqwest::Client,
    credentials: crate::common::CredentialWriter,
) -> PResult<Arc<dyn StorageProvider>> {
    let access_token = secret
        .get("access_token")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let refresh_token = secret
        .get("refresh_token")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    // access_token 缺失但还有 refresh_token 时先允许构造，首次请求会尝试刷新；
    // 两者都没有则直接报「需要重新登录」。
    if access_token.is_none() && refresh_token.is_none() {
        return Err(ProviderError::AuthExpired(
            "联通云盘缺少 access_token，请重新登录或补充 refresh_token".into(),
        ));
    }

    let family_id = account
        .extra
        .get("family_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let root_id = account
        .extra
        .get("root_folder_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("0")
        .to_string();

    let mut dir_cache = HashMap::new();
    dir_cache.insert("/".to_string(), root_id.clone());

    Ok(Arc::new(WopanProvider {
        http,
        credentials,
        token: RwLock::new(access_token.unwrap_or_default()),
        refresh_token: RwLock::new(refresh_token),
        family_id,
        root_id,
        dir_cache: Mutex::new(dir_cache),
        refresh_lock: tokio::sync::Mutex::new(()),
        token_gen: AtomicU64::new(0),
    }))
}

// ---------------------------------------------------------------------------
// 加密 / 签名 / 响应解码（全部按 wopan-sdk-go 的约定）
// ---------------------------------------------------------------------------

fn aes_key(token: &str) -> [u8; 16] {
    // 接口约定：key = access_token 前 16 字节。token 异常地短时补零，
    // 保证不会因为越界 panic（服务端会拒绝，由上层映射成业务错误）。
    let mut key = [0u8; 16];
    let bytes = token.as_bytes();
    let n = bytes.len().min(16);
    key[..n].copy_from_slice(&bytes[..n]);
    key
}

fn encrypt_param(token: &str, plain: &[u8]) -> PResult<String> {
    let key = aes_key(token);
    let cipher = cbc::Encryptor::<aes::Aes128>::new_from_slices(&key, AES_IV)
        .map_err(|e| ProviderError::Local(format!("AES 初始化失败: {e}")))?;
    let data = cipher.encrypt_padded_vec_mut::<Pkcs7>(plain);
    Ok(BASE64.encode(data))
}

fn decrypt_param(token: &str, cipher_text: &str) -> PResult<Vec<u8>> {
    let raw = BASE64
        .decode(cipher_text.trim())
        .map_err(|e| ProviderError::Local(format!("参数不是合法 base64: {e}")))?;
    let key = aes_key(token);
    cbc::Decryptor::<aes::Aes128>::new_from_slices(&key, AES_IV)
        .map_err(|e| ProviderError::Local(format!("AES 初始化失败: {e}")))?
        .decrypt_padded_vec_mut::<Pkcs7>(&raw)
        .map_err(|_| ProviderError::Local("AES 解密失败（令牌与响应不匹配？）".into()))
}

fn md5_hex(input: &str) -> String {
    let mut hasher = Md5::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

/// 响应里的 DATA：明文对象直接用；带引号/字符串的先去掉引号再 AES 解密。
/// 解密失败时退回「当作普通 JSON 字符串」解析，避免把未加密的 DATA 误判成失败。
fn decode_data(value: &Value, token: &str) -> Value {
    let raw = match value {
        Value::String(s) => s,
        other => return other.clone(),
    };
    let trimmed = raw.trim().trim_matches('"').trim();
    if trimmed.is_empty() {
        return Value::Null;
    }
    if let Ok(plain) = decrypt_param(token, trimmed) {
        if let Ok(parsed) = serde_json::from_slice::<Value>(&plain) {
            return parsed;
        }
        if let Ok(text) = String::from_utf8(plain.clone()) {
            let text = text.trim().trim_matches('"').trim();
            if let Ok(parsed) = serde_json::from_str::<Value>(text) {
                return parsed;
            }
            return Value::String(text.to_string());
        }
        // 解密成功但不是 UTF-8：极少见，保留可用信息而不是直接失败
        return Value::String(BASE64.encode(plain));
    }
    serde_json::from_str::<Value>(trimmed).unwrap_or_else(|_| Value::String(trimmed.to_string()))
}

/// DATA 直接是 ID 字符串或 `{ "id": ... }` 两种形态都兼容。
fn response_id(data: &Value) -> Option<String> {
    let candidate = match data {
        Value::String(s) => Some(s.clone()),
        Value::Object(_) => jstr(data, "id")
            .or_else(|| jstr(data, "fileId"))
            .or_else(|| jstr(data, "directoryId")),
        _ => None,
    };
    candidate.filter(|s| !s.is_empty())
}

/// 在对象里按候选 key 找非空字符串（刷新令牌响应字段名不完全统一）。
fn find_str_in(value: &Value, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(found) = jstr(value, key) {
            if !found.is_empty() {
                return Some(found);
            }
        }
    }
    for holder in ["data", "DATA", "result"] {
        if let Some(inner) = value.get(holder) {
            for key in keys {
                if let Some(found) = jstr(inner, key) {
                    if !found.is_empty() {
                        return Some(found);
                    }
                }
            }
        }
    }
    None
}

/// 业务错误码 -> ProviderError。错误码在不同版本会变，因此也按描述关键字兜底。
fn rsp_error(code: &str, desc: &str) -> ProviderError {
    let code = code.trim();
    let desc = desc.trim();
    let detail = if desc.is_empty() {
        format!("联通云盘返回错误码 {code}")
    } else {
        format!("[{code}] {desc}")
    };
    let lower = desc.to_ascii_lowercase();
    let hit = |needles: &[&str]| {
        needles
            .iter()
            .any(|n| desc.contains(n) || lower.contains(*n))
    };

    if hit(&["登录", "令牌", "token", "未授权", "鉴权", "重新登录"]) {
        return ProviderError::AuthExpired(detail);
    }
    if hit(&["空间不足", "容量不足", "存储已满"]) {
        return ProviderError::QuotaExceeded(detail);
    }
    if hit(&["不存在", "找不到"]) {
        return ProviderError::NotFound(detail);
    }
    if hit(&["已存在", "重名", "冲突"]) {
        return ProviderError::Conflict(detail);
    }
    if hit(&["频繁", "限流", "稍后重试"]) {
        return ProviderError::RateLimited(detail);
    }
    if hit(&["无权限", "禁止", "forbidden"]) {
        return ProviderError::Forbidden(detail);
    }

    match code {
        "0401" | "401" | "10401" | "1001" => ProviderError::AuthExpired(detail),
        "0403" | "403" | "10403" => ProviderError::Forbidden(detail),
        "0404" | "404" | "10404" => ProviderError::NotFound(detail),
        "0409" | "409" | "10409" => ProviderError::Conflict(detail),
        "0429" | "429" | "10429" => ProviderError::RateLimited(detail),
        "5007" | "507" => ProviderError::QuotaExceeded(detail),
        _ => ProviderError::remote(
            code.to_string(),
            if desc.is_empty() {
                detail
            } else {
                desc.to_string()
            },
        ),
    }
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

fn snippet(text: &str) -> String {
    text.chars().take(300).collect()
}

fn normalize_remote(raw: &str) -> PResult<String> {
    path::normalize_remote(raw).map_err(|e| ProviderError::Local(e.to_string()))
}

/// `createTime` 是 `YYYYMMDDHHmmss`，联通服务器按北京时间返回；也兼容时间戳/RFC3339。
fn parse_create_time(raw: &str) -> Option<DateTime<Utc>> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(text, "%Y%m%d%H%M%S") {
        let offset = FixedOffset::east_opt(8 * 3600)?;
        return offset
            .from_local_datetime(&naive)
            .single()
            .map(|dt| dt.with_timezone(&Utc));
    }
    if let Ok(unix) = text.parse::<i64>() {
        return from_unix(unix);
    }
    parse_rfc3339(text)
}

// ---------------------------------------------------------------------------
// 数据模型
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct FileItem {
    id: String,
    name: String,
    is_dir: bool,
    size: u64,
    modified: Option<DateTime<Utc>>,
}

impl FileItem {
    fn from_json(value: &Value) -> Option<Self> {
        let id = jstr(value, "id")?;
        let name = jstr(value, "name")?;
        if id.is_empty() || name.is_empty() {
            return None;
        }
        // type: 0 = 目录，1 = 文件（个别版本返回字符串）
        let is_dir = match value.get("type") {
            Some(Value::Number(n)) => n.as_u64() == Some(0),
            Some(Value::String(s)) => {
                s.trim() == "0" || s.eq_ignore_ascii_case("dir") || s.eq_ignore_ascii_case("folder")
            }
            _ => false,
        };
        Some(Self {
            id,
            name,
            is_dir,
            size: ju64(value, "size"),
            modified: jstr(value, "createTime").and_then(|s| parse_create_time(&s)),
        })
    }
}

/// 一次分片上传请求里与分片序号无关的字段。
struct PartRequest<'a> {
    unique_id: &'a str,
    file_name: &'a str,
    dir_id: &'a str,
    batch_no: &'a str,
    size: u64,
    total_parts: u32,
}

fn make_resume(
    upload_id: &str,
    sent: u64,
    batch_no: &str,
    dir_id: &str,
    file_name: &str,
) -> ResumeState {
    ResumeState {
        upload_id: Some(upload_id.to_string()),
        offset: sent,
        data: json!({
            "batch_no": batch_no,
            "directory_id": dir_id,
            "file_name": file_name,
        }),
    }
}

fn new_unique_id() -> String {
    // wopan-sdk-go 的 uniqueId：毫秒时间戳 + 下划线 + 6 位随机数
    let millis = Utc::now().timestamp_millis();
    let suffix = rand::thread_rng().gen_range(0..1_000_000u32);
    format!("{millis}_{suffix:06}")
}

fn build_envelope(
    channel: &str,
    key: &str,
    params: &Value,
    token: &str,
    other: Option<&Value>,
) -> PResult<Value> {
    let res_time = Utc::now().timestamp_millis();
    let req_seq = rand::thread_rng().gen_range(100_000i64..=108_998i64);
    let version = "";
    // sign = md5(key + resTime + reqSeq + channel + version)
    let sign = md5_hex(&format!("{key}{res_time}{req_seq}{channel}{version}"));
    let plain = serde_json::to_vec(params)
        .map_err(|e| ProviderError::Local(format!("序列化请求参数失败: {e}")))?;
    let param = encrypt_param(token, &plain)?;

    let mut body = serde_json::Map::new();
    body.insert("param".to_string(), Value::String(param));
    body.insert("secret".to_string(), Value::Bool(true));
    if let Some(other) = other {
        body.insert("other".to_string(), other.clone());
    }

    Ok(json!({
        "header": {
            "key": key,
            "resTime": res_time,
            "reqSeq": req_seq,
            "channel": channel,
            "version": version,
            "sign": sign,
        },
        "body": Value::Object(body),
    }))
}

// ---------------------------------------------------------------------------
// 实现
// ---------------------------------------------------------------------------

impl WopanProvider {
    fn token(&self) -> String {
        self.token.read().clone()
    }

    fn refresh_token_value(&self) -> Option<String> {
        self.refresh_token.read().clone()
    }

    fn token_generation(&self) -> u64 {
        self.token_gen.load(Ordering::Relaxed)
    }

    fn cached_dir(&self, path: &str) -> Option<String> {
        self.dir_cache.lock().get(path).cloned()
    }

    fn cache_dir(&self, path: &str, id: &str) {
        self.dir_cache
            .lock()
            .insert(path.to_string(), id.to_string());
    }

    /// 删除/改名后让受影响路径的缓存失效（含子目录）。
    fn invalidate(&self, path: &str) {
        let mut cache = self.dir_cache.lock();
        if path == "/" {
            cache.clear();
            cache.insert("/".to_string(), self.root_id.clone());
            return;
        }
        let prefix = format!("{path}/");
        cache.retain(|key, _| key != path && !key.starts_with(&prefix));
    }

    /// 家庭云请求都带 familyId；个人云不传。
    fn apply_family(&self, params: &mut Value) {
        if let (Some(family), Value::Object(map)) = (self.family_id.as_deref(), params) {
            map.insert("familyId".to_string(), Value::String(family.to_string()));
        }
    }

    /// 带令牌自动刷新的一次业务调用。
    async fn dispatch(&self, key: &str, params: Value) -> PResult<Value> {
        let generation = self.token_generation();
        match self.dispatch_once(CHANNEL_FILE, key, &params, None).await {
            Ok(value) => Ok(value),
            Err(ProviderError::AuthExpired(_)) => {
                self.refresh_access_token(generation).await?;
                self.dispatch_once(CHANNEL_FILE, key, &params, None).await
            }
            Err(err) => Err(err),
        }
    }

    /// dispatcher 单次请求：组包、签名、AES、HTTP、解包、错误码映射。
    async fn dispatch_once(
        &self,
        channel: &str,
        key: &str,
        params: &Value,
        other: Option<&Value>,
    ) -> PResult<Value> {
        let token = self.token();
        // 刷新令牌本身允许在 access_token 为空时发起
        if token.is_empty() && channel != CHANNEL_USER {
            return Err(ProviderError::AuthExpired(
                "联通云盘 access_token 为空，请重新登录".into(),
            ));
        }

        let envelope = build_envelope(channel, key, params, &token, other)?;
        let url = format!("{DISPATCHER_BASE}/{channel}/dispatcher");
        let resp = self
            .http
            .post(&url)
            .header("Origin", ORIGIN)
            .header("Referer", REFERER)
            .header("Accesstoken", token.clone())
            .json(&envelope)
            .send()
            .await
            .map_err(net_err)?;

        let status = resp.status();
        let text = resp.text().await.map_err(net_err)?;
        if !status.is_success() {
            return Err(http_status_error(
                status.as_u16(),
                &format!("联通云盘 {key}"),
                &text,
            ));
        }
        let value: Value = serde_json::from_str(&text).map_err(|e| {
            ProviderError::remote(
                "bad_json",
                format!(
                    "联通云盘 {key} 响应不是合法 JSON: {e}；原文: {}",
                    snippet(&text)
                ),
            )
        })?;

        if let Some(top_status) = jstr(&value, "STATUS") {
            if top_status != "200" {
                let msg = jstr(&value, "MSG").unwrap_or_default();
                return Err(ProviderError::remote(
                    format!("status_{top_status}"),
                    if msg.is_empty() {
                        format!("联通云盘 {key} 返回 STATUS={top_status}")
                    } else {
                        msg
                    },
                ));
            }
        }

        let rsp = value.get("RSP").ok_or_else(|| {
            ProviderError::remote(
                "bad_response",
                format!("联通云盘 {key} 响应缺少 RSP：{}", snippet(&text)),
            )
        })?;
        let code = jstr(rsp, "RSP_CODE").unwrap_or_default();
        let desc = jstr(rsp, "RSP_DESC").unwrap_or_default();
        if code != "0000" {
            return Err(rsp_error(&code, &desc));
        }

        let data = rsp.get("DATA").cloned().unwrap_or(Value::Null);
        Ok(decode_data(&data, &token))
    }

    /// 刷新 access_token。签名/加密仍用旧 token（若为空则用补零 key），
    /// 失败一律映射为 AuthExpired —— 非官方接口的刷新字段无法完全确认。
    async fn refresh_access_token(&self, seen_generation: u64) -> PResult<()> {
        let _guard = self.refresh_lock.lock().await;
        if self.token_generation() != seen_generation {
            // 并发任务已经刷新过，直接用新 token 重试即可
            return Ok(());
        }
        let Some(refresh) = self.refresh_token_value().filter(|s| !s.is_empty()) else {
            return Err(ProviderError::AuthExpired(
                "联通云盘 access_token 已失效，且没有可用的 refresh_token，请重新登录".into(),
            ));
        };

        let params = json!({
            "refreshToken": refresh,
            "clientSecret": REFRESH_CLIENT_SECRET,
        });
        // clientId 按 SDK 放在 body.other 里
        let other = json!({ "clientId": CLIENT_ID });
        let data = self
            .dispatch_once(CHANNEL_USER, "AppRefreshToken", &params, Some(&other))
            .await
            .map_err(|e| ProviderError::AuthExpired(format!("刷新联通云盘令牌失败：{e}")))?;

        let access =
            find_str_in(&data, &["accessToken", "access_token", "token"]).ok_or_else(|| {
                ProviderError::AuthExpired(
                    "刷新接口未返回 accessToken（非官方接口可能已变更）".into(),
                )
            })?;
        let new_refresh = find_str_in(&data, &["refreshToken", "refresh_token"]);
        self.credentials.save(&access, new_refresh.as_deref())?;

        *self.token.write() = access;
        if let Some(refresh) = new_refresh {
            *self.refresh_token.write() = Some(refresh);
        }
        self.token_gen.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// 查询一个目录的一页（pageNum 从 0 开始，pageSize = 50）。
    /// 返回解析后的条目和「原始条数」：原始条数 < pageSize 说明到底了。
    async fn query_page(&self, dir_id: &str, page: u32) -> PResult<(Vec<FileItem>, usize)> {
        let mut params = json!({
            "spaceType": "0",
            "parentDirectoryId": dir_id,
            "pageNum": page,
            "pageSize": PAGE_SIZE,
            "sortRule": 1,
            "clientId": CLIENT_ID,
        });
        self.apply_family(&mut params);

        let data = self.dispatch("QueryAllFiles", params).await?;
        let arr: &[Value] = match data.get("files").and_then(Value::as_array) {
            Some(list) => list.as_slice(),
            // 少数版本直接把数组作为 DATA
            None => data.as_array().map(Vec::as_slice).unwrap_or(&[]),
        };
        let raw_len = arr.len();
        let items = arr.iter().filter_map(FileItem::from_json).collect();
        Ok((items, raw_len))
    }

    /// 列出目录全部条目（忽略 systemDirs，系统目录不参与备份）。
    /// 整页都重复时返回错误，不把它当作已到末尾。
    async fn list_dir_id(&self, dir_id: &str) -> PResult<Vec<FileItem>> {
        collect_dir_listing(dir_id, |page| self.query_page(dir_id, page)).await
    }

    /// 在目录里按名字找一个直接子项。
    async fn find_child(&self, dir_id: &str, name: &str) -> PResult<Option<FileItem>> {
        let mut previous_first: Option<String> = None;
        for page in 0..MAX_PAGES {
            let (items, raw_len) = self.query_page(dir_id, page).await?;
            if let Some(found) = items.iter().find(|item| item.name == name) {
                return Ok(Some(found.clone()));
            }
            let first_id = items.first().map(|item| item.id.clone());
            if page > 0 && first_id == previous_first {
                // 服务端忽略了 pageNum，正在重复返回同一页：无法确认目录里没有目标
                return Err(ProviderError::remote(
                    "incomplete_listing",
                    format!(
                        "联通云盘目录 {dir_id} 第 {page} 页重复，无法确认 {name} 不存在，列表不完整"
                    ),
                ));
            }
            previous_first = first_id;
            if raw_len < PAGE_SIZE as usize {
                return Ok(None);
            }
        }
        Err(ProviderError::remote(
            "too_many_entries",
            format!("目录 {dir_id} 条目过多，未找到 {name}"),
        ))
    }

    /// 逐段解析路径 -> 目录 ID，任一段不存在就 NotFound。
    async fn resolve_dir(&self, path: &str) -> PResult<String> {
        let normalized = normalize_remote(path)?;
        if normalized == "/" {
            return Ok(self.root_id.clone());
        }

        let mut current_id = self.root_id.clone();
        let mut current_path = String::new();
        for segment in normalized[1..].split('/') {
            current_path.push('/');
            current_path.push_str(segment);
            if let Some(cached) = self.cached_dir(&current_path) {
                current_id = cached;
                continue;
            }
            let item = self
                .find_child(&current_id, segment)
                .await?
                .ok_or_else(|| ProviderError::NotFound(format!("{current_path} 不存在")))?;
            if !item.is_dir {
                return Err(ProviderError::NotFound(format!("{current_path} 不是目录")));
            }
            self.cache_dir(&current_path, &item.id);
            current_id = item.id;
        }
        Ok(current_id)
    }

    /// 逐段解析路径，缺失的目录用 CreateDirectory 补建（幂等）。
    async fn resolve_dir_creating(&self, path: &str) -> PResult<String> {
        let normalized = normalize_remote(path)?;
        if normalized == "/" {
            return Ok(self.root_id.clone());
        }

        let mut current_id = self.root_id.clone();
        let mut current_path = String::new();
        for segment in normalized[1..].split('/') {
            current_path.push('/');
            current_path.push_str(segment);
            if let Some(cached) = self.cached_dir(&current_path) {
                current_id = cached;
                continue;
            }
            let id = match self.find_child(&current_id, segment).await? {
                Some(item) if item.is_dir => item.id,
                Some(_) => {
                    return Err(ProviderError::Conflict(format!(
                        "{current_path} 已存在且不是目录"
                    )))
                }
                None => self.create_remote_dir(&current_id, segment).await?,
            };
            self.cache_dir(&current_path, &id);
            current_id = id;
        }
        Ok(current_id)
    }

    /// 调 CreateDirectory；重放/并发下若已存在则回查复用（create_dir 幂等）。
    async fn create_remote_dir(&self, parent_id: &str, name: &str) -> PResult<String> {
        let mut params = json!({
            "spaceType": "0",
            "parentDirectoryId": parent_id,
            "directoryName": name,
            "clientId": CLIENT_ID,
        });
        self.apply_family(&mut params);

        match self.dispatch("CreateDirectory", params).await {
            Ok(data) => {
                if let Some(id) = response_id(&data) {
                    return Ok(id);
                }
                // DATA 为空时回查一次
                if let Some(item) = self.find_child(parent_id, name).await? {
                    if item.is_dir {
                        return Ok(item.id);
                    }
                }
                Err(ProviderError::remote(
                    "create_dir_no_id",
                    format!("创建目录 {name} 成功但未返回目录 ID"),
                ))
            }
            Err(err) => {
                // 幂等：并发创建/重试时目录可能已经存在
                if let Ok(Some(item)) = self.find_child(parent_id, name).await {
                    if item.is_dir {
                        return Ok(item.id);
                    }
                }
                Err(err)
            }
        }
    }

    /// stat 的核心：路径 -> (entry, id)。父目录不存在返回 None（而不是错误）。
    async fn stat_item(&self, normalized: &str) -> PResult<Option<(RemoteEntry, String)>> {
        if normalized == "/" {
            return Ok(Some((
                RemoteEntry {
                    path: "/".to_string(),
                    kind: EntryKind::Dir,
                    size: 0,
                    modified: None,
                    id: Some(self.root_id.clone()),
                },
                self.root_id.clone(),
            )));
        }

        let parent = path::parent_remote(normalized);
        let name = path::name_remote(normalized);
        let parent_id = match self.resolve_dir(&parent).await {
            Ok(id) => id,
            Err(ProviderError::NotFound(_)) => return Ok(None),
            Err(err) => return Err(err),
        };
        let Some(item) = self.find_child(&parent_id, name).await? else {
            return Ok(None);
        };
        let entry = Self::remote_entry(&parent, &item)?;
        Ok(Some((entry, item.id)))
    }

    fn remote_entry(parent: &str, item: &FileItem) -> PResult<RemoteEntry> {
        let joined = path::join_remote(parent, &item.name)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        Ok(RemoteEntry {
            path: joined,
            kind: if item.is_dir {
                EntryKind::Dir
            } else {
                EntryKind::File
            },
            size: if item.is_dir { 0 } else { item.size },
            modified: item.modified,
            id: Some(item.id.clone()),
        })
    }

    /// MoveFile：dirList / fileList 二选一。
    async fn move_entry(&self, id: &str, is_dir: bool, target_dir_id: &str) -> PResult<()> {
        let mut params = json!({
            "targetDirId": target_dir_id,
            "sourceType": "0",
            "targetType": "0",
            "dirList": if is_dir { vec![id.to_string()] } else { Vec::<String>::new() },
            "fileList": if is_dir { Vec::<String>::new() } else { vec![id.to_string()] },
            "secret": false,
            "clientId": CLIENT_ID,
        });
        self.apply_family(&mut params);
        self.dispatch("MoveFile", params).await.map(|_| ())
    }

    /// RenameFileOrDirectory：type=1，fileType 目录 "0" / 文件 "1"。
    async fn rename_entry(&self, id: &str, new_name: &str, is_dir: bool) -> PResult<()> {
        let mut params = json!({
            "spaceType": "0",
            "type": 1,
            "fileType": if is_dir { "0" } else { "1" },
            "id": id,
            "name": new_name,
            "clientId": CLIENT_ID,
        });
        self.apply_family(&mut params);
        self.dispatch("RenameFileOrDirectory", params)
            .await
            .map(|_| ())
    }

    /// GetDownloadUrlV2 -> data.list[0].downloadUrl
    async fn download_url(&self, fid: &str) -> PResult<String> {
        let data = self
            .dispatch(
                "GetDownloadUrlV2",
                json!({
                    "type": "1",
                    "fidList": [fid],
                    "clientId": CLIENT_ID,
                }),
            )
            .await?;

        data.get("list")
            .and_then(Value::as_array)
            .and_then(|list| list.first())
            .and_then(|item| {
                jstr(item, "downloadUrl")
                    .or_else(|| jstr(item, "url"))
                    .or_else(|| jstr(item, "downloadURL"))
            })
            .or_else(|| jstr(&data, "downloadUrl"))
            .filter(|url| !url.is_empty())
            .ok_or_else(|| ProviderError::remote("no_download_url", "联通云盘未返回下载地址"))
    }

    /// upload2C 单片上传；返回最后一片响应里的 fid（通常只有最后一片有）。
    async fn send_part(
        &self,
        request: &PartRequest<'_>,
        chunk: &[u8],
        part_index: u32,
        cancel: &CancellationToken,
    ) -> PResult<Option<String>> {
        let token = self.token();
        if token.is_empty() {
            return Err(ProviderError::AuthExpired(
                "联通云盘 access_token 为空，请重新登录".into(),
            ));
        }

        // fileInfo 明文：{spaceType, directoryId, batchNo, fileName, fileSize, fileType}
        // 家庭云额外带 familyId；整段 JSON 用同一套 AES 加密。
        let mut file_info = json!({
            "spaceType": "0",
            "directoryId": request.dir_id,
            "batchNo": request.batch_no,
            "fileName": request.file_name,
            "fileSize": request.size,
            "fileType": "1",
        });
        if let (Some(family), Value::Object(map)) = (self.family_id.as_deref(), &mut file_info) {
            map.insert("familyId".to_string(), Value::String(family.to_string()));
        }
        let file_info_json = serde_json::to_vec(&file_info)
            .map_err(|e| ProviderError::Local(format!("序列化 fileInfo 失败: {e}")))?;
        let file_info_cipher = encrypt_param(&token, &file_info_json)?;

        let form = Form::new()
            .text("uniqueId", request.unique_id.to_string())
            .text("accessToken", token)
            .text("fileName", request.file_name.to_string())
            .text("psToken", "undefined")
            .text("fileSize", request.size.to_string())
            .text("totalPart", request.total_parts.to_string())
            .text("partSize", PART_SIZE.to_string())
            .text("partIndex", part_index.to_string())
            .text("channel", UPLOAD_CHANNEL)
            .text("directoryId", request.dir_id.to_string())
            .text("fileInfo", file_info_cipher)
            .part(
                "file",
                Part::bytes(chunk.to_vec()).file_name(request.file_name.to_string()),
            );

        let send = self
            .http
            .post(UPLOAD_URL)
            .header("Origin", ORIGIN)
            .header("Referer", REFERER)
            .multipart(form)
            .send();
        tokio::pin!(send);

        let resp = tokio::select! {
            _ = cancel.cancelled() => return Err(ProviderError::Cancelled),
            result = &mut send => result.map_err(net_err)?,
        };

        let status = resp.status();
        let text = resp.text().await.map_err(net_err)?;
        if !status.is_success() {
            return Err(http_status_error(status.as_u16(), "upload2C", &text));
        }
        let value: Value = serde_json::from_str(&text).map_err(|e| {
            ProviderError::remote(
                "bad_json",
                format!("upload2C 响应不是合法 JSON: {e}；原文: {}", snippet(&text)),
            )
        })?;

        let code = jstr(&value, "code").unwrap_or_default();
        if code != "0000" {
            let msg = jstr(&value, "message")
                .or_else(|| jstr(&value, "msg"))
                .or_else(|| jstr(&value, "desc"))
                .unwrap_or_default();
            return Err(rsp_error(&code, &msg));
        }
        Ok(value.get("data").and_then(|data| jstr(data, "fid")))
    }
}

#[async_trait::async_trait]
impl StorageProvider for WopanProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::Wopan
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            chunked_upload: true,
            // 1 个分片就能传完的文件算「简单上传」
            max_simple_upload: PART_SIZE,
            max_file_size: u64::MAX,
            // 用 MoveFile 做服务端移动
            server_side_move: true,
            // 非官方接口没有复制能力
            server_side_copy: false,
            rapid_upload: false,
            needs_md5: false,
            quota: false,
        }
    }

    async fn stat(&self, path: &str) -> PResult<Option<RemoteEntry>> {
        let normalized = normalize_remote(path)?;
        Ok(self.stat_item(&normalized).await?.map(|(entry, _)| entry))
    }

    async fn list(&self, path: &str) -> PResult<Vec<RemoteEntry>> {
        let normalized = normalize_remote(path)?;
        let dir_id = self.resolve_dir(&normalized).await?;
        let items = self.list_dir_id(&dir_id).await?;
        let mut out = Vec::with_capacity(items.len());
        for item in &items {
            out.push(Self::remote_entry(&normalized, item)?);
        }
        Ok(out)
    }

    async fn create_dir(&self, path: &str) -> PResult<()> {
        let normalized = normalize_remote(path)?;
        if normalized == "/" {
            return Ok(());
        }
        let parent = path::parent_remote(&normalized);
        let name = path::name_remote(&normalized).to_string();
        let parent_id = self.resolve_dir_creating(&parent).await?;

        if let Some(existing) = self.find_child(&parent_id, &name).await? {
            if existing.is_dir {
                return Ok(());
            }
            return Err(ProviderError::Conflict(format!(
                "{normalized} 已存在且不是目录"
            )));
        }

        let id = self.create_remote_dir(&parent_id, &name).await?;
        self.cache_dir(&normalized, &id);
        Ok(())
    }

    async fn delete(&self, path: &str) -> PResult<()> {
        let normalized = normalize_remote(path)?;
        if normalized == "/" {
            return Err(ProviderError::Forbidden("不能删除联通云盘根目录".into()));
        }
        // 幂等：不存在直接成功
        let Some((entry, id)) = self.stat_item(&normalized).await? else {
            return Ok(());
        };
        let is_dir = entry.is_dir();

        let mut params = json!({
            "spaceType": "0",
            "vipLevel": "0",
            "dirList": if is_dir { vec![id.clone()] } else { Vec::<String>::new() },
            "fileList": if is_dir { Vec::<String>::new() } else { vec![id.clone()] },
            "clientId": CLIENT_ID,
        });
        self.apply_family(&mut params);

        match self.dispatch("DeleteFile", params).await {
            Ok(_) => {}
            // 并发/重放时可能已经删掉：仍然保持幂等
            Err(ProviderError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }
        self.invalidate(&normalized);
        Ok(())
    }

    async fn rename(&self, from: &str, to: &str) -> PResult<()> {
        let from_path = normalize_remote(from)?;
        let to_path = normalize_remote(to)?;
        if from_path == to_path {
            return Ok(());
        }
        if from_path == "/" || to_path == "/" {
            return Err(ProviderError::Forbidden("不能重命名联通云盘根目录".into()));
        }

        let Some((item, id)) = self.stat_item(&from_path).await? else {
            return Err(ProviderError::NotFound(from_path));
        };
        let from_parent = path::parent_remote(&from_path);
        let from_name = path::name_remote(&from_path).to_string();
        let to_parent = path::parent_remote(&to_path);
        let to_name = path::name_remote(&to_path).to_string();
        let to_parent_id = self.resolve_dir(&to_parent).await?;
        let moved = from_parent != to_parent;
        let from_parent_id = if moved {
            Some(self.resolve_dir(&from_parent).await?)
        } else {
            None
        };

        if moved {
            // MoveFile 只换目录、不改名
            self.move_entry(&id, item.is_dir(), &to_parent_id).await?;
        }
        if from_name != to_name {
            if let Err(err) = self.rename_entry(&id, &to_name, item.is_dir()).await {
                // 已经搬过目录的，尽量搬回原目录，避免留下半成品
                if let Some(original_parent) = from_parent_id.as_deref() {
                    let _ = self.move_entry(&id, item.is_dir(), original_parent).await;
                }
                return Err(err);
            }
        }

        self.invalidate(&from_path);
        self.invalidate(&to_path);
        if item.is_dir() {
            self.cache_dir(&to_path, &id);
        }
        Ok(())
    }

    async fn copy(&self, _from: &str, _to: &str) -> PResult<()> {
        // 非官方接口没有复制方法；引擎可退化为「下载 + 上传」。
        Err(ProviderError::Unsupported(
            "联通云盘（非官方接口）未提供复制能力".into(),
        ))
    }

    async fn upload(
        &self,
        task: UploadTask<'_>,
    ) -> std::result::Result<UploadOutcome, UploadFailure> {
        if task.cancel.is_cancelled() {
            return Err(UploadFailure::Failed(ProviderError::Cancelled));
        }
        let normalized = normalize_remote(task.remote_path).map_err(UploadFailure::Failed)?;
        if normalized == "/" || path::name_remote(&normalized).is_empty() {
            return Err(UploadFailure::Failed(ProviderError::Local(
                "上传目标必须是文件路径".into(),
            )));
        }
        let parent = path::parent_remote(&normalized);
        let name = path::name_remote(&normalized).to_string();
        // 目标目录不存在时补建（ensure_dir 之后通常已存在，这里只是兜底）
        let dir_id = self
            .resolve_dir_creating(&parent)
            .await
            .map_err(UploadFailure::Failed)?;

        // 断点信息只接受与当前任务一致、且按 8 MiB 对齐的偏移
        let resume = task.resume.filter(|state| {
            state.offset <= task.size
                && state.offset % PART_SIZE == 0
                && state
                    .data
                    .get("directory_id")
                    .and_then(Value::as_str)
                    .map(|saved| saved == dir_id.as_str())
                    .unwrap_or(true)
                && state
                    .data
                    .get("file_name")
                    .and_then(Value::as_str)
                    .map(|saved| saved == name.as_str())
                    .unwrap_or(true)
        });
        let mut start_offset = resume.map(|state| state.offset).unwrap_or(0);
        let mut upload_id = resume.and_then(|state| state.upload_id.clone());
        let mut batch_no = resume
            .and_then(|state| state.data.get("batch_no"))
            .and_then(Value::as_str)
            .map(str::to_string);

        // 上次所有分片都传完但没拿到 fid：先确认文件已在，避免重复上传
        if task.size > 0 && start_offset >= task.size {
            if let Ok(Some((entry, _))) = self.stat_item(&normalized).await {
                if !entry.is_dir() && entry.size == task.size {
                    task.observer.on_progress(task.size, task.size);
                    return Ok(UploadOutcome {
                        entry,
                        bytes_sent: 0,
                        upload_id,
                    });
                }
            }
            start_offset = 0;
            upload_id = None;
            batch_no = None;
        }

        let batch_no = batch_no.unwrap_or_else(|| Local::now().format("%Y%m%d%H%M%S").to_string());
        let unique_id = upload_id.unwrap_or_else(new_unique_id);
        let total_parts = task.size.div_ceil(PART_SIZE).max(1) as u32;
        let start_part = (start_offset / PART_SIZE) as u32 + 1;
        let mut sent = start_offset;
        let mut last_fid: Option<String> = None;
        task.observer
            .on_checkpoint(&make_resume(
                &unique_id,
                start_offset,
                &batch_no,
                &dir_id,
                &name,
            ))
            .map_err(UploadFailure::Failed)?;

        task.observer.on_progress(start_offset, task.size);

        for part_index in start_part..=total_parts {
            if task.cancel.is_cancelled() {
                return Err(UploadFailure::Interrupted {
                    reason: ProviderError::Cancelled,
                    resume: make_resume(&unique_id, sent, &batch_no, &dir_id, &name),
                });
            }
            let offset = (part_index as u64 - 1) * PART_SIZE;
            let len = (task.size - offset).min(PART_SIZE) as usize;
            let chunk = task
                .source
                .read_range(offset, len)
                .await
                .map_err(UploadFailure::Failed)?;
            if chunk.len() != len {
                return Err(UploadFailure::Failed(ProviderError::Local(format!(
                    "本地文件在传输过程中发生变化：期望读取 {len} 字节，实际 {} 字节",
                    chunk.len()
                ))));
            }

            let request = PartRequest {
                unique_id: &unique_id,
                file_name: &name,
                dir_id: &dir_id,
                batch_no: &batch_no,
                size: task.size,
                total_parts,
            };
            let generation = self.token_generation();
            let mut refreshed = false;
            let fid = loop {
                match self
                    .send_part(&request, &chunk, part_index, task.cancel)
                    .await
                {
                    Ok(fid) => break fid,
                    Err(ProviderError::Cancelled) => {
                        return Err(UploadFailure::Interrupted {
                            reason: ProviderError::Cancelled,
                            resume: make_resume(&unique_id, sent, &batch_no, &dir_id, &name),
                        });
                    }
                    Err(err) => {
                        // 令牌过期：刷新后重发同一片（只重试一次）
                        if matches!(&err, ProviderError::AuthExpired(_)) && !refreshed {
                            refreshed = true;
                            self.refresh_access_token(generation)
                                .await
                                .map_err(UploadFailure::Failed)?;
                            continue;
                        }
                        let resume = make_resume(&unique_id, sent, &batch_no, &dir_id, &name);
                        return Err(if err.is_retryable() {
                            UploadFailure::Interrupted {
                                reason: err,
                                resume,
                            }
                        } else {
                            UploadFailure::Failed(err)
                        });
                    }
                }
            };

            sent = offset + chunk.len() as u64;
            task.observer
                .on_checkpoint(&make_resume(&unique_id, sent, &batch_no, &dir_id, &name))
                .map_err(UploadFailure::Failed)?;
            if fid.is_some() {
                last_fid = fid;
            }
            task.observer.on_progress(sent.min(task.size), task.size);
        }

        task.observer.on_progress(task.size, task.size);

        // 上传成功后回查真实条目（大小/时间以服务端为准）；查不到就自己拼一个
        let entry = match self.stat_item(&normalized).await {
            Ok(Some((entry, _))) if !entry.is_dir() => entry,
            _ => RemoteEntry {
                path: normalized,
                kind: EntryKind::File,
                size: task.size,
                modified: task.mtime.or(Some(Utc::now())),
                id: last_fid.clone(),
            },
        };

        Ok(UploadOutcome {
            entry,
            bytes_sent: task.size.saturating_sub(start_offset),
            upload_id: Some(unique_id),
        })
    }

    async fn download(
        &self,
        path: &str,
        dest: &Path,
        observer: &dyn TransferObserver,
        cancel: &CancellationToken,
    ) -> PResult<u64> {
        let normalized = normalize_remote(path)?;
        let Some((entry, fid)) = self.stat_item(&normalized).await? else {
            return Err(ProviderError::NotFound(normalized));
        };
        if entry.is_dir() {
            return Err(ProviderError::NotFound(format!(
                "{normalized} 是目录，无法下载"
            )));
        }

        let url = self.download_url(&fid).await?;
        let resp = self
            .http
            .get(&url)
            .header("Origin", ORIGIN)
            .header("Referer", REFERER)
            .send()
            .await
            .map_err(net_err)?;

        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(ProviderError::NotFound(normalized));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(http_status_error(status.as_u16(), &normalized, &body));
        }

        let total = entry.size.max(resp.content_length().unwrap_or(0));
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| ProviderError::Local(e.to_string()))?;
        }
        let mut file = tokio::fs::File::create(dest)
            .await
            .map_err(|e| ProviderError::Local(e.to_string()))?;

        use futures::StreamExt;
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

/// 逐页收集目录条目。原始条数少于页大小才是明确的结束；
/// 整页全部是已见过的条目 = 服务端忽略了 pageNum（或重复返回旧页），
/// 此时不能视为已到末尾，必须报错而不是返回部分列表。
async fn collect_dir_listing<F, Fut>(dir_id: &str, mut fetch: F) -> PResult<Vec<FileItem>>
where
    F: FnMut(u32) -> Fut,
    Fut: std::future::Future<Output = PResult<(Vec<FileItem>, usize)>>,
{
    let mut out = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut finished = false;

    for page in 0..MAX_PAGES {
        let (items, raw_len) = fetch(page).await?;
        let mut fresh = 0usize;
        for item in items {
            if seen.insert(item.id.clone()) {
                out.push(item);
                fresh += 1;
            }
        }
        if raw_len < PAGE_SIZE as usize {
            finished = true;
            break;
        }
        if fresh == 0 {
            return Err(ProviderError::remote(
                "incomplete_listing",
                format!(
                    "联通云盘目录 {dir_id} 第 {page} 页全部重复，列表不完整（已收到 {} 条）",
                    out.len()
                ),
            ));
        }
    }

    if !finished {
        return Err(ProviderError::remote(
            "too_many_entries",
            format!(
                "目录 {dir_id} 条目超过 {}，已停止列举",
                MAX_PAGES as u64 * PAGE_SIZE as u64
            ),
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    #[test]
    fn aes_roundtrip_matches_sdk() {
        let plain = r#"{"spaceType":"0","fileName":"测试.txt"}"#;
        let cipher = encrypt_param(TOKEN, plain.as_bytes()).unwrap();
        let decoded = decrypt_param(TOKEN, &cipher).unwrap();
        assert_eq!(decoded, plain.as_bytes());

        // 固定 IV + PKCS7：同一输入必须可复现，便于对照 wopan-sdk-go
        let again = encrypt_param(TOKEN, plain.as_bytes()).unwrap();
        assert_eq!(cipher, again);
    }

    #[test]
    fn decodes_encrypted_data_string() {
        let cipher = encrypt_param(TOKEN, br#"{"files":[]}"#).unwrap();
        let data = decode_data(&Value::String(format!("\"{cipher}\"")), TOKEN);
        assert_eq!(data, json!({ "files": [] }));

        // 明文对象原样返回
        let plain = json!({ "id": "42" });
        assert_eq!(decode_data(&plain, TOKEN), plain);
    }

    #[test]
    fn parses_file_items() {
        let item = FileItem::from_json(&json!({
            "id": 7,
            "name": "a.txt",
            "type": 1,
            "size": "12",
            "createTime": "20240102030405",
        }))
        .unwrap();
        assert_eq!(item.id, "7");
        assert!(!item.is_dir);
        assert_eq!(item.size, 12);
        // 北京时间 2024-01-02 03:04:05 -> UTC 2024-01-01 19:04:05
        assert_eq!(
            item.modified.unwrap().to_rfc3339(),
            "2024-01-01T19:04:05+00:00"
        );

        let dir = FileItem::from_json(&json!({
            "id": "9",
            "name": "照片",
            "type": 0,
        }))
        .unwrap();
        assert!(dir.is_dir);
    }

    #[test]
    fn envelope_signature_is_stable() {
        let params = json!({ "spaceType": "0" });
        let envelope = build_envelope(CHANNEL_FILE, "QueryAllFiles", &params, TOKEN, None).unwrap();
        let header = envelope.get("header").unwrap();
        let key = jstr(header, "key").unwrap();
        let res_time = ju64(header, "resTime");
        let req_seq = ju64(header, "reqSeq");
        let sign = jstr(header, "sign").unwrap();
        let expected = md5_hex(&format!("{key}{res_time}{req_seq}{CHANNEL_FILE}"));
        assert_eq!(sign, expected);
        assert_eq!(envelope["body"]["secret"], json!(true));
        assert!(envelope["body"]["param"].as_str().unwrap().len() > 8);
    }

    fn item(id: &str, name: &str) -> FileItem {
        FileItem {
            id: id.to_string(),
            name: name.to_string(),
            is_dir: false,
            size: 0,
            modified: None,
        }
    }

    #[tokio::test]
    async fn repeated_full_page_is_not_treated_as_end() {
        let result = collect_dir_listing("dir-1", |page: u32| async move {
            match page {
                0 | 1 => Ok((
                    vec![item("1", "a.txt"), item("2", "b.txt")],
                    PAGE_SIZE as usize,
                )),
                other => panic!("不应请求第 {other} 页"),
            }
        })
        .await;

        assert!(matches!(
            result,
            Err(ProviderError::Remote { ref code, .. }) if code == "incomplete_listing"
        ));
    }

    #[tokio::test]
    async fn short_page_finishes_listing() {
        let items = collect_dir_listing("dir-1", |page: u32| async move {
            match page {
                0 => Ok((
                    vec![item("1", "a.txt"), item("2", "b.txt")],
                    PAGE_SIZE as usize,
                )),
                1 => Ok((vec![item("3", "c.txt")], 1)),
                other => panic!("不应请求第 {other} 页"),
            }
        })
        .await
        .unwrap();
        assert_eq!(items.len(), 3);
    }
}
