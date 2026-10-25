//! WebDAV 适配器：协议标准、可自建，既是通用能力也是引擎的「真网络」验证基准。

use crate::common::{encode_path, http_status_error, parse_http_date};
use chrono::{DateTime, Utc};
use mysync_core::{
    Capabilities, EntryKind, PResult, ProviderAccount, ProviderError, ProviderKind, RemoteEntry,
    ResumeState, StorageProvider, TransferObserver, UploadFailure, UploadOutcome, UploadTask,
};
use quick_xml::events::Event;
use quick_xml::Reader;
use reqwest::{Method, RequestBuilder, StatusCode};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

/// 小文件整块读入内存（能带上 Content-Length，兼容性最好）；
/// 超过阈值的走流式 chunked，避免大文件吃内存。
const MEMORY_THRESHOLD: u64 = 32 * 1024 * 1024;

const PROPFIND_BODY: &str = r#"<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:">
  <d:prop>
    <d:resourcetype/><d:getcontentlength/><d:getlastmodified/><d:getetag/>
  </d:prop>
</d:propfind>"#;

enum Auth {
    Basic { user: String, pass: String },
    Bearer(String),
    None,
}

pub struct WebdavProvider {
    http: reqwest::Client,
    /// 去掉末尾 '/' 的服务地址
    base: String,
    /// URL 里的路径部分，用于把 PROPFIND 返回的 href 还原成逻辑路径
    base_path: String,
    auth: Auth,
}

pub fn new(
    account: &ProviderAccount,
    secret: mysync_core::Secret,
    http: reqwest::Client,
) -> PResult<Arc<dyn StorageProvider>> {
    let endpoint = account
        .endpoint
        .clone()
        .or_else(|| secret.get("endpoint").map(str::to_string))
        .ok_or_else(|| ProviderError::Unsupported("WebDAV 缺少服务地址".into()))?;
    let parsed = url::Url::parse(&endpoint)
        .map_err(|e| ProviderError::Unsupported(format!("WebDAV 地址非法: {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(ProviderError::Unsupported(
            "WebDAV 地址必须是 http(s)".into(),
        ));
    }
    let base = endpoint.trim_end_matches('/').to_string();
    let base_path = parsed.path().trim_end_matches('/').to_string();

    let auth = if let Some(token) = secret.get("token") {
        Auth::Bearer(token.to_string())
    } else if let (Some(user), Some(pass)) = (secret.get("username"), secret.get("password")) {
        Auth::Basic {
            user: user.to_string(),
            pass: pass.to_string(),
        }
    } else {
        Auth::None
    };

    Ok(Arc::new(WebdavProvider {
        http,
        base,
        base_path,
        auth,
    }))
}

impl WebdavProvider {
    fn url(&self, path: &str) -> String {
        let normalized = mysync_core::path::normalize_remote(path).unwrap_or_else(|_| "/".into());
        format!("{}{}", self.base, encode_path(&normalized))
    }

    fn request(&self, method: Method, url: String) -> RequestBuilder {
        let rb = self.http.request(method, url);
        match &self.auth {
            Auth::Basic { user, pass } => rb.basic_auth(user, Some(pass)),
            Auth::Bearer(token) => rb.bearer_auth(token),
            Auth::None => rb,
        }
    }

    /// href 可能是绝对 URL，也可能是 `/dav/xx` 路径，还可能是百分号编码的。
    fn href_to_path(&self, href: &str) -> Option<String> {
        let decoded = percent_encoding::percent_decode_str(href)
            .decode_utf8_lossy()
            .to_string();
        let path = if decoded.starts_with("http://") || decoded.starts_with("https://") {
            url::Url::parse(&decoded).ok()?.path().to_string()
        } else {
            decoded
        };
        let path = path.trim_end_matches('/');
        let base = self.base_path.trim_end_matches('/');
        let rel = if base.is_empty() {
            path
        } else {
            path.strip_prefix(base).unwrap_or(path)
        };
        mysync_core::path::normalize_remote(rel).ok()
    }

    async fn propfind(&self, path: &str, depth: u8) -> PResult<Vec<DavItem>> {
        let resp = self
            .request(
                Method::from_bytes(b"PROPFIND").expect("method"),
                self.url(path),
            )
            .header("Depth", depth.to_string())
            .header("Content-Type", "application/xml; charset=utf-8")
            .body(PROPFIND_BODY)
            .send()
            .await
            .map_err(net_err)?;

        let status = resp.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(Vec::new());
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(http_status_error(status.as_u16(), path, &body));
        }
        let xml = resp.text().await.map_err(net_err)?;
        self.parse_multistatus(&xml)
    }

    fn parse_multistatus(&self, xml: &str) -> PResult<Vec<DavItem>> {
        let mut reader = Reader::from_str(xml);
        reader.config_mut().trim_text(true);

        let mut items = Vec::new();
        let mut stack: Vec<String> = Vec::new();
        let mut item = DavItem::default();
        let mut in_response = false;

        loop {
            match reader.read_event() {
                Ok(Event::Start(e)) => {
                    let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                    if name == "response" {
                        in_response = true;
                        item = DavItem::default();
                    } else if name == "collection" {
                        item.is_dir = true;
                    }
                    stack.push(name);
                }
                Ok(Event::Empty(e)) => {
                    let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                    if name == "collection" {
                        item.is_dir = true;
                    }
                }
                Ok(Event::End(e)) => {
                    let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                    stack.pop();
                    if name == "response" {
                        if !item.path.is_empty() {
                            items.push(item.clone());
                        }
                        in_response = false;
                    }
                }
                Ok(Event::Text(t)) => {
                    if !in_response {
                        continue;
                    }
                    let text = t.unescape().unwrap_or_default().to_string();
                    match stack.last().map(String::as_str) {
                        Some("href") => {
                            if let Some(p) = self.href_to_path(text.trim()) {
                                item.path = p;
                            }
                        }
                        Some("getcontentlength") => {
                            item.size = text.trim().parse().unwrap_or(0);
                        }
                        Some("getlastmodified") => {
                            item.modified = parse_http_date(text.trim());
                        }
                        Some("getetag") => item.etag = Some(text.trim().to_string()),
                        _ => {}
                    }
                }
                Ok(Event::Eof) => break,
                Err(e) => {
                    return Err(ProviderError::remote(
                        "bad_xml",
                        format!("WebDAV 响应解析失败: {e}"),
                    ))
                }
                _ => {}
            }
        }
        Ok(items)
    }

    async fn put_stream(
        &self,
        task: &UploadTask<'_>,
        url: String,
    ) -> std::result::Result<reqwest::Response, UploadFailure> {
        use futures::StreamExt;
        let stream = task
            .source
            .stream_range(0, u64::MAX)
            .await
            .map_err(UploadFailure::Failed)?;

        let counter = Arc::new(AtomicU64::new(0));
        let c2 = counter.clone();
        let token = task.cancel.clone();
        let body_stream = stream.map(move |item| {
            if token.is_cancelled() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "已取消",
                ));
            }
            if let Ok(bytes) = &item {
                c2.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            }
            item
        });

        let mut rb = self
            .request(Method::PUT, url)
            .header("Content-Type", "application/octet-stream")
            .body(reqwest::Body::wrap_stream(body_stream));
        if let Some(mtime) = task.mtime {
            rb = rb.header("X-OC-Mtime", mtime.timestamp().to_string());
        }

        let send = rb.send();
        futures::pin_mut!(send);
        let mut ticker = tokio::time::interval(Duration::from_millis(120));

        loop {
            tokio::select! {
                _ = task.cancel.cancelled() => {
                    return Err(UploadFailure::Interrupted {
                        reason: ProviderError::Cancelled,
                        resume: ResumeState::default(),
                    });
                }
                _ = ticker.tick() => {
                    let sent = counter.load(Ordering::Relaxed).min(task.size);
                    task.observer.on_progress(sent, task.size);
                }
                resp = &mut send => {
                    return resp.map_err(|e| UploadFailure::Failed(net_err(e)));
                }
            }
        }
    }

    async fn upload_inner(
        &self,
        task: &UploadTask<'_>,
    ) -> std::result::Result<reqwest::Response, UploadFailure> {
        let url = self.url(task.remote_path);
        if task.size <= MEMORY_THRESHOLD {
            let data = task
                .source
                .read_range(0, task.size as usize)
                .await
                .map_err(UploadFailure::Failed)?;
            task.observer.on_progress(data.len() as u64, task.size);
            let mut rb = self
                .request(Method::PUT, url)
                .header("Content-Type", "application/octet-stream")
                .body(data);
            if let Some(mtime) = task.mtime {
                rb = rb.header("X-OC-Mtime", mtime.timestamp().to_string());
            }
            let send = rb.send();
            futures::pin_mut!(send);
            tokio::select! {
                _ = task.cancel.cancelled() => Err(UploadFailure::Interrupted {
                    reason: ProviderError::Cancelled,
                    resume: ResumeState::default(),
                }),
                resp = &mut send => resp.map_err(|e| UploadFailure::Failed(net_err(e))),
            }
        } else {
            self.put_stream(task, url).await
        }
    }

    fn to_entry(task: &UploadTask<'_>) -> RemoteEntry {
        RemoteEntry {
            path: task.remote_path.to_string(),
            kind: EntryKind::File,
            size: task.size,
            modified: task.mtime.or(Some(Utc::now())),
            id: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct DavItem {
    path: String,
    is_dir: bool,
    size: u64,
    modified: Option<DateTime<Utc>>,
    etag: Option<String>,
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

#[async_trait::async_trait]
impl StorageProvider for WebdavProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::Webdav
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            chunked_upload: false,
            max_simple_upload: u64::MAX,
            max_file_size: u64::MAX,
            server_side_move: true,
            server_side_copy: true,
            rapid_upload: false,
            needs_md5: false,
            quota: false,
        }
    }

    async fn stat(&self, path: &str) -> PResult<Option<RemoteEntry>> {
        let want = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let items = self.propfind(&want, 0).await?;
        Ok(items
            .into_iter()
            .find(|i| i.path == want)
            .map(|i| RemoteEntry {
                path: i.path,
                kind: if i.is_dir {
                    EntryKind::Dir
                } else {
                    EntryKind::File
                },
                size: i.size,
                modified: i.modified,
                id: None,
            }))
    }

    async fn list(&self, path: &str) -> PResult<Vec<RemoteEntry>> {
        let want = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let items = self.propfind(&want, 1).await?;
        Ok(items
            .into_iter()
            .filter(|i| i.path != want)
            .map(|i| RemoteEntry {
                path: i.path,
                kind: if i.is_dir {
                    EntryKind::Dir
                } else {
                    EntryKind::File
                },
                size: i.size,
                modified: i.modified,
                id: None,
            })
            .collect())
    }

    async fn create_dir(&self, path: &str) -> PResult<()> {
        let normalized = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        if normalized == "/" {
            return Ok(());
        }
        let resp = self
            .request(
                Method::from_bytes(b"MKCOL").expect("method"),
                self.url(&normalized),
            )
            .send()
            .await
            .map_err(net_err)?;
        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }
        // 405 = 已存在；再确认一次类型，避免把「不支持」误判成成功
        if status == StatusCode::METHOD_NOT_ALLOWED {
            if let Ok(Some(entry)) = self.stat(&normalized).await {
                if entry.is_dir() {
                    return Ok(());
                }
            }
            return Err(ProviderError::Conflict(format!(
                "{normalized} 已存在且不是目录"
            )));
        }
        let body = resp.text().await.unwrap_or_default();
        Err(http_status_error(status.as_u16(), &normalized, &body))
    }

    async fn create_exclusive(&self, path: &str, data: &[u8]) -> PResult<bool> {
        let path = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        self.ensure_dir(&mysync_core::path::parent_remote(&path))
            .await?;
        let response = self
            .request(Method::PUT, self.url(&path))
            .header("If-None-Match", "*")
            .body(data.to_vec())
            .send()
            .await
            .map_err(net_err)?;
        if response.status().is_success() {
            return Ok(true);
        }
        if response.status() == StatusCode::PRECONDITION_FAILED {
            return Ok(false);
        }
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        Err(http_status_error(status.as_u16(), &path, &body))
    }

    async fn delete(&self, path: &str) -> PResult<()> {
        let normalized = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let resp = self
            .request(Method::DELETE, self.url(&normalized))
            .send()
            .await
            .map_err(net_err)?;
        if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        Err(http_status_error(status.as_u16(), &normalized, &body))
    }

    async fn rename(&self, from: &str, to: &str) -> PResult<()> {
        let from = mysync_core::path::normalize_remote(from)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let to = mysync_core::path::normalize_remote(to)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let resp = self
            .request(
                Method::from_bytes(b"MOVE").expect("method"),
                self.url(&from),
            )
            .header("Destination", self.url(&to))
            .header("Overwrite", "T")
            .send()
            .await
            .map_err(net_err)?;
        if resp.status().is_success() {
            return Ok(());
        }
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        Err(http_status_error(status.as_u16(), &from, &body))
    }

    fn supports_atomic_publish(&self) -> bool {
        true
    }

    async fn rename_no_replace(&self, from: &str, to: &str) -> PResult<()> {
        let resp = self
            .request(Method::from_bytes(b"MOVE").unwrap(), self.url(from))
            .header("Destination", self.url(to))
            .header("Overwrite", "F")
            .send()
            .await
            .map_err(|e| ProviderError::Network(e.to_string()))?;
        if resp.status().is_success() {
            Ok(())
        } else if resp.status() == StatusCode::PRECONDITION_FAILED {
            Err(ProviderError::Conflict(to.into()))
        } else {
            Err(http_status_error(
                resp.status().as_u16(),
                from,
                &resp.text().await.unwrap_or_default(),
            ))
        }
    }

    async fn copy(&self, from: &str, to: &str) -> PResult<()> {
        let from = mysync_core::path::normalize_remote(from)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let to = mysync_core::path::normalize_remote(to)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let resp = self
            .request(
                Method::from_bytes(b"COPY").expect("method"),
                self.url(&from),
            )
            .header("Destination", self.url(&to))
            .header("Overwrite", "T")
            .send()
            .await
            .map_err(net_err)?;
        if resp.status().is_success() {
            return Ok(());
        }
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        Err(http_status_error(status.as_u16(), &from, &body))
    }

    async fn upload(
        &self,
        task: UploadTask<'_>,
    ) -> std::result::Result<UploadOutcome, UploadFailure> {
        if task.cancel.is_cancelled() {
            return Err(UploadFailure::Failed(ProviderError::Cancelled));
        }
        self.ensure_dir(&mysync_core::path::parent_remote(task.remote_path))
            .await
            .map_err(UploadFailure::Failed)?;
        for attempt in 0..3 {
            let error = match self.upload_inner(&task).await {
                Ok(resp) if resp.status().is_success() => {
                    task.observer.on_progress(task.size, task.size);
                    return Ok(UploadOutcome {
                        entry: Self::to_entry(&task),
                        bytes_sent: task.size,
                        upload_id: None,
                    });
                }
                Ok(resp) => {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    http_status_error(status.as_u16(), task.remote_path, &body)
                }
                Err(UploadFailure::Failed(e)) => e,
                Err(e) => return Err(e),
            };
            if !error.is_retryable() || attempt == 2 {
                return Err(UploadFailure::Failed(error));
            }
            task.observer.on_retry(attempt + 1, &error);
            tokio::select! {
                _ = task.cancel.cancelled() => return Err(UploadFailure::Failed(ProviderError::Cancelled)),
                _ = tokio::time::sleep(mysync_core::util::backoff_delay(attempt)) => {}
            }
        }
        unreachable!()
    }

    async fn download(
        &self,
        path: &str,
        dest: &Path,
        observer: &dyn TransferObserver,
        cancel: &CancellationToken,
    ) -> PResult<u64> {
        let normalized = mysync_core::path::normalize_remote(path)
            .map_err(|e| ProviderError::Local(e.to_string()))?;
        let resp = self
            .request(Method::GET, self.url(&normalized))
            .send()
            .await
            .map_err(net_err)?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Err(ProviderError::NotFound(normalized));
        }
        if !resp.status().is_success() {
            let status = resp.status();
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
        use futures::StreamExt;

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(ProviderError::Cancelled);
                }
                chunk = stream.next() => {
                    match chunk {
                        Some(Ok(bytes)) => {
                            file.write_all(&bytes).await.map_err(|e| ProviderError::Local(e.to_string()))?;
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

    fn provider() -> WebdavProvider {
        WebdavProvider {
            http: reqwest::Client::new(),
            base: "https://dav.example.com/dav".into(),
            base_path: "/dav".into(),
            auth: Auth::None,
        }
    }

    #[test]
    fn parses_multistatus() {
        let xml = r#"<?xml version="1.0"?>
        <d:multistatus xmlns:d="DAV:">
          <d:response>
            <d:href>/dav/backup/</d:href>
            <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
          </d:response>
          <d:response>
            <d:href>/dav/backup/a%20b.txt</d:href>
            <d:propstat><d:prop>
              <d:resourcetype/><d:getcontentlength>12</d:getcontentlength>
              <d:getlastmodified>Wed, 21 Oct 2015 07:28:00 GMT</d:getlastmodified>
            </d:prop></d:propstat>
          </d:response>
        </d:multistatus>"#;
        let items = provider().parse_multistatus(xml).unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].path, "/backup");
        assert!(items[0].is_dir);
        assert_eq!(items[1].path, "/backup/a b.txt");
        assert_eq!(items[1].size, 12);
        assert!(items[1].modified.is_some());
    }
}
