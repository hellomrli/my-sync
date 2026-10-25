//! 适配器共用：HTTP 客户端、重试、URL 编码、状态码映射。

use chrono::{DateTime, Utc};
use mysync_core::{PResult, ProviderError};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub struct CredentialWriter {
    pub account_id: String,
    pub store: std::sync::Arc<dyn mysync_core::SecretStore>,
}

impl CredentialWriter {
    pub fn save(&self, access: &str, refresh: Option<&str>) -> PResult<()> {
        let mut changes = mysync_core::Secret::new();
        changes.set("access_token", access);
        if let Some(refresh) = refresh {
            changes.set("refresh_token", refresh);
        }
        self.store
            .patch(&self.account_id, &changes)
            .map_err(|e| ProviderError::Local(format!("Cannot persist rotated credentials: {e}")))
    }
}

pub fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(300))
        .pool_max_idle_per_host(8)
        .user_agent("MySync/0.1 (+https://github.com/mysync)")
        .build()
        .expect("构造 HTTP 客户端失败")
}

/// 指数退避重试。只重试「可重试」错误；取消立即返回。
pub async fn retry<F, Fut, T>(attempts: u32, cancel: &CancellationToken, mut op: F) -> PResult<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = PResult<T>>,
{
    let mut last: Option<ProviderError> = None;
    for attempt in 0..attempts.max(1) {
        if cancel.is_cancelled() {
            return Err(ProviderError::Cancelled);
        }
        match op().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                if !e.is_retryable() {
                    return Err(e);
                }
                last = Some(e);
                if attempt + 1 < attempts {
                    tokio::select! {
                        _ = cancel.cancelled() => return Err(ProviderError::Cancelled),
                        _ = tokio::time::sleep(mysync_core::util::backoff_delay(attempt)) => {}
                    }
                }
            }
        }
    }
    Err(last.unwrap_or_else(|| ProviderError::Network("重试耗尽".into())))
}

pub fn http_status_error(status: u16, path: &str, body: &str) -> ProviderError {
    let snippet: String = body.chars().take(300).collect();
    match status {
        401 => ProviderError::AuthExpired(format!("{path} 认证失败")),
        403 => ProviderError::Forbidden(format!("{path} 无权限：{snippet}")),
        404 => ProviderError::NotFound(path.to_string()),
        409 => ProviderError::Conflict(format!("{path} 父目录不存在或状态冲突")),
        423 => ProviderError::Remote {
            code: "423".into(),
            message: format!("{path} 被锁定"),
            retryable: true,
        },
        429 => ProviderError::RateLimited("请求过于频繁".into()),
        507 => ProviderError::QuotaExceeded("网盘空间不足".into()),
        s if (500..600).contains(&s) => {
            ProviderError::remote_retryable(s.to_string(), format!("服务端错误：{snippet}"))
        }
        s => ProviderError::remote(s.to_string(), snippet),
    }
}

/// 逐段百分号编码，保留 '/'
pub fn encode_path(path: &str) -> String {
    use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS};
    const SEG: &AsciiSet = &CONTROLS
        .add(b' ')
        .add(b'"')
        .add(b'#')
        .add(b'<')
        .add(b'>')
        .add(b'?')
        .add(b'`')
        .add(b'%')
        .add(b'/')
        .add(b'\\')
        .add(b'{')
        .add(b'}')
        .add(b'|')
        .add(b'^')
        .add(b'[')
        .add(b']')
        .add(b'&')
        .add(b'+');
    path.split('/')
        .map(|seg| utf8_percent_encode(seg, SEG).to_string())
        .collect::<Vec<_>>()
        .join("/")
}

pub fn parse_http_date(s: &str) -> Option<DateTime<Utc>> {
    httpdate::parse_http_date(s).ok().map(DateTime::<Utc>::from)
}

pub fn parse_rfc3339(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|d| d.with_timezone(&Utc))
}

/// 很多国内网盘的时间字段是秒或毫秒时间戳
pub fn from_unix(value: i64) -> Option<DateTime<Utc>> {
    if value <= 0 {
        return None;
    }
    let (secs, nanos) = if value > 10_000_000_000 {
        (value / 1000, ((value % 1000) * 1_000_000) as u32)
    } else {
        (value, 0)
    };
    DateTime::<Utc>::from_timestamp(secs, nanos)
}

/// 简易 JSON 取值助手：国内接口字段经常缺失/为 null。
pub fn jstr(v: &serde_json::Value, key: &str) -> Option<String> {
    v.get(key).and_then(|x| {
        x.as_str()
            .map(str::to_string)
            .or_else(|| x.as_i64().map(|n| n.to_string()))
            .or_else(|| x.as_u64().map(|n| n.to_string()))
    })
}

pub fn ju64(v: &serde_json::Value, key: &str) -> u64 {
    v.get(key)
        .and_then(|x| {
            x.as_u64()
                .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
        })
        .unwrap_or(0)
}

pub fn ji64(v: &serde_json::Value, key: &str) -> i64 {
    v.get(key)
        .and_then(|x| {
            x.as_i64()
                .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
        })
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_segments() {
        assert_eq!(encode_path("/a b/c#d"), "/a%20b/c%23d");
        assert_eq!(
            encode_path("/中文/文件.txt"),
            "/%E4%B8%AD%E6%96%87/%E6%96%87%E4%BB%B6.txt"
        );
    }

    #[test]
    fn status_mapping() {
        assert!(matches!(
            http_status_error(401, "/x", ""),
            ProviderError::AuthExpired(_)
        ));
        assert!(http_status_error(503, "/x", "").is_retryable());
        assert!(!http_status_error(400, "/x", "bad").is_retryable());
    }
}
