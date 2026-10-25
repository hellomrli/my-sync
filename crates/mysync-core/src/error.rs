use serde::{Deserialize, Serialize};
use thiserror::Error;

/// 网盘层错误。刻意做成可序列化，便于落库、回传 UI 与移动端。
#[derive(Debug, Clone, Error, Serialize, Deserialize)]
#[serde(tag = "kind", content = "detail")]
pub enum ProviderError {
    #[error("登录已失效：{0}")]
    AuthExpired(String),
    #[error("无权限：{0}")]
    Forbidden(String),
    #[error("不存在：{0}")]
    NotFound(String),
    #[error("冲突：{0}")]
    Conflict(String),
    #[error("请求过于频繁：{0}")]
    RateLimited(String),
    #[error("网盘空间不足：{0}")]
    QuotaExceeded(String),
    #[error("文件过大：{size} 字节，该网盘上限 {limit} 字节")]
    TooLarge { size: u64, limit: u64 },
    #[error("该网盘不支持此能力：{0}")]
    Unsupported(String),
    #[error("网络错误：{0}")]
    Network(String),
    #[error("网盘接口错误 [{code}]：{message}")]
    Remote {
        code: String,
        message: String,
        retryable: bool,
    },
    #[error("本地文件错误：{0}")]
    Local(String),
    #[error("操作已取消")]
    Cancelled,
}

impl ProviderError {
    pub fn remote(code: impl Into<String>, message: impl Into<String>) -> Self {
        ProviderError::Remote {
            code: code.into(),
            message: message.into(),
            retryable: false,
        }
    }

    pub fn remote_retryable(code: impl Into<String>, message: impl Into<String>) -> Self {
        ProviderError::Remote {
            code: code.into(),
            message: message.into(),
            retryable: true,
        }
    }

    /// 是否值得重试（网络抖动 / 限流 / 5xx）。
    pub fn is_retryable(&self) -> bool {
        match self {
            ProviderError::Network(_) | ProviderError::RateLimited(_) => true,
            ProviderError::Remote { retryable, .. } => *retryable,
            _ => false,
        }
    }

    pub fn is_auth(&self) -> bool {
        matches!(
            self,
            ProviderError::AuthExpired(_) | ProviderError::Forbidden(_)
        )
    }

    /// 给用户看的简短分类，UI 上用来决定「重试 / 重新登录 / 跳过」。
    pub fn user_hint(&self) -> &'static str {
        match self {
            ProviderError::AuthExpired(_) => "需要重新登录该网盘",
            ProviderError::Forbidden(_) => "账号无权限访问该目录",
            ProviderError::RateLimited(_) => "触发网盘限流，稍后重试",
            ProviderError::QuotaExceeded(_) => "网盘空间不足，请清理",
            ProviderError::TooLarge { .. } => "超过网盘单文件上限",
            ProviderError::Unsupported(_) => "该网盘不支持此操作",
            ProviderError::Network(_) => "网络异常，可重试",
            ProviderError::Local(_) => "本地文件读取失败",
            ProviderError::Cancelled => "已取消",
            _ => "网盘返回错误",
        }
    }
}

impl From<std::io::Error> for ProviderError {
    fn from(e: std::io::Error) -> Self {
        if e.kind() == std::io::ErrorKind::Interrupted {
            ProviderError::Cancelled
        } else {
            ProviderError::Local(e.to_string())
        }
    }
}

/// 基础设施层错误（配置、序列化、IO）。
#[derive(Debug, Error)]
pub enum Error {
    #[error("网盘错误：{0}")]
    Provider(#[from] ProviderError),
    #[error("配置错误：{0}")]
    Config(String),
    #[error("IO 错误：{0}")]
    Io(#[from] std::io::Error),
    #[error("序列化错误：{0}")]
    Json(#[from] serde_json::Error),
    #[error("操作已取消")]
    Cancelled,
    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, Error>;

/// 网盘适配器内部统一使用的 Result。
pub type PResult<T> = std::result::Result<T, ProviderError>;
