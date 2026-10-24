//! OAuth / Token 的通用表示。各网盘的登录流程在 providers 层，这里只放共享结构。

use crate::secret::Secret;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TokenSet {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
    #[serde(default)]
    pub token_type: Option<String>,
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,
}

impl TokenSet {
    /// 提前 5 分钟视为过期，避免「刚好过期」的竞态。
    pub fn needs_refresh(&self) -> bool {
        self.needs_refresh_with(Duration::minutes(5))
    }

    pub fn needs_refresh_with(&self, skew: Duration) -> bool {
        match self.expires_at {
            Some(at) => at <= Utc::now() + skew,
            None => false,
        }
    }

    pub fn from_secret(secret: &Secret) -> Option<Self> {
        let access_token = secret.get("access_token")?.to_string();
        let expires_at = secret
            .get("expires_at")
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.with_timezone(&Utc));
        Some(Self {
            access_token,
            refresh_token: secret.get("refresh_token").map(str::to_string),
            token_type: secret.get("token_type").map(str::to_string),
            expires_at,
        })
    }

    pub fn write_into(&self, secret: &mut Secret) {
        secret.set("access_token", self.access_token.clone());
        if let Some(r) = &self.refresh_token {
            secret.set("refresh_token", r.clone());
        }
        if let Some(t) = &self.token_type {
            secret.set("token_type", t.clone());
        }
        if let Some(at) = self.expires_at {
            secret.set("expires_at", at.to_rfc3339());
        }
    }
}
