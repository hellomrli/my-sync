//! 网盘适配器集合与统一构造入口。
//!
//! 每个适配器只实现 `StorageProvider`，不关心备份语义；引擎通过 `build()` 拿到 trait object。
//! 非官方接口的适配器一律在 `capabilities()` 与 UI 上标注「实验性」。

pub mod common;
pub mod gdrive;
pub mod mock;
pub mod quark;
pub mod webdav;
pub mod wopan;
pub mod xunlei;

use mysync_core::{
    PResult, ProviderAccount, ProviderError, ProviderKind, Secret, SecretStore, StorageProvider,
};
use std::sync::Arc;

pub struct ProviderDeps {
    pub http: reqwest::Client,
    pub secrets: Arc<dyn SecretStore>,
}

impl ProviderDeps {
    pub fn new(secrets: Arc<dyn SecretStore>) -> Self {
        Self {
            http: common::http_client(),
            secrets,
        }
    }
}

/// 统一构造：读凭据 → 分发到具体适配器。
pub fn build(account: &ProviderAccount, deps: &ProviderDeps) -> PResult<Arc<dyn StorageProvider>> {
    let secret = deps
        .secrets
        .get(&account.id)
        .map_err(|e| ProviderError::Local(format!("读取凭据失败: {e}")))?
        .unwrap_or_default();
    let credentials = || common::CredentialWriter {
        account_id: account.id.clone(),
        store: deps.secrets.clone(),
    };
    match account.kind {
        ProviderKind::Webdav => webdav::new(account, secret, deps.http.clone()),
        ProviderKind::Quark => quark::new(account, secret, deps.http.clone()),
        ProviderKind::Xunlei => xunlei::new(account, secret, deps.http.clone(), credentials()),
        ProviderKind::Wopan => wopan::new(account, secret, deps.http.clone(), credentials()),
        ProviderKind::GoogleDrive => gdrive::new(account, secret, deps.http.clone(), credentials()),
    }
}

/// 未实现的适配器占位：明确报「不支持」，绝不假装成功。
pub struct StubProvider {
    kind: ProviderKind,
    reason: String,
}

impl StubProvider {
    pub fn new(kind: ProviderKind, reason: impl Into<String>) -> Self {
        Self {
            kind,
            reason: reason.into(),
        }
    }
}

#[async_trait::async_trait]
impl StorageProvider for StubProvider {
    fn kind(&self) -> ProviderKind {
        self.kind
    }

    fn capabilities(&self) -> mysync_core::Capabilities {
        Default::default()
    }

    async fn stat(&self, _path: &str) -> PResult<Option<mysync_core::RemoteEntry>> {
        Err(ProviderError::Unsupported(self.reason.clone()))
    }

    async fn list(&self, _path: &str) -> PResult<Vec<mysync_core::RemoteEntry>> {
        Err(ProviderError::Unsupported(self.reason.clone()))
    }

    async fn create_dir(&self, _path: &str) -> PResult<()> {
        Err(ProviderError::Unsupported(self.reason.clone()))
    }

    async fn delete(&self, _path: &str) -> PResult<()> {
        Err(ProviderError::Unsupported(self.reason.clone()))
    }

    async fn rename(&self, _from: &str, _to: &str) -> PResult<()> {
        Err(ProviderError::Unsupported(self.reason.clone()))
    }

    async fn copy(&self, _from: &str, _to: &str) -> PResult<()> {
        Err(ProviderError::Unsupported(self.reason.clone()))
    }

    async fn upload(
        &self,
        _task: mysync_core::UploadTask<'_>,
    ) -> std::result::Result<mysync_core::UploadOutcome, mysync_core::UploadFailure> {
        Err(mysync_core::UploadFailure::Failed(
            ProviderError::Unsupported(self.reason.clone()),
        ))
    }

    async fn download(
        &self,
        _path: &str,
        _dest: &std::path::Path,
        _observer: &dyn mysync_core::TransferObserver,
        _cancel: &tokio_util::sync::CancellationToken,
    ) -> PResult<u64> {
        Err(ProviderError::Unsupported(self.reason.clone()))
    }
}

/// UI 表单字段描述：三端共用，避免各写一套写错的登录界面。
#[derive(Debug, Clone, serde::Serialize)]
pub struct FieldSpec {
    pub key: &'static str,
    pub label: &'static str,
    pub secret: bool,
    pub required: bool,
    pub placeholder: &'static str,
    pub help: &'static str,
}

pub fn credential_fields(kind: ProviderKind) -> Vec<FieldSpec> {
    use ProviderKind::*;
    let f = |key, label, secret, required, placeholder, help| FieldSpec {
        key,
        label,
        secret,
        required,
        placeholder,
        help,
    };
    match kind {
        Webdav => vec![
            f(
                "username",
                "用户名",
                false,
                true,
                "you@example.com",
                "WebDAV 账号",
            ),
            f(
                "password",
                "密码 / 应用密码",
                true,
                true,
                "",
                "建议使用应用专用密码",
            ),
        ],
        Quark => vec![f(
            "cookie",
            "Cookie",
            true,
            true,
            "__pus=...; __puus=...",
            "浏览器登录 pan.quark.cn 后，从开发者工具复制请求头里的完整 Cookie",
        )],
        Xunlei => vec![
            f(
                "refresh_token",
                "Refresh Token",
                true,
                true,
                "",
                "抓包 xluser-ssl.xunlei.com/v1/auth/token 的返回",
            ),
            f(
                "client_id",
                "Client ID",
                false,
                true,
                "",
                "与上面的 Client Secret 配套",
            ),
            f(
                "client_secret",
                "Client Secret",
                true,
                true,
                "",
                "来自同一份抓包数据",
            ),
        ],
        Wopan => vec![
            f(
                "access_token",
                "Access Token",
                true,
                true,
                "",
                "联通云盘令牌工具生成",
            ),
            f(
                "refresh_token",
                "Refresh Token",
                true,
                false,
                "",
                "可留空，过期后需重新获取",
            ),
        ],
        GoogleDrive => vec![
            f(
                "client_id",
                "OAuth Client ID",
                false,
                true,
                "xxx.apps.googleusercontent.com",
                "Google Cloud 控制台创建「桌面应用」类型凭据",
            ),
            f(
                "client_secret",
                "OAuth Client Secret",
                true,
                true,
                "",
                "同上",
            ),
            f(
                "access_token",
                "Access Token",
                true,
                true,
                "ya29...",
                "由 OAuth 登录流程写入；也可先手动粘贴",
            ),
            f(
                "refresh_token",
                "Refresh Token",
                true,
                false,
                "1//...",
                "用于自动续期，强烈建议填写",
            ),
        ],
    }
}

pub fn extra_fields(kind: ProviderKind) -> Vec<FieldSpec> {
    use ProviderKind::*;
    let f = |key, label, secret, required, placeholder, help| FieldSpec {
        key,
        label,
        secret,
        required,
        placeholder,
        help,
    };
    match kind {
        Webdav => vec![f(
            "endpoint",
            "服务地址",
            false,
            true,
            "https://dav.jianguoyun.com/dav/",
            "填到目录层级，末尾斜杠可有可无",
        )],
        Quark => vec![f(
            "root_fid",
            "根目录 ID",
            false,
            false,
            "0",
            "0 = 网盘根目录；填子目录 ID 则只备份到该目录下",
        )],
        Xunlei => vec![f(
            "root_folder_id",
            "根文件夹 ID",
            false,
            false,
            "",
            "留空 = 我的云盘根目录；建议填一个专用文件夹 ID",
        )],
        Wopan => vec![
            f("family_id", "家庭云 ID", false, false, "", "留空 = 个人云"),
            f(
                "root_folder_id",
                "根目录 ID",
                false,
                false,
                "0",
                "0 = 个人云根目录",
            ),
        ],
        GoogleDrive => vec![
            f(
                "root_folder_id",
                "根文件夹 ID",
                false,
                false,
                "root",
                "root = 我的云端硬盘根目录",
            ),
            f(
                "client_id",
                "OAuth Client ID",
                false,
                true,
                "",
                "没有填写凭据字段时在这里填",
            ),
        ],
    }
}

/// 校验账户配置是否齐全（UI 在保存前调用）。
pub fn validate_credentials(account: &ProviderAccount, secret: &Secret) -> Result<(), Vec<String>> {
    let mut missing = Vec::new();
    for field in credential_fields(account.kind) {
        if field.required && secret.get(field.key).map(str::is_empty).unwrap_or(true) {
            missing.push(field.label.to_string());
        }
    }
    for field in extra_fields(account.kind) {
        let in_extra = account
            .extra
            .get(field.key)
            .and_then(|v| v.as_str())
            .map(|s| !s.is_empty())
            .unwrap_or(false);
        let in_endpoint = field.key == "endpoint"
            && account
                .endpoint
                .as_deref()
                .map(|s| !s.is_empty())
                .unwrap_or(false);
        if field.required && !in_extra && !in_endpoint {
            missing.push(field.label.to_string());
        }
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(missing)
    }
}
