//! Optional control plane. It receives task identities and status, not file data.

pub mod agent;
pub mod model;
pub mod server;

use base64::Engine;
use rand::RngCore;
use sha2::{Digest, Sha256};
use std::path::Path;
use subtle::ConstantTimeEq;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Core(#[from] mysync_core::Error),
    #[error("{0}")]
    Index(#[from] mysync_index::IndexError),
    #[error("{0}")]
    Runtime(#[from] mysync_runtime::Error),
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Http(#[from] reqwest::Error),
    #[error("{0}")]
    Other(String),
}
pub type Result<T> = std::result::Result<T, Error>;

pub fn random_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

pub fn token_hash(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

fn token_matches(token: &str, expected: &str) -> bool {
    token_hash(token)
        .as_bytes()
        .ct_eq(expected.as_bytes())
        .into()
}

pub fn ensure_admin_token(path: &Path) -> Result<String> {
    if path.exists() {
        let value = std::fs::read_to_string(path)?.trim().to_string();
        if value.len() < 32 || value.len() > 256 {
            return Err(Error::Other(
                "Admin token must contain 32-256 characters".into(),
            ));
        }
        return Ok(value);
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let token = random_token();
    let mut file = tempfile::NamedTempFile::new_in(parent)?;
    use std::io::Write;
    file.write_all(token.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path).map_err(|e| e.error)?;
    #[cfg(unix)]
    std::fs::File::open(parent)?.sync_all()?;
    Ok(token)
}
