//! 路径规范化与安全校验。
//!
//! 远端路径统一为：以 '/' 开头、无重复分隔符、无尾随 '/'、无 `.`/`..`、根为 "/"。
//! 本地相对路径统一为：'/' 分隔、无前导 '/'、无 `.`/`..`。

use crate::{Error, Result};
use std::path::Path;

fn bad(msg: impl Into<String>) -> Error {
    Error::Config(msg.into())
}

pub fn normalize_remote(input: &str) -> Result<String> {
    let trimmed = input.trim();
    if trimmed.contains('\\') {
        return Err(bad(format!("远端路径不能包含反斜杠: {input}")));
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err(bad("远端路径包含控制字符"));
    }
    let mut parts = Vec::new();
    for part in trimmed.split('/') {
        match part {
            "" | "." => continue,
            ".." => return Err(bad(format!("远端路径不允许 '..': {input}"))),
            p => parts.push(p),
        }
    }
    if parts.is_empty() {
        return Ok("/".to_string());
    }
    Ok(format!("/{}", parts.join("/")))
}

pub fn join_remote(base: &str, rel: &str) -> Result<String> {
    let base = normalize_remote(base)?;
    let rel = rel.trim_start_matches('/');
    let rel = normalize_remote(&format!("/{rel}"))?;
    if base == "/" {
        Ok(rel)
    } else if rel == "/" {
        Ok(base)
    } else {
        normalize_remote(&format!("{base}{rel}"))
    }
}

pub fn parent_remote(path: &str) -> String {
    let normalized = normalize_remote(path).unwrap_or_else(|_| "/".into());
    match normalized.rfind('/') {
        Some(0) | None => "/".to_string(),
        Some(idx) => normalized[..idx].to_string(),
    }
}

pub fn name_remote(path: &str) -> &str {
    let normalized: &str = path.trim_end_matches('/');
    match normalized.rfind('/') {
        Some(idx) => &normalized[idx + 1..],
        None => normalized,
    }
}

/// `/a/b/c` -> [`/a`, `/a/b`, `/a/b/c`]
pub fn ancestors_inclusive(path: &str) -> Vec<String> {
    let normalized = normalize_remote(path).unwrap_or_else(|_| "/".into());
    if normalized == "/" {
        return Vec::new();
    }
    let parts: Vec<&str> = normalized[1..].split('/').collect();
    let mut out = Vec::with_capacity(parts.len());
    let mut acc = String::new();
    for p in parts {
        acc.push('/');
        acc.push_str(p);
        out.push(acc.clone());
    }
    out
}

/// 本地绝对路径 -> 相对任务根目录的 '/' 路径
pub fn relative_slash(path: &Path) -> Result<String> {
    let mut parts = Vec::new();
    for comp in path.components() {
        use std::path::Component::*;
        match comp {
            Normal(os) => {
                let s = os
                    .to_str()
                    .ok_or_else(|| bad("文件名不是合法 UTF-8，已跳过"))?;
                if s.is_empty() {
                    continue;
                }
                parts.push(s.to_string());
            }
            CurDir => {}
            ParentDir => return Err(bad("相对路径包含 '..'，已拒绝")),
            RootDir | Prefix(_) => {}
        }
    }
    Ok(parts.join("/"))
}

/// 校验来自远端的相对路径，防止恢复到根目录之外。
pub fn safe_relative(path: &str) -> Result<String> {
    if path.is_empty() {
        return Err(bad("空路径"));
    }
    if path.starts_with('/') || path.starts_with('\\') {
        return Err(bad(format!("不允许绝对路径: {path}")));
    }
    if path.contains('\\') {
        return Err(bad(format!("路径含反斜杠: {path}")));
    }
    if path.len() >= 2 && path.as_bytes()[1] == b':' {
        return Err(bad(format!("不允许盘符路径: {path}")));
    }
    let mut parts = Vec::new();
    for p in path.split('/') {
        match p {
            "" | "." => continue,
            ".." => return Err(bad(format!("路径逃逸: {path}"))),
            other => {
                if other.chars().any(|c| c.is_control()) {
                    return Err(bad("路径含控制字符"));
                }
                parts.push(other);
            }
        }
    }
    if parts.is_empty() {
        return Err(bad("空路径"));
    }
    Ok(parts.join("/"))
}

/// Do not silently rename files when crossing Windows/macOS/Linux boundaries.
pub fn portable_relative(path: &str) -> Result<()> {
    use unicode_normalization::UnicodeNormalization;
    if safe_relative(path)? != path || path.nfc().collect::<String>() != path {
        return Err(bad(format!("Noncanonical path: {path}")));
    }
    for part in path.split('/') {
        let stem = part.split('.').next().unwrap_or("").to_ascii_uppercase();
        let reserved = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
            || ((stem.starts_with("COM") || stem.starts_with("LPT"))
                && matches!(
                    &stem[3..],
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                ));
        if part.len() > 240
            || part.ends_with(['.', ' '])
            || part.starts_with(' ')
            || part
                .chars()
                .any(|c| matches!(c, ':' | '*' | '?' | '"' | '<' | '>' | '|'))
            || reserved
        {
            return Err(bad(format!(
                "Name is not portable across terminals: {path}"
            )));
        }
    }
    Ok(())
}

/// 把非法字符替换掉，保证远端建目录不会失败（主要针对 Windows 文件名）。
pub fn sanitize_component(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_control() || matches!(ch, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
            out.push('_');
        } else {
            out.push(ch);
        }
    }
    let trimmed = out.trim().trim_end_matches('.').to_string();
    if trimmed.is_empty() {
        "_".into()
    } else {
        trimmed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_cases() {
        assert_eq!(normalize_remote("").unwrap(), "/");
        assert_eq!(normalize_remote("/").unwrap(), "/");
        assert_eq!(normalize_remote("a/b/").unwrap(), "/a/b");
        assert_eq!(normalize_remote("//a//b").unwrap(), "/a/b");
        assert!(normalize_remote("/a/../b").is_err());
        assert!(normalize_remote("a\\b").is_err());
    }

    #[test]
    fn join_cases() {
        assert_eq!(join_remote("/", "a/b").unwrap(), "/a/b");
        assert_eq!(join_remote("/backup", "a/b").unwrap(), "/backup/a/b");
        assert_eq!(join_remote("/backup/", "/a").unwrap(), "/backup/a");
    }

    #[test]
    fn ancestors_cases() {
        assert_eq!(ancestors_inclusive("/a/b/c"), vec!["/a", "/a/b", "/a/b/c"]);
        assert!(ancestors_inclusive("/").is_empty());
    }

    #[test]
    fn safe_relative_rejects_escape() {
        assert!(safe_relative("../etc/passwd").is_err());
        assert!(safe_relative("/etc/passwd").is_err());
        assert!(safe_relative("C:/x").is_err());
        assert_eq!(safe_relative("a/./b").unwrap(), "a/b");
    }
}
