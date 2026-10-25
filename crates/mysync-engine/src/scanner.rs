//! 本地目录扫描 + 过滤规则（gitignore 风格）。

use crate::{EngineError, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use mysync_core::{path, FilterRules};
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use tokio_util::sync::CancellationToken;
use walkdir::WalkDir;

#[derive(Debug, Clone)]
pub struct LocalFile {
    /// 相对根目录，'/' 分隔
    pub rel: String,
    pub abs: PathBuf,
    pub size: u64,
    pub mtime: Option<SystemTime>,
    pub mtime_ns: i64,
}

#[derive(Debug, Default)]
pub struct ScanResult {
    pub files: Vec<LocalFile>,
    pub dirs: Vec<String>,
    pub skipped: u64,
    pub total_bytes: u64,
    pub errors: Vec<String>,
}

fn build_set(patterns: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for raw in patterns {
        let p = raw.trim().trim_start_matches('/');
        if p.is_empty() {
            continue;
        }
        for variant in [p.to_string(), format!("{p}/**")] {
            let glob = Glob::new(&variant)
                .map_err(|e| EngineError::Other(format!("过滤规则 `{raw}` 非法: {e}")))?;
            builder.add(glob);
        }
    }
    builder
        .build()
        .map_err(|e| EngineError::Other(format!("过滤规则编译失败: {e}")))
}

pub fn validate_filter(rules: &FilterRules) -> Result<()> {
    build_set(&rules.excludes)?;
    build_set(&rules.includes)?;
    Ok(())
}

fn is_hidden(rel: &str) -> bool {
    rel.split('/')
        .any(|c| c.starts_with('.') && c != "." && c != "..")
}

pub fn scan(root: &Path, rules: &FilterRules, cancel: &CancellationToken) -> Result<ScanResult> {
    if !root.is_dir() {
        return Err(EngineError::Other(format!(
            "本地目录不存在或不是目录：{}",
            root.display()
        )));
    }
    let excludes = build_set(&rules.excludes)?;
    let includes = build_set(&rules.includes)?;
    let has_includes = !rules.includes.is_empty();

    let root_owned = root.to_path_buf();
    let walker = WalkDir::new(root)
        .follow_links(rules.follow_symlinks)
        .into_iter()
        // 目录级剪枝：命中的目录整棵跳过，避免白扫
        .filter_entry(move |entry| {
            if entry.depth() == 0 {
                return true;
            }
            let rel = match entry.path().strip_prefix(&root_owned) {
                Ok(p) => p,
                Err(_) => return true,
            };
            let rel = path::relative_slash(rel).unwrap_or_default();
            if rel.is_empty() {
                return true;
            }
            if rules.skip_hidden && is_hidden(&rel) {
                return false;
            }
            !excludes.is_match(&rel)
        });

    let mut out = ScanResult::default();

    for next in walker {
        if cancel.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let entry = match next {
            Ok(e) => e,
            Err(e) => {
                out.errors.push(format!("读取目录项失败: {e}"));
                continue;
            }
        };
        if entry.depth() == 0 {
            continue;
        }
        if !rules.follow_symlinks && entry.file_type().is_symlink() {
            out.skipped += 1;
            continue;
        }
        let rel = match entry.path().strip_prefix(root) {
            Ok(p) => p,
            Err(_) => continue,
        };
        let rel = match path::relative_slash(rel) {
            Ok(r) if !r.is_empty() => r,
            Ok(_) => continue,
            Err(e) => {
                out.errors.push(format!("跳过无法编码的文件名: {e}"));
                continue;
            }
        };
        if let Err(error) = path::portable_relative(&rel) {
            out.errors.push(error.to_string());
            continue;
        }

        if entry.file_type().is_dir() {
            out.dirs.push(rel);
            continue;
        }
        if !entry.file_type().is_file() {
            out.skipped += 1;
            continue;
        }
        if has_includes && !includes.is_match(&rel) {
            out.skipped += 1;
            continue;
        }
        let meta = match entry.metadata() {
            Ok(m) => m,
            Err(e) => {
                out.errors.push(format!("{rel}: 读取元数据失败 {e}"));
                continue;
            }
        };
        let size = meta.len();
        if let Some(limit) = rules.max_file_size {
            if limit > 0 && size > limit {
                out.skipped += 1;
                continue;
            }
        }
        let mtime = meta.modified().ok();
        out.total_bytes += size;
        out.files.push(LocalFile {
            rel,
            abs: entry.path().to_path_buf(),
            size,
            mtime,
            mtime_ns: mysync_index::mtime_to_ns(mtime),
        });
    }

    out.files.sort_by(|a, b| a.rel.cmp(&b.rel));
    out.dirs.sort();
    out.dirs.dedup();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_and_hidden() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("docs")).unwrap();
        std::fs::create_dir_all(dir.path().join(".git")).unwrap();
        std::fs::create_dir_all(dir.path().join("node_modules/x")).unwrap();
        std::fs::write(dir.path().join("docs/a.txt"), b"a").unwrap();
        std::fs::write(dir.path().join("docs/b.tmp"), b"b").unwrap();
        std::fs::write(dir.path().join(".git/config"), b"c").unwrap();
        std::fs::write(dir.path().join("node_modules/x/i.js"), b"i").unwrap();

        let rules = FilterRules {
            excludes: vec!["node_modules".into()],
            includes: vec!["docs/**".into()],
            ..Default::default()
        };
        let res = scan(dir.path(), &rules, &CancellationToken::new()).unwrap();
        let names: Vec<_> = res.files.iter().map(|f| f.rel.as_str()).collect();
        assert_eq!(names, vec!["docs/a.txt", "docs/b.tmp"]);
        assert!(!res.dirs.iter().any(|d| d.contains(".git")));
    }
}
