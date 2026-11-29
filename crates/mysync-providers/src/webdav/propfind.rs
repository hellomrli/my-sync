use crate::common::parse_http_date;
use mysync_core::{path, EntryKind, PResult, ProviderError, RemoteEntry};
use reqwest::StatusCode;
use roxmltree::{Document, Node, ParsingOptions};
use std::collections::HashSet;
use url::Url;

const DAV: &str = "DAV:";

pub(super) fn invalid(message: impl std::fmt::Display) -> ProviderError {
    ProviderError::remote(
        "bad_multistatus",
        format!("WebDAV 目录响应不完整：{message}"),
    )
}

fn decode_path(encoded: &str) -> PResult<String> {
    if !encoded.starts_with('/') || encoded.starts_with("//") || encoded.contains(['?', '#', '\\'])
    {
        return Err(invalid("href 不是绝对资源路径"));
    }
    let bytes = encoded.as_bytes();
    for (index, byte) in bytes.iter().enumerate() {
        if *byte == b'%'
            && !bytes.get(index + 1..index + 3).is_some_and(|digits| {
                digits.iter().all(u8::is_ascii_hexdigit) && !digits.eq_ignore_ascii_case(b"2f")
            })
        {
            return Err(invalid("href 含有无效转义或编码的路径分隔符"));
        }
    }
    let decoded = percent_encoding::percent_decode_str(encoded)
        .decode_utf8()
        .map_err(|_| invalid("href 不是 UTF-8"))?;
    let path = decoded.strip_suffix('/').unwrap_or(&decoded);
    if path.is_empty() {
        return Ok("/".into());
    }
    let normalized = path::normalize_remote(path).map_err(invalid)?;
    if path != normalized {
        return Err(invalid("href 无法无损映射到逻辑路径"));
    }
    Ok(normalized)
}

fn href_path(base: &Url, mount: &str, href: &str) -> PResult<String> {
    let absolute;
    let encoded = if href.starts_with('/') {
        href
    } else {
        absolute = Url::parse(href).map_err(invalid)?;
        if absolute.origin() != base.origin()
            || absolute.query().is_some()
            || absolute.fragment().is_some()
        {
            return Err(invalid("href 不属于当前 WebDAV 服务或不是资源路径"));
        }
        absolute.path()
    };
    let path = decode_path(encoded)?;
    if path == mount {
        return Ok("/".into());
    }
    path.strip_prefix(mount.trim_end_matches('/'))
        .filter(|suffix| suffix.starts_with('/'))
        .map(str::to_owned)
        .ok_or_else(|| invalid("href 不在配置的 WebDAV 目录内"))
}

fn children<'a, 'input>(
    node: Node<'a, 'input>,
    name: &'static str,
) -> impl Iterator<Item = Node<'a, 'input>> {
    node.children()
        .filter(move |child| child.has_tag_name((DAV, name)))
}

fn required<'a, 'input>(node: Node<'a, 'input>, name: &'static str) -> PResult<Node<'a, 'input>> {
    let mut matches = children(node, name);
    let child = matches
        .next()
        .ok_or_else(|| invalid(format!("缺少 {name}")))?;
    if matches.next().is_some() {
        return Err(invalid(format!("重复的 {name}")));
    }
    Ok(child)
}

fn text<'a>(node: Node<'a, '_>) -> PResult<&'a str> {
    let mut content = node
        .children()
        .filter(|child| !child.is_comment() && !child.is_pi());
    match (content.next(), content.next()) {
        (Some(child), None) if child.is_text() => Ok(child.text().unwrap_or_default().trim()),
        _ => Err(invalid(format!("无效的 {} 文本", node.tag_name().name()))),
    }
}

fn status(node: Node<'_, '_>) -> PResult<StatusCode> {
    let mut fields = text(required(node, "status")?)?.split_ascii_whitespace();
    if !fields
        .next()
        .is_some_and(|version| version.starts_with("HTTP/"))
    {
        return Err(invalid("无效的 HTTP 状态行"));
    }
    StatusCode::from_bytes(fields.next().unwrap_or_default().as_bytes()).map_err(invalid)
}

fn entry(response: Node<'_, '_>, base: &Url, mount: &str) -> PResult<RemoteEntry> {
    let path = href_path(base, mount, text(required(response, "href")?)?)?;
    if children(response, "status").next().is_some() {
        let status = status(response)?;
        if !status.is_success() {
            return Err(invalid(format!("{path}: HTTP {status}")));
        }
    }
    let mut kind = None;
    let mut length = None;
    let mut modified = None;
    for propstat in children(response, "propstat") {
        if !status(propstat)?.is_success() {
            continue;
        }
        for property in required(propstat, "prop")?
            .children()
            .filter(Node::is_element)
        {
            if property.has_tag_name((DAV, "resourcetype")) {
                if kind.is_some() {
                    return Err(invalid(format!("{path}: 重复的 resourcetype")));
                }
                kind = Some(if children(property, "collection").next().is_some() {
                    EntryKind::Dir
                } else {
                    EntryKind::File
                });
            } else if property.has_tag_name((DAV, "getcontentlength")) {
                if length.replace(property).is_some() {
                    return Err(invalid(format!("{path}: 重复的 getcontentlength")));
                }
            } else if property.has_tag_name((DAV, "getlastmodified")) {
                modified = property
                    .text()
                    .and_then(|value| parse_http_date(value.trim()));
            }
        }
    }
    let kind = kind.ok_or_else(|| invalid(format!("{path}: 缺少成功的 resourcetype")))?;
    let size = match kind {
        EntryKind::Dir => 0,
        EntryKind::File => {
            let length =
                length.ok_or_else(|| invalid(format!("{path}: 文件缺少 getcontentlength")))?;
            text(length)?.parse::<u64>().map_err(invalid)?
        }
    };
    Ok(RemoteEntry {
        path,
        kind,
        size,
        modified,
        id: None,
    })
}

pub(super) fn parse(
    base: &Url,
    want: &str,
    depth: u8,
    xml: &str,
) -> PResult<(RemoteEntry, Vec<RemoteEntry>)> {
    let document = Document::parse_with_options(
        xml,
        ParsingOptions {
            nodes_limit: 2_000_000,
            ..Default::default()
        },
    )
    .map_err(invalid)?;
    let root = document.root_element();
    if !root.has_tag_name((DAV, "multistatus")) {
        return Err(invalid("缺少 DAV:multistatus"));
    }
    let mount = decode_path(base.path())?;
    let mut target = None;
    let mut entries = Vec::new();
    let mut seen = HashSet::new();
    for response in children(root, "response") {
        let item = entry(response, base, &mount)?;
        if !seen.insert(item.path.clone()) {
            return Err(invalid(format!("重复路径：{}", item.path)));
        }
        if item.path == want {
            if depth == 1 && !item.is_dir() {
                return Err(invalid(format!("{want} 不是目录")));
            }
            target = Some(item);
        } else if depth == 1 && path::parent_remote(&item.path) == want {
            entries.push(item);
        } else {
            return Err(invalid(format!(
                "{want} 返回了请求范围外的路径：{}",
                item.path
            )));
        }
    }
    Ok((
        target.ok_or_else(|| invalid(format!("缺少请求资源：{want}")))?,
        entries,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const DIRECTORY: &str = "<resourcetype><collection/></resourcetype>";
    const FILE: &str = "<resourcetype/><getcontentlength>0</getcontentlength>";

    fn base() -> Url {
        Url::parse("https://dav.example.com/web%20dav/").unwrap()
    }

    fn response(href: &str, properties: &str) -> String {
        format!("<response><href>{href}</href><propstat><prop>{properties}</prop><status>HTTP/1.1 200 OK</status></propstat></response>")
    }

    fn document(responses: &str) -> String {
        format!(r#"<multistatus xmlns="DAV:">{responses}</multistatus>"#)
    }

    #[test]
    fn decodes_absolute_hrefs_once_and_uses_only_successful_properties() {
        let file = response(
            "https://dav.example.com/web%20dav/docs/%E4%B8%AD%23%252F%20&amp;%20notes",
            "<resourcetype/><getcontentlength>12</getcontentlength><getlastmodified>Wed, 21 Oct 2015 07:28:00 GMT</getlastmodified>",
        ).replace("</response>", "<propstat><prop><getetag/></prop><status>HTTP/1.1 404 Not Found</status></propstat></response>");
        let xml = document(&(file + &response("/web%20dav/docs/", DIRECTORY)));
        let (dir, entries) = parse(&base(), "/docs", 1, &xml).unwrap();
        assert!(dir.is_dir());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "/docs/中#%2F & notes");
        assert_eq!(entries[0].size, 12);
        assert!(entries[0].modified.is_some());
    }

    #[test]
    fn distinguishes_empty_directories_and_empty_files_from_missing_responses() {
        let empty = document(&response("/web%20dav/", DIRECTORY));
        let (root, entries) = parse(&base(), "/", 1, &empty).unwrap();
        assert_eq!(root.path, "/");
        assert!(root.is_dir() && entries.is_empty());
        let file = document(&response("/web%20dav/zero", FILE));
        let (entry, _) = parse(&base(), "/zero", 0, &file).unwrap();
        assert!(!entry.is_dir());
        assert_eq!(entry.size, 0);
        assert!(parse(&base(), "/zero", 1, &file).is_err());
        assert!(parse(&base(), "/missing", 0, &file).is_err());
        assert!(parse(&base(), "/", 1, &file).is_err());
    }

    #[test]
    fn rejects_incomplete_or_failed_multistatus_even_after_valid_entries() {
        let parent = response("/web%20dav/docs/", DIRECTORY);
        let file = response("/web%20dav/docs/file", FILE);
        let other = response("/web%20dav/docs/other", FILE);
        let valid = document(&format!("{parent}{file}"));
        assert!(parse(&base(), "/docs", 0, &valid).is_err());
        for xml in [
            "<html/>",
            "<multistatus/>",
            &document(""),
            valid.trim_end_matches("</multistatus>"),
        ] {
            assert!(parse(&base(), "/docs", 1, xml).is_err(), "{xml}");
        }
        for bad in [
            "<response/>".into(),
            "<response><href>/web%20dav/docs/dir</href><status>HTTP/1.1 403 Forbidden</status></response>".into(),
            other.replace("200 OK", "404 Not Found"),
            other.replace("HTTP/1.1 200 OK", "invalid"),
            other.replace("<resourcetype/>", ""),
            other.replace(">0<", ">unknown<"),
            file.replace("/docs/file", "/docs/deeper/file"),
            file.replace("/docs/file", "/elsewhere"),
            file.clone(),
        ] {
            let xml = document(&format!("{parent}{file}{bad}"));
            assert!(parse(&base(), "/docs", 1, &xml).is_err(), "{bad}");
        }
    }

    #[test]
    fn refuses_ambiguous_hrefs_instead_of_dropping_a_child() {
        for href in [
            "https://elsewhere.example/web%20dav/docs/file",
            "/web%20dav-other/docs/file",
            "/web%20dav/docs/file%2Fname",
            "/web%20dav/docs/%FF",
            "/web%20dav/docs/file%20",
            "/web%20dav/docs/file%",
            "docs/file",
        ] {
            let xml = document(&(response("/web%20dav/docs", DIRECTORY) + &response(href, FILE)));
            assert!(parse(&base(), "/docs", 1, &xml).is_err(), "{href}");
        }
    }
}
