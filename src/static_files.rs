use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;

use axum::body::Body;
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use percent_encoding::percent_decode_str;
use tokio::io::AsyncReadExt;

/// Resolve a public path inside a static root without allowing traversal.
pub fn safe_join(root: &Path, request_path: &str) -> Result<PathBuf, StatusCode> {
    let decoded = percent_decode_str(request_path)
        .decode_utf8()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let mut resolved = root.to_path_buf();
    for segment in decoded.split('/') {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." || segment.contains('\\') || segment.contains('\0') {
            return Err(StatusCode::BAD_REQUEST);
        }
        let component = Path::new(segment);
        if component.components().count() != 1
            || !matches!(component.components().next(), Some(Component::Normal(_)))
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        resolved.push(segment);
    }
    Ok(resolved)
}

pub async fn serve_static(
    root: &Path,
    request_path: &str,
    spa: bool,
    base_path: Option<&str>,
) -> Response {
    serve_static_request(
        root,
        request_path,
        spa,
        base_path,
        &Method::GET,
        &HeaderMap::new(),
    )
    .await
}

pub async fn serve_static_request(
    root: &Path,
    request_path: &str,
    spa: bool,
    base_path: Option<&str>,
    method: &Method,
    request_headers: &HeaderMap,
) -> Response {
    let root = match root.canonicalize() {
        Ok(root) => root,
        Err(_) => return not_found(),
    };

    let requested = match safe_join(&root, request_path) {
        Ok(path) => path,
        Err(status) => return status.into_response(),
    };

    let mut candidate = requested;
    if candidate.is_dir() {
        candidate = candidate.join("index.html");
    }

    if candidate.is_file() {
        if let Ok(canonical) = candidate.canonicalize() {
            if canonical.starts_with(&root) {
                return file_response(&canonical, base_path, method, request_headers).await;
            }
        }
        return StatusCode::NOT_FOUND.into_response();
    }

    if spa {
        let last_segment = request_path.rsplit('/').next().unwrap_or_default();
        // F-42: Only treat missing paths as static-asset 404s when their extension
        // maps to a known MIME type (allowing SPA routes like /users/jane.doe).
        let is_known_asset = last_segment
            .rsplit_once('.')
            .is_some_and(|(_, ext)| !ext.is_empty() && mime_guess::from_ext(ext).first().is_some());
        if !is_known_asset {
            let index = root.join("index.html");
            if index.is_file() {
                return file_response(&index, base_path, method, request_headers).await;
            }
        }
    }

    not_found()
}

fn etag_for(metadata: &std::fs::Metadata) -> String {
    let len = metadata.len();
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| (d.as_secs(), d.subsec_nanos()))
        .unwrap_or((0, 0));
    format!("W/\"{len:x}-{:x}-{:x}\"", mtime.0, mtime.1)
}

async fn file_response(
    path: &Path,
    base_path: Option<&str>,
    method: &Method,
    request_headers: &HeaderMap,
) -> Response {
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    let is_html = mime == mime_guess::mime::TEXT_HTML;
    let is_head = *method == Method::HEAD;

    let cache = if is_html {
        "no-store"
    } else if path.to_string_lossy().contains("/assets/") {
        "public, max-age=31536000, immutable"
    } else if mime == mime_guess::mime::TEXT_CSS {
        "no-store"
    } else {
        "public, max-age=3600"
    };

    let metadata = match tokio::fs::metadata(path).await {
        Ok(m) => m,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let etag = etag_for(&metadata);

    if !is_html {
        if let Some(if_none_match) = request_headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
        {
            if if_none_match
                .split(',')
                .any(|tag| tag.trim() == etag || tag.trim() == "*")
            {
                return (
                    StatusCode::NOT_MODIFIED,
                    [
                        (header::ETAG, etag),
                        (header::CACHE_CONTROL, cache.to_string()),
                    ],
                )
                    .into_response();
            }
        }
    }

    if is_html {
        let body = match tokio::fs::read_to_string(path).await {
            Ok(html) => match base_path {
                Some(base) => inject_base(&html, base).into_bytes(),
                None => html.into_bytes(),
            },
            Err(_) => return StatusCode::NOT_FOUND.into_response(),
        };
        let len = body.len().to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, mime.to_string()),
                (header::CACHE_CONTROL, cache.to_string()),
                (header::CONTENT_LENGTH, len),
            ],
            if is_head {
                Body::empty()
            } else {
                Body::from(body)
            },
        )
            .into_response();
    }

    let len = metadata.len().to_string();
    if is_head {
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, mime.to_string()),
                (header::CACHE_CONTROL, cache.to_string()),
                (header::ETAG, etag),
                (header::CONTENT_LENGTH, len),
            ],
            Body::empty(),
        )
            .into_response();
    }

    // F-38: Stream non-HTML files in 64 KiB chunks instead of reading whole files into RAM.
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let stream = futures_util::stream::try_unfold(file, |mut file| async move {
        let mut buf = vec![0u8; 64 * 1024];
        let read = file.read(&mut buf).await?;
        if read == 0 {
            Ok::<Option<(Bytes, tokio::fs::File)>, std::io::Error>(None)
        } else {
            buf.truncate(read);
            Ok(Some((Bytes::from(buf), file)))
        }
    });
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, mime.to_string()),
            (header::CACHE_CONTROL, cache.to_string()),
            (header::ETAG, etag),
            (header::CONTENT_LENGTH, len),
        ],
        Body::from_stream(stream),
    )
        .into_response()
}

/// Insert the launcher mount point before Vite's relative asset tags resolve.
fn inject_base(html: &str, base: &str) -> String {
    if html.contains("name=\"neosco-base\"") {
        return html.to_string();
    }
    let tags = format!("<base href=\"{base}\"><meta name=\"neosco-base\" content=\"{base}\">");
    if let Some(index) = html.find("<head>") {
        let at = index + "<head>".len();
        format!("{}{}{}", &html[..at], tags, &html[at..])
    } else {
        format!("{tags}{html}")
    }
}

fn not_found() -> Response {
    (StatusCode::NOT_FOUND, "not found").into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_traversal() {
        let root = Path::new("/tmp/root");
        assert!(safe_join(root, "/../etc/passwd").is_err());
        assert!(safe_join(root, "/%2e%2e/etc/passwd").is_err());
        assert!(safe_join(root, "/a/../../b").is_err());
        assert!(safe_join(root, "/a/..\\b").is_err());
        assert_eq!(
            safe_join(root, "/assets/app.js").unwrap(),
            PathBuf::from("/tmp/root/assets/app.js")
        );
    }

    #[test]
    fn injects_base_once() {
        let html = "<!doctype html><head><script src=\"./assets/app.js\"></script></head>";
        let injected = inject_base(html, "/site-prod/console/");
        assert!(injected.contains("<base href=\"/site-prod/console/\">"));
        assert!(injected.contains("name=\"neosco-base\""));
        assert!(!inject_base(&injected, "/other/").contains("/other/"));
    }

    #[tokio::test]
    async fn spa_fallback_allows_dotted_routes_and_supports_etag_and_head() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("index.html"),
            "<html><head></head>app</html>",
        )
        .unwrap();
        std::fs::write(dir.path().join("app.js"), "console.log(1);").unwrap();

        // F-42: dotted SPA route falls back to index.html, while missing .js returns 404.
        let spa_route = serve_static(dir.path(), "/users/jane.doe", true, None).await;
        assert_eq!(spa_route.status(), StatusCode::OK);
        let missing_js = serve_static(dir.path(), "/assets/missing.js", true, None).await;
        assert_eq!(missing_js.status(), StatusCode::NOT_FOUND);

        // F-38: ETag + If-None-Match returns 304; HEAD returns 200 with Content-Length.
        let js_resp = serve_static_request(
            dir.path(),
            "/app.js",
            true,
            None,
            &Method::GET,
            &HeaderMap::new(),
        )
        .await;
        assert_eq!(js_resp.status(), StatusCode::OK);
        let etag = js_resp
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let mut cond_headers = HeaderMap::new();
        cond_headers.insert(header::IF_NONE_MATCH, etag.parse().unwrap());
        let not_mod = serve_static_request(
            dir.path(),
            "/app.js",
            true,
            None,
            &Method::GET,
            &cond_headers,
        )
        .await;
        assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED);

        let head_resp = serve_static_request(
            dir.path(),
            "/app.js",
            true,
            None,
            &Method::HEAD,
            &HeaderMap::new(),
        )
        .await;
        assert_eq!(head_resp.status(), StatusCode::OK);
        assert_eq!(
            head_resp.headers().get(header::CONTENT_LENGTH).unwrap(),
            "15"
        );
    }
}
