use axum::body::Body;
use axum::http::{header, HeaderName, HeaderValue, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use tracing::warn;

const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

pub struct ProxyContext<'a> {
    pub client: &'a reqwest::Client,
    pub port: u16,
    pub public_prefix: &'a str,
    pub upstream_path: &'a str,
    pub proxy_key: &'a str,
    pub public_scheme: &'a str,
    pub client_ip: &'a str,
}

pub async fn proxy_request(ctx: ProxyContext<'_>, request: Request<Body>) -> Response {
    let (parts, body) = request.into_parts();
    let method = parts.method.clone();
    let query = parts
        .uri
        .query()
        .map(|value| format!("?{value}"))
        .unwrap_or_default();
    let public_host = parts
        .headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);

    let mut headers = reqwest::header::HeaderMap::new();
    for (name, value) in parts.headers.iter() {
        if should_strip(name) {
            continue;
        }
        if let (Ok(header_name), Ok(header_value)) = (
            reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes()),
            reqwest::header::HeaderValue::from_bytes(value.as_bytes()),
        ) {
            headers.append(header_name, header_value);
        }
    }

    let forwarded_prefix = if ctx.public_prefix.is_empty() {
        "/".to_string()
    } else {
        ctx.public_prefix.to_string()
    };
    insert(&mut headers, "x-neosco-client-ip", ctx.client_ip);
    insert(&mut headers, "x-forwarded-proto", ctx.public_scheme);
    insert(&mut headers, "x-forwarded-prefix", &forwarded_prefix);
    insert(&mut headers, "x-neosco-proxy-key", ctx.proxy_key);
    if let Some(host) = public_host {
        insert(&mut headers, "x-forwarded-host", &host);
    }

    let url = format!(
        "http://127.0.0.1:{}{}{}",
        ctx.port, ctx.upstream_path, query
    );
    let body = reqwest::Body::wrap_stream(body.into_data_stream());
    let upstream_method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(method) => method,
        Err(_) => return (StatusCode::BAD_REQUEST, "invalid method").into_response(),
    };

    let response = match ctx
        .client
        .request(upstream_method, &url)
        .headers(headers)
        .body(body)
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => {
            warn!(%error, %url, "upstream request failed");
            return (StatusCode::BAD_GATEWAY, "upstream unavailable").into_response();
        }
    };

    let status = response.status();
    let upstream_headers = response.headers().clone();
    let internal_origin = format!("http://127.0.0.1:{}", ctx.port);
    let mut builder = Response::builder().status(status);
    for (name, value) in upstream_headers.iter() {
        if should_strip(name) {
            continue;
        }
        if name == reqwest::header::LOCATION {
            if let Ok(location) = value.to_str() {
                if let Some(rest) = location.strip_prefix(&internal_origin) {
                    let rewritten = if rest.is_empty() {
                        ctx.public_prefix.to_string()
                    } else if rest.starts_with('/') {
                        format!("{}{}", ctx.public_prefix.trim_end_matches('/'), rest)
                    } else {
                        location.to_string()
                    };
                    if let Ok(header_value) = HeaderValue::from_str(&rewritten) {
                        builder = builder.header(header::LOCATION, header_value);
                        continue;
                    }
                }
            }
        }
        if let Ok(header_name) = HeaderName::from_bytes(name.as_str().as_bytes()) {
            if let Ok(header_value) = HeaderValue::from_bytes(value.as_bytes()) {
                builder = builder.header(header_name, header_value);
            }
        }
    }

    let stream = response.bytes_stream();
    match builder.body(Body::from_stream(stream)) {
        Ok(response) => response,
        Err(error) => {
            warn!(%error, "failed to build upstream response");
            (StatusCode::BAD_GATEWAY, "invalid upstream response").into_response()
        }
    }
}

fn should_strip(name: &HeaderName) -> bool {
    let lower = name.as_str().to_ascii_lowercase();
    HOP_BY_HOP.contains(&lower.as_str())
        || lower == "host"
        || lower == "forwarded"
        || lower == "x-real-ip"
        || lower.starts_with("x-forwarded-")
        || lower.starts_with("x-neosco-")
}

fn insert(headers: &mut reqwest::header::HeaderMap, name: &'static str, value: &str) {
    if let Ok(value) = reqwest::header::HeaderValue::from_str(value) {
        headers.insert(reqwest::header::HeaderName::from_static(name), value);
    }
}
