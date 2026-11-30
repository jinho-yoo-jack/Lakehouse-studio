use axum::{
    body::Body,
    extract::State,
    http::{uri::Authority, HeaderMap, HeaderValue, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

pub async fn protect(
    State(token): State<Option<String>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let is_api = request.uri().path().starts_with("/api/");
    let authority = if is_api {
        match request_authority(&request) {
            Ok(authority) if token.is_some() || authority.as_ref().is_none_or(is_loopback) => {
                authority
            }
            _ => {
                return (StatusCode::FORBIDDEN, Json(json!({"error":"host_rejected","message":"허용되지 않은 요청 호스트입니다."}))).into_response();
            }
        }
    } else {
        None
    };
    if is_api && request.uri().path() != "/api/health" {
        let origin_rejected = match single_header(request.headers(), "origin") {
            Ok(None) => false,
            Ok(Some(origin)) => !authority
                .as_ref()
                .is_some_and(|target| allowed_origin(origin, target)),
            Err(()) => true,
        };
        if origin_rejected {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({"error":"origin_rejected","message":"허용되지 않은 요청 출처입니다."})),
            )
                .into_response();
        }
        if let Some(expected) = token.as_deref() {
            let supplied = request
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "));
            if supplied != Some(expected) {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error":"unauthorized","message":"API 토큰이 필요합니다."})),
                )
                    .into_response();
            }
        }
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    response
        .headers_mut()
        .insert("x-frame-options", HeaderValue::from_static("DENY"));
    response
        .headers_mut()
        .insert("referrer-policy", HeaderValue::from_static("same-origin"));
    response
}

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, ()> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .map(|value| value.to_str().map_err(|_| ()))
        .transpose()?;
    if values.next().is_some() {
        return Err(());
    }
    Ok(value)
}

fn request_authority(request: &Request<Body>) -> Result<Option<Authority>, ()> {
    let host = single_header(request.headers(), "host")?
        .map(|value| parse_authority(value).ok_or(()))
        .transpose()?;
    // HTTP/2 uses URI authority, not necessarily a Host header.
    let authority = request
        .uri()
        .authority()
        .map(|value| parse_authority(value.as_str()).ok_or(()))
        .transpose()?;
    if let (Some(host), Some(authority)) = (&host, &authority) {
        if host != authority {
            return Err(());
        }
    }
    // Preserve headerless, relative-URI requests made directly to the router.
    Ok(authority.or(host))
}

fn parse_authority(value: &str) -> Option<Authority> {
    let authority: Authority = value.parse().ok()?;
    if value.contains('@') {
        return None;
    }
    url::Host::parse(authority.host()).ok()?;
    // Authority alone permits empty or nonnumeric ports; HTTP authorities must not.
    let suffix = value.strip_prefix(authority.host())?;
    if !suffix.is_empty() {
        let port = suffix.strip_prefix(':')?;
        if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        port.parse::<u16>().ok()?;
    }
    Some(authority)
}

fn is_loopback(authority: &Authority) -> bool {
    match url::Host::parse(authority.host()) {
        Ok(url::Host::Domain(host)) => host == "localhost",
        Ok(url::Host::Ipv4(address)) => address.is_loopback(),
        Ok(url::Host::Ipv6(address)) => address.is_loopback(),
        Err(_) => false,
    }
}

fn allowed_origin(origin: &str, target: &Authority) -> bool {
    // An Origin is a scheme plus authority, never a URL with userinfo or a path.
    let Some((scheme, host)) = origin.split_once("://") else {
        return false;
    };
    let default_port = if scheme.eq_ignore_ascii_case("http") {
        80
    } else if scheme.eq_ignore_ascii_case("https") {
        443
    } else {
        return false;
    };
    let Some(origin) = parse_authority(host) else {
        return false;
    };
    if is_loopback(&origin) && is_loopback(target) && origin.port_u16() == Some(5173) {
        return true;
    }
    url::Host::parse(origin.host()).ok() == url::Host::parse(target.host()).ok()
        && origin.port_u16().unwrap_or(default_port) == target.port_u16().unwrap_or(default_port)
}
