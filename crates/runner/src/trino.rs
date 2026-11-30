use crate::secrets::Secrets;
use lakehouse_core::Connection;
use std::{
    io::Read,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

fn next_url(
    origin: &url::Url,
    raw: &str,
    visited: &mut std::collections::HashSet<String>,
) -> Result<url::Url, String> {
    let next = url::Url::parse(raw).map_err(|_| "invalid nextUri")?;
    if next.origin() != origin.origin()
        || !next.username().is_empty()
        || next.password().is_some()
        || next.fragment().is_some()
    {
        return Err(
            "Trino pagination must remain same-origin without userinfo or fragments".into(),
        );
    }
    if !visited.insert(next.to_string()) {
        return Err("Trino pagination cycle detected".into());
    }
    Ok(next)
}

pub(crate) fn count(
    connection: &Connection,
    table: &str,
    secrets: &Secrets,
    cancel: &AtomicBool,
    timeout: Duration,
) -> Result<u64, String> {
    count_inner(connection, table, secrets, cancel, timeout).map_err(|e| secrets.redact(&e))
}

fn count_inner(
    connection: &Connection,
    table: &str,
    secrets: &Secrets,
    cancel: &AtomicBool,
    timeout: Duration,
) -> Result<u64, String> {
    use crate::{
        config::required,
        validation::{http_url, path},
    };
    use reqwest::{
        blocking::Client,
        header::{HeaderMap, HeaderValue},
    };
    let origin = http_url(&connection.endpoint)?;
    let user = required(connection, "user")?;
    let password = secrets.get(connection, "password");
    let loopback = origin.host_str().is_some_and(|h| {
        h == "localhost"
            || h.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if password.is_some() && origin.scheme() != "https" && !loopback {
        return Err("Trino Basic auth requires HTTPS (except explicit loopback fixtures)".into());
    }
    let mut headers = HeaderMap::new();
    for (key, value) in [
        ("x-trino-user", Some(user)),
        (
            "x-trino-catalog",
            connection.config.get("catalog").map(String::as_str),
        ),
        (
            "x-trino-schema",
            connection.config.get("schema").map(String::as_str),
        ),
    ] {
        if let Some(value) = value {
            headers.insert(
                key,
                HeaderValue::from_str(value).map_err(|_| "invalid Trino header")?,
            );
        }
    }
    // No proxy environment/credential discovery, redirects, or submission retries.
    let client = Client::builder()
        .no_proxy()
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5).min(timeout))
        .timeout(timeout)
        .default_headers(headers)
        .build()
        .map_err(|e| e.to_string())?;
    let mut url = origin.clone();
    url.set_path(&format!(
        "{}/v1/statement",
        origin.path().trim_end_matches('/')
    ));
    let sql = format!("SELECT COUNT(*) FROM {}", path(table, 3, 3, '"')?);
    let deadline = Instant::now() + timeout;
    let mut row_count = None;
    let mut visited = std::collections::HashSet::from([url.to_string()]);
    for page_index in 0..128 {
        if cancel.load(Ordering::Acquire) {
            return Err("cancelled".into());
        }
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or("Trino count check timed out")?;
        let mut request = if page_index == 0 {
            client.post(url.clone()).body(sql.clone())
        } else {
            client.get(url.clone())
        };
        if let Some(password) = password {
            request = request.basic_auth(user, Some(password));
        }
        let response = request
            .timeout(remaining)
            .send()
            .map_err(|e| format!("Trino request failed: {e}"))?;
        if !response.status().is_success() {
            return Err(format!(
                "Trino returned HTTP {} (response body omitted)",
                response.status()
            ));
        }
        let mut data = Vec::new();
        response
            .take(1_048_577)
            .read_to_end(&mut data)
            .map_err(|_| "Trino response read failed")?;
        if data.len() > 1_048_576 {
            return Err("Trino page exceeds 1 MiB".into());
        }
        let page: serde_json::Value =
            serde_json::from_slice(&data).map_err(|_| "Trino returned invalid JSON")?;
        if let Some(error) = page.get("error").filter(|v| !v.is_null()) {
            return Err(format!("Trino query failed: {error}"));
        }
        if let Some(rows) = page.get("data") {
            let rows = rows.as_array().ok_or("Trino data must be an array")?;
            for row in rows {
                let row = row.as_array().ok_or("Trino count row must be an array")?;
                if row.len() != 1 || row_count.is_some() {
                    return Err("Trino COUNT(*) must return exactly one scalar row".into());
                }
                row_count = Some(
                    row[0]
                        .as_u64()
                        .or_else(|| row[0].as_str().and_then(|s| s.parse().ok()))
                        .ok_or("Trino count is not an unsigned integer")?,
                );
            }
        }
        match page.get("nextUri") {
            None | Some(serde_json::Value::Null) => {
                return row_count.ok_or_else(|| "Trino finished without a count row".into())
            }
            Some(next) => {
                url = next_url(
                    &origin,
                    next.as_str().ok_or("invalid nextUri")?,
                    &mut visited,
                )?;
            }
        }
    }
    Err("Trino pagination exceeded 128 pages".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::tests::conn;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        thread,
    };

    #[test]
    fn pagination_rejects_origin_changes_userinfo_fragments_and_cycles() {
        let origin = url::Url::parse("https://localhost:8443").unwrap();
        let mut seen = std::collections::HashSet::new();
        for bad in [
            "http://localhost:8443/v1/q",
            "https://localhost:8444/v1/q",
            "https://evil.invalid/v1/q",
            "https://user:password@localhost:8443/v1/q",
            "https://localhost:8443/v1/q#frag",
        ] {
            assert!(
                next_url(&origin, bad, &mut seen).is_err(),
                "accepted unsafe pagination target: {bad}"
            );
        }
        let good = "https://localhost:8443/v1/statement/q?token=opaque";
        assert!(next_url(&origin, good, &mut seen).is_ok());
        assert!(next_url(&origin, good, &mut seen)
            .unwrap_err()
            .contains("cycle"));
    }

    #[test]
    fn local_synthetic_query_error_redacts_resolved_secret() {
        let (url, fixture) = fixture(vec![
            r#"{"error":{"message":"synthetic-password rejected"}}"#.into(),
        ]);
        let mut c = conn("trino", "trino", &url, &[("user", "fixture")]);
        c.secret_refs
            .insert("password".into(), "LH_SECRET_SYNTHETIC_TEST".into());
        let secrets =
            Secrets::resolve(&[c.clone()], |_| Some("synthetic-password".into())).unwrap();
        let err = count(
            &c,
            "lake.default.t",
            &secrets,
            &AtomicBool::new(false),
            Duration::from_secs(3),
        )
        .unwrap_err();
        assert!(err.contains("[REDACTED]"));
        assert!(!err.contains("synthetic-password"));
        fixture.join().unwrap();
    }

    #[test]
    fn local_synthetic_request_has_a_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let c = conn(
            "trino",
            "trino",
            &format!("http://{}", listener.local_addr().unwrap()),
            &[("user", "fixture")],
        );
        let server = thread::spawn(move || {
            let (_stream, _) = listener.accept().unwrap();
            thread::sleep(Duration::from_millis(200));
        });
        let start = Instant::now();
        assert!(count(
            &c,
            "lake.default.t",
            &Secrets::default(),
            &AtomicBool::new(false),
            Duration::from_millis(40)
        )
        .is_err());
        assert!(start.elapsed() < Duration::from_secs(2));
        server.join().unwrap();
    }

    #[test]
    fn local_synthetic_cross_origin_target_never_receives_a_request() {
        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        target.set_nonblocking(true).unwrap();
        let (url, fixture) = fixture(vec![format!(
            r#"{{"nextUri":"http://{}/v1/statement/stolen"}}"#,
            target.local_addr().unwrap()
        )]);
        let c = conn("trino", "trino", &url, &[("user", "fixture")]);
        let err = count(
            &c,
            "lake.default.t",
            &Secrets::default(),
            &AtomicBool::new(false),
            Duration::from_secs(3),
        )
        .unwrap_err();
        assert!(err.contains("same-origin"));
        assert_eq!(
            target.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert_eq!(fixture.join().unwrap().len(), 1);
    }

    #[test]
    fn local_synthetic_redirect_is_not_followed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        target.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let target_addr = target.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0; 4096];
            assert!(stream.read(&mut buf).unwrap() > 0);
            write!(stream, "HTTP/1.1 302 Found\r\nLocation: http://{target_addr}/stolen\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
        });
        let c = conn("trino", "trino", &url, &[("user", "fixture")]);
        assert!(count(
            &c,
            "lake.default.t",
            &Secrets::default(),
            &AtomicBool::new(false),
            Duration::from_secs(3)
        )
        .unwrap_err()
        .contains("302"));
        server.join().unwrap();
        assert_eq!(
            target.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[test]
    fn local_synthetic_page_limit_and_final_errors_are_not_success() {
        let pages = (0..128)
            .map(|i| format!(r#"{{"nextUri":"$ORIGIN/v1/statement/q/{i}"}}"#))
            .collect();
        let (url, fixture) = fixture(pages);
        let c = conn("trino", "trino", &url, &[("user", "fixture")]);
        assert!(count(
            &c,
            "lake.default.t",
            &Secrets::default(),
            &AtomicBool::new(false),
            Duration::from_secs(3)
        )
        .unwrap_err()
        .contains("128 pages"));
        assert_eq!(fixture.join().unwrap().len(), 128);
        let (url, fixture) = self::fixture(vec![
            r#"{"data":[[42]],"nextUri":"$ORIGIN/v1/statement/q/1"}"#.into(),
            r#"{"error":{"message":"synthetic final failure"}}"#.into(),
        ]);
        let c = conn("trino", "trino", &url, &[("user", "fixture")]);
        assert!(count(
            &c,
            "lake.default.t",
            &Secrets::default(),
            &AtomicBool::new(false),
            Duration::from_secs(3)
        )
        .unwrap_err()
        .contains("synthetic final failure"));
        fixture.join().unwrap();
    }

    // Local synthetic HTTP protocol fixture, NOT a Trino integration test.
    fn fixture(responses: Vec<String>) -> (String, thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            let mut requests = vec![];
            for response in responses {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut bytes = vec![];
                loop {
                    let mut buf = [0; 2048];
                    let n = stream.read(&mut buf).unwrap();
                    if n == 0 {
                        break;
                    }
                    bytes.extend_from_slice(&buf[..n]);
                    let req = String::from_utf8_lossy(&bytes);
                    if let Some((headers, body)) = req.split_once("\r\n\r\n") {
                        let len: usize = headers
                            .lines()
                            .find_map(|l| {
                                l.to_lowercase()
                                    .strip_prefix("content-length: ")
                                    .and_then(|s| s.parse().ok())
                            })
                            .unwrap_or(0);
                        if body.len() >= len {
                            break;
                        }
                    }
                }
                requests.push(String::from_utf8(bytes).unwrap());
                let response = response.replace("$ORIGIN", &format!("http://{addr}"));
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", response.len(), response).unwrap();
            }
            requests
        });
        (format!("http://{addr}"), handle)
    }

    #[test]
    fn local_synthetic_paginated_count_posts_once_and_drains_final_page() {
        let (url, fixture) = fixture(vec![
            r#"{"id":"q","nextUri":"$ORIGIN/v1/statement/q/1"}"#.into(),
            r#"{"id":"q","data":[[42]],"nextUri":"$ORIGIN/v1/statement/q/2"}"#.into(),
            r#"{"id":"q","stats":{"state":"FINISHED"}}"#.into(),
        ]);
        let c = conn(
            "trino",
            "trino",
            &url,
            &[
                ("user", "fixture"),
                ("catalog", "lake"),
                ("schema", "default"),
            ],
        );
        let result = count(
            &c,
            "lake.default.table1",
            &Secrets::default(),
            &AtomicBool::new(false),
            Duration::from_secs(3),
        );
        assert_eq!(result.unwrap(), 42);
        let requests = fixture.join().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests[0].starts_with("POST /v1/statement"));
        assert!(requests[0].contains("SELECT COUNT(*) FROM \"lake\".\"default\".\"table1\""));
        assert!(requests[1].starts_with("GET "));
        assert!(requests[2].starts_with("GET "));
    }
}
