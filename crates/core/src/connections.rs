use crate::{validation::issue, Connection, ValidationIssue};

pub(crate) fn resolve<'a>(
    connections: &'a [Connection],
    id: &str,
    kinds: &[&str],
    node: Option<&str>,
) -> Result<&'a Connection, ValidationIssue> {
    let connection = connections.iter().find(|c| c.id == id).ok_or_else(|| {
        issue(
            node,
            "missing_connection",
            "A referenced connection does not exist.",
        )
    })?;
    if !kinds.contains(&connection.kind.as_str()) {
        return Err(issue(
            node,
            "wrong_connection_kind",
            "Referenced connection has an incompatible kind.",
        ));
    }
    if !safe(connection) {
        return Err(issue(node, "invalid_connection", "Connection endpoint/configuration or secret reference is invalid; use LH_SECRET_ environment names, never embedded credentials."));
    }
    Ok(connection)
}

/// Accept only a plain JDBC host, optional TCP port, and database name.
/// Generic URI parsers also accept driver-specific address/property syntax.
pub fn valid_jdbc_endpoint(kind: &str, endpoint: &str) -> bool {
    let prefix = match kind {
        "postgres" => "jdbc:postgresql://",
        "mysql" => "jdbc:mysql://",
        _ => return false,
    };
    let Some(rest) = endpoint.strip_prefix(prefix) else {
        return false;
    };
    let Some((authority, database)) = rest.split_once('/') else {
        return false;
    };
    if endpoint.len() > 4096
        || database.is_empty()
        || !database
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return false;
    }
    let valid_port = |port: &str| {
        !port.is_empty()
            && port.bytes().all(|b| b.is_ascii_digit())
            && port.parse::<u16>().is_ok_and(|port| port > 0)
    };
    if let Some(ipv6) = authority.strip_prefix('[') {
        let Some((address, suffix)) = ipv6.split_once(']') else {
            return false;
        };
        return address.parse::<std::net::Ipv6Addr>().is_ok()
            && (suffix.is_empty() || suffix.strip_prefix(':').is_some_and(valid_port));
    }
    let host = if let Some((host, port)) = authority.split_once(':') {
        if !valid_port(port) {
            return false;
        }
        host
    } else {
        authority
    };
    let host = host.strip_suffix('.').unwrap_or(host);
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label.as_bytes()[0].is_ascii_alphanumeric()
                && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

fn safe(connection: &Connection) -> bool {
    if matches!(connection.kind.as_str(), "postgres" | "mysql")
        && !valid_jdbc_endpoint(&connection.kind, &connection.endpoint)
    {
        return false;
    }
    let prefix = match connection.kind.as_str() {
        "spark" => "sc://",
        "postgres" => "jdbc:postgresql://",
        "mysql" => "jdbc:mysql://",
        _ => {
            if connection.endpoint.starts_with("https://") {
                "https://"
            } else {
                "http://"
            }
        }
    };
    let Some(rest) = connection.endpoint.strip_prefix(prefix) else {
        return false;
    };
    let authority = rest.split(['/', '?', '#', ';']).next().unwrap_or_default();
    if authority.is_empty()
        || authority.contains(['@', '%', '\\'])
        || connection.endpoint.len() > 4096
        || connection
            .endpoint
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
    {
        return false;
    }
    // URI query/semicolon credentials are credentials too, not harmless options.
    if rest.split(['?', '&', ';', '#']).skip(1).any(|part| {
        let key = part.split('=').next().unwrap_or_default();
        key.contains('%')
            || sensitive_key(key)
            || matches!(
                key.to_ascii_lowercase().as_str(),
                "user" | "username" | "auth"
            )
    }) {
        return false;
    }
    if connection.config.iter().any(|(key, value)| {
        value.len() > 4096 || value.chars().any(char::is_control) || sensitive_key(key)
    }) {
        return false;
    }
    if connection.kind == "spark"
        && connection
            .config
            .keys()
            .chain(connection.secret_refs.keys())
            .any(|key| !key.starts_with("spark."))
    {
        return false;
    }
    connection.secret_refs.iter().all(|(key, reference)| {
        !key.is_empty()
            && reference.len() <= 256
            && reference.strip_prefix("LH_SECRET_").is_some_and(|suffix| {
                !suffix.is_empty()
                    && suffix
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            })
    })
}

fn sensitive_key(key: &str) -> bool {
    let normalized: String = key
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect();
    ["password", "token", "secret", "accesskey", "credential"]
        .iter()
        .any(|needle| normalized.contains(needle))
}
