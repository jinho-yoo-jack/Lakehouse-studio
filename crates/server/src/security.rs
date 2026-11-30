use crate::error::ApiError;
use lakehouse_core::Connection;

pub fn check_connection(connection: &Connection) -> Result<(), ApiError> {
    if connection.id.is_empty()
        || connection.id.len() > 128
        || !connection
            .id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(ApiError::bad("연결 ID 형식이 올바르지 않습니다."));
    }
    if connection.name.trim().is_empty()
        || connection.name.len() > 512
        || connection.kind.is_empty()
        || connection.kind.len() > 64
    {
        return Err(ApiError::bad("연결 이름과 종류를 확인하세요."));
    }
    if connection.endpoint.len() > 4096
        || connection.config.len() > 64
        || connection.secret_refs.len() > 32
    {
        return Err(ApiError::bad("연결 설정 크기 제한을 초과했습니다."));
    }
    if (matches!(connection.kind.as_str(), "postgres" | "mysql")
        || connection.endpoint.starts_with("jdbc:"))
        && !lakehouse_core::valid_jdbc_endpoint(&connection.kind, &connection.endpoint)
    {
        return Err(ApiError::bad(
            "JDBC 주소에는 단일 호스트·포트·데이터베이스 이름만 입력하세요.",
        ));
    }
    let endpoint = connection
        .endpoint
        .strip_prefix("jdbc:")
        .unwrap_or(&connection.endpoint);
    let url = url::Url::parse(endpoint)
        .map_err(|_| ApiError::bad("연결 주소 형식이 올바르지 않습니다."))?;
    if url.host_str().is_none()
        || !matches!(
            url.scheme(),
            "http" | "https" | "sc" | "postgresql" | "mysql"
        )
    {
        return Err(ApiError::bad("지원되는 네트워크 연결 주소를 입력하세요."));
    }
    if !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || connection.endpoint.contains(';')
        || url.query_pairs().any(|(key, _)| secret_key(&key))
    {
        return Err(ApiError::bad(
            "주소에 인증정보를 넣지 마세요. 환경변수 참조를 사용하세요.",
        ));
    }
    for (key, value) in &connection.config {
        if secret_key(key) || key.len() > 256 || value.len() > 4096 {
            return Err(ApiError::bad(
                "일반 설정에 비밀값을 저장할 수 없습니다. secretRefs를 사용하세요.",
            ));
        }
    }
    for name in connection.secret_refs.values() {
        if !name.starts_with("LH_SECRET_")
            || name.len() <= "LH_SECRET_".len()
            || name.len() > 128
            || !name
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        {
            return Err(ApiError::bad(
                "비밀값 참조는 LH_SECRET_으로 시작하는 환경변수 이름이어야 합니다.",
            ));
        }
    }
    Ok(())
}

fn secret_key(key: &str) -> bool {
    let normalized: String = key
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    [
        "password",
        "secret",
        "token",
        "accesskey",
        "authorization",
        "credential",
    ]
    .iter()
    .any(|word| normalized.contains(word))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn connection() -> Connection {
        Connection {
            id: "pg".into(),
            name: "Postgres".into(),
            kind: "postgres".into(),
            endpoint: "jdbc:postgresql://localhost:5432/data".into(),
            config: [("user".into(), "reader".into())].into(),
            secret_refs: [("password".into(), "LH_SECRET_PG_PASSWORD".into())].into(),
        }
    }
    #[test]
    fn accepts_environment_references_but_not_inline_secrets() {
        let mut c = connection();
        assert!(check_connection(&c).is_ok());
        c.config
            .insert("password".into(), "SYNTHETIC_TEST_NOT_A_SECRET".into());
        assert!(
            check_connection(&c).is_err(),
            "inline credentials must never be persisted"
        );
    }
    #[test]
    fn refuses_unscoped_environment_names_and_url_credentials() {
        let mut c = connection();
        c.secret_refs.insert("password".into(), "HOME".into());
        assert!(check_connection(&c).is_err());
        let mut c = connection();
        c.endpoint = "jdbc:postgresql://user:synthetic@localhost:5432/data".into();
        assert!(check_connection(&c).is_err());
        c.endpoint = "jdbc:postgresql://localhost:5432/data?password=synthetic".into();
        assert!(check_connection(&c).is_err());
    }
    #[test]
    fn refuses_jdbc_driver_property_address_and_multi_host_syntax() {
        for (kind, endpoint) in [
            (
                "mysql",
                "jdbc:mysql://(host=127.0.0.1,port=3306,allowLoadLocalInfile=true)/db",
            ),
            (
                "mysql",
                "jdbc:mysql://127.0.0.1:3306/db?allowLoadLocalInfile=true",
            ),
            (
                "postgres",
                "jdbc:postgresql://localhost:5432/db?socketFactory=synthetic.Factory",
            ),
            ("postgres", "jdbc:postgresql://db1:5432,db2:5432/db"),
        ] {
            let mut c = connection();
            c.kind = kind.into();
            c.endpoint = endpoint.into();
            assert!(check_connection(&c).is_err(), "{endpoint}");
        }
    }
}
