use lakehouse_core::Connection;
use std::collections::BTreeMap;

#[derive(Default)]
pub(crate) struct Secrets {
    values: BTreeMap<(String, String), String>,
    derived: Vec<String>,
}

impl Secrets {
    pub(crate) fn get(&self, c: &Connection, key: &str) -> Option<&str> {
        self.values
            .get(&(c.id.clone(), key.to_string()))
            .map(String::as_str)
    }

    pub(crate) fn redact(&self, text: &str) -> String {
        use base64::Engine;
        let mut patterns = Vec::new();
        for value in self.values.values().chain(self.derived.iter()) {
            patterns.push(value.clone());
            let quoted = serde_json::to_string(value).unwrap_or_default();
            if quoted.len() >= 2 {
                patterns.push(quoted[1..quoted.len() - 1].into());
            }
            patterns.push(url::form_urlencoded::byte_serialize(value.as_bytes()).collect());
            patterns.push(base64::engine::general_purpose::STANDARD.encode(value));
        }
        patterns.sort_by_key(|p| std::cmp::Reverse(p.len()));
        patterns.dedup();
        // One pass avoids matching a short secret inside our replacement marker.
        let mut result = String::new();
        let mut rest = text;
        while !rest.is_empty() {
            if let Some(p) = patterns
                .iter()
                .find(|p| !p.is_empty() && rest.starts_with(p.as_str()))
            {
                result.push_str("[REDACTED]");
                rest = &rest[p.len()..];
            } else if let Some(c) = rest.chars().next() {
                result.push(c);
                rest = &rest[c.len_utf8()..];
            }
        }
        result
    }

    pub(crate) fn redact_json(&self, value: &mut serde_json::Value) {
        match value {
            serde_json::Value::String(s) => *s = self.redact(s),
            serde_json::Value::Array(a) => a.iter_mut().for_each(|v| self.redact_json(v)),
            serde_json::Value::Object(o) => {
                *o = std::mem::take(o)
                    .into_iter()
                    .map(|(k, mut v)| {
                        self.redact_json(&mut v);
                        (self.redact(&k), v)
                    })
                    .collect();
            }
            _ => {
                let raw = value.to_string();
                let redacted = self.redact(&raw);
                if raw != redacted {
                    *value = serde_json::Value::String(redacted);
                }
            }
        }
    }
    pub(crate) fn resolve(
        connections: &[Connection],
        mut lookup: impl FnMut(&str) -> Option<String>,
    ) -> Result<Self, String> {
        for name in connections.iter().flat_map(|c| c.secret_refs.values()) {
            if !name.starts_with("LH_SECRET_")
                || name.len() <= 10
                || name.len() > 200
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            {
                return Err(
                    "secret reference must be an explicit LH_SECRET_ environment name".into(),
                );
            }
        }
        let mut result = Self::default();
        for c in connections {
            for (key, name) in &c.secret_refs {
                let value = lookup(name).filter(|v| !v.is_empty()).ok_or_else(|| {
                    result.redact(&format!("required secret {name} is missing or empty"))
                })?;
                result.values.insert((c.id.clone(), key.clone()), value);
            }
            if c.kind == "trino" {
                if let (Some(user), Some(password)) =
                    (c.config.get("user"), result.get(c, "password"))
                {
                    result.derived.push(format!("{user}:{password}"));
                }
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_longest_secret_first_and_encoded_forms() {
        let s = Secrets {
            values: BTreeMap::from([
                (("a".into(), "password".into()), "test-secret".into()),
                (
                    ("b".into(), "token".into()),
                    "test-secret/super\"long".into(),
                ),
            ]),
            ..Default::default()
        };
        assert_eq!(s.redact("test-secret/super\"long test-secret test-secret%2Fsuper%22long test-secret/super\\\"long"), "[REDACTED] [REDACTED] [REDACTED] [REDACTED]");
    }

    #[test]
    fn basic_auth_echo_and_nested_preview_values_are_redacted() {
        use base64::Engine;
        let mut c = crate::config::tests::conn(
            "trino",
            "trino",
            "http://localhost:8080",
            &[("user", "fixture")],
        );
        c.secret_refs
            .insert("password".into(), "LH_SECRET_SYNTHETIC".into());
        let secrets = Secrets::resolve(&[c], |_| Some("synthetic-password".into())).unwrap();
        let authorization =
            base64::engine::general_purpose::STANDARD.encode("fixture:synthetic-password");
        assert_eq!(
            secrets.redact(&format!("Basic {authorization}")),
            "Basic [REDACTED]"
        );
        let mut v = serde_json::json!({"synthetic-password":["prefix synthetic-password", {"nested":"synthetic-password"}]});
        secrets.redact_json(&mut v);
        assert!(!v.to_string().contains("synthetic-password"));
    }

    #[test]
    fn missing_secret_fails_without_returning_any_resolved_value() {
        let c = Connection {
            id: "db".into(),
            name: "db".into(),
            kind: "postgres".into(),
            endpoint: "jdbc:postgresql://localhost/test".into(),
            config: BTreeMap::new(),
            secret_refs: BTreeMap::from([("password".into(), "LH_SECRET_MISSING_FIXTURE".into())]),
        };
        assert!(Secrets::resolve(&[c], |_| None)
            .err()
            .unwrap()
            .contains("missing or empty"));
    }

    #[test]
    fn only_explicit_lh_secret_names_are_looked_up() {
        let mut c = Connection {
            id: "db".into(),
            name: "db".into(),
            kind: "postgres".into(),
            endpoint: "jdbc:postgresql://localhost/test".into(),
            config: BTreeMap::new(),
            secret_refs: BTreeMap::new(),
        };
        c.secret_refs
            .insert("password".into(), "AWS_SECRET_ACCESS_KEY".into());
        let mut reads = 0;
        let result = Secrets::resolve(&[c.clone()], |_| {
            reads += 1;
            Some("fixture-secret".into())
        });
        assert!(
            result.is_err(),
            "non-LH secret refs must fail before environment access"
        );
        assert_eq!(reads, 0);
        c.secret_refs
            .insert("password".into(), "LH_SECRET_TEST_ONLY".into());
        let result = Secrets::resolve(&[c], |name| {
            assert_eq!(name, "LH_SECRET_TEST_ONLY");
            reads += 1;
            Some("fixture-secret".into())
        })
        .unwrap();
        assert_eq!(
            result
                .values
                .get(&("db".into(), "password".into()))
                .unwrap(),
            "fixture-secret"
        );
        assert_eq!(reads, 1);
    }
}
