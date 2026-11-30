use std::{collections::HashMap, net::SocketAddr, path::PathBuf};

pub struct Config {
    pub bind: SocketAddr,
    pub data_dir: PathBuf,
    pub web_dir: PathBuf,
    pub api_token: Option<String>,
    pub seed: bool,
    pub max_parallel: usize,
}
impl Config {
    pub fn from_env() -> Result<Self, String> {
        let keys = [
            "LAKEHOUSE_BIND",
            "LAKEHOUSE_DATA_DIR",
            "LAKEHOUSE_WEB_DIR",
            "LAKEHOUSE_API_TOKEN",
            "LAKEHOUSE_SEED",
            "LAKEHOUSE_MAX_PARALLEL",
        ];
        Self::from_values(
            keys.into_iter()
                .filter_map(|key| std::env::var(key).ok().map(|value| (key.into(), value)))
                .collect(),
        )
    }
    pub fn from_values(values: HashMap<String, String>) -> Result<Self, String> {
        let bind = values
            .get("LAKEHOUSE_BIND")
            .map(String::as_str)
            .unwrap_or("127.0.0.1:8787")
            .parse::<SocketAddr>()
            .map_err(|_| "LAKEHOUSE_BIND must be an IP:port".to_string())?;
        let api_token = values
            .get("LAKEHOUSE_API_TOKEN")
            .filter(|value| !value.trim().is_empty())
            .cloned();
        if !bind.ip().is_loopback() && api_token.as_ref().is_none_or(|token| token.len() < 24) {
            return Err(
                "Non-loopback binding requires LAKEHOUSE_API_TOKEN with at least 24 characters"
                    .into(),
            );
        }
        let max_parallel = values
            .get("LAKEHOUSE_MAX_PARALLEL")
            .map(String::as_str)
            .unwrap_or("2")
            .parse::<usize>()
            .map_err(|_| "LAKEHOUSE_MAX_PARALLEL must be an integer".to_string())?;
        if !(1..=16).contains(&max_parallel) {
            return Err("LAKEHOUSE_MAX_PARALLEL must be between 1 and 16".into());
        }
        Ok(Self {
            bind,
            data_dir: values
                .get("LAKEHOUSE_DATA_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(".state")),
            web_dir: values
                .get("LAKEHOUSE_WEB_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("web/dist")),
            api_token,
            seed: values
                .get("LAKEHOUSE_SEED")
                .map(String::as_str)
                .unwrap_or("true")
                == "true",
            max_parallel,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn default_is_loopback_and_non_loopback_requires_authentication() {
        assert!(Config::from_values(HashMap::new())
            .unwrap()
            .bind
            .ip()
            .is_loopback());
        let values = [("LAKEHOUSE_BIND".into(), "0.0.0.0:8787".into())].into();
        assert!(
            Config::from_values(values).is_err(),
            "remote exposure without authentication must fail at startup"
        );
        let values = [
            ("LAKEHOUSE_BIND".into(), "0.0.0.0:8787".into()),
            (
                "LAKEHOUSE_API_TOKEN".into(),
                "synthetic-test-token-not-a-real-secret".into(),
            ),
        ]
        .into();
        assert!(Config::from_values(values).is_ok());
    }
}
