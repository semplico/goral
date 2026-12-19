//! Checks a configuration without starting the daemon
use crate::configuration::{Configuration, MAX_GOOGLE_REQUEST_DURATION_SECS};
use crate::google::spreadsheet::{check_access, sheets_hub, try_google_auth};
use crate::google::validate_host_id;
use crate::services::healthcheck::HEALTHCHECK_SERVICE_NAME;
use crate::services::kv::KV_SERVICE_NAME;
use crate::services::logs::LOGS_SERVICE_NAME;
use crate::services::metrics::METRICS_SERVICE_NAME;
use crate::services::system::SYSTEM_SERVICE_NAME;
use std::collections::BTreeMap;
use std::fmt::{self, Display};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Ok,
    Warning,
    Error,
}

impl Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Ok => "ok",
            Self::Warning => "warning",
            Self::Error => "error",
        })
    }
}

#[derive(Debug, Default)]
pub struct Report {
    lines: Vec<(Status, String)>,
}

impl Report {
    fn add(&mut self, status: Status, message: impl Into<String>) {
        self.lines.push((status, message.into()));
    }

    pub fn has_errors(&self) -> bool {
        self.lines.iter().any(|(s, _)| *s == Status::Error)
    }
}

impl Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        for (status, message) in &self.lines {
            writeln!(f, "{status}: {message}")?;
        }
        Ok(())
    }
}

// several services may share a spreadsheet
fn spreadsheets(config: &Configuration) -> BTreeMap<&str, Vec<&'static str>> {
    let pairs = [
        (
            HEALTHCHECK_SERVICE_NAME,
            config.healthcheck.as_ref().map(|s| &s.spreadsheet_id),
        ),
        (
            METRICS_SERVICE_NAME,
            config.metrics.as_ref().map(|s| &s.spreadsheet_id),
        ),
        (
            LOGS_SERVICE_NAME,
            config.logs.as_ref().map(|s| &s.spreadsheet_id),
        ),
        (
            SYSTEM_SERVICE_NAME,
            config.system.as_ref().map(|s| &s.spreadsheet_id),
        ),
        (
            KV_SERVICE_NAME,
            config.kv.as_ref().map(|s| &s.spreadsheet_id),
        ),
    ];
    let mut map: BTreeMap<&str, Vec<&'static str>> = BTreeMap::new();
    for (service, id) in pairs {
        if let Some(id) = id {
            map.entry(id.as_str()).or_default().push(service);
        }
    }
    map
}

/// Runs all checks and collects their results. Nothing is written or sent to messengers,
/// the network is only used if `online` is set.
pub async fn run(config_path: &str, host_id: Option<&str>, online: bool) -> Report {
    let mut report = Report::default();

    if let Some(host_id) = host_id {
        match validate_host_id(host_id) {
            Ok(()) => report.add(Status::Ok, "host id"),
            Err(e) => report.add(Status::Error, e),
        }
    }

    let config = match Configuration::load(config_path) {
        Ok(config) => {
            report.add(Status::Ok, "configuration");
            config
        }
        Err(e) => {
            report.add(Status::Error, e);
            return report;
        }
    };

    if let Err(e) = config.check_truncation_limits() {
        report.add(Status::Warning, e);
    }

    let auth = match try_google_auth(&config.general.service_account_credentials_path).await {
        Ok((_, auth)) => {
            report.add(Status::Ok, "service account credentials");
            auth
        }
        Err(e) => {
            report.add(Status::Error, e);
            return report;
        }
    };

    if online {
        let spreadsheets = spreadsheets(&config);
        if spreadsheets.is_empty() {
            report.add(
                Status::Warning,
                "no service with a spreadsheet is configured, access to Google is not checked",
            );
            return report;
        }
        let hub = sheets_hub(auth);
        let timeout = Duration::from_secs(MAX_GOOGLE_REQUEST_DURATION_SECS.into());
        for (id, services) in spreadsheets {
            let name = format!("spreadsheet {id} ({})", services.join(", "));
            match tokio::time::timeout(timeout, check_access(&hub, id)).await {
                Ok(Ok(())) => report.add(Status::Ok, format!("{name} is readable")),
                Ok(Err(e)) => report.add(Status::Error, format!("{name}: {e}")),
                Err(_) => report.add(
                    Status::Error,
                    format!("{name}: no response from Google in {timeout:?}"),
                ),
            }
        }
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der};
    use aws_lc_rs::rsa::{KeyPair, KeySize};
    use base64::Engine;
    use serde_json::json;
    use std::path::PathBuf;

    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("goral-check-{:x}", rand::random::<u64>()));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn write(&self, name: &str, contents: &str) -> String {
            let path = self.0.join(name);
            std::fs::write(&path, contents).unwrap();
            path.display().to_string()
        }

        fn config(&self, key_path: &str, services: &str) -> String {
            self.write(
                "config.toml",
                &format!(
                    r#"
                    [general]
                    service_account_credentials_path = '{key_path}'
                    messenger.url = "https://discord.com/api/webhooks/101/secret"
                    {services}
                    "#
                ),
            )
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn private_key() -> String {
        let key = KeyPair::generate(KeySize::Rsa2048).unwrap();
        let der: Pkcs8V1Der = key.as_der().unwrap();
        let body = base64::engine::general_purpose::STANDARD.encode(der.as_ref());
        format!("-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----\n")
    }

    fn service_account(project_id: Option<&str>, private_key: &str) -> String {
        json!({
            "type": "service_account",
            "project_id": project_id,
            "private_key": private_key,
            "client_email": "goral@example.com",
            "token_uri": "https://oauth2.googleapis.com/token",
        })
        .to_string()
    }

    fn errors(report: &Report) -> Vec<&str> {
        report
            .lines
            .iter()
            .filter(|(s, _)| *s == Status::Error)
            .map(|(_, m)| m.as_str())
            .collect()
    }

    #[tokio::test]
    async fn valid_configuration() {
        let dir = Dir::new();
        let key = dir.write(
            "key.json",
            &service_account(Some("project"), &private_key()),
        );
        let report = run(&dir.config(&key, ""), Some("myhost"), false).await;
        assert_eq!(
            report.to_string(),
            "ok: host id\nok: configuration\nok: service account credentials\n"
        );
        assert!(!report.has_errors());
    }

    #[tokio::test]
    async fn truncation_limits_are_only_a_warning() {
        let dir = Dir::new();
        let key = dir.write(
            "key.json",
            &service_account(Some("project"), &private_key()),
        );
        let services = r#"
            [kv]
            spreadsheet_id = "one"
            port = 50000
            [logs]
            spreadsheet_id = "one"
        "#;
        let report = run(&dir.config(&key, services), None, false).await;
        assert!(
            report
                .lines
                .iter()
                .any(|(s, m)| *s == Status::Warning && m.contains("130%")),
            "{report}"
        );
        assert!(!report.has_errors(), "{report}");
    }

    #[tokio::test]
    async fn invalid_configuration() {
        let dir = Dir::new();
        let config = dir.config("key.json", "[kv]\nspreadsheet_id = \"one\"\nport = 80");
        let report = run(&config, None, false).await;
        assert!(report.has_errors());
        assert!(errors(&report)[0].contains("Incorrect configuration"));
        assert_eq!(report.lines.len(), 1);

        let report = run("/nonexistent/goral.toml", None, false).await;
        assert!(report.has_errors());
    }

    #[tokio::test]
    async fn independent_errors_are_reported_together() {
        let dir = Dir::new();
        let report = run(
            &dir.config("/nonexistent/key.json", ""),
            Some("too_long_host"),
            false,
        )
        .await;
        let errors = errors(&report);
        assert_eq!(errors.len(), 2, "{report}");
        assert!(errors[0].contains("host id"), "{report}");
        assert!(errors[1].contains("/nonexistent/key.json"), "{report}");
    }

    #[tokio::test]
    async fn invalid_credentials() {
        let dir = Dir::new();
        for (contents, expected) in [
            ("not a json".to_string(), "failed to read"),
            (service_account(None, &private_key()), "project_id"),
            (
                service_account(Some("project"), "not a pem"),
                "authenticator",
            ),
        ] {
            let key = dir.write("key.json", &contents);
            let report = run(&dir.config(&key, ""), None, false).await;
            let errors = errors(&report);
            assert_eq!(errors.len(), 1, "{report}");
            assert!(errors[0].contains(expected), "{report}");
        }
    }

    #[tokio::test]
    async fn online_without_spreadsheets() {
        let dir = Dir::new();
        let key = dir.write(
            "key.json",
            &service_account(Some("project"), &private_key()),
        );
        let report = run(&dir.config(&key, ""), None, true).await;
        assert!(!report.has_errors(), "{report}");
        assert_eq!(report.lines.last().unwrap().0, Status::Warning);
    }

    #[test]
    fn services_are_grouped_by_spreadsheet() {
        let dir = Dir::new();
        let services = r#"
            [kv]
            spreadsheet_id = "one"
            port = 50000
            [logs]
            spreadsheet_id = "two"
            [system]
            spreadsheet_id = "one"
        "#;
        let config = Configuration::load(&dir.config("key.json", services)).unwrap();
        assert_eq!(
            spreadsheets(&config),
            BTreeMap::from([
                ("one", vec![SYSTEM_SERVICE_NAME, KV_SERVICE_NAME]),
                ("two", vec![LOGS_SERVICE_NAME]),
            ])
        );
    }
}
