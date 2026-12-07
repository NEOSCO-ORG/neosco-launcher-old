use std::collections::BTreeMap;
use std::net::IpAddr;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use ipnet::IpNet;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Channel {
    Stable,
    Preview,
}

impl Channel {
    pub fn as_tag(self) -> &'static str {
        match self {
            Channel::Stable => "channel:stable",
            Channel::Preview => "channel:preview",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DatabaseMode {
    External,
    Compose,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Database {
    pub mode: DatabaseMode,
    pub url: String,
    pub username: String,
    pub password_ref: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComponentConfig {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<Channel>,
    #[serde(default)]
    pub config: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnvironmentDocument {
    pub schema_version: String,
    pub slug: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub client: String,
    pub channel: Channel,
    #[serde(default)]
    pub require_tags: Vec<String>,
    pub database: Database,
    pub components: BTreeMap<String, ComponentConfig>,
}

impl EnvironmentDocument {
    pub fn validate(&self) -> Result<(), String> {
        if self.schema_version != "1" {
            return Err(format!("unsupported schemaVersion {}", self.schema_version));
        }
        validate_slug(&self.slug)?;
        if self.slug == "neosco-launcher" {
            return Err("neosco-launcher is reserved".into());
        }
        for (name, component) in &self.components {
            validate_component_name(name)?;
            validate_component_config_keys(&component.config)?;
        }
        Ok(())
    }

    pub fn component(&self, name: &str) -> Option<&ComponentConfig> {
        self.components.get(name)
    }

    pub fn channel_for(&self, name: &str) -> Channel {
        self.components
            .get(name)
            .and_then(|component| component.channel)
            .unwrap_or(self.channel)
    }
}

pub const RESERVED_ENV_KEYS: &[&str] = &[
    "NEOSCO_PORT",
    "NEOSCO_COMPONENT",
    "NEOSCO_ENV_SLUG",
    "NEOSCO_ENVIRONMENT",
    "NEOSCO_INSTALLATION_CODE",
    "NEOSCO_ENV_CLIENT",
    "NEOSCO_ENV_CHANNEL",
    "NEOSCO_PROXY_KEY",
    "NEOSCO_PUBLIC_SCHEME",
    "NEOSCO_DB_URL",
    "NEOSCO_DB_USER",
    "NEOSCO_DB_PASSWORD",
    "NEOSCO_COMPONENT_CHANNEL",
];

pub fn normalize_component_env_key(key: &str) -> String {
    let upper = key.to_ascii_uppercase().replace(['.', '-'], "_");
    if upper.starts_with("NEOSCO_") {
        upper
    } else {
        format!("NEOSCO_{upper}")
    }
}

pub fn validate_component_config_keys(
    config: &BTreeMap<String, serde_json::Value>,
) -> Result<(), String> {
    for key in config.keys() {
        let normalized = normalize_component_env_key(key);
        if RESERVED_ENV_KEYS.contains(&normalized.as_str()) {
            return Err(format!(
                "configuration key {key} maps to reserved launcher variable {normalized}"
            ));
        }
    }
    Ok(())
}

pub fn validate_raw_env_keys(
    raw_env: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), String> {
    for key in raw_env.keys() {
        let upper = key.to_ascii_uppercase();
        if RESERVED_ENV_KEYS.contains(&upper.as_str()) {
            return Err(format!(
                "rawEnv key {key} cannot override reserved launcher variable {upper}"
            ));
        }
    }
    Ok(())
}

pub fn validate_component_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 32 {
        return Err("component name must be 1-32 characters".into());
    }
    let mut chars = name.chars();
    let first = chars.next().unwrap();
    if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
        return Err("component name must start with a lowercase letter or digit".into());
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return Err(
            "component name may contain only lowercase letters, digits, and hyphens".into(),
        );
    }
    Ok(())
}

pub fn validate_slug(slug: &str) -> Result<(), String> {
    if slug.is_empty() || slug.len() > 32 {
        return Err("slug must be 1-32 characters".into());
    }
    let mut chars = slug.chars();
    let first = chars.next().unwrap();
    if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
        return Err("slug must start with a lowercase letter or digit".into());
    }
    if !slug
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return Err("slug may contain only lowercase letters, digits, and hyphens".into());
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DesiredState {
    Running,
    Stopped,
}

impl DesiredState {
    pub fn as_str(self) -> &'static str {
        match self {
            DesiredState::Running => "RUNNING",
            DesiredState::Stopped => "STOPPED",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ComponentState {
    Stopped,
    Starting,
    Running,
    Degraded,
    Failed,
    Serving,
    Updating,
    RollingBack,
}

impl ComponentState {
    pub fn as_str(self) -> &'static str {
        match self {
            ComponentState::Stopped => "STOPPED",
            ComponentState::Starting => "STARTING",
            ComponentState::Running => "RUNNING",
            ComponentState::Degraded => "DEGRADED",
            ComponentState::Failed => "FAILED",
            ComponentState::Serving => "SERVING",
            ComponentState::Updating => "UPDATING",
            ComponentState::RollingBack => "ROLLING_BACK",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactManifest {
    pub manifest_version: String,
    pub release: ReleaseInfo,
    pub artifact: Artifact,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseInfo {
    pub version: String,
    pub commit: String,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pipeline: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Artifact {
    pub id: String,
    pub component: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub tags: Vec<String>,
    pub platform: Platform,
    pub payload: Payload,
    pub runtime: RuntimeSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<ConfigDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<Compatibility>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Compatibility {
    pub schema_version: u32,
    #[serde(default)]
    pub min_schema_version: Option<u32>,
    #[serde(default)]
    pub max_schema_version: Option<u32>,
    #[serde(default = "default_true")]
    pub rollback_safe: bool,
}

fn default_true() -> bool {
    true
}

impl Compatibility {
    pub fn min_schema_version(&self) -> u32 {
        self.min_schema_version.unwrap_or(0)
    }

    pub fn max_schema_version(&self) -> u32 {
        self.max_schema_version.unwrap_or(self.schema_version)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Platform {
    pub os: String,
    pub arch: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Payload {
    pub filename: String,
    pub sha256: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum RuntimeSpec {
    Process {
        executable: String,
        #[serde(default)]
        arguments: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        working_directory: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        health_path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness_path: Option<String>,
        #[serde(default = "default_stop_timeout")]
        stop_timeout_seconds: u64,
        #[serde(default = "default_startup_timeout")]
        startup_timeout_seconds: u64,
    },
    Static {
        root: String,
        #[serde(default = "default_spa")]
        spa: bool,
    },
}

fn default_stop_timeout() -> u64 {
    20
}

fn default_startup_timeout() -> u64 {
    60
}

fn default_spa() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigDescriptor {
    pub fields: Vec<ConfigField>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigField {
    pub key: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub public: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slug_rules() {
        assert!(validate_slug("site-prod").is_ok());
        assert!(validate_slug("neosco-launcher").is_ok());
        assert!(validate_slug("SITE").is_err());
        assert!(validate_slug("-site").is_err());
        assert!(validate_slug("").is_err());
        assert!(validate_slug(&"a".repeat(33)).is_err());
        assert!(validate_component_name("app").is_ok());
        assert!(validate_component_name("console-2").is_ok());
        assert!(validate_component_name("App").is_err());
        assert!(validate_component_name("").is_err());
    }

    #[test]
    fn app_maintenance_activation_and_retry() {
        let now = DateTime::parse_from_rfc3339("2026-12-05T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut maintenance = AppMaintenance {
            enabled: true,
            retry_after_seconds: 120,
            ..AppMaintenance::default()
        };
        assert!(maintenance.is_active(now));
        assert_eq!(maintenance.retry_after_seconds(now), 120);
        maintenance.allowed_ips = vec!["127.0.0.1".into(), "10.0.0.0/8".into()];
        assert!(maintenance.allows("127.0.0.1".parse().unwrap()));
        assert!(!maintenance.allows("192.0.2.1".parse().unwrap()));
        maintenance.starts_at = Some("2026-12-05T13:00:00Z".into());
        assert!(!maintenance.is_active(now));
        maintenance.starts_at = None;
        maintenance.ends_at = Some("2026-12-05T12:30:00Z".into());
        assert!(maintenance.is_active(now));
        assert_eq!(maintenance.retry_after_seconds(now), 1800);
        maintenance.enabled = false;
        assert!(!maintenance.is_active(now));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceWindow {
    pub id: String,
    pub starts_at: String,
    pub ends_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default)]
    pub allowed_ips: Vec<String>,
}

impl MaintenanceWindow {
    pub fn validate(&self) -> Result<(), String> {
        if self.id.is_empty()
            || !self
                .id
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || "-_".contains(character))
        {
            return Err("maintenance id must be alphanumeric, hyphen, or underscore".into());
        }
        let start = self.start()?;
        let end = self.end()?;
        if end <= start {
            return Err("maintenance endsAt must be after startsAt".into());
        }
        if self
            .message
            .as_deref()
            .is_some_and(|message| message.len() > 500)
        {
            return Err("maintenance message must be at most 500 characters".into());
        }
        for entry in &self.allowed_ips {
            parse_network(entry)?;
        }
        Ok(())
    }

    pub fn start(&self) -> Result<DateTime<Utc>, String> {
        DateTime::parse_from_rfc3339(&self.starts_at)
            .map(|value| value.with_timezone(&Utc))
            .map_err(|_| "maintenance startsAt must be RFC3339".into())
    }

    pub fn end(&self) -> Result<DateTime<Utc>, String> {
        DateTime::parse_from_rfc3339(&self.ends_at)
            .map(|value| value.with_timezone(&Utc))
            .map_err(|_| "maintenance endsAt must be RFC3339".into())
    }

    pub fn is_active(&self, now: DateTime<Utc>) -> bool {
        match (self.start(), self.end()) {
            (Ok(start), Ok(end)) => start <= now && now < end,
            _ => false,
        }
    }

    pub fn is_upcoming(&self, now: DateTime<Utc>) -> bool {
        self.end().map(|end| end > now).unwrap_or(false)
    }

    pub fn allows(&self, ip: IpAddr) -> bool {
        self.allowed_ips.iter().any(|entry| {
            parse_network(entry)
                .map(|network| network.contains(&ip))
                .unwrap_or(false)
        })
    }

    pub fn retry_after_seconds(&self, now: DateTime<Utc>) -> u64 {
        self.end()
            .ok()
            .and_then(|end| (end - now).to_std().ok())
            .map(|duration| duration.as_secs().max(1))
            .unwrap_or(60)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AppMaintenance {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default = "default_app_maintenance_retry")]
    pub retry_after_seconds: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starts_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ends_at: Option<String>,
    #[serde(default)]
    pub allowed_ips: Vec<String>,
}

fn default_app_maintenance_retry() -> u64 {
    300
}

impl Default for AppMaintenance {
    fn default() -> Self {
        Self {
            enabled: false,
            message: None,
            retry_after_seconds: default_app_maintenance_retry(),
            starts_at: None,
            ends_at: None,
            allowed_ips: Vec::new(),
        }
    }
}

impl AppMaintenance {
    pub fn validate(&self) -> Result<(), String> {
        if self
            .message
            .as_deref()
            .is_some_and(|message| message.len() > 500)
        {
            return Err("maintenance message must be at most 500 characters".into());
        }
        if self.retry_after_seconds > 86400 {
            return Err("maintenance retryAfterSeconds must be at most 86400".into());
        }
        let start = match self.starts_at.as_deref() {
            Some(value) => Some(
                DateTime::parse_from_rfc3339(value)
                    .map(|value| value.with_timezone(&Utc))
                    .map_err(|_| "maintenance startsAt must be RFC3339".to_string())?,
            ),
            None => None,
        };
        let end = match self.ends_at.as_deref() {
            Some(value) => Some(
                DateTime::parse_from_rfc3339(value)
                    .map(|value| value.with_timezone(&Utc))
                    .map_err(|_| "maintenance endsAt must be RFC3339".to_string())?,
            ),
            None => None,
        };
        if let (Some(start), Some(end)) = (start, end) {
            if end <= start {
                return Err("maintenance endsAt must be after startsAt".into());
            }
        }
        for entry in &self.allowed_ips {
            parse_network(entry)?;
        }
        Ok(())
    }

    pub fn is_active(&self, now: DateTime<Utc>) -> bool {
        if !self.enabled {
            return false;
        }
        let start = match self.starts_at.as_deref() {
            Some(value) => match DateTime::parse_from_rfc3339(value) {
                Ok(value) => Some(value.with_timezone(&Utc)),
                Err(_) => return false,
            },
            None => None,
        };
        let end = match self.ends_at.as_deref() {
            Some(value) => match DateTime::parse_from_rfc3339(value) {
                Ok(value) => Some(value.with_timezone(&Utc)),
                Err(_) => return false,
            },
            None => None,
        };
        if start.is_some_and(|start| now < start) {
            return false;
        }
        if end.is_some_and(|end| now >= end) {
            return false;
        }
        true
    }

    pub fn allows(&self, ip: IpAddr) -> bool {
        self.allowed_ips.iter().any(|entry| {
            parse_network(entry)
                .map(|network| network.contains(&ip))
                .unwrap_or(false)
        })
    }

    pub fn retry_after_seconds(&self, now: DateTime<Utc>) -> u64 {
        if let Some(end) = self
            .ends_at
            .as_deref()
            .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        {
            let end = end.with_timezone(&Utc);
            if end > now {
                if let Ok(duration) = (end - now).to_std() {
                    return duration.as_secs().max(1);
                }
            }
        }
        match self.retry_after_seconds {
            0 => default_app_maintenance_retry(),
            value => value.min(86400),
        }
    }
}

pub fn parse_network(value: &str) -> Result<IpNet, String> {
    let value = value.trim();
    if value.contains('/') {
        IpNet::from_str(value).map_err(|_| format!("invalid IP network {value}"))
    } else {
        let ip = IpAddr::from_str(value).map_err(|_| format!("invalid IP address {value}"))?;
        Ok(IpNet::from(ip))
    }
}
