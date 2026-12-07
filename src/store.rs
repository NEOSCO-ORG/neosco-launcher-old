use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, Result};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, SecondsFormat, Utc};
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::domain::{ComponentState, DesiredState, EnvironmentDocument, MaintenanceWindow};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnvironmentRecord {
    pub slug: String,
    pub document: EnvironmentDocument,
    pub desired_state: DesiredState,
    /// Base of the environment's internal port block. Managed by the launcher,
    /// not by the environment document.
    pub port_base: Option<u16>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComponentRuntime {
    pub slug: String,
    pub component: String,
    pub enabled: bool,
    pub version: Option<String>,
    pub artifact_dir: Option<String>,
    pub port: Option<u16>,
    pub pid: Option<u32>,
    pub state: ComponentState,
    pub health: Option<String>,
    pub started_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupPolicy {
    pub enabled: bool,
    pub interval_hours: u64,
    pub retention: usize,
    pub before_deploy: bool,
    #[serde(default)]
    pub encrypt: bool,
}

impl Default for BackupPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_hours: 24,
            retention: 7,
            before_deploy: false,
            encrypt: false,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupPolicyRecord {
    pub policy: BackupPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_backup_at: Option<String>,
    #[serde(default)]
    pub unlocked: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppRecord {
    pub id: String,
    pub environment_slug: String,
    pub name: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    pub settings: serde_json::Value,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComponentCompat {
    pub schema_version: u32,
    pub min_schema_version: u32,
    pub max_schema_version: u32,
    pub rollback_safe: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredEvent {
    pub id: i64,
    pub slug: Option<String>,
    pub kind: String,
    pub message: String,
    pub created_at: String,
    pub actor: String,
    pub category: String,
    pub severity: String,
    pub details: Option<String>,
    pub source_ip: Option<String>,
    pub user_agent: Option<String>,
    pub method: Option<String>,
    pub path: Option<String>,
    pub status: Option<i64>,
    pub launcher_version: Option<String>,
}

/// Append-only launcher audit event. `details` must never contain secrets.
#[derive(Debug, Clone)]
pub struct AuditEvent {
    pub slug: Option<String>,
    pub actor: String,
    pub category: String,
    pub severity: String,
    pub kind: String,
    pub message: String,
    pub details: Option<serde_json::Value>,
    pub source_ip: Option<String>,
    pub user_agent: Option<String>,
    pub method: Option<String>,
    pub path: Option<String>,
    pub status: Option<u16>,
}

impl AuditEvent {
    pub fn new(
        actor: impl Into<String>,
        category: impl Into<String>,
        severity: impl Into<String>,
        kind: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            slug: None,
            actor: actor.into(),
            category: category.into(),
            severity: severity.into(),
            kind: kind.into(),
            message: message.into(),
            details: None,
            source_ip: None,
            user_agent: None,
            method: None,
            path: None,
            status: None,
        }
    }
}

pub fn category_for_kind(kind: &str) -> &'static str {
    if kind.starts_with("environment.") || kind.starts_with("component.") {
        "lifecycle"
    } else if kind.starts_with("release.") {
        "registry"
    } else if kind.starts_with("backup.") {
        "backup"
    } else if kind.starts_with("maintenance.") {
        "maintenance"
    } else if kind.starts_with("port.") {
        "ports"
    } else if kind.starts_with("secret.") {
        "secrets"
    } else if kind.starts_with("settings.") {
        "settings"
    } else if kind.starts_with("auth.") || kind.starts_with("launcher.") {
        "security"
    } else {
        "general"
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeState {
    pub started_at: String,
    pub stopped_at: Option<String>,
    pub pid: Option<i64>,
    pub version: String,
    pub clean_shutdown: bool,
}

pub struct Store {
    conn: Mutex<Connection>,
}

fn infer_database_provider(url: &str) -> String {
    if url.starts_with("jdbc:postgresql:") {
        "postgresql".into()
    } else if url.starts_with("jdbc:mysql:") {
        "mysql".into()
    } else if url.starts_with("jdbc:sqlserver:") {
        "mssql".into()
    } else if url.starts_with("jdbc:oracle:") {
        "oracle".into()
    } else if url.starts_with("jdbc:sqlite:") {
        "sqlite".into()
    } else if url.starts_with("jdbc:h2:file:") {
        "h2".into()
    } else {
        "unknown".into()
    }
}

fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn parse_desired(value: &str) -> DesiredState {
    match value {
        "RUNNING" => DesiredState::Running,
        _ => DesiredState::Stopped,
    }
}

fn parse_state(value: &str) -> ComponentState {
    match value {
        "STOPPED" => ComponentState::Stopped,
        "STARTING" => ComponentState::Starting,
        "RUNNING" => ComponentState::Running,
        "DEGRADED" => ComponentState::Degraded,
        "FAILED" => ComponentState::Failed,
        "SERVING" => ComponentState::Serving,
        "UPDATING" => ComponentState::Updating,
        "ROLLING_BACK" => ComponentState::RollingBack,
        _ => ComponentState::Failed,
    }
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create state directory {}", parent.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("open state database {}", path.display()))?;
        Self::from_connection(conn)
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA foreign_keys = ON;
            CREATE TABLE IF NOT EXISTS environments (
                slug TEXT PRIMARY KEY,
                document TEXT NOT NULL,
                desired_state TEXT NOT NULL,
                port_base INTEGER,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS environments_port_base
                ON environments(port_base) WHERE port_base IS NOT NULL;
            CREATE TABLE IF NOT EXISTS components (
                slug TEXT NOT NULL,
                component TEXT NOT NULL,
                enabled INTEGER NOT NULL,
                version TEXT,
                artifact_dir TEXT,
                port INTEGER,
                pid INTEGER,
                state TEXT NOT NULL,
                health TEXT,
                started_at TEXT,
                desired_state TEXT,
                proc_boot_id TEXT,
                proc_start_time INTEGER,
                PRIMARY KEY (slug, component),
                FOREIGN KEY (slug) REFERENCES environments(slug) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS secrets (
                slug TEXT NOT NULL,
                name TEXT NOT NULL,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (slug, name),
                FOREIGN KEY (slug) REFERENCES environments(slug) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS backup_policy (
                slug TEXT PRIMARY KEY,
                enabled INTEGER NOT NULL,
                interval_hours INTEGER NOT NULL,
                retention INTEGER NOT NULL,
                before_deploy INTEGER NOT NULL,
                encrypt INTEGER NOT NULL DEFAULT 0,
                upload INTEGER NOT NULL,
                last_backup_at TEXT,
                FOREIGN KEY (slug) REFERENCES environments(slug) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS apps (
                id TEXT PRIMARY KEY,
                environment_slug TEXT NOT NULL,
                name TEXT NOT NULL,
                kind TEXT NOT NULL,
                provider TEXT,
                settings TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(environment_slug, name),
                FOREIGN KEY (environment_slug) REFERENCES environments(slug) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS apps_environment ON apps(environment_slug, kind, name);
            CREATE TABLE IF NOT EXISTS maintenance (
                slug TEXT NOT NULL,
                id TEXT NOT NULL,
                starts_at TEXT NOT NULL,
                ends_at TEXT NOT NULL,
                message TEXT,
                allowed_ips TEXT NOT NULL,
                PRIMARY KEY (slug, id),
                FOREIGN KEY (slug) REFERENCES environments(slug) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS component_compat (
                slug TEXT NOT NULL,
                component TEXT NOT NULL,
                schema_version INTEGER NOT NULL,
                min_schema_version INTEGER NOT NULL,
                max_schema_version INTEGER NOT NULL,
                rollback_safe INTEGER NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (slug, component),
                FOREIGN KEY (slug) REFERENCES environments(slug) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS component_previous (
                slug TEXT NOT NULL,
                component TEXT NOT NULL,
                artifact_dir TEXT NOT NULL,
                PRIMARY KEY (slug, component),
                FOREIGN KEY (slug) REFERENCES environments(slug) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                slug TEXT,
                kind TEXT NOT NULL,
                message TEXT NOT NULL,
                created_at TEXT NOT NULL,
                actor TEXT NOT NULL DEFAULT 'system',
                category TEXT NOT NULL DEFAULT 'general',
                severity TEXT NOT NULL DEFAULT 'info',
                details TEXT,
                source_ip TEXT,
                user_agent TEXT,
                method TEXT,
                path TEXT,
                status INTEGER,
                launcher_version TEXT
            );
            CREATE INDEX IF NOT EXISTS events_created_at ON events(created_at);
            CREATE INDEX IF NOT EXISTS events_category ON events(category, created_at);
            CREATE INDEX IF NOT EXISTS events_severity ON events(severity, created_at);
            CREATE TABLE IF NOT EXISTS launcher_runtime (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                started_at TEXT NOT NULL,
                stopped_at TEXT,
                pid INTEGER,
                version TEXT NOT NULL,
                clean_shutdown INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS launcher_admin (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                password_hash TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS launcher_sessions (
                token_hash TEXT PRIMARY KEY,
                expires_at TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            "#,
        )?;
        let environment_columns: Vec<String> = conn
            .prepare("PRAGMA table_info(environments)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(Result::ok)
            .collect();
        if !environment_columns
            .iter()
            .any(|column| column == "port_base")
        {
            conn.execute("ALTER TABLE environments ADD COLUMN port_base INTEGER", [])?;
        }
        let component_columns: Vec<String> = conn
            .prepare("PRAGMA table_info(components)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(Result::ok)
            .collect();
        for (column, definition) in [
            ("desired_state", "TEXT"),
            ("proc_boot_id", "TEXT"),
            ("proc_start_time", "INTEGER"),
        ] {
            if !component_columns.iter().any(|existing| existing == column) {
                conn.execute(
                    &format!("ALTER TABLE components ADD COLUMN {column} {definition}"),
                    [],
                )?;
            }
        }
        let policy_columns: Vec<String> = conn
            .prepare("PRAGMA table_info(backup_policy)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(Result::ok)
            .collect();
        if !policy_columns.iter().any(|column| column == "encrypt") {
            conn.execute(
                "ALTER TABLE backup_policy ADD COLUMN encrypt INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        let event_columns: Vec<String> = conn
            .prepare("PRAGMA table_info(events)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(Result::ok)
            .collect();
        let additions = [
            ("actor", "TEXT NOT NULL DEFAULT 'system'"),
            ("category", "TEXT NOT NULL DEFAULT 'general'"),
            ("severity", "TEXT NOT NULL DEFAULT 'info'"),
            ("details", "TEXT"),
            ("source_ip", "TEXT"),
            ("user_agent", "TEXT"),
            ("method", "TEXT"),
            ("path", "TEXT"),
            ("status", "INTEGER"),
            ("launcher_version", "TEXT"),
        ];
        for (column, definition) in additions {
            if !event_columns.iter().any(|existing| existing == column) {
                conn.execute(
                    &format!("ALTER TABLE events ADD COLUMN {column} {definition}"),
                    [],
                )?;
            }
        }
        conn.execute_batch(
            r#"
            CREATE INDEX IF NOT EXISTS events_created_at ON events(created_at);
            CREATE INDEX IF NOT EXISTS events_category ON events(category, created_at);
            CREATE INDEX IF NOT EXISTS events_severity ON events(severity, created_at);
            CREATE TABLE IF NOT EXISTS launcher_runtime (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                started_at TEXT NOT NULL,
                stopped_at TEXT,
                pid INTEGER,
                version TEXT NOT NULL,
                clean_shutdown INTEGER NOT NULL DEFAULT 0
            );
            "#,
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn admin_password_hash(&self) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        Ok(conn
            .query_row(
                "SELECT password_hash FROM launcher_admin WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn set_admin_password(&self, hash: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO launcher_admin (id, password_hash, created_at) VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET password_hash = excluded.password_hash",
            params![hash, now()],
        )?;
        Ok(())
    }

    pub fn create_admin_session(&self, ttl_seconds: i64) -> Result<String> {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let token = URL_SAFE_NO_PAD.encode(bytes);
        let token_hash = hex::encode(Sha256::digest(token.as_bytes()));
        let created_at = now();
        let expires_at = (Utc::now() + chrono::Duration::seconds(ttl_seconds))
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO launcher_sessions (token_hash, expires_at, created_at) VALUES (?1, ?2, ?3)",
            params![token_hash, expires_at, created_at],
        )?;
        Ok(token)
    }

    pub fn validate_admin_session(&self, token: &str) -> Result<bool> {
        let token_hash = hex::encode(Sha256::digest(token.as_bytes()));
        let conn = self.conn.lock().unwrap();
        let expires_at: Option<String> = conn
            .query_row(
                "SELECT expires_at FROM launcher_sessions WHERE token_hash = ?1",
                params![token_hash],
                |row| row.get(0),
            )
            .optional()?;
        let Some(expires_at) = expires_at else {
            return Ok(false);
        };
        let Ok(expires) = DateTime::parse_from_rfc3339(&expires_at) else {
            conn.execute(
                "DELETE FROM launcher_sessions WHERE token_hash = ?1",
                params![token_hash],
            )?;
            return Ok(false);
        };
        if expires.with_timezone(&Utc) <= Utc::now() {
            conn.execute(
                "DELETE FROM launcher_sessions WHERE token_hash = ?1",
                params![token_hash],
            )?;
            return Ok(false);
        }
        Ok(true)
    }

    pub fn delete_admin_session(&self, token: &str) -> Result<()> {
        let token_hash = hex::encode(Sha256::digest(token.as_bytes()));
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM launcher_sessions WHERE token_hash = ?1",
            params![token_hash],
        )?;
        Ok(())
    }

    pub fn purge_expired_sessions(&self) -> Result<usize> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare("SELECT token_hash, expires_at FROM launcher_sessions")?;
        let rows: Vec<(String, String)> = statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .filter_map(Result::ok)
            .collect();
        drop(statement);
        let current = Utc::now();
        let mut removed = 0usize;
        for (token_hash, expires_at) in rows {
            let expired = DateTime::parse_from_rfc3339(&expires_at)
                .map(|expires| expires.with_timezone(&Utc) <= current)
                .unwrap_or(true);
            if expired {
                removed += conn.execute(
                    "DELETE FROM launcher_sessions WHERE token_hash = ?1",
                    params![token_hash],
                )?;
            }
        }
        Ok(removed)
    }

    pub fn get_setting(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        Ok(conn
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn delete_setting(&self, key: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM settings WHERE key = ?1", params![key])?;
        Ok(())
    }

    pub fn delete_settings_prefix(&self, prefix: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM settings WHERE key LIKE ?1",
            params![format!("{prefix}%")],
        )?;
        Ok(())
    }

    pub fn insert_environment(
        &self,
        document: &EnvironmentDocument,
        desired_state: DesiredState,
    ) -> Result<()> {
        self.insert_environment_at(document, desired_state, None)
    }

    pub fn insert_environment_at(
        &self,
        document: &EnvironmentDocument,
        desired_state: DesiredState,
        port_base: Option<u16>,
    ) -> Result<()> {
        let json = serde_json::to_string(document)?;
        let timestamp = now();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"INSERT INTO environments (slug, document, desired_state, port_base, created_at, updated_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?5)
               ON CONFLICT(slug) DO UPDATE SET
                 document = excluded.document,
                 updated_at = excluded.updated_at"#,
            params![
                document.slug,
                json,
                desired_state.as_str(),
                port_base,
                timestamp
            ],
        )?;
        Ok(())
    }

    pub fn set_port_base(&self, slug: &str, port_base: Option<u16>) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE environments SET port_base = ?2, updated_at = ?3 WHERE slug = ?1",
            params![slug, port_base, now()],
        )?;
        Ok(())
    }

    pub fn replace_environment(&self, document: &EnvironmentDocument) -> Result<()> {
        let json = serde_json::to_string(document)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE environments SET document = ?2, updated_at = ?3 WHERE slug = ?1",
            params![document.slug, json, now()],
        )?;
        Ok(())
    }

    pub fn list_environments(&self) -> Result<Vec<EnvironmentRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare(
            "SELECT slug, document, desired_state, port_base, created_at, updated_at FROM environments ORDER BY slug",
        )?;
        let rows = statement.query_map([], |row| {
            let slug: String = row.get(0)?;
            let document_json: String = row.get(1)?;
            let desired: String = row.get(2)?;
            let port_base: Option<u16> = row.get(3)?;
            let created_at: String = row.get(4)?;
            let updated_at: String = row.get(5)?;
            Ok((
                slug,
                document_json,
                desired,
                port_base,
                created_at,
                updated_at,
            ))
        })?;

        let mut result = Vec::new();
        for row in rows {
            let (slug, document_json, desired, port_base, created_at, updated_at) = row?;
            let document: EnvironmentDocument = serde_json::from_str(&document_json)?;
            result.push(EnvironmentRecord {
                slug,
                document,
                desired_state: parse_desired(&desired),
                port_base,
                created_at,
                updated_at,
            });
        }
        Ok(result)
    }

    pub fn get_environment(&self, slug: &str) -> Result<Option<EnvironmentRecord>> {
        Ok(self
            .list_environments()?
            .into_iter()
            .find(|record| record.slug == slug))
    }

    pub fn set_desired_state(&self, slug: &str, state: DesiredState) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE environments SET desired_state = ?2, updated_at = ?3 WHERE slug = ?1",
            params![slug, state.as_str(), now()],
        )?;
        Ok(())
    }

    pub fn delete_environment(&self, slug: &str) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM secrets WHERE slug = ?1", params![slug])?;
        tx.execute(
            "DELETE FROM component_previous WHERE slug = ?1",
            params![slug],
        )?;
        tx.execute(
            "DELETE FROM settings WHERE key = ?1 OR key = ?2 OR key = ?3 OR key LIKE ?4 OR key LIKE ?5",
            params![
                format!("backup.salt.{slug}"),
                format!("backup.key_check.{slug}"),
                format!("apps.seeded.{slug}"),
                format!("app.backup.last.{slug}.%"),
                format!("backup.attempt.{slug}%"),
            ],
        )?;
        tx.execute("DELETE FROM environments WHERE slug = ?1", params![slug])?;
        tx.commit()?;
        Ok(())
    }

    pub fn delete_component(&self, slug: &str, name: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM components WHERE slug = ?1 AND component = ?2",
            params![slug, name],
        )?;
        conn.execute(
            "DELETE FROM component_compat WHERE slug = ?1 AND component = ?2",
            params![slug, name],
        )?;
        conn.execute(
            "DELETE FROM component_previous WHERE slug = ?1 AND component = ?2",
            params![slug, name],
        )?;
        Ok(())
    }

    pub fn upsert_component(&self, runtime: &ComponentRuntime) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"INSERT INTO components
                 (slug, component, enabled, version, artifact_dir, port, pid, state, health, started_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
               ON CONFLICT(slug, component) DO UPDATE SET
                 enabled = excluded.enabled,
                 version = excluded.version,
                 artifact_dir = excluded.artifact_dir,
                 port = excluded.port,
                 pid = excluded.pid,
                 state = excluded.state,
                 health = excluded.health,
                 started_at = excluded.started_at"#,
            params![
                runtime.slug,
                runtime.component,
                runtime.enabled as i64,
                runtime.version,
                runtime.artifact_dir,
                runtime.port,
                runtime.pid,
                runtime.state.as_str(),
                runtime.health,
                runtime.started_at
            ],
        )?;
        Ok(())
    }

    pub fn list_components(&self, slug: &str) -> Result<Vec<ComponentRuntime>> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare(
            r#"SELECT slug, component, enabled, version, artifact_dir, port, pid, state, health, started_at
               FROM components WHERE slug = ?1 ORDER BY component"#,
        )?;
        let rows = statement.query_map(params![slug], |row| {
            Ok(ComponentRuntime {
                slug: row.get(0)?,
                component: row.get(1)?,
                enabled: row.get::<_, i64>(2)? != 0,
                version: row.get(3)?,
                artifact_dir: row.get(4)?,
                port: row.get::<_, Option<i64>>(5)?.map(|value| value as u16),
                pid: row.get::<_, Option<i64>>(6)?.map(|value| value as u32),
                state: parse_state(&row.get::<_, String>(7)?),
                health: row.get(8)?,
                started_at: row.get(9)?,
            })
        })?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    pub fn get_component(&self, slug: &str, component: &str) -> Result<Option<ComponentRuntime>> {
        Ok(self
            .list_components(slug)?
            .into_iter()
            .find(|runtime| runtime.component == component))
    }

    pub fn set_component_desired_state(
        &self,
        slug: &str,
        component: &str,
        state: Option<DesiredState>,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let value = state.map(|s| s.as_str());
        let updated = conn.execute(
            "UPDATE components SET desired_state = ?3 WHERE slug = ?1 AND component = ?2",
            params![slug, component, value],
        )?;
        if updated == 0 {
            conn.execute(
                r#"INSERT INTO components
                     (slug, component, enabled, state, desired_state)
                   VALUES (?1, ?2, 1, 'STOPPED', ?3)"#,
                params![slug, component, value],
            )?;
        }
        Ok(())
    }

    pub fn get_component_desired_state(
        &self,
        slug: &str,
        component: &str,
    ) -> Result<Option<DesiredState>> {
        let conn = self.conn.lock().unwrap();
        let raw: Option<Option<String>> = conn
            .query_row(
                "SELECT desired_state FROM components WHERE slug = ?1 AND component = ?2",
                params![slug, component],
                |row| row.get(0),
            )
            .optional()?;
        Ok(raw.flatten().map(|value| parse_desired(&value)))
    }

    pub fn clear_environment_component_desired_states(&self, slug: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE components SET desired_state = NULL WHERE slug = ?1",
            params![slug],
        )?;
        Ok(())
    }

    pub fn set_component_proc_identity(
        &self,
        slug: &str,
        component: &str,
        boot_id: Option<&str>,
        start_time: Option<u64>,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE components SET proc_boot_id = ?3, proc_start_time = ?4 WHERE slug = ?1 AND component = ?2",
            params![slug, component, boot_id, start_time.map(|v| v as i64)],
        )?;
        Ok(())
    }

    pub fn get_component_proc_identity(
        &self,
        slug: &str,
        component: &str,
    ) -> Result<Option<(Option<String>, Option<u64>)>> {
        let conn = self.conn.lock().unwrap();
        let row: Option<(Option<String>, Option<i64>)> = conn
            .query_row(
                "SELECT proc_boot_id, proc_start_time FROM components WHERE slug = ?1 AND component = ?2",
                params![slug, component],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        Ok(row.map(|(boot, start)| (boot, start.and_then(|v| u64::try_from(v).ok()))))
    }

    pub fn clear_stale_boot_pids(&self, current_boot_id: &str) -> Result<usize> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute(
            "UPDATE components SET pid = NULL, proc_boot_id = NULL, proc_start_time = NULL
             WHERE pid IS NOT NULL AND proc_boot_id IS NOT NULL AND proc_boot_id != ?1",
            params![current_boot_id],
        )?;
        Ok(changed)
    }

    pub fn set_secret(&self, slug: &str, name: &str, encrypted: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"INSERT INTO secrets (slug, name, value, updated_at)
               VALUES (?1, ?2, ?3, ?4)
               ON CONFLICT(slug, name) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at"#,
            params![slug, name, encrypted, now()],
        )?;
        Ok(())
    }

    pub fn get_secret(&self, slug: &str, name: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        let value = conn
            .query_row(
                "SELECT value FROM secrets WHERE slug = ?1 AND name = ?2",
                params![slug, name],
                |row| row.get(0),
            )
            .optional()?;
        Ok(value)
    }

    pub fn list_secret_names(&self, slug: &str) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut statement =
            conn.prepare("SELECT name FROM secrets WHERE slug = ?1 ORDER BY name")?;
        let rows = statement.query_map(params![slug], |row| row.get(0))?;
        Ok(rows.collect::<rusqlite::Result<Vec<String>>>()?)
    }

    pub fn delete_secret(&self, slug: &str, name: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute(
            "DELETE FROM secrets WHERE slug = ?1 AND name = ?2",
            params![slug, name],
        )?;
        Ok(changed > 0)
    }

    pub fn list_apps(&self, slug: &str) -> Result<Vec<AppRecord>> {
        self.ensure_default_apps(slug)?;
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare(
            "SELECT id, environment_slug, name, kind, provider, settings, created_at, updated_at
             FROM apps WHERE environment_slug = ?1 ORDER BY kind, name",
        )?;
        let rows = statement.query_map(params![slug], |row| {
            let settings: String = row.get(5)?;
            Ok(AppRecord {
                id: row.get(0)?,
                environment_slug: row.get(1)?,
                name: row.get(2)?,
                kind: row.get(3)?,
                provider: row.get(4)?,
                settings: serde_json::from_str(&settings).unwrap_or(serde_json::Value::Null),
                created_at: row.get(6)?,
                updated_at: row.get(7)?,
            })
        })?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    pub fn get_app(&self, slug: &str, name: &str) -> Result<Option<AppRecord>> {
        if self.get_environment(slug)?.is_some() {
            self.ensure_default_apps(slug)?;
        }
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT id, environment_slug, name, kind, provider, settings, created_at, updated_at
                 FROM apps WHERE environment_slug = ?1 AND name = ?2",
                params![slug, name],
                |row| {
                    let settings: String = row.get(5)?;
                    Ok(AppRecord {
                        id: row.get(0)?,
                        environment_slug: row.get(1)?,
                        name: row.get(2)?,
                        kind: row.get(3)?,
                        provider: row.get(4)?,
                        settings: serde_json::from_str(&settings)
                            .unwrap_or(serde_json::Value::Null),
                        created_at: row.get(6)?,
                        updated_at: row.get(7)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn insert_app(&self, app: &AppRecord) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let settings = serde_json::to_string(&app.settings)?;
        conn.execute(
            r#"INSERT INTO apps
               (id, environment_slug, name, kind, provider, settings, created_at, updated_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"#,
            params![
                app.id,
                app.environment_slug,
                app.name,
                app.kind,
                app.provider,
                settings,
                app.created_at,
                app.updated_at
            ],
        )?;
        Ok(())
    }

    pub fn update_app(&self, app: &AppRecord) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let settings = serde_json::to_string(&app.settings)?;
        conn.execute(
            r#"UPDATE apps SET kind = ?2, provider = ?3, settings = ?4, updated_at = ?5
               WHERE environment_slug = ?6 AND name = ?7"#,
            params![
                app.id,
                app.kind,
                app.provider,
                settings,
                app.updated_at,
                app.environment_slug,
                app.name
            ],
        )?;
        Ok(())
    }

    pub fn delete_app(&self, slug: &str, name: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM apps WHERE environment_slug = ?1 AND name = ?2",
            params![slug, name],
        )?;
        Ok(())
    }

    fn ensure_default_apps(&self, slug: &str) -> Result<()> {
        let seeded_key = format!("apps.seeded.{slug}");
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let already_seeded: Option<String> = tx
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![&seeded_key],
                |row| row.get(0),
            )
            .optional()?;
        if already_seeded.is_some() {
            return Ok(());
        }

        let document_json: Option<String> = tx
            .query_row(
                "SELECT document FROM environments WHERE slug = ?1",
                params![slug],
                |row| row.get(0),
            )
            .optional()?;
        let Some(document_json) = document_json else {
            anyhow::bail!("unknown environment {slug}");
        };
        let document: EnvironmentDocument = serde_json::from_str(&document_json)?;

        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM apps WHERE environment_slug = ?1",
            params![slug],
            |row| row.get(0),
        )?;
        let timestamp = now();
        if count == 0 {
            let provider = infer_database_provider(&document.database.url);
            let db_settings = serde_json::to_string(&serde_json::json!({
                "provider": provider,
                "url": document.database.url,
                "username": document.database.username,
                "passwordRef": document.database.password_ref,
                "readOnly": true,
                "backup": {
                    "enabled": false,
                    "intervalHours": 24,
                    "retention": 7,
                    "beforeDeploy": false,
                    "encrypt": false
                }
            }))?;
            tx.execute(
                r#"INSERT OR IGNORE INTO apps
                   (id, environment_slug, name, kind, provider, settings, created_at, updated_at)
                   VALUES (?1, ?2, 'main', 'database', ?3, ?4, ?5, ?5)"#,
                params![
                    uuid::Uuid::new_v4().to_string(),
                    slug,
                    provider,
                    db_settings,
                    &timestamp
                ],
            )?;
            for (name, component) in &document.components {
                let mut env_map = serde_json::Map::new();
                for (key, value) in &component.config {
                    if key != "healthPath" {
                        env_map.insert(key.clone(), value.clone());
                    }
                }
                let health_path = component
                    .config
                    .get("healthPath")
                    .and_then(|value| value.as_str())
                    .unwrap_or("/");
                let channel = match component.channel.unwrap_or(document.channel) {
                    crate::domain::Channel::Preview => "preview",
                    crate::domain::Channel::Stable => "stable",
                };
                let app_settings = serde_json::to_string(&serde_json::json!({
                    "releaseSource": "default",
                    "channel": channel,
                    "version": component.version,
                    "contextPath": format!("/{slug}/{name}/"),
                    "deployment": "blue-green",
                    "healthPath": health_path,
                    "env": env_map,
                    "secrets": []
                }))?;
                tx.execute(
                    r#"INSERT OR IGNORE INTO apps
                       (id, environment_slug, name, kind, provider, settings, created_at, updated_at)
                       VALUES (?1, ?2, ?3, 'process', NULL, ?4, ?5, ?5)"#,
                    params![uuid::Uuid::new_v4().to_string(), slug, name, app_settings, &timestamp],
                )?;
            }
        } else {
            // One-time backfill for previously seeded apps whose env was empty while
            // component.config had keys (F-05 migration).
            let mut stmt = tx.prepare(
                "SELECT name, settings FROM apps WHERE environment_slug = ?1 AND kind IN ('process', 'static')",
            )?;
            let existing_apps: Vec<(String, String)> = stmt
                .query_map(params![slug], |row| Ok((row.get(0)?, row.get(1)?)))?
                .filter_map(Result::ok)
                .collect();
            drop(stmt);
            for (name, raw_settings) in existing_apps {
                let Some(component) = document.components.get(&name) else {
                    continue;
                };
                if component.config.is_empty() {
                    continue;
                }
                let Ok(mut settings) = serde_json::from_str::<serde_json::Value>(&raw_settings)
                else {
                    continue;
                };
                let env_empty = settings
                    .get("env")
                    .and_then(|v| v.as_object())
                    .map(|m| m.is_empty())
                    .unwrap_or(true);
                if env_empty {
                    let mut env_map = serde_json::Map::new();
                    for (key, value) in &component.config {
                        if key != "healthPath" {
                            env_map.insert(key.clone(), value.clone());
                        }
                    }
                    if let Some(obj) = settings.as_object_mut() {
                        if !env_map.is_empty() {
                            obj.insert("env".into(), serde_json::Value::Object(env_map));
                        }
                        if let Some(hp) =
                            component.config.get("healthPath").and_then(|v| v.as_str())
                        {
                            obj.insert(
                                "healthPath".into(),
                                serde_json::Value::String(hp.to_string()),
                            );
                        }
                        let updated = serde_json::to_string(&settings)?;
                        tx.execute(
                            "UPDATE apps SET settings = ?3, updated_at = ?4 WHERE environment_slug = ?1 AND name = ?2",
                            params![slug, name, updated, &timestamp],
                        )?;
                    }
                }
            }
        }

        tx.execute(
            "INSERT INTO settings (key, value) VALUES (?1, '1') ON CONFLICT(key) DO UPDATE SET value = '1'",
            params![&seeded_key],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn get_backup_policy(&self, slug: &str) -> Result<Option<BackupPolicyRecord>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT enabled, interval_hours, retention, before_deploy, upload, last_backup_at, encrypt FROM backup_policy WHERE slug = ?1",
                params![slug],
                |row| {
                    Ok(BackupPolicyRecord {
                        policy: BackupPolicy {
                            enabled: row.get::<_, i64>(0)? != 0,
                            interval_hours: row.get::<_, i64>(1)? as u64,
                            retention: row.get::<_, i64>(2)? as usize,
                            before_deploy: row.get::<_, i64>(3)? != 0,
                            encrypt: row.get::<_, i64>(6)? != 0,
                        },
                        last_backup_at: row.get(5)?,
                        unlocked: false,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn set_backup_policy(&self, slug: &str, policy: &BackupPolicy) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"INSERT INTO backup_policy
                 (slug, enabled, interval_hours, retention, before_deploy, encrypt, upload, last_backup_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, NULL)
               ON CONFLICT(slug) DO UPDATE SET
                 enabled = excluded.enabled,
                 interval_hours = excluded.interval_hours,
                 retention = excluded.retention,
                 before_deploy = excluded.before_deploy,
                 encrypt = excluded.encrypt,
                 upload = 0"#,
            params![
                slug,
                policy.enabled as i64,
                policy.interval_hours as i64,
                policy.retention as i64,
                policy.before_deploy as i64,
                policy.encrypt as i64
            ],
        )?;
        Ok(())
    }

    pub fn set_last_backup(&self, slug: &str, at: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE backup_policy SET last_backup_at = ?2 WHERE slug = ?1",
            params![slug, at],
        )?;
        Ok(())
    }

    pub fn replace_maintenance(&self, slug: &str, windows: &[MaintenanceWindow]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let transaction = conn.transaction()?;
        transaction.execute("DELETE FROM maintenance WHERE slug = ?1", params![slug])?;
        for window in windows {
            transaction.execute(
                "INSERT INTO maintenance (slug, id, starts_at, ends_at, message, allowed_ips) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    slug,
                    window.id,
                    window.starts_at,
                    window.ends_at,
                    window.message,
                    serde_json::to_string(&window.allowed_ips)?
                ],
            )?;
        }
        transaction.commit()?;
        Ok(())
    }

    pub fn list_maintenance(&self, slug: &str) -> Result<Vec<MaintenanceWindow>> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare(
            "SELECT id, starts_at, ends_at, message, allowed_ips FROM maintenance WHERE slug = ?1 ORDER BY starts_at",
        )?;
        let rows = statement.query_map(params![slug], |row| {
            let allowed: String = row.get(4)?;
            Ok(MaintenanceWindow {
                id: row.get(0)?,
                starts_at: row.get(1)?,
                ends_at: row.get(2)?,
                message: row.get(3)?,
                allowed_ips: serde_json::from_str(&allowed).unwrap_or_default(),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn set_compat(
        &self,
        slug: &str,
        component: &str,
        schema_version: u32,
        min_schema_version: u32,
        max_schema_version: u32,
        rollback_safe: bool,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"INSERT INTO component_compat
                 (slug, component, schema_version, min_schema_version, max_schema_version, rollback_safe, updated_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
               ON CONFLICT(slug, component) DO UPDATE SET
                 schema_version = excluded.schema_version,
                 min_schema_version = excluded.min_schema_version,
                 max_schema_version = excluded.max_schema_version,
                 rollback_safe = excluded.rollback_safe,
                 updated_at = excluded.updated_at"#,
            params![
                slug,
                component,
                schema_version,
                min_schema_version,
                max_schema_version,
                rollback_safe as i64,
                now()
            ],
        )?;
        Ok(())
    }

    pub fn get_compat(&self, slug: &str, component: &str) -> Result<Option<ComponentCompat>> {
        let conn = self.conn.lock().unwrap();
        let compat = conn
            .query_row(
                "SELECT schema_version, min_schema_version, max_schema_version, rollback_safe FROM component_compat WHERE slug = ?1 AND component = ?2",
                params![slug, component],
                |row| {
                    Ok(ComponentCompat {
                        schema_version: row.get(0)?,
                        min_schema_version: row.get(1)?,
                        max_schema_version: row.get(2)?,
                        rollback_safe: row.get::<_, i64>(3)? != 0,
                    })
                },
            )
            .optional()?;
        Ok(compat)
    }

    pub fn clear_compat(&self, slug: &str, component: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM component_compat WHERE slug = ?1 AND component = ?2",
            params![slug, component],
        )?;
        Ok(())
    }

    pub fn set_previous(&self, slug: &str, component: &str, artifact_dir: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"INSERT INTO component_previous (slug, component, artifact_dir)
               VALUES (?1, ?2, ?3)
               ON CONFLICT(slug, component) DO UPDATE SET artifact_dir = excluded.artifact_dir"#,
            params![slug, component, artifact_dir],
        )?;
        Ok(())
    }

    pub fn get_previous(&self, slug: &str, component: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        let value = conn
            .query_row(
                "SELECT artifact_dir FROM component_previous WHERE slug = ?1 AND component = ?2",
                params![slug, component],
                |row| row.get(0),
            )
            .optional()?;
        Ok(value)
    }

    pub fn clear_previous(&self, slug: &str, component: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM component_previous WHERE slug = ?1 AND component = ?2",
            params![slug, component],
        )?;
        Ok(())
    }

    pub fn update_component_state(
        &self,
        slug: &str,
        component: &str,
        state: ComponentState,
        health: Option<&str>,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE components SET state = ?3, health = ?4 WHERE slug = ?1 AND component = ?2",
            params![slug, component, state.as_str(), health],
        )?;
        Ok(())
    }

    pub fn append_event(&self, event: &AuditEvent) -> Result<()> {
        let details = event
            .details
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"INSERT INTO events
               (slug, actor, category, severity, kind, message, details, source_ip,
                user_agent, method, path, status, launcher_version, created_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)"#,
            params![
                event.slug,
                event.actor,
                event.category,
                event.severity,
                event.kind,
                event.message,
                details,
                event.source_ip,
                event.user_agent,
                event.method,
                event.path,
                event.status.map(i64::from),
                env!("CARGO_PKG_VERSION"),
                now(),
            ],
        )?;
        Ok(())
    }

    pub fn add_event(&self, slug: Option<&str>, kind: &str, message: &str) -> Result<()> {
        let mut event = AuditEvent::new("system", category_for_kind(kind), "info", kind, message);
        event.slug = slug.map(str::to_string);
        self.append_event(&event)
    }

    pub fn list_events(&self, limit: usize) -> Result<Vec<StoredEvent>> {
        self.list_event_history(limit, None, None, None)
    }

    pub fn list_event_history(
        &self,
        limit: usize,
        before: Option<i64>,
        category: Option<&str>,
        severity: Option<&str>,
    ) -> Result<Vec<StoredEvent>> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare(
            r#"SELECT id, slug, kind, message, created_at, actor, category, severity,
                      details, source_ip, user_agent, method, path, status, launcher_version
               FROM events
               WHERE (?1 IS NULL OR id < ?1)
                 AND (?2 IS NULL OR category = ?2)
                 AND (?3 IS NULL OR severity = ?3)
               ORDER BY id DESC
               LIMIT ?4"#,
        )?;
        let rows =
            statement.query_map(params![before, category, severity, limit as i64], |row| {
                Ok(StoredEvent {
                    id: row.get(0)?,
                    slug: row.get(1)?,
                    kind: row.get(2)?,
                    message: row.get(3)?,
                    created_at: row.get(4)?,
                    actor: row.get(5)?,
                    category: row.get(6)?,
                    severity: row.get(7)?,
                    details: row.get(8)?,
                    source_ip: row.get(9)?,
                    user_agent: row.get(10)?,
                    method: row.get(11)?,
                    path: row.get(12)?,
                    status: row.get(13)?,
                    launcher_version: row.get(14)?,
                })
            })?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    pub fn event_count(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        let count = conn
            .query_row("SELECT COUNT(*) FROM events", [], |row| row.get(0))
            .optional()?
            .unwrap_or(0);
        Ok(count)
    }

    pub fn begin_runtime(&self, pid: u32) -> Result<Option<RuntimeState>> {
        let previous = self.runtime_state()?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"INSERT INTO launcher_runtime
               (id, started_at, stopped_at, pid, version, clean_shutdown)
               VALUES (1, ?1, NULL, ?2, ?3, 0)
               ON CONFLICT(id) DO UPDATE SET
                 started_at = excluded.started_at,
                 stopped_at = NULL,
                 pid = excluded.pid,
                 version = excluded.version,
                 clean_shutdown = 0"#,
            params![now(), i64::from(pid), env!("CARGO_PKG_VERSION")],
        )?;
        Ok(previous)
    }

    pub fn finish_runtime(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE launcher_runtime SET stopped_at = ?1, clean_shutdown = 1 WHERE id = 1",
            params![now()],
        )?;
        Ok(())
    }

    pub fn runtime_state(&self) -> Result<Option<RuntimeState>> {
        let conn = self.conn.lock().unwrap();
        Ok(conn
            .query_row(
                "SELECT started_at, stopped_at, pid, version, clean_shutdown FROM launcher_runtime WHERE id = 1",
                [],
                |row| {
                    Ok(RuntimeState {
                        started_at: row.get(0)?,
                        stopped_at: row.get(1)?,
                        pid: row.get(2)?,
                        version: row.get(3)?,
                        clean_shutdown: row.get::<_, i64>(4)? != 0,
                    })
                },
            )
            .optional()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Channel, Database, DatabaseMode};
    use std::collections::BTreeMap;

    fn document(slug: &str) -> EnvironmentDocument {
        EnvironmentDocument {
            schema_version: "1".into(),
            slug: slug.into(),
            display_name: None,
            client: "site".into(),
            channel: Channel::Stable,
            require_tags: vec![],
            database: Database {
                mode: DatabaseMode::External,
                url: "jdbc:postgresql://db:5432/site".into(),
                username: "site".into(),
                password_ref: "site-db".into(),
            },
            components: BTreeMap::new(),
        }
    }

    #[test]
    fn persists_environments_across_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("launcher.db");
        {
            let store = Store::open(&path).unwrap();
            store
                .insert_environment(&document("site-prod"), DesiredState::Running)
                .unwrap();
            store
                .add_event(Some("site-prod"), "created", "environment created")
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        let environments = store.list_environments().unwrap();
        assert_eq!(environments.len(), 1);
        assert_eq!(environments[0].slug, "site-prod");
        assert_eq!(environments[0].desired_state, DesiredState::Running);
        assert_eq!(store.event_count().unwrap(), 1);
    }

    #[test]
    fn cascade_deletes_components() {
        let store = Store::open_in_memory().unwrap();
        store
            .insert_environment(&document("site-prod"), DesiredState::Stopped)
            .unwrap();
        store
            .upsert_component(&ComponentRuntime {
                slug: "site-prod".into(),
                component: "app".into(),
                enabled: true,
                version: Some("3.4.0".into()),
                artifact_dir: None,
                port: None,
                pid: None,
                state: ComponentState::Stopped,
                health: None,
                started_at: None,
            })
            .unwrap();
        assert_eq!(store.list_components("site-prod").unwrap().len(), 1);
        store.delete_environment("site-prod").unwrap();
        assert_eq!(store.list_components("site-prod").unwrap().len(), 0);
    }
}
