use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::domain::{Database, DatabaseMode};
use crate::store::AppRecord;

const MAX_QUERY_ROWS: usize = 500;
const MAX_QUERY_BYTES: usize = 1024 * 1024;
const DEFAULT_QUERY_TIMEOUT_SECONDS: u64 = 60;

pub fn database(app: &AppRecord) -> Result<Database> {
    let settings = &app.settings;
    let url = settings
        .get("url")
        .and_then(|value| value.as_str())
        .map(str::to_string)
        .or_else(|| build_url(app));
    let Some(mut url) = url else {
        bail!("database app {} has no url", app.name);
    };
    let provider = app
        .provider
        .as_deref()
        .or_else(|| settings.get("provider").and_then(|value| value.as_str()))
        .unwrap_or("");
    if provider == "sqlite" && !url.starts_with("jdbc:sqlite:") {
        url = format!("jdbc:sqlite:{url}");
    }
    let username = settings
        .get("username")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .to_string();
    let password_ref = settings
        .get("passwordRef")
        .and_then(|value| value.as_str())
        .unwrap_or(&app.name)
        .to_string();
    Ok(Database {
        mode: DatabaseMode::External,
        url,
        username,
        password_ref,
    })
}

fn build_url(app: &AppRecord) -> Option<String> {
    let settings = &app.settings;
    let provider = app
        .provider
        .as_deref()
        .or_else(|| settings.get("provider").and_then(|value| value.as_str()))
        .unwrap_or("postgresql");
    let host = settings.get("host")?.as_str()?;
    let database = settings.get("database")?.as_str()?;
    let port = settings
        .get("port")
        .and_then(|value| value.as_u64())
        .unwrap_or(match provider {
            "postgresql" => 5432,
            "mysql" => 3306,
            "mssql" => 1433,
            "oracle" => 1521,
            _ => 0,
        });
    match provider {
        "postgresql" => Some(format!("jdbc:postgresql://{host}:{port}/{database}")),
        "mysql" => Some(format!("jdbc:mysql://{host}:{port}/{database}")),
        "mssql" => Some(format!(
            "jdbc:sqlserver://{host}:{port};databaseName={database}"
        )),
        "oracle" => Some(format!("jdbc:oracle:thin:@//{host}:{port}/{database}")),
        "sqlite" => Some(format!("jdbc:sqlite:{database}")),
        _ => None,
    }
}

fn query_timeout() -> Duration {
    let seconds = std::env::var("NEOSCO_QUERY_TIMEOUT_SECONDS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_QUERY_TIMEOUT_SECONDS);
    Duration::from_secs(seconds)
}

pub async fn query_async(
    app: &AppRecord,
    password: Option<&str>,
    sql: &str,
    read_only: bool,
    base_dir: &Path,
) -> Result<String> {
    let sql = sql.trim();
    if sql.is_empty() {
        bail!("query is empty");
    }
    let normalized_sql = if read_only {
        validate_read_only_sql(sql)?
    } else {
        sql.to_string()
    };
    let database = database(app)?;
    let provider = provider(app);
    let timeout = query_timeout();
    if let Some(path) = crate::backup::sqlite_file(&database.url) {
        let path: PathBuf = if path.is_absolute() {
            path
        } else {
            base_dir.join(path)
        };
        let handle =
            tokio::task::spawn_blocking(move || sqlite_query(&path, &normalized_sql, read_only));
        return match tokio::time::timeout(timeout, handle).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => bail!("SQLite query task failed: {error}"),
            Err(_) => bail!("query timed out after {}s", timeout.as_secs()),
        };
    }
    match provider.as_str() {
        "postgresql" => {
            postgres_query(&database, password, &normalized_sql, read_only, timeout).await
        }
        "mysql" => mysql_query(&database, password, &normalized_sql, read_only, timeout).await,
        "mssql" => mssql_query(&database, password, &normalized_sql, read_only, timeout).await,
        "oracle" => oracle_query(&database, password, &normalized_sql, read_only, timeout).await,
        other => bail!("query is not supported for provider {other}"),
    }
}

/// Validates that `sql` is a single read-only statement with no embedded
/// semicolons outside string literals, quoted identifiers, or comments.
/// Returns the trimmed statement without a trailing semicolon.
pub fn validate_read_only_sql(sql: &str) -> Result<String> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut index = 0usize;
    let mut first_token_start: Option<usize> = None;
    let mut first_token_end: Option<usize> = None;
    let mut semicolon_pos: Option<usize> = None;

    while index < len {
        let ch = bytes[index];
        // Line comment --
        if ch == b'-' && index + 1 < len && bytes[index + 1] == b'-' {
            index += 2;
            while index < len && bytes[index] != b'\n' {
                index += 1;
            }
            continue;
        }
        // Block comment /* ... */
        if ch == b'/' && index + 1 < len && bytes[index + 1] == b'*' {
            index += 2;
            let mut closed = false;
            while index + 1 < len {
                if bytes[index] == b'*' && bytes[index + 1] == b'/' {
                    index += 2;
                    closed = true;
                    break;
                }
                index += 1;
            }
            if !closed {
                bail!("unterminated SQL block comment");
            }
            continue;
        }
        // Whitespace
        if ch.is_ascii_whitespace() {
            index += 1;
            continue;
        }
        // Any non-whitespace/non-comment token after a semicolon means multiple statements
        if semicolon_pos.is_some() {
            bail!("read-only mode allows only a single SQL statement");
        }
        // Single-quoted string literal
        if ch == b'\'' {
            if first_token_start.is_none() {
                bail!("read-only mode only allows SELECT, WITH, SHOW, DESCRIBE, and EXPLAIN");
            }
            index += 1;
            let mut closed = false;
            while index < len {
                if bytes[index] == b'\'' {
                    if index + 1 < len && bytes[index + 1] == b'\'' {
                        index += 2;
                        continue;
                    }
                    index += 1;
                    closed = true;
                    break;
                }
                index += 1;
            }
            if !closed {
                bail!("unterminated SQL string literal");
            }
            continue;
        }
        // Double-quoted identifier
        if ch == b'"' {
            if first_token_start.is_none() {
                bail!("read-only mode only allows SELECT, WITH, SHOW, DESCRIBE, and EXPLAIN");
            }
            index += 1;
            let mut closed = false;
            while index < len {
                if bytes[index] == b'"' {
                    if index + 1 < len && bytes[index + 1] == b'"' {
                        index += 2;
                        continue;
                    }
                    index += 1;
                    closed = true;
                    break;
                }
                index += 1;
            }
            if !closed {
                bail!("unterminated SQL quoted identifier");
            }
            continue;
        }
        // PostgreSQL dollar-quoted string ($tag$...$tag$)
        if ch == b'$' {
            if let Some((tag_len, close_pos)) = scan_dollar_quote(sql, index) {
                if first_token_start.is_none() {
                    bail!("read-only mode only allows SELECT, WITH, SHOW, DESCRIBE, and EXPLAIN");
                }
                index = close_pos + tag_len;
                continue;
            }
        }
        // Semicolon
        if ch == b';' {
            semicolon_pos = Some(index);
            index += 1;
            continue;
        }
        // Capture leading keyword
        if first_token_start.is_none() {
            let start = index;
            while index < len && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_') {
                index += 1;
            }
            first_token_start = Some(start);
            first_token_end = Some(index);
            if start == index {
                index += 1;
            }
            continue;
        }
        index += 1;
    }

    let (Some(start), Some(end)) = (first_token_start, first_token_end) else {
        bail!("query is empty");
    };
    let keyword = sql[start..end].to_ascii_lowercase();
    if !matches!(
        keyword.as_str(),
        "select" | "with" | "show" | "describe" | "desc" | "explain"
    ) {
        bail!("read-only mode only allows SELECT, WITH, SHOW, DESCRIBE, and EXPLAIN");
    }

    let body = match semicolon_pos {
        Some(pos) => sql[..pos].trim(),
        None => sql.trim(),
    };
    Ok(body.to_string())
}

fn scan_dollar_quote(sql: &str, start: usize) -> Option<(usize, usize)> {
    let rest = &sql[start..];
    let bytes = rest.as_bytes();
    if bytes.first() != Some(&b'$') {
        return None;
    }
    let mut end_tag = 1usize;
    while end_tag < bytes.len()
        && (bytes[end_tag].is_ascii_alphanumeric() || bytes[end_tag] == b'_')
    {
        end_tag += 1;
    }
    if end_tag >= bytes.len() || bytes[end_tag] != b'$' {
        return None;
    }
    let tag = &rest[..=end_tag];
    let after_open = start + tag.len();
    let rel_close = sql[after_open..].find(tag)?;
    Some((tag.len(), after_open + rel_close))
}

fn provider(app: &AppRecord) -> String {
    app.provider
        .clone()
        .or_else(|| {
            app.settings
                .get("provider")
                .and_then(|value| value.as_str())
                .map(str::to_string)
        })
        .unwrap_or_else(
            || match app.settings.get("url").and_then(|value| value.as_str()) {
                Some(url) if url.starts_with("jdbc:postgresql:") => "postgresql".into(),
                Some(url) if url.starts_with("jdbc:mysql:") => "mysql".into(),
                Some(url) if url.starts_with("jdbc:sqlserver:") => "mssql".into(),
                Some(url) if url.starts_with("jdbc:oracle:") => "oracle".into(),
                Some(url) if url.starts_with("jdbc:sqlite:") => "sqlite".into(),
                _ => "unknown".into(),
            },
        )
}

fn sqlite_query(path: &Path, sql: &str, read_only: bool) -> Result<String> {
    let flags = if read_only {
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
    } else {
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
    };
    let connection = rusqlite::Connection::open_with_flags(path, flags)?;
    let mut statement = connection.prepare(sql)?;
    let columns: Vec<String> = statement
        .column_names()
        .iter()
        .map(|value| value.to_string())
        .collect();
    let mut rows = statement.query([])?;
    let mut output = String::new();
    output.push_str(&columns.join("\t"));
    output.push('\n');
    let mut count = 0usize;
    while let Some(row) = rows.next()? {
        let mut values = Vec::new();
        for index in 0..columns.len() {
            let value = row.get_ref(index)?;
            values.push(match value {
                rusqlite::types::ValueRef::Null => "NULL".to_string(),
                rusqlite::types::ValueRef::Integer(value) => value.to_string(),
                rusqlite::types::ValueRef::Real(value) => value.to_string(),
                rusqlite::types::ValueRef::Text(value) => {
                    String::from_utf8_lossy(value).into_owned()
                }
                rusqlite::types::ValueRef::Blob(value) => format!("<{} bytes>", value.len()),
            });
        }
        let line = values.join("\t");
        if output.len() + line.len() + 1 > MAX_QUERY_BYTES {
            output.push_str("... truncated at 1 MiB\n");
            break;
        }
        output.push_str(&line);
        output.push('\n');
        count += 1;
        if count >= MAX_QUERY_ROWS {
            output.push_str("... truncated at 500 rows\n");
            break;
        }
    }
    Ok(output)
}

fn truncate_query_output(raw: &str) -> String {
    let mut output = String::new();
    let mut rows = 0usize;
    for (index, line) in raw.lines().enumerate() {
        // Treat line 0 as header; count up to MAX_QUERY_ROWS data rows after it.
        if index > 0 {
            if rows >= MAX_QUERY_ROWS {
                output.push_str("... truncated at 500 rows\n");
                return output;
            }
            rows += 1;
        }
        if output.len() + line.len() + 1 > MAX_QUERY_BYTES {
            output.push_str("... truncated at 1 MiB\n");
            return output;
        }
        output.push_str(line);
        output.push('\n');
    }
    output
}

async fn postgres_query(
    database: &Database,
    password: Option<&str>,
    sql: &str,
    read_only: bool,
    timeout: Duration,
) -> Result<String> {
    let (host, port, name) = postgres_target(&database.url)?;
    let program = std::env::var("NEOSCO_PSQL").unwrap_or_else(|_| "psql".to_string());
    let mut command = Command::new(program);
    command.kill_on_drop(true);
    command.args([
        "-X",
        "-q",
        "-A",
        "-F",
        "\t",
        "-P",
        "footer=off",
        "-h",
        &host,
        "-p",
        &port,
        "-U",
        &database.username,
        "-d",
        &name,
        "-v",
        "ON_ERROR_STOP=1",
    ]);
    if let Some(password) = password {
        command.env("PGPASSWORD", password);
    }
    let script = if read_only {
        format!("BEGIN TRANSACTION READ ONLY;\n{sql};\nROLLBACK;\n")
    } else {
        format!("{sql}\n")
    };
    run_command_with_stdin(command, Some(script), timeout, "psql").await
}

async fn mysql_query(
    database: &Database,
    password: Option<&str>,
    sql: &str,
    read_only: bool,
    timeout: Duration,
) -> Result<String> {
    let (host, port, name) = mysql_target(&database.url)?;
    let program = std::env::var("NEOSCO_MYSQL").unwrap_or_else(|_| "mysql".to_string());
    let mut command = Command::new(program);
    command.kill_on_drop(true);
    command.args([
        "--batch",
        "--raw",
        "--host",
        &host,
        "--port",
        &port,
        "--user",
        &database.username,
        "--database",
        &name,
    ]);
    if let Some(password) = password {
        command.env("MYSQL_PWD", password);
    }
    let script = if read_only {
        format!(
            "SET SESSION TRANSACTION READ ONLY;\nSTART TRANSACTION READ ONLY;\n{sql};\nROLLBACK;\n"
        )
    } else {
        format!("{sql}\n")
    };
    run_command_with_stdin(command, Some(script), timeout, "mysql").await
}

async fn mssql_query(
    database: &Database,
    password: Option<&str>,
    sql: &str,
    _read_only: bool,
    timeout: Duration,
) -> Result<String> {
    let (host, port, name) = mssql_target(&database.url)?;
    let program = std::env::var("NEOSCO_SQLCMD").unwrap_or_else(|_| "sqlcmd".to_string());
    let mut command = Command::new(program);
    command.kill_on_drop(true);
    command.args([
        "-S",
        &format!("{host},{port}"),
        "-U",
        &database.username,
        "-d",
        &name,
        "-Q",
        sql,
        "-h",
        "-1",
        "-W",
        "-s",
        "\t",
    ]);
    if let Some(password) = password {
        command.env("SQLCMDPASSWORD", password);
    }
    run_command_with_stdin(command, None, timeout, "sqlcmd").await
}

async fn oracle_query(
    database: &Database,
    password: Option<&str>,
    sql: &str,
    _read_only: bool,
    timeout: Duration,
) -> Result<String> {
    let (host, port, name) = oracle_target(&database.url)?;
    let program = std::env::var("NEOSCO_SQLPLUS").unwrap_or_else(|_| "sqlplus".to_string());
    let mut command = Command::new(program);
    command.kill_on_drop(true);
    command.args(["-S", "-L", "/nolog"]);
    let trimmed = sql.trim();
    let terminated = if trimmed.ends_with(';') || trimmed.ends_with('/') {
        trimmed.to_string()
    } else {
        format!("{trimmed};")
    };
    let script = format!(
        "WHENEVER SQLERROR EXIT SQL.SQLCODE\nCONNECT {}/{}@//{host}:{port}/{name}\nSET PAGESIZE 50000\nSET FEEDBACK OFF\nSET HEADING ON\nSET LINESIZE 32767\n{terminated}\nEXIT\n",
        database.username,
        password.unwrap_or("")
    );
    run_command_with_stdin(command, Some(script), timeout, "sqlplus").await
}

async fn run_command_with_stdin(
    mut command: Command,
    stdin_payload: Option<String>,
    timeout: Duration,
    label: &str,
) -> Result<String> {
    if stdin_payload.is_some() {
        command.stdin(Stdio::piped());
    } else {
        command.stdin(Stdio::null());
    }
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().with_context(|| format!("run {label}"))?;
    if let Some(payload) = stdin_payload {
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(payload.as_bytes()).await?;
            stdin.shutdown().await?;
        }
    }
    let output = match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(result) => result?,
        Err(_) => bail!("{label} timed out after {}s", timeout.as_secs()),
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = if stderr.trim().is_empty() {
            String::from_utf8_lossy(&output.stdout).into_owned()
        } else {
            stderr.into_owned()
        };
        bail!("database client failed: {detail}");
    }
    Ok(truncate_query_output(&String::from_utf8_lossy(
        &output.stdout,
    )))
}

fn postgres_target(url: &str) -> Result<(String, String, String)> {
    target(url, "jdbc:postgresql://", "5432", true)
}
fn mysql_target(url: &str) -> Result<(String, String, String)> {
    target(url, "jdbc:mysql://", "3306", true)
}
fn mssql_target(url: &str) -> Result<(String, String, String)> {
    let rest = url
        .strip_prefix("jdbc:sqlserver://")
        .ok_or_else(|| anyhow::anyhow!("invalid SQL Server URL"))?;
    let authority = rest.split(';').next().unwrap_or(rest);
    let database = rest
        .split("databaseName=")
        .nth(1)
        .and_then(|value| value.split(';').next())
        .unwrap_or("");
    let (host, port) = split_host_port(authority, "1433");
    if host.is_empty() || database.is_empty() {
        bail!("invalid SQL Server URL");
    }
    Ok((host, port, database.to_string()))
}
fn oracle_target(url: &str) -> Result<(String, String, String)> {
    let rest = url
        .strip_prefix("jdbc:oracle:thin:@//")
        .or_else(|| url.strip_prefix("jdbc:oracle:thin:@"))
        .ok_or_else(|| anyhow::anyhow!("invalid Oracle URL"))?;
    let (authority, database) = rest
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("Oracle URL must include a service name"))?;
    let (host, port) = split_host_port(authority, "1521");
    if host.is_empty() || database.is_empty() {
        bail!("invalid Oracle URL");
    }
    Ok((host, port, database.to_string()))
}

fn target(
    url: &str,
    prefix: &str,
    default_port: &str,
    _database_required: bool,
) -> Result<(String, String, String)> {
    let rest = url
        .strip_prefix(prefix)
        .ok_or_else(|| anyhow::anyhow!("invalid database URL"))?
        .split('?')
        .next()
        .unwrap_or_default();
    let (authority, database) = rest
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("database URL must include a database name"))?;
    let (host, port) = split_host_port(authority, default_port);
    if host.is_empty() || database.is_empty() {
        bail!("invalid database URL");
    }
    Ok((host, port, database.to_string()))
}

fn split_host_port(authority: &str, default_port: &str) -> (String, String) {
    match authority.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|character| character.is_ascii_digit()) => {
            (host.to_string(), port.to_string())
        }
        _ => (authority.to_string(), default_port.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_read_only_sql_and_blocks_multi_statement_escapes() {
        assert_eq!(
            validate_read_only_sql("  -- comment\nSELECT 1; ").unwrap(),
            "-- comment\nSELECT 1"
        );
        assert_eq!(
            validate_read_only_sql("/* block */ SELECT 'a;b'").unwrap(),
            "/* block */ SELECT 'a;b'"
        );
        assert!(validate_read_only_sql("SELECT $$semi;colon$$;").is_ok());
        assert!(validate_read_only_sql("SELECT 1; COMMIT; DROP TABLE users;").is_err());
        assert!(validate_read_only_sql("SELECT 1; DELETE FROM users").is_err());
        assert!(validate_read_only_sql("INSERT INTO t VALUES (1)").is_err());
        assert!(validate_read_only_sql("-- hi\nDELETE FROM t").is_err());
    }

    #[test]
    fn truncates_large_query_output_at_500_rows() {
        let mut raw = String::from("col\n");
        for i in 0..600 {
            raw.push_str(&format!("row-{i}\n"));
        }
        let truncated = truncate_query_output(&raw);
        assert!(truncated.contains("... truncated at 500 rows"));
        assert!(!truncated.contains("row-500"));
        assert!(truncated.contains("row-499"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mssql_and_oracle_queries_keep_passwords_out_of_argv() {
        use std::os::unix::fs::PermissionsExt;

        let _env_guard = crate::ENV_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let mssql_argv_log = dir.path().join("mssql-argv.log");
        let oracle_argv_log = dir.path().join("oracle-argv.log");
        let stdin_log = dir.path().join("stdin.log");
        let fake_sqlcmd = dir.path().join("sqlcmd");
        std::fs::write(
            &fake_sqlcmd,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > \"{}\"\nprintf 'env=%s\\n' \"$SQLCMDPASSWORD\"\n",
                mssql_argv_log.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_sqlcmd, std::fs::Permissions::from_mode(0o755)).unwrap();

        let fake_sqlplus = dir.path().join("sqlplus");
        std::fs::write(
            &fake_sqlplus,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > \"{}\"\ncat > \"{}\"\nprintf 'OK\\n'\n",
                oracle_argv_log.display(),
                stdin_log.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_sqlplus, std::fs::Permissions::from_mode(0o755)).unwrap();

        std::env::set_var("NEOSCO_SQLCMD", &fake_sqlcmd);
        let mssql_db = Database {
            mode: DatabaseMode::External,
            url: "jdbc:sqlserver://localhost:1433;databaseName=app".into(),
            username: "sa".into(),
            password_ref: "pw".into(),
        };
        let out = mssql_query(
            &mssql_db,
            Some("super-secret-mssql"),
            "SELECT 1",
            true,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(out.contains("env=super-secret-mssql"));
        let recorded_argv = std::fs::read_to_string(&mssql_argv_log).unwrap();
        assert!(!recorded_argv.contains("super-secret-mssql"));
        assert!(!recorded_argv.contains("-P"));
        std::env::remove_var("NEOSCO_SQLCMD");

        std::env::set_var("NEOSCO_SQLPLUS", &fake_sqlplus);
        let oracle_db = Database {
            mode: DatabaseMode::External,
            url: "jdbc:oracle:thin:@//localhost:1521/ORCL".into(),
            username: "scott".into(),
            password_ref: "pw".into(),
        };
        let out = oracle_query(
            &oracle_db,
            Some("super-secret-oracle"),
            "SELECT 1 FROM dual",
            true,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert!(out.contains("OK"));
        let recorded_argv = std::fs::read_to_string(&oracle_argv_log).unwrap();
        assert!(!recorded_argv.contains("super-secret-oracle"));
        assert!(
            recorded_argv.contains("/nolog"),
            "argv was: {recorded_argv}"
        );
        let recorded_stdin = std::fs::read_to_string(&stdin_log).unwrap();
        assert!(recorded_stdin.contains("CONNECT scott/super-secret-oracle@//localhost:1521/ORCL"));
        assert!(recorded_stdin.contains("WHENEVER SQLERROR EXIT SQL.SQLCODE"));
        std::env::remove_var("NEOSCO_SQLPLUS");
    }
}
