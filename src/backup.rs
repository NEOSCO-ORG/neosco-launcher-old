use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::domain::Database;

const DEFAULT_BACKUP_TIMEOUT_SECONDS: u64 = 1800;

/// Returns true only for database providers whose backup requires stopping
/// attached application components (embedded H2 file copy). PostgreSQL,
/// MySQL, SQLite (online VACUUM INTO), SQL Server, and Oracle are online-safe.
pub fn requires_component_stop_for_backup(url: &str) -> bool {
    h2_file(url).is_some()
}

fn backup_timeout() -> Duration {
    let seconds = std::env::var("NEOSCO_BACKUP_TIMEOUT_SECONDS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_BACKUP_TIMEOUT_SECONDS);
    Duration::from_secs(seconds)
}

pub async fn backup_async(
    database: Database,
    password: Option<String>,
    destination: PathBuf,
    base_dir: PathBuf,
) -> Result<()> {
    let timeout = backup_timeout();
    let handle = tokio::task::spawn_blocking(move || {
        backup(&database, password.as_deref(), &destination, &base_dir)
    });
    match tokio::time::timeout(timeout, handle).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => bail!("backup task failed: {error}"),
        Err(_) => bail!("backup timed out after {}s", timeout.as_secs()),
    }
}

pub async fn restore_async(
    database: Database,
    password: Option<String>,
    source: PathBuf,
    base_dir: PathBuf,
) -> Result<()> {
    let timeout = backup_timeout();
    let handle = tokio::task::spawn_blocking(move || {
        restore(&database, password.as_deref(), &source, &base_dir)
    });
    match tokio::time::timeout(timeout, handle).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => bail!("restore task failed: {error}"),
        Err(_) => bail!("restore timed out after {}s", timeout.as_secs()),
    }
}

pub fn sha256_file(path: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    std::io::copy(&mut file, &mut hasher)?;
    Ok(hex::encode(hasher.finalize()))
}

pub fn sqlite_file(url: &str) -> Option<PathBuf> {
    url.strip_prefix("jdbc:sqlite:")
        .or_else(|| url.strip_prefix("sqlite:"))
        .map(PathBuf::from)
}

pub fn h2_file(url: &str) -> Option<PathBuf> {
    let rest = url.strip_prefix("jdbc:h2:file:")?;
    let path = rest.split(';').next()?.trim();
    if path.is_empty() {
        return None;
    }
    Some(PathBuf::from(path))
}

pub fn backup_file_name(url: &str, slug: &str, stamp: &str) -> String {
    if h2_file(url).is_some() {
        format!("{stamp}-{slug}.mv.db.gz")
    } else if sqlite_file(url).is_some() {
        format!("{stamp}-{slug}.sqlite.gz")
    } else if url.starts_with("jdbc:mysql:") {
        format!("{stamp}-{slug}.mysql.sql.gz")
    } else if url.starts_with("jdbc:sqlserver:") {
        format!("{stamp}-{slug}.mssql.tar.gz")
    } else if url.starts_with("jdbc:oracle:") {
        format!("{stamp}-{slug}.oracle.dmp")
    } else {
        format!("{stamp}-{slug}.dump")
    }
}

pub fn backup(
    database: &Database,
    password: Option<&str>,
    destination: &Path,
    base_dir: &Path,
) -> Result<()> {
    if let Some(path) = h2_file(&database.url) {
        let path = resolve(path, base_dir);
        let source = h2_database_file(&path);
        if !source.is_file() {
            bail!("H2 database file {} is missing", source.display());
        }
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut input =
            File::open(&source).with_context(|| format!("open {}", source.display()))?;
        let output = File::create(destination)
            .with_context(|| format!("create {}", destination.display()))?;
        let mut encoder = GzEncoder::new(output, Compression::default());
        std::io::copy(&mut input, &mut encoder).with_context(|| {
            format!("compress {} to {}", source.display(), destination.display())
        })?;
        encoder.finish()?;
        return Ok(());
    }

    if let Some(path) = sqlite_file(&database.url) {
        let source = resolve(path, base_dir);
        if !source.is_file() {
            bail!("SQLite database file {} is missing", source.display());
        }
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // F-07: Use SQLite's online VACUUM INTO so live WAL databases back up
        // consistently without stopping running components.
        let snapshot = destination
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(format!(".sqlite-snap-{}", uuid::Uuid::new_v4()));
        let snapshot_result = (|| -> Result<()> {
            let conn = rusqlite::Connection::open_with_flags(
                &source,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .with_context(|| format!("open SQLite database {}", source.display()))?;
            conn.busy_timeout(Duration::from_secs(30))?;
            conn.execute("VACUUM INTO ?1", [snapshot.to_string_lossy().as_ref()])
                .with_context(|| format!("online SQLite snapshot of {}", source.display()))?;
            let mut input = File::open(&snapshot)?;
            let output = File::create(destination)?;
            let mut encoder = GzEncoder::new(output, Compression::default());
            std::io::copy(&mut input, &mut encoder)?;
            encoder.finish()?;
            Ok(())
        })();
        let _ = std::fs::remove_file(&snapshot);
        return snapshot_result;
    }

    if database.url.starts_with("jdbc:mysql:") {
        let (host, port, name) = mysql_target(&database.url)?;
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let program = std::env::var("NEOSCO_MYSQLDUMP").unwrap_or_else(|_| "mysqldump".to_string());
        let output = File::create(destination)?;
        let mut encoder = GzEncoder::new(output, Compression::default());
        let mut command = Command::new(program);
        command
            .args([
                "--single-transaction",
                "--skip-lock-tables",
                "--host",
                &host,
                "--port",
                &port,
                "--user",
                &database.username,
                "--databases",
                &name,
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(password) = password {
            command.env("MYSQL_PWD", password);
        }
        let mut child = command
            .spawn()
            .context("run mysqldump (is the MySQL client installed?)")?;
        std::io::copy(
            child.stdout.as_mut().context("mysqldump stdout")?,
            &mut encoder,
        )?;
        encoder.finish()?;
        let output = child.wait_with_output()?;
        if !output.status.success() {
            bail!(
                "mysqldump failed with {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return Ok(());
    }

    if database.url.starts_with("jdbc:postgresql://") {
        let (host, port, name) = postgres_target(&database.url)?;
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let program = std::env::var("NEOSCO_PG_DUMP").unwrap_or_else(|_| "pg_dump".to_string());
        let mut command = Command::new(program);
        command
            .args([
                "--format=custom",
                "--no-owner",
                "--no-acl",
                "--host",
                &host,
                "--port",
                &port,
                "--username",
                &database.username,
                "--dbname",
                &name,
                "--file",
            ])
            .arg(destination);
        if let Some(password) = password {
            command.env("PGPASSWORD", password);
        }
        let status = command
            .status()
            .context("run pg_dump (is the PostgreSQL client installed?)")?;
        if !status.success() {
            bail!("pg_dump failed with {status}");
        }
        return Ok(());
    }

    if database.url.starts_with("jdbc:sqlserver:") {
        return mssql_backup(database, password, destination);
    }

    if database.url.starts_with("jdbc:oracle:") {
        return oracle_backup(database, password, destination);
    }

    bail!("database backup is not supported for {}", database.url)
}

pub fn restore(
    database: &Database,
    password: Option<&str>,
    source: &Path,
    base_dir: &Path,
) -> Result<()> {
    if let Some(path) = h2_file(&database.url) {
        let path = resolve(path, base_dir);
        let target = h2_database_file(&path);
        if !source.is_file() {
            bail!("backup file {} is missing", source.display());
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let lock = path.with_extension("lock.db");
        let trace = path.with_extension("trace.db");
        let temp_target = target.with_file_name(format!(".h2-restore-{}", uuid::Uuid::new_v4()));
        use std::io::Read;
        let mut probe = File::open(source).with_context(|| format!("open {}", source.display()))?;
        let mut magic = [0u8; 2];
        let gzip = probe.read_exact(&mut magic).is_ok() && magic == [0x1f, 0x8b];
        drop(probe);
        let write_result = (|| -> Result<()> {
            if gzip {
                let input =
                    File::open(source).with_context(|| format!("open {}", source.display()))?;
                let mut decoder = GzDecoder::new(input);
                let mut output = File::create(&temp_target)
                    .with_context(|| format!("create {}", temp_target.display()))?;
                std::io::copy(&mut decoder, &mut output).with_context(|| {
                    format!("restore {} to {}", source.display(), target.display())
                })?;
                output.sync_all()?;
            } else {
                std::fs::copy(source, &temp_target).with_context(|| {
                    format!("restore {} to {}", source.display(), target.display())
                })?;
            }
            let _ = std::fs::remove_file(&lock);
            let _ = std::fs::remove_file(&trace);
            std::fs::rename(&temp_target, &target)
                .with_context(|| format!("rename restored H2 to {}", target.display()))?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = std::fs::remove_file(&temp_target);
        }
        return write_result;
    }

    if let Some(path) = sqlite_file(&database.url) {
        let target = resolve(path, base_dir);
        if !source.is_file() {
            bail!("backup file {} is missing", source.display());
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // F-23: Restore to a temp file, remove stale -wal/-shm files so SQLite cannot
        // replay old WAL frames over restored data, then atomically rename into place.
        let temp_target =
            target.with_file_name(format!(".sqlite-restore-{}", uuid::Uuid::new_v4()));
        use std::io::Read;
        let mut probe = File::open(source).with_context(|| format!("open {}", source.display()))?;
        let mut magic = [0u8; 2];
        let gzip = probe.read_exact(&mut magic).is_ok() && magic == [0x1f, 0x8b];
        drop(probe);
        let write_result = (|| -> Result<()> {
            if gzip {
                let input = File::open(source)?;
                let mut decoder = GzDecoder::new(input);
                let mut output = File::create(&temp_target)?;
                std::io::copy(&mut decoder, &mut output)?;
                output.sync_all()?;
            } else {
                std::fs::copy(source, &temp_target)?;
            }
            let wal = PathBuf::from(format!("{}-wal", target.display()));
            let shm = PathBuf::from(format!("{}-shm", target.display()));
            let _ = std::fs::remove_file(&wal);
            let _ = std::fs::remove_file(&shm);
            std::fs::rename(&temp_target, &target)
                .with_context(|| format!("rename restored SQLite to {}", target.display()))?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = std::fs::remove_file(&temp_target);
        }
        return write_result;
    }

    if database.url.starts_with("jdbc:mysql:") {
        let (host, port, name) = mysql_target(&database.url)?;
        let program = std::env::var("NEOSCO_MYSQL").unwrap_or_else(|_| "mysql".to_string());
        let mut command = Command::new(program);
        command.args([
            "--host",
            &host,
            "--port",
            &port,
            "--user",
            &database.username,
            &name,
        ]);
        if let Some(password) = password {
            command.env("MYSQL_PWD", password);
        }
        command.stdin(Stdio::piped());
        let mut child = command
            .spawn()
            .context("run mysql (is the MySQL client installed?)")?;
        let mut stdin = child.stdin.take().context("mysql stdin")?;
        let input = File::open(source)?;
        let mut decoder = GzDecoder::new(input);
        std::io::copy(&mut decoder, &mut stdin)?;
        drop(stdin);
        let status = child.wait()?;
        if !status.success() {
            bail!("mysql restore failed with {status}");
        }
        return Ok(());
    }

    if database.url.starts_with("jdbc:postgresql://") {
        let (host, port, name) = postgres_target(&database.url)?;
        let program =
            std::env::var("NEOSCO_PG_RESTORE").unwrap_or_else(|_| "pg_restore".to_string());
        let mut command = Command::new(program);
        command.args([
            "--clean",
            "--if-exists",
            "--no-owner",
            "--no-acl",
            "--host",
            &host,
            "--port",
            &port,
            "--username",
            &database.username,
            "--dbname",
            &name,
        ]);
        command.arg(source);
        if let Some(password) = password {
            command.env("PGPASSWORD", password);
        }
        let status = command
            .status()
            .context("run pg_restore (is the PostgreSQL client installed?)")?;
        if !status.success() {
            bail!("pg_restore failed with {status}");
        }
        return Ok(());
    }

    if database.url.starts_with("jdbc:sqlserver:") {
        return mssql_restore(database, password, source);
    }

    if database.url.starts_with("jdbc:oracle:") {
        return oracle_restore(database, password, source);
    }

    bail!("database restore is not supported for {}", database.url)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MssqlManifest {
    provider: String,
    database: String,
    tables: Vec<MssqlTableFile>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MssqlTableFile {
    table: String,
    file: String,
}

fn mssql_backup(database: &Database, password: Option<&str>, destination: &Path) -> Result<()> {
    let (host, port, name) = mssql_target(&database.url)?;
    let parent = destination
        .parent()
        .ok_or_else(|| anyhow::anyhow!("backup destination has no parent"))?;
    std::fs::create_dir_all(parent)?;
    let work = parent.join(format!(".mssql-backup-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&work)?;
    let result = (|| -> Result<()> {
        let tables = mssql_tables(&host, &port, &name, database, password)?;
        if tables.is_empty() {
            bail!("SQL Server database {name} has no user tables to back up");
        }
        let bcp = std::env::var("NEOSCO_BCP").unwrap_or_else(|_| "bcp".to_string());
        let mut files = Vec::new();
        for (index, table) in tables.iter().enumerate() {
            let file = format!("table-{index}.bcp");
            mssql_bcp(
                &bcp,
                &host,
                &port,
                &name,
                database,
                password,
                table,
                "out",
                &work.join(&file),
            )?;
            files.push(MssqlTableFile {
                table: table.clone(),
                file,
            });
        }
        let manifest = MssqlManifest {
            provider: "mssql".into(),
            database: name.clone(),
            tables: files,
        };
        let manifest_path = work.join("manifest.json");
        std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
        let archive = File::create(destination)
            .with_context(|| format!("create {}", destination.display()))?;
        let encoder = GzEncoder::new(archive, Compression::default());
        let mut builder = tar::Builder::new(encoder);
        for table in &manifest.tables {
            builder
                .append_path_with_name(work.join(&table.file), &table.file)
                .with_context(|| format!("archive table {}", table.table))?;
        }
        builder.append_path_with_name(&manifest_path, "manifest.json")?;
        let encoder = builder.into_inner().context("finish SQL Server archive")?;
        encoder.finish()?;
        Ok(())
    })();
    let _ = std::fs::remove_dir_all(&work);
    result
}

fn mssql_restore(database: &Database, password: Option<&str>, source: &Path) -> Result<()> {
    let (host, port, name) = mssql_target(&database.url)?;
    let parent = source
        .parent()
        .ok_or_else(|| anyhow::anyhow!("backup source has no parent"))?;
    let work = parent.join(format!(".mssql-restore-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&work)?;
    let result = (|| -> Result<()> {
        crate::archive::extract_tar_gz(source, &work)?;
        let manifest: MssqlManifest = serde_json::from_slice(
            &std::fs::read(work.join("manifest.json")).context("read SQL Server manifest")?,
        )
        .context("parse SQL Server manifest")?;
        if manifest.provider != "mssql" {
            bail!("backup is not a SQL Server data archive");
        }
        let sqlcmd = std::env::var("NEOSCO_SQLCMD").unwrap_or_else(|_| "sqlcmd".to_string());
        let bcp = std::env::var("NEOSCO_BCP").unwrap_or_else(|_| "bcp".to_string());
        let mut qualified_tables = Vec::with_capacity(manifest.tables.len());
        for table in &manifest.tables {
            if table.file.contains('/')
                || table.file.contains('\\')
                || table.file.contains("..")
                || table.table.trim().is_empty()
            {
                bail!("invalid SQL Server backup manifest entry");
            }
            qualified_tables.push((mssql_quote_table(&table.table), table.file.clone()));
        }
        // F-23: Disable constraints across all tables, clear with TRUNCATE/DELETE
        // fallback, bulk-insert preserving identity & nulls (-E -k), then re-enable.
        for (qualified, _) in &qualified_tables {
            mssql_sqlcmd(
                &sqlcmd,
                &host,
                &port,
                &name,
                database,
                password,
                &format!("SET NOCOUNT ON; ALTER TABLE {qualified} NOCHECK CONSTRAINT ALL;"),
            )?;
        }
        for (qualified, file) in &qualified_tables {
            mssql_sqlcmd(
                &sqlcmd,
                &host,
                &port,
                &name,
                database,
                password,
                &format!(
                    "SET NOCOUNT ON; BEGIN TRY TRUNCATE TABLE {qualified}; END TRY BEGIN CATCH DELETE FROM {qualified}; END CATCH;"
                ),
            )?;
            mssql_bcp(
                &bcp,
                &host,
                &port,
                &name,
                database,
                password,
                qualified,
                "in",
                &work.join(file),
            )?;
        }
        for (qualified, _) in &qualified_tables {
            mssql_sqlcmd(
                &sqlcmd,
                &host,
                &port,
                &name,
                database,
                password,
                &format!(
                    "SET NOCOUNT ON; ALTER TABLE {qualified} WITH CHECK CHECK CONSTRAINT ALL;"
                ),
            )?;
        }
        Ok(())
    })();
    let _ = std::fs::remove_dir_all(&work);
    result
}

fn mssql_tables(
    host: &str,
    port: &str,
    name: &str,
    database: &Database,
    password: Option<&str>,
) -> Result<Vec<String>> {
    let sqlcmd = std::env::var("NEOSCO_SQLCMD").unwrap_or_else(|_| "sqlcmd".to_string());
    let output = mssql_sqlcmd(
        &sqlcmd,
        host,
        port,
        name,
        database,
        password,
        "SET NOCOUNT ON; SELECT s.name + '.' + t.name FROM sys.tables t JOIN sys.schemas s ON t.schema_id = s.schema_id WHERE t.is_ms_shipped = 0 ORDER BY 1;",
    )?;
    let mut tables = Vec::new();
    for line in output.lines() {
        let table = line.trim();
        if table.is_empty() || table.starts_with('(') {
            continue;
        }
        if !tables.iter().any(|existing| existing == table) {
            tables.push(table.to_string());
        }
    }
    Ok(tables)
}

fn mssql_sqlcmd(
    program: &str,
    host: &str,
    port: &str,
    name: &str,
    database: &Database,
    password: Option<&str>,
    sql: &str,
) -> Result<String> {
    let mut command = Command::new(program);
    command.args([
        "-S",
        &format!("{host},{port}"),
        "-U",
        &database.username,
        "-d",
        name,
        "-h",
        "-1",
        "-W",
        "-Q",
        sql,
    ]);
    if let Some(password) = password {
        command.env("SQLCMDPASSWORD", password);
    }
    let output = command
        .output()
        .with_context(|| format!("run {program} (is the SQL Server client installed?)"))?;
    if !output.status.success() {
        bail!(
            "sqlcmd failed with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[allow(clippy::too_many_arguments)]
fn mssql_bcp(
    program: &str,
    host: &str,
    port: &str,
    name: &str,
    database: &Database,
    password: Option<&str>,
    table: &str,
    direction: &str,
    file: &Path,
) -> Result<()> {
    let mut command = Command::new(program);
    command.args([
        table,
        direction,
        &file.to_string_lossy(),
        "-S",
        &format!("{host},{port}"),
        "-U",
        &database.username,
        "-d",
        name,
        "-n",
        "-b",
        "10000",
    ]);
    if direction == "in" {
        command.args(["-E", "-k"]);
    }
    if let Some(password) = password {
        command.env("SQLCMDPASSWORD", password);
    }
    let output = command
        .output()
        .with_context(|| format!("run {program} (is the SQL Server bcp client installed?)"))?;
    if !output.status.success() {
        bail!(
            "bcp {direction} {table} failed with {}: {}{}",
            output.status,
            String::from_utf8_lossy(&output.stderr),
            String::from_utf8_lossy(&output.stdout)
        );
    }
    Ok(())
}

fn mssql_quote_table(table: &str) -> String {
    let (schema, name) = table.split_once('.').unwrap_or(("dbo", table));
    format!(
        "[{}].[{}]",
        schema.replace(']', "]]"),
        name.replace(']', "]]")
    )
}

fn write_private_file(path: &Path, content: &str) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(content.as_bytes())?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, content)?;
    }
    Ok(())
}

fn oracle_backup(database: &Database, password: Option<&str>, destination: &Path) -> Result<()> {
    let (host, port, service) = oracle_target(&database.url)?;
    let password = password
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("Oracle password is required for exp"))?;
    let program = std::env::var("NEOSCO_EXP").unwrap_or_else(|_| "exp".to_string());
    let log = destination.with_extension("exp.log");
    let parfile = destination
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!(".exp-par-{}", uuid::Uuid::new_v4()));
    let par_contents = format!(
        "userid={}/{}@//{host}:{port}/{service}\nfile={}\nlog={}\nconsistent=y\nstatistics=none\ncompress=n\n",
        database.username,
        password,
        destination.display(),
        log.display()
    );
    write_private_file(&parfile, &par_contents)?;
    let status = Command::new(&program)
        .arg(format!("parfile={}", parfile.display()))
        .status()
        .with_context(|| format!("run {program} (is the Oracle export client installed?)"));
    let _ = std::fs::remove_file(&parfile);
    let _ = std::fs::remove_file(&log);
    let status = status?;
    if !oracle_status_ok(status) {
        bail!("{program} failed with {status}");
    }
    Ok(())
}

fn oracle_restore(database: &Database, password: Option<&str>, source: &Path) -> Result<()> {
    let (host, port, service) = oracle_target(&database.url)?;
    let password = password
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("Oracle password is required for imp"))?;
    let program = std::env::var("NEOSCO_IMP").unwrap_or_else(|_| "imp".to_string());
    let log = source.with_extension("imp.log");
    let parfile = source
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!(".imp-par-{}", uuid::Uuid::new_v4()));
    let par_contents = format!(
        "userid={}/{}@//{host}:{port}/{service}\nfile={}\nlog={}\nignore=y\ncommit=y\n",
        database.username,
        password,
        source.display(),
        log.display()
    );
    write_private_file(&parfile, &par_contents)?;
    let status = Command::new(&program)
        .arg(format!("parfile={}", parfile.display()))
        .status()
        .with_context(|| format!("run {program} (is the Oracle import client installed?)"));
    let _ = std::fs::remove_file(&parfile);
    let _ = std::fs::remove_file(&log);
    let status = status?;
    if !oracle_status_ok(status) {
        bail!("{program} failed with {status}");
    }
    Ok(())
}

/// Oracle export/import exit code 5 means completed with warnings.
fn oracle_status_ok(status: std::process::ExitStatus) -> bool {
    status.success() || status.code() == Some(5)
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
    let (authority, service) = rest
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("Oracle URL must include a service name"))?;
    let (host, port) = split_host_port(authority, "1521");
    if host.is_empty() || service.is_empty() {
        bail!("invalid Oracle URL");
    }
    Ok((host, port, service.to_string()))
}

fn split_host_port(authority: &str, default_port: &str) -> (String, String) {
    match authority.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|character| character.is_ascii_digit()) => {
            (host.to_string(), port.to_string())
        }
        _ => (authority.to_string(), default_port.to_string()),
    }
}

fn resolve(path: PathBuf, base_dir: &Path) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        base_dir.join(path)
    }
}

fn h2_database_file(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    if text.ends_with(".mv.db") {
        path.to_path_buf()
    } else {
        PathBuf::from(format!("{text}.mv.db"))
    }
}

fn postgres_target(url: &str) -> Result<(String, String, String)> {
    let rest = url
        .strip_prefix("jdbc:postgresql://")
        .ok_or_else(|| anyhow::anyhow!("invalid PostgreSQL URL"))?;
    let rest = rest.split('?').next().unwrap_or(rest);
    let (authority, database) = rest
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("PostgreSQL URL must include a database name"))?;
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|character| character.is_ascii_digit()) => {
            (host.to_string(), port.to_string())
        }
        _ => (authority.to_string(), "5432".to_string()),
    };
    if host.is_empty() || database.is_empty() {
        bail!("invalid PostgreSQL URL");
    }
    Ok((host, port, database.to_string()))
}

fn mysql_target(url: &str) -> Result<(String, String, String)> {
    let rest = url
        .strip_prefix("jdbc:mysql://")
        .ok_or_else(|| anyhow::anyhow!("invalid MySQL URL"))?;
    let rest = rest.split('?').next().unwrap_or(rest);
    let (authority, database) = rest
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("MySQL URL must include a database name"))?;
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|character| character.is_ascii_digit()) => {
            (host.to_string(), port.to_string())
        }
        _ => (authority.to_string(), "3306".to_string()),
    };
    if host.is_empty() || database.is_empty() {
        bail!("invalid MySQL URL");
    }
    Ok((host, port, database.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::DatabaseMode;

    fn h2_database(path: &Path) -> Database {
        Database {
            mode: DatabaseMode::External,
            url: format!("jdbc:h2:file:{};MODE=PostgreSQL", path.display()),
            username: "sa".into(),
            password_ref: "db".into(),
        }
    }

    #[test]
    fn parses_h2_and_postgres_targets() {
        assert_eq!(
            h2_file("jdbc:h2:file:/tmp/neosco;MODE=PostgreSQL"),
            Some(PathBuf::from("/tmp/neosco"))
        );
        assert_eq!(
            postgres_target("jdbc:postgresql://db.internal:5433/site_prod?sslmode=require")
                .unwrap(),
            ("db.internal".into(), "5433".into(), "site_prod".into())
        );
        assert_eq!(
            postgres_target("jdbc:postgresql://db/site").unwrap(),
            ("db".into(), "5432".into(), "site".into())
        );
        assert_eq!(
            sqlite_file("jdbc:sqlite:/tmp/site.db"),
            Some(PathBuf::from("/tmp/site.db"))
        );
        assert_eq!(
            mysql_target("jdbc:mysql://db:3307/site").unwrap(),
            ("db".into(), "3307".into(), "site".into())
        );
    }

    #[cfg(unix)]
    fn executable(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, body).unwrap();
        let mut permissions = std::fs::metadata(path).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(path, permissions).unwrap();
    }

    #[test]
    fn names_sqlserver_and_oracle_backups() {
        assert_eq!(
            backup_file_name(
                "jdbc:sqlserver://db;databaseName=site",
                "site",
                "20260101T000000Z"
            ),
            "20260101T000000Z-site.mssql.tar.gz"
        );
        assert_eq!(
            backup_file_name(
                "jdbc:oracle:thin:@//db:1521/site",
                "site",
                "20260101T000000Z"
            ),
            "20260101T000000Z-site.oracle.dmp"
        );
        assert_eq!(
            mssql_quote_table("sales.orders"),
            "[sales].[orders]".to_string()
        );
        assert_eq!(
            mssql_target("jdbc:sqlserver://db.internal:1444;databaseName=site;encrypt=false")
                .unwrap(),
            ("db.internal".into(), "1444".into(), "site".into())
        );
        assert_eq!(
            oracle_target("jdbc:oracle:thin:@//db.internal:1522/site").unwrap(),
            ("db.internal".into(), "1522".into(), "site".into())
        );
    }

    #[cfg(unix)]
    #[test]
    fn backs_up_and_restores_sqlserver_tables_with_bcp() {
        let _env_guard = crate::ENV_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let directory = tempfile::tempdir().unwrap();
        let sqlcmd_argv = directory.path().join("sqlcmd-argv.log");
        let sqlcmd = directory.path().join("fake-sqlcmd.sh");
        executable(
            &sqlcmd,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\ncase \" $* \" in\n  *sys.tables*) printf 'dbo.users\\ndbo.orders\\n' ;;\nesac\nexit 0\n",
                sqlcmd_argv.display()
            ),
        );
        let in_log = directory.path().join("bcp-in.log");
        let bcp_argv = directory.path().join("bcp-argv.log");
        let bcp = directory.path().join("fake-bcp.sh");
        executable(
            &bcp,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nif [ \"$2\" = out ]; then printf 'data-for-%s' \"$1\" > \"$3\"; else printf '%s ' \"$1\" >> '{}'; cat \"$3\" >> '{}'; printf '\\n' >> '{}'; fi\nexit 0\n",
                bcp_argv.display(),
                in_log.display(),
                in_log.display(),
                in_log.display()
            ),
        );
        std::env::set_var("NEOSCO_SQLCMD", &sqlcmd);
        std::env::set_var("NEOSCO_BCP", &bcp);
        let db = Database {
            mode: DatabaseMode::External,
            url: "jdbc:sqlserver://db.internal:1433;databaseName=site".into(),
            username: "sa".into(),
            password_ref: "site-db".into(),
        };
        let backup_file = directory.path().join("site.mssql.tar.gz");
        backup(&db, Some("secret-mssql-pw"), &backup_file, directory.path()).unwrap();
        assert!(backup_file.is_file());
        let inspect = directory.path().join("inspect");
        std::fs::create_dir_all(&inspect).unwrap();
        crate::archive::extract_tar_gz(&backup_file, &inspect).unwrap();
        let manifest: MssqlManifest =
            serde_json::from_slice(&std::fs::read(inspect.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(manifest.provider, "mssql");
        assert_eq!(manifest.tables.len(), 2);
        assert_eq!(
            std::fs::read_to_string(inspect.join("table-0.bcp")).unwrap(),
            "data-for-dbo.users"
        );

        std::fs::write(&in_log, "").unwrap();
        restore(&db, Some("secret-mssql-pw"), &backup_file, directory.path()).unwrap();
        let log = std::fs::read_to_string(&in_log).unwrap();
        assert!(log.contains("[dbo].[users] data-for-dbo.users"), "{log}");
        assert!(log.contains("[dbo].[orders] data-for-dbo.orders"), "{log}");
        // F-22 & F-23: password never in argv; bcp in passes -E -k; constraints disabled/re-enabled.
        let bcp_args = std::fs::read_to_string(&bcp_argv).unwrap();
        let sql_args = std::fs::read_to_string(&sqlcmd_argv).unwrap();
        assert!(!bcp_args.contains("secret-mssql-pw"), "{bcp_args}");
        assert!(!sql_args.contains("secret-mssql-pw"), "{sql_args}");
        assert!(bcp_args.contains(" -E -k"), "{bcp_args}");
        assert!(sql_args.contains("NOCHECK CONSTRAINT ALL"), "{sql_args}");
        assert!(
            sql_args.contains("WITH CHECK CHECK CONSTRAINT ALL"),
            "{sql_args}"
        );
        std::env::remove_var("NEOSCO_SQLCMD");
        std::env::remove_var("NEOSCO_BCP");
    }

    #[cfg(unix)]
    #[test]
    fn backs_up_and_restores_oracle_with_exp_and_imp() {
        let directory = tempfile::tempdir().unwrap();
        let exp_argv = directory.path().join("exp-argv.log");
        let exp = directory.path().join("fake-exp.sh");
        executable(
            &exp,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > '{}'\npar=\"\"\nfor arg in \"$@\"; do case \"$arg\" in parfile=*) par=\"${{arg#parfile=}}\" ;; esac; done\nfile=\"$(sed -n 's/^file=//p' \"$par\")\"\nprintf 'oracle-data' > \"$file\"\nexit 0\n",
                exp_argv.display()
            ),
        );
        let imp_log = directory.path().join("imp.log");
        let imp_argv = directory.path().join("imp-argv.log");
        let imp = directory.path().join("fake-imp.sh");
        executable(
            &imp,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > '{}'\npar=\"\"\nfor arg in \"$@\"; do case \"$arg\" in parfile=*) par=\"${{arg#parfile=}}\" ;; esac; done\nfile=\"$(sed -n 's/^file=//p' \"$par\")\"\nprintf '%s' \"$file\" > '{}'\nexit 0\n",
                imp_argv.display(),
                imp_log.display()
            ),
        );
        std::env::set_var("NEOSCO_EXP", &exp);
        std::env::set_var("NEOSCO_IMP", &imp);
        let db = Database {
            mode: DatabaseMode::External,
            url: "jdbc:oracle:thin:@//db.internal:1521/site".into(),
            username: "site".into(),
            password_ref: "site-db".into(),
        };
        let backup_file = directory.path().join("site.oracle.dmp");
        backup(&db, Some("secret-ora-pw"), &backup_file, directory.path()).unwrap();
        assert_eq!(
            std::fs::read_to_string(&backup_file).unwrap(),
            "oracle-data"
        );
        restore(&db, Some("secret-ora-pw"), &backup_file, directory.path()).unwrap();
        assert_eq!(
            std::fs::read_to_string(&imp_log).unwrap(),
            backup_file.display().to_string()
        );
        // F-22: password never appears in exp/imp argv.
        assert!(!std::fs::read_to_string(&exp_argv)
            .unwrap()
            .contains("secret-ora-pw"));
        assert!(!std::fs::read_to_string(&imp_argv)
            .unwrap()
            .contains("secret-ora-pw"));
        std::env::remove_var("NEOSCO_EXP");
        std::env::remove_var("NEOSCO_IMP");
    }

    #[test]
    fn sqlite_online_backup_and_wal_cleaning_restore() {
        let directory = tempfile::tempdir().unwrap();
        let db_file = directory.path().join("app.sqlite");
        let conn = rusqlite::Connection::open(&db_file).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE items(v TEXT); INSERT INTO items VALUES ('v1');",
        )
        .unwrap();
        let db = Database {
            mode: DatabaseMode::External,
            url: format!("jdbc:sqlite:{}", db_file.display()),
            username: "".into(),
            password_ref: "db".into(),
        };
        let backup_file = directory.path().join("snap.sqlite.gz");
        // Back up while connection is still open in WAL mode!
        backup(&db, None, &backup_file, directory.path()).unwrap();
        conn.execute("INSERT INTO items VALUES ('v2')", []).unwrap();
        drop(conn);
        // Leave a stale -wal file around to verify restore removes it.
        let wal = PathBuf::from(format!("{}-wal", db_file.display()));
        std::fs::write(&wal, b"stale wal bytes").unwrap();
        restore(&db, None, &backup_file, directory.path()).unwrap();
        assert!(!wal.exists(), "stale -wal file must be removed on restore");
        let conn = rusqlite::Connection::open(&db_file).unwrap();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }
    #[test]
    fn backs_up_and_restores_h2_file() {
        let directory = tempfile::tempdir().unwrap();
        let db = h2_database(&directory.path().join("data"));
        let file = directory.path().join("data.mv.db");
        std::fs::write(&file, b"original").unwrap();
        let backup_file = directory.path().join("backup.mv.db.gz");
        backup(&db, None, &backup_file, directory.path()).unwrap();
        std::fs::write(&file, b"changed").unwrap();
        restore(&db, None, &backup_file, directory.path()).unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"original");
    }
}
