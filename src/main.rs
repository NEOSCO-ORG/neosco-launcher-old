use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Result};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use clap::{Parser, Subcommand};
use rand::RngCore;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use neosco_launcher::release::ReleaseClient;
use neosco_launcher::store::Store;
use neosco_launcher::supervisor::Supervisor;

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum AuthMode {
    None,
    Password,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum PublicStatusArg {
    Full,
    Minimal,
    Off,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Inspect or change environment port blocks.
    Port {
        #[command(subcommand)]
        action: PortAction,
    },
    /// Check the listener, state, directories, ports, and release settings.
    Doctor,
}

#[derive(Debug, Subcommand)]
enum PortAction {
    /// List blocks, active ports, and conflicts.
    List,
    /// Check one block (defaults to the start of the range).
    Check {
        #[arg(long)]
        base: Option<u16>,
    },
    /// Assign a block to an environment. The environment must be stopped.
    Set {
        #[arg(long)]
        slug: String,
        #[arg(long)]
        base: u16,
    },
    /// Release an environment's block; it is allocated again on next start.
    Free {
        #[arg(long)]
        slug: String,
    },
}

#[derive(Debug, Parser)]
#[command(name = "neosco-launcher", version, about = "Neosco Launcher")]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(
        long,
        env = "NEOSCO_LAUNCHER_LISTEN",
        default_value = "127.0.0.1:8080",
        global = true
    )]
    listen: String,
    #[arg(
        long,
        env = "NEOSCO_LAUNCHER_STATE",
        default_value = "./data/launcher.db",
        global = true
    )]
    state: PathBuf,
    #[arg(
        long,
        env = "NEOSCO_LAUNCHER_ARTIFACTS",
        default_value = "./data/artifacts",
        global = true
    )]
    artifacts: PathBuf,
    #[arg(
        long,
        env = "NEOSCO_LAUNCHER_LOGS",
        default_value = "./data/logs",
        global = true
    )]
    logs: PathBuf,
    #[arg(long, env = "NEOSCO_PROXY_KEY", global = true)]
    proxy_key: Option<String>,
    #[arg(
        long,
        env = "NEOSCO_PUBLIC_SCHEME",
        default_value = "http",
        global = true
    )]
    public_scheme: String,
    #[arg(long, env = "NEOSCO_RELEASE_URL")]
    release_url: Option<String>,
    #[arg(long, env = "NEOSCO_RELEASE_REPO")]
    release_repo: Option<String>,
    #[arg(long, env = "NEOSCO_RELEASE_TOKEN")]
    release_token: Option<String>,
    #[arg(long, env = "NEOSCO_LAUNCHER_DRAIN_SECONDS", default_value = "2")]
    drain_seconds: u64,
    #[arg(long, env = "NEOSCO_LAUNCHER_CHECK_UPDATE", default_value_t = false)]
    check_launcher_update: bool,
    #[arg(long, env = "NEOSCO_LAUNCHER_UPDATE", default_value_t = false)]
    update_launcher: bool,
    #[arg(long, env = "NEOSCO_LAUNCHER_ROLLBACK", default_value_t = false)]
    rollback_launcher: bool,
    #[arg(long, env = "NEOSCO_LAUNCHER_ALLOW_DOWNGRADE", default_value_t = false)]
    allow_downgrade: bool,
    #[arg(
        long,
        env = "NEOSCO_LAUNCHER_UPDATE_REPO",
        default_value = "NEOSCO-ORG/neosco-launcher"
    )]
    update_repo: String,
    #[arg(
        long,
        env = "NEOSCO_LAUNCHER_UPDATE_CHANNEL",
        default_value = "stable",
        value_parser = ["stable", "preview"]
    )]
    update_channel: String,
    #[arg(long, env = "NEOSCO_TLS_CERT")]
    tls_cert: Option<PathBuf>,
    #[arg(long, env = "NEOSCO_TLS_KEY")]
    tls_key: Option<PathBuf>,
    #[arg(long, env = "NEOSCO_LAUNCHER_ADMIN_TOKEN")]
    admin_token: Option<String>,
    #[arg(long, env = "NEOSCO_LAUNCHER_ADDRESS_FILE")]
    address_file: Option<PathBuf>,
    /// `password` enables the first-run setup and sign-in screen; `none` keeps
    /// the control API open (use only on loopback).
    #[arg(long, env = "NEOSCO_LAUNCHER_AUTH", default_value = "none")]
    auth: AuthMode,
    #[arg(long, env = "NEOSCO_ALLOW_INSECURE_NO_AUTH", default_value_t = false)]
    allow_insecure_no_auth: bool,
    #[arg(long, env = "NEOSCO_LAUNCHER_SETUP_TOKEN")]
    setup_token: Option<String>,
    #[arg(long, env = "NEOSCO_PUBLIC_STATUS", default_value = "full")]
    public_status: PublicStatusArg,
    #[arg(long, env = "NEOSCO_TRUSTED_PROXIES", default_value = "")]
    trusted_proxies: String,
    #[arg(
        long,
        env = "NEOSCO_PORT_RANGE",
        default_value = "20000-20999",
        global = true
    )]
    port_range: String,
    #[arg(
        long,
        env = "NEOSCO_PORT_BLOCK_SIZE",
        default_value_t = 8,
        global = true
    )]
    port_block_size: u16,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    if let Some(command) = &args.command {
        match command {
            Command::Port { action } => run_port_action(&args, action)?,
            Command::Doctor => run_doctor(&args)?,
        }
        return Ok(());
    }
    if let Some(token) = &args.admin_token {
        if token.is_empty()
            || !token
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || "-._~".contains(character))
        {
            return Err(anyhow::anyhow!(
                "NEOSCO_LAUNCHER_ADMIN_TOKEN may contain only letters, digits, -, ., _, ~"
            ));
        }
    }

    if args.rollback_launcher {
        let exe = std::env::current_exe()?;
        neosco_launcher::launcher_update::rollback(&exe)?;
        if let Ok(store) = neosco_launcher::store::Store::open(&args.state) {
            let mut event = neosco_launcher::store::AuditEvent::new(
                "cli",
                "security",
                "info",
                "launcher.rolled_back",
                "launcher binary rolled back to previous version",
            );
            event.details = Some(serde_json::json!({
                "executable": exe.display().to_string(),
            }));
            let _ = store.append_event(&event);
        }
        println!("launcher rolled back to previous binary; restart the service to load it");
        return Ok(());
    }
    if args.check_launcher_update {
        let info = neosco_launcher::launcher_update::check(&args.update_repo, &args.update_channel)
            .await?;
        println!("{}", serde_json::to_string_pretty(&info)?);
        return Ok(());
    }
    if args.update_launcher {
        println!(
            "updating the launcher from GitHub release repository {}",
            args.update_repo
        );
        let outcome = neosco_launcher::launcher_update::run(
            &args.update_repo,
            &args.update_channel,
            args.allow_downgrade,
        )
        .await?;
        if outcome.already_current {
            println!("launcher is already at version {}", outcome.version);
            return Ok(());
        }
        if let Ok(store) = neosco_launcher::store::Store::open(&args.state) {
            let mut event = neosco_launcher::store::AuditEvent::new(
                "cli",
                "security",
                "info",
                "launcher.updated",
                format!(
                    "launcher updated to {} on channel {}",
                    outcome.version, args.update_channel
                ),
            );
            event.details = Some(serde_json::json!({
                "version": outcome.version,
                "channel": args.update_channel,
                "asset": outcome.asset,
                "sha256": outcome.sha256,
            }));
            let _ = store.append_event(&event);
        }
        println!(
            "launcher updated to {}; restart the service to load it",
            outcome.version
        );
        return Ok(());
    }

    let address: SocketAddr = args.listen.parse()?;
    let auth_required = args.auth == AuthMode::Password || args.admin_token.is_some();
    if !auth_required && !address.ip().is_loopback() && !args.allow_insecure_no_auth {
        bail!(
            "refusing to listen on non-loopback address {address} with --auth none; set --auth password, NEOSCO_LAUNCHER_ADMIN_TOKEN, or pass --allow-insecure-no-auth"
        );
    }

    let store = Arc::new(Store::open(&args.state)?);
    let _ = store.purge_expired_sessions();
    let master_key = load_master_key(&args.state.with_file_name("master.key"))?;
    let proxy_key = match args.proxy_key.clone() {
        Some(key) if !key.trim().is_empty() => {
            if key == "development-proxy-key" && !address.ip().is_loopback() {
                warn!("using literal development-proxy-key on a non-loopback listener");
            }
            key
        }
        _ => load_or_create_proxy_key(&args.state.with_file_name("proxy.key"))?,
    };
    let port_range =
        neosco_launcher::ports::PortRange::parse(&args.port_range, args.port_block_size)?;
    if let Some((eph_start, eph_end)) = port_range.overlaps_ephemeral() {
        warn!(
            range = %args.port_range,
            eph_start,
            eph_end,
            "NEOSCO_PORT_RANGE overlaps the host OS ephemeral port range"
        );
    }
    let cookie_secure = args.public_scheme == "https";
    let release = release_client(&args)?;
    let mut supervisor = Supervisor::new(
        store,
        args.artifacts,
        args.logs,
        proxy_key,
        args.public_scheme,
    )?
    .with_secret_key(master_key)
    .with_port_range(port_range);
    let has_env_release = release.is_some();
    if let Some(client) = release {
        supervisor = supervisor.with_release(client, args.drain_seconds);
        supervisor.release_env_override = true;
    }
    // Saved UI settings fill in when the environment does not provide a full
    // client. Individual environment variables still override them.
    if !has_env_release {
        if let Err(error) = supervisor.load_stored_release() {
            warn!(%error, "could not load saved release settings");
        }
    }
    if args.release_url.is_some() {
        supervisor.set_release_url(args.release_url.clone());
        supervisor.release_env_override = true;
    }
    supervisor.listen = args.listen.clone();
    let supervisor = Arc::new(supervisor);

    let previous_run = supervisor.store.begin_runtime(std::process::id())?;
    if let Some(previous) = previous_run {
        if !previous.clean_shutdown {
            let mut event = neosco_launcher::store::AuditEvent::new(
                "system",
                "security",
                "warn",
                "launcher.unclean_shutdown",
                "previous launcher run did not shut down cleanly",
            );
            event.details = Some(serde_json::json!({
                "startedAt": previous.started_at,
                "pid": previous.pid,
                "version": previous.version,
            }));
            supervisor.audit(event);
        }
    }
    let mut started = neosco_launcher::store::AuditEvent::new(
        "system",
        "security",
        "info",
        "launcher.started",
        format!(
            "launcher {} started on {}",
            env!("CARGO_PKG_VERSION"),
            args.listen
        ),
    );
    started.details = Some(serde_json::json!({
        "pid": std::process::id(),
        "listen": args.listen,
        "tls": args.tls_cert.is_some(),
    }));
    supervisor.audit(started);
    let _runtime_guard = RuntimeGuard {
        supervisor: supervisor.clone(),
    };

    supervisor.reconcile().await?;
    tokio::spawn(
        supervisor
            .clone()
            .monitor(std::time::Duration::from_secs(5)),
    );
    tokio::spawn(
        supervisor
            .clone()
            .backup_monitor(std::time::Duration::from_secs(300)),
    );

    let trusted_proxies: Vec<ipnet::IpNet> = args
        .trusted_proxies
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(neosco_launcher::domain::parse_network)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| anyhow::anyhow!(error))?;
    let public_status_mode = match args.public_status {
        PublicStatusArg::Full => neosco_launcher::api::PublicStatusMode::Full,
        PublicStatusArg::Minimal => neosco_launcher::api::PublicStatusMode::Minimal,
        PublicStatusArg::Off => neosco_launcher::api::PublicStatusMode::Off,
    };
    let app = neosco_launcher::api::build_app_with_options(
        supervisor.clone(),
        neosco_launcher::api::AppOptions {
            admin_token: args.admin_token.clone(),
            auth_required,
            cookie_secure,
            trusted_proxies,
            setup_token: args.setup_token.clone(),
            public_status: public_status_mode,
        },
    );
    info!(%address, tls = args.tls_cert.is_some(), "Neosco launcher listening");
    info!(
        "child processes are not stopped when the launcher exits; they are re-adopted on restart"
    );

    match (args.tls_cert, args.tls_key) {
        (Some(cert), Some(key)) => {
            if let Some(path) = &args.address_file {
                write_atomic(path, &address.to_string())?;
            }
            let _ = rustls::crypto::ring::default_provider().install_default();
            let config = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key).await?;
            let handle = axum_server::Handle::new();
            let shutdown_handle = handle.clone();
            tokio::spawn(async move {
                shutdown_signal().await;
                shutdown_handle.graceful_shutdown(Some(std::time::Duration::from_secs(30)));
            });
            axum_server::bind_rustls(address, config)
                .handle(handle)
                .serve(app.into_make_service_with_connect_info::<SocketAddr>())
                .await?;
        }
        (None, None) => {
            let listener = tokio::net::TcpListener::bind(address).await?;
            let local = listener.local_addr()?;
            if let Some(path) = &args.address_file {
                write_atomic(path, &local.to_string())?;
            }
            let mut listening = neosco_launcher::store::AuditEvent::new(
                "system",
                "security",
                "info",
                "launcher.listening",
                format!("launcher listening on {local}"),
            );
            listening.details = Some(serde_json::json!({ "address": local.to_string() }));
            supervisor.audit(listening);
            info!(%local, "Neosco launcher listening");
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(shutdown_signal())
            .await?;
        }
        _ => {
            return Err(anyhow::anyhow!(
                "NEOSCO_TLS_CERT and NEOSCO_TLS_KEY must be set together"
            ))
        }
    }

    Ok(())
}

struct RuntimeGuard {
    supervisor: Arc<Supervisor>,
}

impl Drop for RuntimeGuard {
    fn drop(&mut self) {
        let mut event = neosco_launcher::store::AuditEvent::new(
            "system",
            "security",
            "info",
            "launcher.stopped",
            "launcher stopped",
        );
        event.details = Some(serde_json::json!({ "pid": std::process::id() }));
        self.supervisor.audit(event);
        let _ = self.supervisor.store.finish_runtime();
    }
}

fn cli_supervisor(args: &Args) -> Result<Supervisor> {
    let store = Arc::new(Store::open(&args.state)?);
    let range = neosco_launcher::ports::PortRange::parse(&args.port_range, args.port_block_size)?;
    let proxy_key = args
        .proxy_key
        .clone()
        .unwrap_or_else(|| "cli-proxy-key".to_string());
    let mut supervisor = Supervisor::new(
        store,
        args.artifacts.clone(),
        args.logs.clone(),
        proxy_key,
        args.public_scheme.clone(),
    )?
    .with_port_range(range);
    supervisor.listen = args.listen.clone();
    Ok(supervisor)
}

fn run_port_action(args: &Args, action: &PortAction) -> Result<()> {
    let supervisor = cli_supervisor(args)?;
    match action {
        PortAction::List => {
            println!(
                "{}",
                serde_json::to_string_pretty(&supervisor.port_report()?)?
            );
        }
        PortAction::Check { base } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&supervisor.check_port_block(*base)?)?
            );
        }
        PortAction::Set { slug, base } => {
            supervisor.set_port_block(slug, Some(*base))?;
            println!(
                "{}",
                serde_json::to_string_pretty(&supervisor.port_report()?)?
            );
        }
        PortAction::Free { slug } => {
            supervisor.set_port_block(slug, None)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&supervisor.port_report()?)?
            );
        }
    }
    Ok(())
}

fn run_doctor(args: &Args) -> Result<()> {
    let supervisor = cli_supervisor(args)?;
    let report = supervisor.doctor();
    println!("{}", serde_json::to_string_pretty(&report)?);
    if report.get("ok").and_then(|value| value.as_bool()) != Some(true) {
        bail!("doctor found errors");
    }
    Ok(())
}

fn release_client(args: &Args) -> Result<Option<ReleaseClient>> {
    let Some(url) = args.release_url.clone() else {
        return Ok(None);
    };
    let (Some(repo), Some(token)) = (
        args.release_repo.clone(),
        args.release_token
            .clone()
            .filter(|token| !token.trim().is_empty()),
    ) else {
        // Keep the URL so the UI can link to release source, but leave
        // downloads disabled until the repository and token are set.
        return Ok(None);
    };
    Ok(Some(ReleaseClient::new(url, repo, token)?))
}

fn write_atomic(path: &Path, content: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temp = path.with_file_name(format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("file"),
        uuid::Uuid::new_v4()
    ));
    std::fs::write(&temp, content)?;
    std::fs::rename(&temp, path)?;
    Ok(())
}

fn write_private_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        file.write_all(bytes)?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, bytes)?;
    }
    Ok(())
}

fn load_or_create_proxy_key(path: &Path) -> Result<String> {
    if path.exists() {
        let value = std::fs::read_to_string(path)?.trim().to_string();
        if !value.is_empty() {
            return Ok(value);
        }
    }
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    let key = hex::encode(bytes);
    write_private_bytes(path, format!("{key}\n").as_bytes())?;
    Ok(key)
}

fn load_master_key(path: &Path) -> Result<[u8; 32]> {
    if let Ok(encoded) = std::env::var("NEOSCO_LAUNCHER_MASTER_KEY") {
        let decoded = STANDARD
            .decode(encoded.trim())
            .map_err(|_| anyhow::anyhow!("NEOSCO_LAUNCHER_MASTER_KEY is not base64"))?;
        return decoded
            .try_into()
            .map_err(|_| anyhow::anyhow!("NEOSCO_LAUNCHER_MASTER_KEY must be 32 bytes"));
    }
    if path.exists() {
        let bytes = std::fs::read(path)?;
        return bytes
            .try_into()
            .map_err(|_| anyhow::anyhow!("{} must contain 32 bytes", path.display()));
    }
    let mut key = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut key);
    write_private_bytes(path, &key)?;
    Ok(key)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
