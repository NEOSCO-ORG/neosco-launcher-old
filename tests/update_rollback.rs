#![cfg(unix)]
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use flate2::write::GzEncoder;
use flate2::Compression;
use neosco_launcher::api::build_app;
use neosco_launcher::domain::{
    Channel, ComponentConfig, Database, DatabaseMode, DesiredState, EnvironmentDocument,
};
use neosco_launcher::ports::PortRange;
use neosco_launcher::release::{ArtifactIndex, IndexEntry, ReleaseClient};
use neosco_launcher::store::Store;
use neosco_launcher::supervisor::Supervisor;
use serde_json::json;

fn process_alive(pid: u32) -> bool {
    unsafe { libc::kill(pid as i32, 0) == 0 }
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

#[derive(Clone)]
struct MockArtifact {
    id: String,
    component: String,
    version: String,
    tags: Vec<String>,
    filename: String,
    sha: String,
    bytes: Vec<u8>,
}

#[derive(Clone)]
struct MockState {
    token: String,
    artifacts: Arc<Mutex<Vec<MockArtifact>>>,
}

fn test_range(base: u16) -> PortRange {
    PortRange::parse(&format!("{base}-{}", base + 99), 8).unwrap()
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("authorization")?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

fn index(state: &MockState, channel: &str) -> ArtifactIndex {
    let artifacts = state.artifacts.lock().unwrap();
    let entries = artifacts
        .iter()
        .filter(|artifact| artifact.tags.contains(&format!("channel:{channel}")))
        .map(|artifact| {
            let path = format!(
                "{}/{}/{}",
                artifact.component, artifact.version, artifact.filename
            );
            IndexEntry {
                component: artifact.component.clone(),
                version: artifact.version.clone(),
                os: "any".into(),
                arch: "any".into(),
                path,
                sha256: artifact.sha.clone(),
                size: artifact.bytes.len() as u64,
            }
        })
        .collect();
    ArtifactIndex {
        schema_version: 1,
        channel: channel.to_string(),
        sequence: 1,
        generated_at: "2026-12-04T00:00:00Z".into(),
        artifacts: entries,
    }
}

async fn download(
    State(state): State<MockState>,
    AxumPath((_repo, path)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    if bearer(&headers) != Some(state.token.as_str()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if let Some(channel) = path.strip_suffix("/index.json") {
        return Json(index(&state, channel)).into_response();
    }
    let artifacts = state.artifacts.lock().unwrap();
    for artifact in artifacts.iter() {
        let candidate = format!(
            "{}/{}/{}",
            artifact.component, artifact.version, artifact.filename
        );
        if candidate == path {
            return (StatusCode::OK, artifact.bytes.clone()).into_response();
        }
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn start_mock(state: MockState) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route(
            "/api/v1/repositories/{repo}/download/{*path}",
            get(download),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), server)
}

fn tarball(files: &[(&str, &[u8])]) -> Vec<u8> {
    let encoder = GzEncoder::new(Vec::new(), Compression::default());
    let mut builder = tar::Builder::new(encoder);
    for (path, data) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append_data(&mut header, path, *data).unwrap();
    }
    let encoder = builder.into_inner().unwrap();
    encoder.finish().unwrap()
}

fn manifest(component: &str, version: &str, runtime: serde_json::Value) -> Vec<u8> {
    serde_json::to_vec_pretty(&json!({
        "manifestVersion": "1",
        "release": {
            "version": version,
            "commit": "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
            "createdAt": "2026-11-30T09:00:00Z"
        },
        "artifact": {
            "id": format!("{component}-{version}"),
            "component": component,
            "tags": [format!("component:{component}"), "channel:stable"],
            "platform": { "os": "any", "arch": "any" },
            "payload": {
                "filename": "artifact.tar.gz",
                "sha256": "a".repeat(64),
                "size": 1
            },
            "runtime": runtime
        }
    }))
    .unwrap()
}

fn environment() -> EnvironmentDocument {
    let mut components = BTreeMap::new();
    components.insert(
        "console".to_string(),
        ComponentConfig {
            enabled: true,
            version: None,
            channel: None,
            config: BTreeMap::new(),
        },
    );
    EnvironmentDocument {
        schema_version: "1".into(),
        slug: "roll".into(),
        display_name: None,
        client: "site".into(),
        channel: Channel::Stable,
        require_tags: vec![],
        database: Database {
            mode: DatabaseMode::External,
            url: "jdbc:postgresql://db:5432/roll".into(),
            username: "roll".into(),
            password_ref: "roll-db".into(),
        },
        components,
    }
}

fn write_initial_console(root: &std::path::Path) {
    let current = root.join("roll/console/current");
    std::fs::create_dir_all(current.join("dist")).unwrap();
    std::fs::write(
        current.join("manifest.json"),
        manifest(
            "console",
            "1.0.0",
            json!({ "type": "static", "root": "dist", "spa": true }),
        ),
    )
    .unwrap();
    std::fs::write(current.join("dist/index.html"), "console v1").unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn static_update_and_rollback_switch_atomically() {
    let directory = tempfile::tempdir().unwrap();
    let artifacts = directory.path().join("artifacts");
    let logs = directory.path().join("logs");
    write_initial_console(&artifacts);

    let v2 = tarball(&[
        (
            "manifest.json",
            &manifest(
                "console",
                "2.0.0",
                json!({ "type": "static", "root": "dist", "spa": true }),
            ),
        ),
        ("dist/index.html", b"console v2"),
    ]);
    let v2_hash = sha256_hex(&v2);
    let mock_state = MockState {
        token: "release-token".into(),
        artifacts: Arc::new(Mutex::new(vec![MockArtifact {
            id: "console-v2".into(),
            component: "console".into(),
            version: "2.0.0".into(),
            tags: vec!["component:console".into(), "channel:stable".into()],
            filename: "console-v2.tar.gz".into(),
            sha: v2_hash,
            bytes: v2,
        }])),
    };
    let (release_url, mock_server) = start_mock(mock_state).await;

    let store = Arc::new(Store::open(&directory.path().join("launcher.db")).unwrap());
    store
        .insert_environment(&environment(), DesiredState::Stopped)
        .unwrap();
    let supervisor = Arc::new(
        Supervisor::new(
            store,
            artifacts.clone(),
            logs,
            "proxy-key".into(),
            "http".into(),
        )
        .unwrap()
        .with_port_range(test_range(23000))
        .with_release(
            ReleaseClient::new(release_url, "site-test".into(), "release-token".into()).unwrap(),
            0,
        ),
    );
    supervisor.start_environment("roll").await.unwrap();

    let app = build_app(supervisor.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    let client = reqwest::Client::new();
    let url = format!("http://{address}/roll/console/");
    assert!(client
        .get(&url)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
        .contains("console v1"));

    let runtime = supervisor
        .update_component("roll", "console", None)
        .await
        .unwrap();
    assert_eq!(runtime.version.as_deref(), Some("2.0.0"));
    assert!(client
        .get(&url)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
        .contains("console v2"));

    let runtime = supervisor
        .rollback_component("roll", "console")
        .await
        .unwrap();
    assert_eq!(runtime.version.as_deref(), Some("1.0.0"));
    assert!(client
        .get(&url)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
        .contains("console v1"));

    let current = supervisor.artifact_dir("roll", "console");
    assert!(current.is_symlink(), "current must be an atomic pointer");
    assert!(supervisor
        .component_dir("roll", "console")
        .join("releases")
        .exists());

    server.abort();
    mock_server.abort();
}

fn app_manifest(version: &str) -> Vec<u8> {
    serde_json::to_vec_pretty(&json!({
        "manifestVersion": "1",
        "release": {
            "version": version,
            "commit": "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
            "createdAt": "2026-11-30T09:00:00Z"
        },
        "artifact": {
            "id": format!("app-{version}"),
            "component": "app",
            "tags": ["component:app", "channel:stable"],
            "platform": { "os": "any", "arch": "any" },
            "payload": {
                "filename": "app.tar.gz",
                "sha256": "a".repeat(64),
                "size": 1
            },
            "runtime": {
                "type": "process",
                "executable": "bin/server.py",
                "healthPath": "/",
                "stopTimeoutSeconds": 5
            },
            "compatibility": {
                "schemaVersion": 3,
                "minSchemaVersion": 2,
                "maxSchemaVersion": 4,
                "rollbackSafe": true
            }
        }
    }))
    .unwrap()
}

fn app_script(version: &str) -> Vec<u8> {
    format!(
        r#"#!/usr/bin/env python3
import os
from http.server import BaseHTTPRequestHandler, HTTPServer

VERSION = "{version}"

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = VERSION.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass

HTTPServer(("127.0.0.1", int(os.environ["NEOSCO_PORT"])), Handler).serve_forever()
"#
    )
    .into_bytes()
}

fn write_initial_app(root: &std::path::Path) {
    let current = root.join("blue/app/current");
    std::fs::create_dir_all(current.join("bin")).unwrap();
    std::fs::write(current.join("manifest.json"), app_manifest("1.0.0")).unwrap();
    let script = current.join("bin/server.py");
    std::fs::write(&script, app_script("v1")).unwrap();
    let mut permissions = std::fs::metadata(&script).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script, permissions).unwrap();
}

fn app_manifest_with_compat(version: &str, schema: u32, min: u32, max: u32) -> Vec<u8> {
    let mut value: serde_json::Value = serde_json::from_slice(&app_manifest(version)).unwrap();
    value["artifact"]["compatibility"] = json!({
        "schemaVersion": schema,
        "minSchemaVersion": min,
        "maxSchemaVersion": max,
        "rollbackSafe": true
    });
    serde_json::to_vec_pretty(&value).unwrap()
}

fn app_environment_for(slug: &str) -> EnvironmentDocument {
    let mut document = app_environment();
    document.slug = slug.to_string();
    document
}

fn app_environment() -> EnvironmentDocument {
    let mut components = BTreeMap::new();
    components.insert(
        "app".to_string(),
        ComponentConfig {
            enabled: true,
            version: None,
            channel: None,
            config: BTreeMap::new(),
        },
    );
    EnvironmentDocument {
        schema_version: "1".into(),
        slug: "blue".into(),
        display_name: None,
        client: "site".into(),
        channel: Channel::Stable,
        require_tags: vec![],
        database: Database {
            mode: DatabaseMode::External,
            url: "jdbc:postgresql://db:5432/blue".into(),
            username: "blue".into(),
            password_ref: "blue-db".into(),
        },
        components,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn app_update_is_blue_green_and_rollback_restores_previous() {
    let directory = tempfile::tempdir().unwrap();
    let artifacts = directory.path().join("artifacts");
    let logs = directory.path().join("logs");
    write_initial_app(&artifacts);

    let v2_tar = tarball(&[
        ("manifest.json", &app_manifest("2.0.0")),
        ("bin/server.py", &app_script("v2")),
    ]);
    let v2_hash = sha256_hex(&v2_tar);
    let mock_state = MockState {
        token: "release-token".into(),
        artifacts: Arc::new(Mutex::new(vec![MockArtifact {
            id: "app-v2".into(),
            component: "app".into(),
            version: "2.0.0".into(),
            tags: vec!["component:app".into(), "channel:stable".into()],
            filename: "app-v2.tar.gz".into(),
            sha: v2_hash,
            bytes: v2_tar,
        }])),
    };
    let (release_url, mock_server) = start_mock(mock_state).await;

    let store = Arc::new(Store::open(&directory.path().join("launcher.db")).unwrap());
    store
        .insert_environment(&app_environment(), DesiredState::Stopped)
        .unwrap();
    let supervisor = Arc::new(
        Supervisor::new(
            store,
            artifacts.clone(),
            logs,
            "proxy-key".into(),
            "http".into(),
        )
        .unwrap()
        .with_port_range(test_range(23008))
        .with_release(
            ReleaseClient::new(release_url, "site-test".into(), "release-token".into()).unwrap(),
            1,
        ),
    );
    supervisor.start_environment("blue").await.unwrap();
    let before = supervisor
        .store
        .get_component("blue", "app")
        .unwrap()
        .unwrap();
    let old_pid = before.pid.unwrap();

    let app = build_app(supervisor.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    let url = format!("http://{address}/blue/app/");
    let client = reqwest::Client::new();
    assert_eq!(
        client.get(&url).send().await.unwrap().text().await.unwrap(),
        "v1"
    );

    // Hammer the route until after the blue/green switch completes.
    let hammer_client = client.clone();
    let hammer_url = url.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let hammer_stop = stop.clone();
    let hammer = tokio::spawn(async move {
        let mut failures = 0;
        let mut bodies = std::collections::BTreeSet::new();
        while !hammer_stop.load(Ordering::Relaxed) {
            match hammer_client.get(&hammer_url).send().await {
                Ok(response) if response.status() == 200 => {
                    bodies.insert(response.text().await.unwrap());
                }
                _ => failures += 1,
            }
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        }
        (failures, bodies)
    });

    let runtime = supervisor
        .update_component("blue", "app", None)
        .await
        .unwrap();
    assert_eq!(runtime.version.as_deref(), Some("2.0.0"));
    let new_pid = runtime.pid.unwrap();
    assert_ne!(new_pid, old_pid);
    assert!(!process_alive(old_pid));
    assert!(process_alive(new_pid));
    assert_eq!(
        client.get(&url).send().await.unwrap().text().await.unwrap(),
        "v2"
    );
    tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    stop.store(true, Ordering::Relaxed);

    let (failures, bodies) = hammer.await.unwrap();
    assert_eq!(failures, 0, "blue/green switch dropped requests");
    assert!(bodies.contains("v1"));
    assert!(bodies.contains("v2"));

    let runtime = supervisor.rollback_component("blue", "app").await.unwrap();
    assert_eq!(runtime.version.as_deref(), Some("1.0.0"));
    assert_ne!(runtime.pid.unwrap(), new_pid);
    assert_eq!(
        client.get(&url).send().await.unwrap().text().await.unwrap(),
        "v1"
    );

    supervisor.stop_environment("blue").await.unwrap();
    server.abort();
    mock_server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_api_returns_409_when_schema_is_too_new() {
    let directory = tempfile::tempdir().unwrap();
    let artifacts = directory.path().join("artifacts");
    let logs = directory.path().join("logs");
    let current = artifacts.join("blocked/app/current");
    std::fs::create_dir_all(current.join("bin")).unwrap();
    std::fs::write(
        current.join("manifest.json"),
        app_manifest_with_compat("1.0.0", 3, 2, 4),
    )
    .unwrap();
    let script = current.join("bin/server.py");
    std::fs::write(&script, app_script("v1")).unwrap();
    let mut permissions = std::fs::metadata(&script).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script, permissions).unwrap();

    let v2_tar = tarball(&[
        ("manifest.json", &app_manifest_with_compat("2.0.0", 5, 4, 5)),
        ("bin/server.py", &app_script("v2")),
    ]);
    let v2_hash = sha256_hex(&v2_tar);
    let mock_state = MockState {
        token: "release-token".into(),
        artifacts: Arc::new(Mutex::new(vec![MockArtifact {
            id: "blocked-v2".into(),
            component: "app".into(),
            version: "2.0.0".into(),
            tags: vec!["component:app".into(), "channel:stable".into()],
            filename: "blocked-v2.tar.gz".into(),
            sha: v2_hash,
            bytes: v2_tar,
        }])),
    };
    let (release_url, mock_server) = start_mock(mock_state).await;

    let store = Arc::new(Store::open(&directory.path().join("launcher.db")).unwrap());
    store
        .insert_environment(&app_environment_for("blocked"), DesiredState::Stopped)
        .unwrap();
    let supervisor = Arc::new(
        Supervisor::new(store, artifacts.clone(), logs, "key".into(), "http".into())
            .unwrap()
            .with_port_range(test_range(23016))
            .with_release(
                ReleaseClient::new(release_url, "site-test".into(), "release-token".into())
                    .unwrap(),
                0,
            ),
    );
    supervisor.start_environment("blocked").await.unwrap();
    supervisor
        .update_component("blocked", "app", None)
        .await
        .unwrap();

    let app = build_app(supervisor.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });

    let response = reqwest::Client::new()
        .post(format!(
            "http://{address}/neosco-launcher/api/v1/environments/blocked/rollback"
        ))
        .json(&json!({ "component": "app" }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["code"], "rollback_blocked");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("supported range 2..=4"),
        "message: {body}"
    );

    supervisor.stop_environment("blocked").await.unwrap();
    server.abort();
    mock_server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_a_lower_index_sequence() {
    let state = MockState {
        token: "release-token".into(),
        artifacts: Arc::new(Mutex::new(Vec::new())),
    };
    let (url, server) = start_mock(state).await;
    let client = ReleaseClient::new(url, "site-test".into(), "release-token".into()).unwrap();
    let error = client
        .resolve_checked("app", "stable", None, Some(2))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("index rollback"), "{error}");
    server.abort();
}
