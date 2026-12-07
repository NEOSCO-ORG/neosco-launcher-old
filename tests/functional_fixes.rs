#![cfg(unix)]
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use neosco_launcher::api::{build_app, build_app_with_options, AppOptions, PublicStatusMode};
use neosco_launcher::domain::{
    Channel, ComponentConfig, ComponentState, Database, DatabaseMode, DesiredState,
    EnvironmentDocument,
};
use neosco_launcher::ports::PortRange;
use neosco_launcher::store::{BackupPolicy, Store};
use neosco_launcher::supervisor::Supervisor;
use serde_json::json;

fn process_alive(pid: u32) -> bool {
    unsafe { libc::kill(pid as i32, 0) == 0 }
}

fn write_process_artifact(root: &std::path::Path, slug: &str, name: &str, version: &str) {
    let dir = root.join(slug).join(name).join("current");
    std::fs::create_dir_all(dir.join("bin")).unwrap();
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "manifestVersion": "1",
            "release": {
                "version": version,
                "commit": "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0",
                "createdAt": "2026-12-07T00:00:00Z"
            },
            "artifact": {
                "id": format!("{name}-{version}"),
                "component": name,
                "tags": [format!("component:{name}"), "channel:stable"],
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
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let script = dir.join("bin/server.py");
    std::fs::write(
        &script,
        r#"#!/usr/bin/env python3
import os
import socketserver
from http.server import BaseHTTPRequestHandler, HTTPServer

class FastHTTPServer(HTTPServer):
    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = (os.environ.get("NEOSCO_COMPONENT", "") + ":" + os.environ.get("NEOSCO_PROFILE", "")).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass

FastHTTPServer(("127.0.0.1", int(os.environ["NEOSCO_PORT"])), Handler).serve_forever()
"#,
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn per_app_lifecycle_preserves_siblings_and_survives_reconcile_and_online_sqlite_backup() {
    let dir = tempfile::tempdir().unwrap();
    let artifacts = dir.path().join("artifacts");
    let logs = dir.path().join("logs");
    write_process_artifact(&artifacts, "site", "alpha", "1.0.0");
    write_process_artifact(&artifacts, "site", "beta", "1.0.0");

    let sqlite_path = dir.path().join("site.sqlite");
    let conn = rusqlite::Connection::open(&sqlite_path).unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; CREATE TABLE t(v TEXT); INSERT INTO t VALUES ('ok');",
    )
    .unwrap();
    drop(conn);

    let mut components = BTreeMap::new();
    let mut alpha_cfg = BTreeMap::new();
    alpha_cfg.insert("profile".into(), json!("prod"));
    alpha_cfg.insert("healthPath".into(), json!("/"));
    components.insert(
        "alpha".into(),
        ComponentConfig {
            enabled: true,
            version: None,
            channel: None,
            config: alpha_cfg,
        },
    );
    components.insert(
        "beta".into(),
        ComponentConfig {
            enabled: true,
            version: None,
            channel: None,
            config: BTreeMap::new(),
        },
    );

    let store = Arc::new(Store::open(&dir.path().join("launcher.db")).unwrap());
    store
        .insert_environment(
            &EnvironmentDocument {
                schema_version: "1".into(),
                slug: "site".into(),
                display_name: None,
                client: "site".into(),
                channel: Channel::Stable,
                require_tags: vec![],
                database: Database {
                    mode: DatabaseMode::External,
                    url: format!("jdbc:sqlite:{}", sqlite_path.display()),
                    username: "".into(),
                    password_ref: "site-db".into(),
                },
                components,
            },
            DesiredState::Stopped,
        )
        .unwrap();

    let supervisor = Arc::new(
        Supervisor::new(
            store.clone(),
            artifacts.clone(),
            logs.clone(),
            "k".into(),
            "http".into(),
        )
        .unwrap()
        .with_port_range(PortRange::parse("25000-25099", 8).unwrap()),
    );
    supervisor.start_environment("site").await.unwrap();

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
    let base = format!("http://{address}/neosco-launcher/api/v1/environments/site");

    // F-20: GET /apps/{name} works BEFORE first GET /apps.
    let alpha_app: serde_json::Value = client
        .get(format!("{base}/apps/alpha"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // F-05: seeded process app preserves existing component.config ("profile": "prod").
    assert_eq!(alpha_app["settings"]["env"]["profile"], "prod");

    // F-05: saving app without changing env preserves component.config.
    let resp = client
        .put(format!("{base}/apps/alpha"))
        .json(&json!({
            "kind": "process",
            "settings": { "channel": "preview" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "{}", resp.text().await.unwrap());
    let env_doc: serde_json::Value = client
        .get(&base)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        env_doc["document"]["components"]["alpha"]["config"]["profile"],
        "prod"
    );

    // F-48: editing `main` database app syncs URL back to record.document.database.
    let new_sqlite = dir.path().join("site2.sqlite");
    rusqlite::Connection::open(&new_sqlite)
        .unwrap()
        .execute_batch("CREATE TABLE t(v TEXT);")
        .unwrap();
    let resp = client
        .put(format!("{base}/apps/main"))
        .json(&json!({
            "kind": "database",
            "provider": "sqlite",
            "settings": {
                "provider": "sqlite",
                "url": format!("jdbc:sqlite:{}", new_sqlite.display()),
                "username": "u2",
                "passwordRef": "p2"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let updated_main: serde_json::Value = resp.json().await.unwrap();
    assert!(updated_main["restartRequired"].as_array().is_some());
    let env_doc: serde_json::Value = client
        .get(&base)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        env_doc["document"]["database"]["url"],
        format!("jdbc:sqlite:{}", new_sqlite.display())
    );

    let alpha_before = store.get_component("site", "alpha").unwrap().unwrap();
    let beta_before = store.get_component("site", "beta").unwrap().unwrap();
    let beta_pid = beta_before.pid.unwrap();

    // F-07: online SQLite backup leaves running process PIDs completely untouched.
    let resp = client.post(format!("{base}/backup")).send().await.unwrap();
    assert_eq!(resp.status(), 201, "{}", resp.text().await.unwrap());
    assert_eq!(
        store.get_component("site", "beta").unwrap().unwrap().pid,
        Some(beta_pid)
    );
    assert_eq!(
        store.get_component("site", "alpha").unwrap().unwrap().pid,
        alpha_before.pid
    );

    // F-04: stopping alpha stops ONLY alpha; beta keeps running with same PID across check_once & reconcile.
    let resp = client
        .post(format!("{base}/apps/alpha/stop"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "{}", resp.text().await.unwrap());
    assert_eq!(
        store.get_component("site", "alpha").unwrap().unwrap().state,
        ComponentState::Stopped
    );
    assert_eq!(
        store.get_component("site", "beta").unwrap().unwrap().pid,
        Some(beta_pid)
    );
    assert!(process_alive(beta_pid));

    supervisor.check_once().await.unwrap();
    supervisor.reconcile().await.unwrap();
    assert_eq!(
        store.get_component("site", "alpha").unwrap().unwrap().state,
        ComponentState::Stopped
    );
    assert_eq!(
        store.get_component("site", "beta").unwrap().unwrap().pid,
        Some(beta_pid)
    );

    // F-30: reserved env keys are rejected.
    let resp = client
        .put(format!("{base}/apps/alpha"))
        .json(&json!({
            "kind": "process",
            "settings": { "env": { "PORT": "9999" } }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);

    // F-32: cross-origin mutation rejected in --auth none mode.
    let resp = client
        .post(format!("{base}/apps/alpha/start"))
        .header("origin", "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);

    // F-20: deleting all apps does NOT re-seed them on subsequent list.
    for name in ["main", "alpha", "beta"] {
        let resp = client
            .delete(format!("{base}/apps/{name}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 204);
    }
    let after_delete: serde_json::Value = client
        .get(format!("{base}/apps"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_delete["apps"].as_array().unwrap().len(), 0);

    // F-18: deleting environment removes DB secrets, previous pointers, artifacts, logs, keeps backups by default.
    store.set_secret("site", "my-secret", "enc").unwrap();
    store.set_previous("site", "alpha", "/tmp/prev").unwrap();
    std::fs::write(logs.join("site-alpha.log"), b"hello\xffworld").unwrap();
    // F-24: tail_logs handles non-UTF-8 lossily.
    let tail = supervisor.tail_logs("site", "alpha", 10).unwrap();
    assert!(tail.contains("hello"));

    let resp = client.delete(&base).send().await.unwrap();
    assert_eq!(resp.status(), 204);
    assert!(store.get_secret("site", "my-secret").unwrap().is_none());
    assert!(store.get_previous("site", "alpha").unwrap().is_none());
    assert!(!artifacts.join("site").exists());
    assert!(!logs.join("site-alpha.log").exists());
    assert!(supervisor.backups_dir("site").exists());

    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduled_backup_failure_backs_off_and_does_not_block_other_environments() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(&dir.path().join("launcher.db")).unwrap());
    let good_sqlite = dir.path().join("good.sqlite");
    rusqlite::Connection::open(&good_sqlite)
        .unwrap()
        .execute_batch("CREATE TABLE t(v TEXT);")
        .unwrap();

    // "aaa-broken" sorts before "zzz-good" so without F-06 fix it aborts the loop!
    store
        .insert_environment(
            &EnvironmentDocument {
                schema_version: "1".into(),
                slug: "aaa-broken".into(),
                display_name: None,
                client: "site".into(),
                channel: Channel::Stable,
                require_tags: vec![],
                database: Database {
                    mode: DatabaseMode::External,
                    url: "jdbc:sqlite:/nonexistent/path/missing.sqlite".into(),
                    username: "".into(),
                    password_ref: "db".into(),
                },
                components: BTreeMap::new(),
            },
            DesiredState::Stopped,
        )
        .unwrap();
    store
        .insert_environment(
            &EnvironmentDocument {
                schema_version: "1".into(),
                slug: "zzz-good".into(),
                display_name: None,
                client: "site".into(),
                channel: Channel::Stable,
                require_tags: vec![],
                database: Database {
                    mode: DatabaseMode::External,
                    url: format!("jdbc:sqlite:{}", good_sqlite.display()),
                    username: "".into(),
                    password_ref: "db".into(),
                },
                components: BTreeMap::new(),
            },
            DesiredState::Stopped,
        )
        .unwrap();

    let policy = BackupPolicy {
        enabled: true,
        interval_hours: 1,
        retention: 5,
        before_deploy: false,
        encrypt: false,
    };
    store.set_backup_policy("aaa-broken", &policy).unwrap();
    store.set_backup_policy("zzz-good", &policy).unwrap();

    let supervisor = Supervisor::new(
        store.clone(),
        dir.path().join("artifacts"),
        dir.path().join("logs"),
        "k".into(),
        "http".into(),
    )
    .unwrap();

    let now = chrono::Utc::now();
    // First pass: aaa-broken fails and backs off, zzz-good succeeds!
    let count = supervisor.run_due_backups(now).await.unwrap();
    assert_eq!(count, 1);
    let events = store.list_events(20).unwrap();
    assert!(events.iter().any(|e| e.kind == "backup.failed"));
    let failed_before = events.iter().filter(|e| e.kind == "backup.failed").count();

    // Second pass 5 minutes later: aaa-broken is in backoff so no second failure event.
    let count2 = supervisor
        .run_due_backups(now + chrono::Duration::minutes(5))
        .await
        .unwrap();
    assert_eq!(count2, 0);
    let failed_after = store
        .list_events(20)
        .unwrap()
        .iter()
        .filter(|e| e.kind == "backup.failed")
        .count();
    assert_eq!(failed_before, failed_after);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_health_fails_fast_when_child_exits_immediately() {
    let dir = tempfile::tempdir().unwrap();
    let artifacts = dir.path().join("artifacts");
    let logs = dir.path().join("logs");
    let current = artifacts.join("crash/app/current");
    std::fs::create_dir_all(current.join("bin")).unwrap();
    std::fs::write(
        current.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "manifestVersion": "1",
            "release": { "version": "1.0.0", "commit": "a".repeat(40), "createdAt": "2026-12-07T00:00:00Z" },
            "artifact": {
                "id": "app-1.0.0",
                "component": "app",
                "tags": ["component:app", "channel:stable"],
                "platform": { "os": "any", "arch": "any" },
                "payload": { "filename": "a.tar.gz", "sha256": "a".repeat(64), "size": 1 },
                "runtime": {
                    "type": "process",
                    "executable": "bin/crash.sh",
                    "healthPath": "/",
                    "stopTimeoutSeconds": 5,
                    "startupTimeoutSeconds": 30
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let script = current.join("bin/crash.sh");
    std::fs::write(&script, "#!/bin/sh\necho 'fatal boom' >&2\nexit 42\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let store = Arc::new(Store::open(&dir.path().join("launcher.db")).unwrap());
    let mut components = BTreeMap::new();
    components.insert(
        "app".into(),
        ComponentConfig {
            enabled: true,
            version: None,
            channel: None,
            config: BTreeMap::new(),
        },
    );
    store
        .insert_environment(
            &EnvironmentDocument {
                schema_version: "1".into(),
                slug: "crash".into(),
                display_name: None,
                client: "site".into(),
                channel: Channel::Stable,
                require_tags: vec![],
                database: Database {
                    mode: DatabaseMode::External,
                    url: "jdbc:postgresql://localhost/db".into(),
                    username: "u".into(),
                    password_ref: "p".into(),
                },
                components,
            },
            DesiredState::Stopped,
        )
        .unwrap();

    let supervisor = Supervisor::new(store, artifacts, logs, "k".into(), "http".into())
        .unwrap()
        .with_port_range(PortRange::parse("25100-25199", 8).unwrap());
    let started = Instant::now();
    let err = supervisor
        .start_app_component("crash", "app")
        .await
        .unwrap_err();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "wait_health took {elapsed:?} instead of failing fast on exit"
    );
    assert!(err.to_string().contains("exited early"), "{err}");
    assert!(err.to_string().contains("fatal boom"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_hardening_audits_401_rate_limits_login_and_respects_public_status_modes() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(&dir.path().join("launcher.db")).unwrap());
    store
        .insert_environment(
            &EnvironmentDocument {
                schema_version: "1".into(),
                slug: "priv".into(),
                display_name: Some("Private Corp".into()),
                client: "corp".into(),
                channel: Channel::Stable,
                require_tags: vec![],
                database: Database {
                    mode: DatabaseMode::External,
                    url: "jdbc:postgresql://localhost/db".into(),
                    username: "u".into(),
                    password_ref: "p".into(),
                },
                components: BTreeMap::new(),
            },
            DesiredState::Stopped,
        )
        .unwrap();

    let supervisor = Arc::new(
        Supervisor::new(
            store.clone(),
            dir.path().join("artifacts"),
            dir.path().join("logs"),
            "k".into(),
            "http".into(),
        )
        .unwrap(),
    );

    // F-33 Minimal + F-40 401 audit + F-31 login rate limit
    let app = build_app_with_options(
        supervisor.clone(),
        AppOptions {
            admin_token: Some("secret-tok".into()),
            auth_required: true,
            cookie_secure: false,
            trusted_proxies: vec![],
            setup_token: None,
            public_status: PublicStatusMode::Minimal,
        },
    );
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
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    // F-40: unauthorized GET is audited in events!
    let resp = client
        .get(format!("http://{address}/neosco-launcher/api/v1/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    let events = store.list_events(20).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.kind == "auth.unauthorized" && e.status == Some(401)),
        "401 was not audited: {events:?}"
    );

    // F-33: minimal public status hides client name and environment slug.
    let status: serde_json::Value = client
        .get(format!(
            "http://{address}/neosco-launcher/api/v1/public/status"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["clients"][0]["client"], "service-1");
    assert_ne!(status["clients"][0]["environment"], "priv");

    // F-31: 6 consecutive wrong logins trigger 429 Too Many Requests.
    for _ in 0..5 {
        let r = client
            .post(format!("http://{address}/neosco-launcher/login"))
            .form(&[("token", "nope")])
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 401);
    }
    let blocked = client
        .post(format!("http://{address}/neosco-launcher/login"))
        .form(&[("token", "nope")])
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), 429);

    server.abort();

    // F-33 Off: public status returns 404.
    let app_off = build_app_with_options(
        supervisor,
        AppOptions {
            public_status: PublicStatusMode::Off,
            ..AppOptions::default()
        },
    );
    let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let server2 = tokio::spawn(async move {
        axum::serve(
            listener2,
            app_off.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    let off_resp = client
        .get(format!(
            "http://{addr2}/neosco-launcher/api/v1/public/status"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(off_resp.status(), 404);
    server2.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_version_redeploy_pinned_version_compat_and_require_tags_work() {
    use axum::extract::{Path as AxumPath, State};
    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response};
    use axum::routing::get;
    use axum::{Json, Router};
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use neosco_launcher::release::{ArtifactIndex, IndexEntry, ReleaseClient};
    use sha2::{Digest, Sha256};

    fn tar_bytes(files: &[(&str, &[u8])]) -> Vec<u8> {
        let enc = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(enc);
        for (p, d) in files {
            let mut h = tar::Header::new_gnu();
            h.set_size(d.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            builder.append_data(&mut h, p, *d).unwrap();
        }
        builder.into_inner().unwrap().finish().unwrap()
    }

    fn sha(bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(bytes))
    }

    fn static_manifest(version: &str, tags: &[&str], max_schema: Option<u32>) -> Vec<u8> {
        let mut artifact = json!({
            "id": format!("web-{version}"),
            "component": "web",
            "tags": tags,
            "platform": { "os": "any", "arch": "any" },
            "payload": { "filename": "web.tar.gz", "sha256": "a".repeat(64), "size": 1 },
            "runtime": { "type": "static", "root": "dist", "spa": true }
        });
        if let Some(max) = max_schema {
            artifact["compatibility"] = json!({
                "schemaVersion": max,
                "minSchemaVersion": 1,
                "maxSchemaVersion": max,
                "rollbackSafe": true
            });
        }
        serde_json::to_vec_pretty(&json!({
            "manifestVersion": "1",
            "release": { "version": version, "commit": "a".repeat(40), "createdAt": "2026-12-07T00:00:00Z" },
            "artifact": artifact
        }))
        .unwrap()
    }

    let v1 = tar_bytes(&[
        (
            "manifest.json",
            &static_manifest(
                "1.0.0",
                &["component:web", "channel:stable", "tier:gold"],
                Some(5),
            ),
        ),
        ("dist/index.html", b"v1"),
    ]);
    let v2 = tar_bytes(&[
        (
            "manifest.json",
            &static_manifest(
                "2.0.0",
                &["component:web", "channel:stable", "tier:gold"],
                Some(5),
            ),
        ),
        ("dist/index.html", b"v2"),
    ]);
    let v_untagged = tar_bytes(&[
        (
            "manifest.json",
            &static_manifest("3.0.0", &["component:web", "channel:stable"], Some(5)),
        ),
        ("dist/index.html", b"v3"),
    ]);
    let v_old_schema = tar_bytes(&[
        (
            "manifest.json",
            &static_manifest(
                "4.0.0",
                &["component:web", "channel:stable", "tier:gold"],
                Some(2),
            ),
        ),
        ("dist/index.html", b"v4"),
    ]);

    let blobs: Arc<std::collections::HashMap<String, Vec<u8>>> = Arc::new(
        [
            ("web/1.0.0/web.tar.gz".into(), v1.clone()),
            ("web/2.0.0/web.tar.gz".into(), v2.clone()),
            ("web/3.0.0/web.tar.gz".into(), v_untagged.clone()),
            ("web/4.0.0/web.tar.gz".into(), v_old_schema.clone()),
        ]
        .into_iter()
        .collect(),
    );
    let idx = Arc::new(ArtifactIndex {
        schema_version: 1,
        channel: "stable".into(),
        sequence: 10,
        generated_at: "2026-12-07T00:00:00Z".into(),
        artifacts: vec![
            IndexEntry {
                component: "web".into(),
                version: "2.0.0".into(),
                os: "any".into(),
                arch: "any".into(),
                path: "web/2.0.0/web.tar.gz".into(),
                sha256: sha(&v2),
                size: v2.len() as u64,
            },
            IndexEntry {
                component: "web".into(),
                version: "1.0.0".into(),
                os: "any".into(),
                arch: "any".into(),
                path: "web/1.0.0/web.tar.gz".into(),
                sha256: sha(&v1),
                size: v1.len() as u64,
            },
            IndexEntry {
                component: "web".into(),
                version: "3.0.0".into(),
                os: "any".into(),
                arch: "any".into(),
                path: "web/3.0.0/web.tar.gz".into(),
                sha256: sha(&v_untagged),
                size: v_untagged.len() as u64,
            },
            IndexEntry {
                component: "web".into(),
                version: "4.0.0".into(),
                os: "any".into(),
                arch: "any".into(),
                path: "web/4.0.0/web.tar.gz".into(),
                sha256: sha(&v_old_schema),
                size: v_old_schema.len() as u64,
            },
        ],
    });

    async fn serve_mock(
        State((idx, blobs)): State<(
            Arc<ArtifactIndex>,
            Arc<std::collections::HashMap<String, Vec<u8>>>,
        )>,
        AxumPath((_repo, path)): AxumPath<(String, String)>,
    ) -> Response {
        if path.ends_with("/index.json") {
            return Json((*idx).clone()).into_response();
        }
        match blobs.get(&path) {
            Some(bytes) => (StatusCode::OK, bytes.clone()).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    let mock_router = Router::new()
        .route(
            "/api/v1/repositories/{repo}/download/{*path}",
            get(serve_mock),
        )
        .with_state((idx, blobs));
    let ml = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let maddr = ml.local_addr().unwrap();
    let mock_server = tokio::spawn(async move {
        axum::serve(ml, mock_router).await.unwrap();
    });

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(&dir.path().join("launcher.db")).unwrap());
    let mut components = BTreeMap::new();
    components.insert(
        "web".into(),
        ComponentConfig {
            enabled: true,
            version: Some("1.0.0".into()), // F-12: pinned to 1.0.0 even though 2.0.0 is first in index!
            channel: None,
            config: BTreeMap::new(),
        },
    );
    store
        .insert_environment(
            &EnvironmentDocument {
                schema_version: "1".into(),
                slug: "rel".into(),
                display_name: None,
                client: "site".into(),
                channel: Channel::Stable,
                require_tags: vec!["tier:gold".into()], // F-44
                database: Database {
                    mode: DatabaseMode::External,
                    url: "jdbc:postgresql://localhost/db".into(),
                    username: "u".into(),
                    password_ref: "p".into(),
                },
                components,
            },
            DesiredState::Running,
        )
        .unwrap();

    let supervisor = Arc::new(
        Supervisor::new(
            store.clone(),
            dir.path().join("artifacts"),
            dir.path().join("logs"),
            "k".into(),
            "http".into(),
        )
        .unwrap()
        .with_release(
            ReleaseClient::new(format!("http://{maddr}"), "repo".into(), "tok".into()).unwrap(),
            0,
        ),
    );

    // F-12: update without explicit version uses pinned version 1.0.0.
    let rt = supervisor
        .update_component("rel", "web", None)
        .await
        .unwrap();
    assert_eq!(rt.version.as_deref(), Some("1.0.0"));

    // Update explicitly to 2.0.0 so previous points to 1.0.0.
    let rt2 = supervisor
        .update_component("rel", "web", Some("2.0.0".into()))
        .await
        .unwrap();
    assert_eq!(rt2.version.as_deref(), Some("2.0.0"));
    let prev_before = store.get_previous("rel", "web").unwrap().unwrap();
    assert!(prev_before.contains("1.0.0"), "{prev_before}");

    // F-10: redeploying 2.0.0 again is a clean no-op and preserves previous=1.0.0!
    let rt2_again = supervisor
        .update_component("rel", "web", Some("2.0.0".into()))
        .await
        .unwrap();
    assert_eq!(rt2_again.version.as_deref(), Some("2.0.0"));
    assert_eq!(
        store.get_previous("rel", "web").unwrap().unwrap(),
        prev_before
    );

    // F-44: version 3.0.0 is missing required tag "tier:gold" -> update_blocked.
    let err = supervisor
        .update_component("rel", "web", Some("3.0.0".into()))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("update_blocked:"), "{err}");
    assert!(err.to_string().contains("tier:gold"), "{err}");

    // F-13: version 4.0.0 has maxSchemaVersion=2 < current schemaVersion=5 -> update_blocked.
    let err = supervisor
        .update_component("rel", "web", Some("4.0.0".into()))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("update_blocked:"), "{err}");
    assert!(
        err.to_string().contains("maximum supported schema"),
        "{err}"
    );

    mock_server.abort();
}
