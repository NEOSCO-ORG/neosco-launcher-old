use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use neosco_launcher::api::build_app;
use neosco_launcher::domain::{
    Channel, ComponentState, Database, DatabaseMode, DesiredState, EnvironmentDocument,
};
use neosco_launcher::store::{ComponentRuntime, Store};
use neosco_launcher::supervisor::Supervisor;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_allows_slow_responses_streams_large_bodies_and_passes_redirects() {
    let dir = tempfile::tempdir().unwrap();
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
                    url: "jdbc:postgresql://localhost/db".into(),
                    username: "user".into(),
                    password_ref: "db".into(),
                },
                components: BTreeMap::new(),
            },
            DesiredState::Running,
        )
        .unwrap();

    let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_port = upstream_listener.local_addr().unwrap().port();
    let upstream = Router::new()
        .route(
            "/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(4)).await;
                "slow-ok"
            }),
        )
        .route(
            "/redirect-relative",
            get(|| async {
                (
                    StatusCode::FOUND,
                    [
                        (header::LOCATION, "/login"),
                        (header::SET_COOKIE, "sid=abc; Path=/; HttpOnly"),
                    ],
                )
                    .into_response()
            }),
        )
        .route(
            "/redirect-internal",
            get(move || async move {
                (
                    StatusCode::FOUND,
                    [(
                        header::LOCATION,
                        format!("http://127.0.0.1:{upstream_port}/dashboard"),
                    )],
                )
                    .into_response()
            }),
        )
        .route(
            "/large",
            get(|| async {
                let chunk = vec![b'x'; 1024 * 1024];
                let stream = futures_util::stream::iter(
                    (0..11)
                        .map(move |_| Ok::<_, std::io::Error>(bytes::Bytes::from(chunk.clone()))),
                );
                Body::from_stream(stream)
            }),
        );
    let upstream_task = tokio::spawn(async move {
        axum::serve(upstream_listener, upstream).await.unwrap();
    });

    store
        .upsert_component(&ComponentRuntime {
            slug: "site".into(),
            component: "app".into(),
            enabled: true,
            version: Some("1.0.0".into()),
            artifact_dir: None,
            port: Some(upstream_port),
            pid: Some(std::process::id()),
            state: ComponentState::Running,
            health: Some("UP".into()),
            started_at: None,
        })
        .unwrap();

    let supervisor = Arc::new(
        Supervisor::new(
            store,
            dir.path().join("artifacts"),
            dir.path().join("logs"),
            "proxy-key".into(),
            "http".into(),
        )
        .unwrap(),
    );
    let app = build_app(supervisor);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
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

    // F-01: slow response (>3s) succeeds instead of timing out with 502.
    let slow = client
        .get(format!("http://{address}/site/app/slow"))
        .send()
        .await
        .unwrap();
    assert_eq!(slow.status(), StatusCode::OK);
    assert_eq!(slow.text().await.unwrap(), "slow-ok");

    // F-02: relative 302 redirect and Set-Cookie pass through untouched.
    let redirect = client
        .get(format!("http://{address}/site/app/redirect-relative"))
        .send()
        .await
        .unwrap();
    assert_eq!(redirect.status(), StatusCode::FOUND);
    assert_eq!(redirect.headers().get(header::LOCATION).unwrap(), "/login");
    assert!(redirect
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("sid=abc"));

    // F-02: internal loopback Location is rewritten to the public prefix.
    let internal_redirect = client
        .get(format!("http://{address}/site/app/redirect-internal"))
        .send()
        .await
        .unwrap();
    assert_eq!(internal_redirect.status(), StatusCode::FOUND);
    assert_eq!(
        internal_redirect.headers().get(header::LOCATION).unwrap(),
        "/site/app/dashboard"
    );

    // F-01: large (>10 MiB) streamed body arrives complete.
    let large = client
        .get(format!("http://{address}/site/app/large"))
        .send()
        .await
        .unwrap();
    assert_eq!(large.status(), StatusCode::OK);
    let bytes = large.bytes().await.unwrap();
    assert_eq!(bytes.len(), 11 * 1024 * 1024);

    server_task.abort();
    upstream_task.abort();
}
