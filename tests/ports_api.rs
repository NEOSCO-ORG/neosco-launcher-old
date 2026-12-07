use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use neosco_launcher::api::build_app;
use neosco_launcher::domain::{
    Channel, ComponentConfig, Database, DatabaseMode, EnvironmentDocument,
};
use neosco_launcher::ports::PortRange;
use neosco_launcher::store::Store;
use neosco_launcher::supervisor::Supervisor;
use serde_json::{json, Value};

fn environment(slug: &str) -> Value {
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
    serde_json::to_value(EnvironmentDocument {
        schema_version: "1".into(),
        slug: slug.into(),
        display_name: None,
        client: "site".into(),
        channel: Channel::Stable,
        require_tags: vec![],
        database: Database {
            mode: DatabaseMode::External,
            url: "jdbc:postgresql://localhost/db".into(),
            username: "db".into(),
            password_ref: "db-password".into(),
        },
        components,
    })
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn environment_port_blocks_are_allocated_checked_and_released() {
    let directory = tempfile::tempdir().unwrap();
    let start = (24000u16..=24900)
        .step_by(8)
        .find(|base| (0..24).all(|offset| neosco_launcher::ports::port_available(base + offset)))
        .expect("a free three-block range");
    let store = Arc::new(Store::open(&directory.path().join("launcher.db")).unwrap());
    let supervisor = Arc::new(
        Supervisor::new(
            store,
            directory.path().join("artifacts"),
            directory.path().join("logs"),
            "proxy".into(),
            "http".into(),
        )
        .unwrap()
        .with_port_range(PortRange::parse(&format!("{start}-{}", start + 99), 8).unwrap()),
    );
    let app = build_app(supervisor);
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
    let base = format!("http://{address}/neosco-launcher/api/v1");
    let client = reqwest::Client::new();

    let response = client
        .post(format!("{base}/environments"))
        .json(&environment("site-prod"))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert_eq!(status, 201, "{text}");
    let first: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(first["portBase"], start);
    assert_eq!(first["portEnd"], start + 7);

    let response = client
        .post(format!("{base}/environments"))
        .json(&environment("site-test"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let second: Value = response.json().await.unwrap();
    assert_eq!(second["portBase"], start + 8);

    let response = client
        .post(format!("{base}/ports/check"))
        .json(&json!({"base": start + 16}))
        .send()
        .await
        .unwrap();
    let check: Value = response.json().await.unwrap();
    assert_eq!(check["available"], true);

    let response = client
        .put(format!("{base}/environments/site-prod/ports"))
        .json(&json!({"base": start + 16}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let response = client
        .put(format!("{base}/environments/site-test/ports"))
        .json(&json!({"base": start + 16}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);

    let response = client
        .delete(format!("{base}/environments/site-test"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);

    let ports: Value = client
        .get(format!("{base}/ports"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ports["environments"].as_array().unwrap().len(), 1);
    assert_eq!(ports["environments"][0]["base"], start + 16);

    server.abort();
}
