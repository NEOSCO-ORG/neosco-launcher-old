use std::net::SocketAddr;
use std::sync::Arc;

use neosco_launcher::api::{build_app_full_with_auth, build_app_with_admin};
use neosco_launcher::store::Store;
use neosco_launcher::supervisor::Supervisor;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn launcher_admin_token_protects_api_and_ui() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(&directory.path().join("launcher.db")).unwrap());
    let supervisor = Arc::new(
        Supervisor::new(
            store,
            directory.path().join("artifacts"),
            directory.path().join("logs"),
            "proxy".into(),
            "http".into(),
        )
        .unwrap(),
    );
    let app = build_app_with_admin(supervisor, Some("admin-secret".into()));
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
    let base = format!("http://{address}");

    let response = client
        .get(format!("{base}/neosco-launcher/api/v1/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    let response = client
        .get(format!("{base}/neosco-launcher/api/v1/status"))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let html = client
        .get(format!("{base}/neosco-launcher/"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(html.contains("admin token"));

    let response = client
        .post(format!("{base}/neosco-launcher/login"))
        .form(&[("token", "wrong")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    let response = client
        .post(format!("{base}/neosco-launcher/login"))
        .form(&[("token", "admin-secret")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 303);
    let cookie = response
        .headers()
        .get("set-cookie")
        .and_then(|value| value.to_str().ok())
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    assert!(cookie.starts_with("neosco_launcher="));
    assert_ne!(
        cookie, "neosco_launcher=admin-secret",
        "token login must issue a revocable session cookie, not the raw admin token"
    );

    let response = client
        .get(format!("{base}/neosco-launcher/api/v1/status"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let response = client
        .post(format!("{base}/neosco-launcher/logout"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 303);
    assert!(response
        .headers()
        .get("set-cookie")
        .and_then(|value| value.to_str().ok())
        .unwrap()
        .contains("Max-Age=0"));

    // F-31: Revoked cookie from token login must no longer authenticate after logout.
    let response = client
        .get(format!("{base}/neosco-launcher/api/v1/status"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn password_setup_and_login_protect_the_ui() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(&directory.path().join("launcher.db")).unwrap());
    let supervisor = Arc::new(
        Supervisor::new(
            store,
            directory.path().join("artifacts"),
            directory.path().join("logs"),
            "proxy".into(),
            "http".into(),
        )
        .unwrap(),
    );
    let app = build_app_full_with_auth(supervisor, None, true, false, Vec::new());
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
    let base = format!("http://{address}");

    let response = client
        .get(format!("{base}/neosco-launcher/api/v1/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    let html = client
        .get(format!("{base}/neosco-launcher/"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(html.contains("Create the admin password"));

    let response = client
        .post(format!("{base}/neosco-launcher/setup"))
        .form(&[("password", "short"), ("confirm", "short")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);

    let response = client
        .post(format!("{base}/neosco-launcher/setup"))
        .form(&[("password", "correct horse"), ("confirm", "correct horse")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 303);
    let cookie = response
        .headers()
        .get("set-cookie")
        .and_then(|value| value.to_str().ok())
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    assert!(cookie.starts_with("neosco_launcher="));

    let response = client
        .get(format!("{base}/neosco-launcher/api/v1/status"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    let response = client
        .post(format!("{base}/neosco-launcher/logout"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 303);

    let response = client
        .get(format!("{base}/neosco-launcher/api/v1/status"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    let html = client
        .get(format!("{base}/neosco-launcher/"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(html.contains("Sign in"));

    let response = client
        .post(format!("{base}/neosco-launcher/login"))
        .form(&[("password", "wrong password")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    let response = client
        .post(format!("{base}/neosco-launcher/login"))
        .form(&[("password", "correct horse")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 303);

    server.abort();
}
