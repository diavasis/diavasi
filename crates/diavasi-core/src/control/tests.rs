use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use tempfile::tempdir;
use tower::ServiceExt;

use crate::control::auth::BearerTokenAuth;
use crate::control::dto::{ConnectionCreateRequest, GroupCreateRequest};
use crate::control::routes::{AppState, router};
use crate::control::service::ControlService;
use crate::store::{RedbStore, StateStore, StoreKey};

fn test_state(token: &str) -> (tempfile::TempDir, AppState) {
    let dir = tempdir().unwrap();
    let store = Arc::new(RedbStore::create(dir.path().join("meta.redb")).unwrap());
    let key = StoreKey::generate();
    let service = Arc::new(ControlService::new(store, key, "127.0.0.1:0".to_string()));
    let state = AppState {
        service,
        auth: Arc::new(BearerTokenAuth::new(token.to_string())),
    };
    (dir, state)
}

async fn oneshot(state: AppState, req: Request<Body>) -> (StatusCode, bytes::Bytes) {
    let app = router(state);
    let response = app.oneshot(req).await.unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, body)
}

fn auth_json(method: &str, uri: &str, token: &str, body: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"));
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    builder
        .body(Body::from(body.unwrap_or("").to_string()))
        .unwrap()
}

#[tokio::test]
async fn health_no_auth() {
    let (_dir, state) = test_state("secret-token");
    let (status, body) = oneshot(
        state,
        Request::builder()
            .uri("/health")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"ok");
}

#[tokio::test]
async fn ready_reads_the_store() {
    let (_dir, state) = test_state("secret-token");
    let (status, body) = oneshot(
        state,
        Request::builder()
            .uri("/ready")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"ok");
}

#[tokio::test]
async fn auth_rejects_missing_token() {
    let (_dir, state) = test_state("secret-token");
    let (status, _) = oneshot(
        state,
        Request::builder()
            .uri("/v1/status")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn auth_rejects_wrong_token() {
    let (_dir, state) = test_state("secret-token");
    let (status, _) = oneshot(state, auth_json("GET", "/v1/status", "wrong", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn connection_create_hides_secret() {
    let (_dir, state) = test_state("tok");
    let store = Arc::clone(state.service.store());
    let create = ConnectionCreateRequest {
        id: "pg1".into(),
        kind: "postgres".into(),
        config_json: serde_json::json!({"host": "localhost"}),
        secret: "hunter2-password".into(),
    };
    let body = serde_json::to_string(&create).unwrap();
    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/connections", "tok", Some(&body)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    let text = String::from_utf8(resp.to_vec()).unwrap();
    assert!(!text.contains("hunter2-password"));
    assert_eq!(view["secret_sealed"], true);
    assert!(view.get("secret").is_none());

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/connections/pg1", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let show = String::from_utf8(resp.to_vec()).unwrap();
    assert!(!show.contains("hunter2-password"));

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/connections", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let list = String::from_utf8(resp.to_vec()).unwrap();
    assert!(!list.contains("hunter2-password"));

    let rec = store.get_connection("pg1").unwrap().unwrap();
    assert_ne!(rec.sealed_secret.ciphertext, b"hunter2-password");
}

#[tokio::test]
async fn group_lifecycle_http() {
    let (_dir, state) = test_state("tok");
    let svc = Arc::clone(&state.service);

    let create = GroupCreateRequest {
        group_id: "g1".into(),
        total_records: 20,
        payload_size: 8,
        max_buffer_records: 64,
        max_buffer_bytes: 64 * 1024,
        batch_max_records: 5,
        batch_timeout_ms: 100,
        ordering_contract: "synthetic-u64".into(),
        connection_id: None,
        source_spec: None,
        consumption_mode: None,
        source_boundary: None,
        reconcile: None,
    };
    let body = serde_json::to_string(&create).unwrap();
    let (status, _) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups", "tok", Some(&body)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/g1/start", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["running"], true);

    svc.advance_for_test("g1", "c1", 2).await.unwrap();

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/groups/g1/checkpoint", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let cp: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert!(
        !cp["durable_cursor"].is_null(),
        "durable cursor should advance after acks: {cp}"
    );

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/groups/g1/consumers", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let consumers: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert!(
        consumers["consumers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c == "c1")
    );

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/g1/drain", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["running"], true);

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/g1/pause", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["running"], false);

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/groups/g1/diagnostics", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let diag: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(diag["running"], false);
    assert_eq!(diag["last_stop_reason"], "paused");
    assert_eq!(diag["recovered"], false);
    assert!(diag["records_acked"].as_u64().unwrap() >= 1);

    let (status, resp) = oneshot(state.clone(), auth_json("GET", "/metrics", "tok", None)).await;
    assert_eq!(status, StatusCode::OK);
    let metrics = String::from_utf8(resp.to_vec()).unwrap();
    assert!(metrics.contains("diavasi_groups_running 0"));
    assert!(metrics.contains("diavasi_group_records_acked_total"));

    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/g1/resume", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["running"], true);

    let (status, _) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/g1/pause", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = oneshot(
        state.clone(),
        auth_json("DELETE", "/v1/groups/g1", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn missing_routes_use_error_responses() {
    let (_dir, state) = test_state("tok");
    let (status, body) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/connections/missing", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("not found"));

    let (status, _) = oneshot(state.clone(), auth_json("GET", "/v1/status", "tok", None)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = oneshot(state.clone(), auth_json("GET", "/metrics", "tok", None)).await;
    assert_eq!(status, StatusCode::OK);
    let metrics = String::from_utf8(body.to_vec()).unwrap();
    assert!(metrics.contains("diavasi_groups_running"));
    let (status, _) = oneshot(state.clone(), auth_json("GET", "/v1/groups", "tok", None)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/groups/missing", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = oneshot(
        state.clone(),
        auth_json("DELETE", "/v1/connections/missing", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = oneshot(
        state,
        auth_json("GET", "/v1/groups/missing/consumers", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn serve_rejects_a_taken_port_and_half_set_tls_flags() {
    use crate::control::{ServeConfig, ServeError, serve_until};

    let dir = tempdir().unwrap();
    let mut half = ServeConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:0".parse().unwrap(),
        dir.path().join("meta.redb"),
        "tok",
    );
    half.store_key = Some(StoreKey::generate());
    half.tls_cert = Some(dir.path().join("only-cert.pem"));
    let err = serve_until(half, std::future::pending()).await.unwrap_err();
    assert!(matches!(err, ServeError::Config(_)), "{err}");
    assert!(err.to_string().contains("together"));

    let hold = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut taken = ServeConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        hold.local_addr().unwrap(),
        dir.path().join("meta.redb"),
        "tok",
    );
    taken.store_key = Some(StoreKey::generate());
    let err = serve_until(taken, std::future::pending())
        .await
        .unwrap_err();
    assert!(matches!(err, ServeError::Bind { .. }), "{err}");
}

#[tokio::test]
async fn serve_writes_certs_next_to_the_store_and_reuses_them() {
    use crate::control::{Listeners, ServeConfig, serve_on};

    let dir = tempdir().unwrap();
    let store = dir.path().join("nested").join("meta.redb");
    let mut config = ServeConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:0".parse().unwrap(),
        store.clone(),
        "tok",
    );
    config.store_key = Some(StoreKey::generate());
    let run = |config: ServeConfig| async move {
        let listeners = Listeners::bind(config.bind, config.data_bind).unwrap();
        serve_on(config, listeners, async {}).await
    };
    run(config.clone()).await.unwrap();
    let certs = store.parent().unwrap();
    assert!(store.exists());
    assert!(certs.join("dataplane-ca.crt").exists());
    let first = std::fs::read(certs.join("dataplane.crt")).unwrap();

    let mut with_tls = config.clone();
    with_tls.tls_cert = Some(certs.join("dataplane.crt"));
    with_tls.tls_key = Some(certs.join("dataplane.key"));
    run(with_tls).await.unwrap();
    run(config).await.unwrap();
    assert_eq!(std::fs::read(certs.join("dataplane.crt")).unwrap(), first);
}

/// G5 and G6: the control plane serves HTTPS with an operator certificate,
/// and a generated certificate covers the extra names it was given.
#[tokio::test]
async fn control_plane_serves_https_for_an_extra_name() {
    use crate::control::{Listeners, ServeConfig, serve_on};

    let dir = tempdir().unwrap();
    let (ca, cert, key) = crate::dataplane::generate_self_signed(&["diavasi.test".into()]).unwrap();
    std::fs::write(dir.path().join("http.crt"), &cert).unwrap();
    std::fs::write(dir.path().join("http.key"), &key).unwrap();
    let mut config = ServeConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "127.0.0.1:0".parse().unwrap(),
        dir.path().join("meta.redb"),
        "tok",
    );
    config.store_key = Some(StoreKey::generate());
    config.http_tls_cert = Some(dir.path().join("http.crt"));
    config.http_tls_key = Some(dir.path().join("http.key"));
    let listeners = Listeners::bind(config.bind, config.data_bind).unwrap();
    let addr = listeners.control_addr();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_on(config, listeners, async {
        let _ = stopped.await;
    }));

    let client = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(ca.as_bytes()).unwrap())
        .resolve("diavasi.test", addr)
        .build()
        .unwrap();
    let url = format!("https://diavasi.test:{}/health", addr.port());
    let deadline = Instant::now() + Duration::from_secs(5);
    let body = loop {
        match client.get(&url).send().await {
            Ok(response) => break response.text().await.unwrap(),
            Err(err) => {
                assert!(Instant::now() < deadline, "no HTTPS answer: {err}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    assert_eq!(body, "ok");
    let plain = reqwest::get(format!("http://{addr}/health")).await;
    assert!(plain.is_err() || !plain.unwrap().status().is_success());
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

// Regression tests for the v0.12.0 review. Each name carries its finding id.

use std::time::{Duration, Instant};

use futures::future::BoxFuture;

use crate::core::{GroupId, RecordSource, SyntheticSource};
use crate::runtime::{SourceFactory, SourceOpen};

/// Opens a small synthetic source after an optional delay.
struct TestFactory {
    open_delay: Duration,
}

impl SourceFactory for TestFactory {
    fn kind(&self) -> &str {
        "test"
    }

    fn open(
        &self,
        _request: SourceOpen,
    ) -> BoxFuture<'static, Result<Box<dyn RecordSource>, String>> {
        let delay = self.open_delay;
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            Ok(Box::new(SyntheticSource::new(8, 8)) as Box<dyn RecordSource>)
        })
    }

    fn validate(&self, _request: SourceOpen) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

fn synthetic_group(id: &str, total: u64, buffer: usize, batch: usize) -> GroupCreateRequest {
    GroupCreateRequest {
        group_id: id.into(),
        total_records: total,
        payload_size: 8,
        max_buffer_records: buffer,
        max_buffer_bytes: 64 * 1024,
        batch_max_records: batch,
        batch_timeout_ms: 5_000,
        ordering_contract: "synthetic-u64".into(),
        connection_id: None,
        source_spec: None,
        consumption_mode: None,
        source_boundary: None,
        reconcile: None,
    }
}

async fn with_test_connection(state: &AppState, open_delay: Duration) {
    state
        .service
        .install_source_factory(Arc::new(TestFactory { open_delay }))
        .await;
    state
        .service
        .create_connection(ConnectionCreateRequest {
            id: "conn".into(),
            kind: "test".into(),
            config_json: serde_json::json!({}),
            secret: "unused".into(),
        })
        .unwrap();
}

fn adapter_group(id: &str) -> GroupCreateRequest {
    GroupCreateRequest {
        payload_size: 0,
        connection_id: Some("conn".into()),
        source_spec: Some(serde_json::json!({})),
        ..synthetic_group(id, 0, 8, 2)
    }
}

async fn view(state: &AppState, method: &str, uri: &str) -> (StatusCode, serde_json::Value) {
    let (status, body) = oneshot(state.clone(), auth_json(method, uri, "tok", None)).await;
    let value = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
    (status, value)
}

/// B3: `lifecycle` and `running` agree after create, start, and pause.
#[tokio::test]
async fn regress_b03_lifecycle_matches_running() {
    let (_dir, state) = test_state("tok");
    state
        .service
        .create_group(synthetic_group("g1", 20, 8, 2))
        .await
        .unwrap();

    let (_, created) = view(&state, "GET", "/v1/groups/g1").await;
    assert_eq!(created["running"], false);
    assert_eq!(created["lifecycle"], "Stopped");

    let (status, started) = view(&state, "POST", "/v1/groups/g1/start").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(started["running"], true);
    assert_eq!(started["lifecycle"], "Running", "after start: {started}");

    let (status, paused) = view(&state, "POST", "/v1/groups/g1/pause").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(paused["running"], false);
    assert_eq!(paused["lifecycle"], "Stopped", "after pause: {paused}");

    let (_, listed) = view(&state, "GET", "/v1/groups").await;
    assert_eq!(
        listed[0]["lifecycle"], "Stopped",
        "list after pause: {listed}"
    );
    let (_, diag) = view(&state, "GET", "/v1/groups/g1/diagnostics").await;
    assert_eq!(
        diag["lifecycle"], "Stopped",
        "diagnostics after pause: {diag}"
    );
}

/// B2: drain delivers what the group already fetched, reads nothing new,
/// and stops the group when that work is acked.
#[tokio::test]
async fn regress_b02_drain_finishes_fetched_work_then_stops() {
    use crate::core::{ConsumerId, CoreError};
    use crate::runtime::RuntimeError;

    let (_dir, state) = test_state("tok");
    let svc = Arc::clone(&state.service);
    svc.create_group(synthetic_group("g1", 50, 4, 2))
        .await
        .unwrap();
    svc.start_group("g1").await.unwrap();
    let gid = GroupId::new("g1").unwrap();
    let handle = svc.supervisor().lock().await.get_handle(&gid).unwrap();
    let consumer = ConsumerId::new("c1").unwrap();
    handle.join(consumer.clone()).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let fetched = loop {
        let snap = handle.live_snapshot().await.unwrap();
        if snap.buffer_records == 4 {
            break snap.fetched;
        }
        assert!(Instant::now() < deadline, "buffer never filled");
        tokio::time::sleep(Duration::from_millis(5)).await;
    };

    let (status, _) = view(&state, "POST", "/v1/groups/g1/drain").await;
    assert_eq!(status, StatusCode::OK);

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match handle.assign(&consumer).await {
            Ok(batch) => {
                let _ = handle.ack(batch.id).await;
            }
            Err(RuntimeError::Core(CoreError::NoWork)) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(_) => {}
        }
        let (_, group) = view(&state, "GET", "/v1/groups/g1").await;
        if group["running"] == false {
            break;
        }
        assert!(Instant::now() < deadline, "drained group is still running");
    }

    let (_, cp) = view(&state, "GET", "/v1/groups/g1/checkpoint").await;
    assert_eq!(
        cp["durable_cursor"],
        serde_json::to_value(&fetched).unwrap(),
        "drain read past the fetched position"
    );
    let (_, diag) = view(&state, "GET", "/v1/groups/g1/diagnostics").await;
    assert_eq!(diag["last_stop_reason"], "drained");
}

/// B10: a connection that a group still uses cannot be deleted.
#[tokio::test]
async fn regress_b10_connection_in_use_cannot_be_deleted() {
    let (_dir, state) = test_state("tok");
    with_test_connection(&state, Duration::ZERO).await;
    state
        .service
        .create_group(adapter_group("g1"))
        .await
        .unwrap();
    let (status, _) = view(&state, "DELETE", "/v1/connections/conn").await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = view(&state, "GET", "/v1/connections/conn").await;
    assert_eq!(status, StatusCode::OK);
}

/// B13: bad input is a 4xx, not a 500 or a success.
#[tokio::test]
async fn regress_b13_invalid_requests_are_client_errors() {
    let (_dir, state) = test_state("tok");
    let post = |body: GroupCreateRequest| {
        let state = state.clone();
        async move {
            let json = serde_json::to_string(&body).unwrap();
            oneshot(state, auth_json("POST", "/v1/groups", "tok", Some(&json)))
                .await
                .0
        }
    };

    let mut zero_bytes = synthetic_group("a", 8, 8, 2);
    zero_bytes.max_buffer_bytes = 0;
    assert_eq!(
        post(zero_bytes).await,
        StatusCode::BAD_REQUEST,
        "max_buffer_bytes 0"
    );

    let mut zero_timeout = synthetic_group("b", 8, 8, 2);
    zero_timeout.batch_timeout_ms = 0;
    assert_eq!(
        post(zero_timeout).await,
        StatusCode::BAD_REQUEST,
        "batch_timeout_ms 0"
    );

    let big_batch = synthetic_group("c", 8, 8, 64);
    assert_eq!(
        post(big_batch).await,
        StatusCode::BAD_REQUEST,
        "batch larger than the buffer"
    );

    assert_eq!(
        post(synthetic_group("bad/id", 8, 8, 2)).await,
        StatusCode::BAD_REQUEST,
        "slash in group id"
    );
    assert_eq!(
        post(synthetic_group(&"x".repeat(200), 8, 8, 2)).await,
        StatusCode::BAD_REQUEST,
        "200-byte group id"
    );

    let conn = serde_json::json!({
        "id": "bad id", "kind": "test", "config_json": {}, "secret": "s"
    })
    .to_string();
    let (status, _) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/connections", "tok", Some(&conn)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "space in connection id");

    state
        .service
        .create_group(synthetic_group("ok", 8, 8, 2))
        .await
        .unwrap();
    state.service.start_group("ok").await.unwrap();
    let (status, _) = view(&state, "POST", "/v1/groups/ok/drain").await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = view(&state, "POST", "/v1/groups/ok/drain").await;
    assert_eq!(status, StatusCode::CONFLICT, "second drain");
}

/// P3: a slow source open does not block unrelated control requests.
#[tokio::test]
async fn regress_p03_status_answers_while_a_group_is_starting() {
    let (_dir, state) = test_state("tok");
    with_test_connection(&state, Duration::from_secs(2)).await;
    state
        .service
        .create_group(adapter_group("slow"))
        .await
        .unwrap();
    let svc = Arc::clone(&state.service);
    let starting = tokio::spawn(async move { svc.start_group("slow").await });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let started = Instant::now();
    let _ = state.service.status().await;
    let _ = state.service.list_groups().await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "status and list waited {elapsed:?} behind a starting group"
    );
    starting.await.unwrap().unwrap();
}

/// B6: TLS flags that point at missing files are an error. The server must
/// not generate certificates in their place.
#[tokio::test]
async fn regress_b06_missing_tls_files_are_an_error() {
    use crate::control::{ServeConfig, serve};

    let dir = tempdir().unwrap();
    let cert = dir.path().join("server.crt");
    let key = dir.path().join("server.key");
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        serve(ServeConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            data_bind: "127.0.0.1:0".parse().unwrap(),
            store_path: dir.path().join("meta.redb"),
            api_token: "tok".into(),
            store_key: Some(StoreKey::generate()),
            tls_cert: Some(cert.clone()),
            tls_key: Some(key.clone()),
            source_factory: None,
            checkpoint_interval: std::time::Duration::ZERO,
            console: false,
            tls_san: Vec::new(),
            http_tls_cert: None,
            http_tls_key: None,
        }),
    )
    .await;
    assert!(
        matches!(result, Ok(Err(_))),
        "serve did not fail on missing TLS files"
    );
    assert!(
        !cert.exists(),
        "serve wrote a certificate at the supplied path"
    );
    assert!(!key.exists(), "serve wrote a key at the supplied path");
}

/// B11: a store that holds sealed secrets does not start with a key that
/// cannot open them.
#[tokio::test]
async fn regress_b11_store_with_secrets_rejects_a_wrong_key() {
    use crate::control::{ServeConfig, serve};
    use crate::store::{ConnectionRecord, seal_secret};

    let dir = tempdir().unwrap();
    let path = dir.path().join("meta.redb");
    let original = StoreKey::generate();
    {
        let store = RedbStore::create(&path).unwrap();
        store
            .put_connection(&ConnectionRecord {
                id: "pg".into(),
                kind: "postgres".into(),
                config_json: serde_json::json!({}),
                sealed_secret: seal_secret(&original, b"s3cret").unwrap(),
            })
            .unwrap();
    }

    for store_key in [Some(StoreKey::generate()), None] {
        let explicit = store_key.is_some();
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            serve(ServeConfig {
                bind: "127.0.0.1:0".parse().unwrap(),
                data_bind: "127.0.0.1:0".parse().unwrap(),
                store_path: path.clone(),
                api_token: "tok".into(),
                store_key,
                tls_cert: None,
                tls_key: None,
                source_factory: None,
                checkpoint_interval: std::time::Duration::ZERO,
                console: false,
                tls_san: Vec::new(),
                http_tls_cert: None,
                http_tls_key: None,
            }),
        )
        .await;
        assert!(
            matches!(result, Ok(Err(_))),
            "serve started with a key that cannot open the store's secrets (explicit key: {explicit})"
        );
    }
}

/// G1 and B3: shutdown saves progress and keeps the running lifecycle, and
/// the next start resumes the group.
#[tokio::test]
async fn regress_g01_shutdown_keeps_groups_and_boot_resumes_them() {
    use crate::control::{Listeners, ServeConfig, serve_on};
    use crate::core::GroupLifecycle;

    let dir = tempdir().unwrap();
    let path = dir.path().join("meta.redb");
    let key = StoreKey::generate();
    let config = |bind: std::net::SocketAddr| ServeConfig {
        bind,
        data_bind: "127.0.0.1:0".parse().unwrap(),
        store_path: path.clone(),
        api_token: "tok".into(),
        store_key: Some(key.clone()),
        tls_cert: None,
        tls_key: None,
        source_factory: None,
        checkpoint_interval: std::time::Duration::ZERO,
        tls_san: Vec::new(),
        http_tls_cert: None,
        http_tls_key: None,
        console: false,
    };
    let bind = || {
        Listeners::bind(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .unwrap()
    };
    let http = reqwest::Client::new();
    let call = |method: reqwest::Method, url: String, body: Option<serde_json::Value>| {
        let mut request = http.request(method, url).bearer_auth("tok");
        if let Some(body) = body {
            request = request.json(&body);
        }
        async move {
            let response = request.send().await.unwrap();
            let status = response.status();
            let value: serde_json::Value = response.json().await.unwrap_or_default();
            (status, value)
        }
    };
    let wait_up = |base: String| async move {
        let deadline = Instant::now() + Duration::from_secs(5);
        while reqwest::get(format!("{base}/health")).await.is_err() {
            assert!(Instant::now() < deadline, "server did not start");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };

    let listeners = bind();
    let addr = listeners.control_addr();
    let base = format!("http://{addr}");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_on(config(addr), listeners, async {
        let _ = stopped.await;
    }));
    wait_up(base.clone()).await;
    let create = serde_json::to_value(synthetic_group("g1", 20, 8, 2)).unwrap();
    let (status, _) = call(
        reqwest::Method::POST,
        format!("{base}/v1/groups"),
        Some(create),
    )
    .await;
    assert_eq!(status, 200);
    let (status, _) = call(
        reqwest::Method::POST,
        format!("{base}/v1/groups/g1/start"),
        None,
    )
    .await;
    assert_eq!(status, 200);
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("serve did not stop")
        .unwrap()
        .unwrap();

    {
        let store = RedbStore::open(&path).unwrap();
        let group = store
            .get_group(&GroupId::new("g1").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(group.lifecycle, GroupLifecycle::Running);
    }

    let listeners = bind();
    let addr = listeners.control_addr();
    let base = format!("http://{addr}");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_on(config(addr), listeners, async {
        let _ = stopped.await;
    }));
    wait_up(base.clone()).await;
    let (_, group) = call(reqwest::Method::GET, format!("{base}/v1/groups/g1"), None).await;
    assert_eq!(group["running"], true, "group was not resumed: {group}");
    assert_eq!(group["lifecycle"], "Running");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("serve did not stop")
        .unwrap()
        .unwrap();
}

/// G8: `POST /v1/store/backup` writes a copy at an absolute path and refuses
/// a relative or existing one.
#[tokio::test]
async fn backup_route_writes_a_copy() {
    let (dir, state) = test_state("tok");
    let path = dir.path().join("copy.redb");
    let body = |path: &str| serde_json::json!({ "path": path }).to_string();
    let post = |json: String| {
        let state = state.clone();
        async move {
            oneshot(
                state,
                auth_json("POST", "/v1/store/backup", "tok", Some(&json)),
            )
            .await
        }
    };
    let (status, resp) = post(body(path.to_str().unwrap())).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&resp));
    assert!(path.exists());
    let (status, _) = post(body(path.to_str().unwrap())).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = post(body("relative.redb")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// S5: adapter groups do not take the synthetic fields, and the ordering
/// label defaults to `synthetic-u64` or the connection kind.
#[tokio::test]
async fn synthetic_fields_are_optional_and_rejected_for_adapter_groups() {
    let (_dir, state) = test_state("tok");
    with_test_connection(&state, Duration::ZERO).await;
    let minimal = serde_json::json!({
        "group_id": "a", "max_buffer_records": 8, "max_buffer_bytes": 1024,
        "batch_max_records": 2, "batch_timeout_ms": 1000,
        "connection_id": "conn", "source_spec": {}
    })
    .to_string();
    let (status, body) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups", "tok", Some(&minimal)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let view: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(view["ordering_contract"], "test");

    let mut with_synthetic: serde_json::Value = serde_json::from_str(&minimal).unwrap();
    with_synthetic["group_id"] = "b".into();
    with_synthetic["total_records"] = 10.into();
    let (status, _) = oneshot(
        state.clone(),
        auth_json(
            "POST",
            "/v1/groups",
            "tok",
            Some(&with_synthetic.to_string()),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let synthetic = serde_json::json!({
        "group_id": "s", "total_records": 5, "max_buffer_records": 8,
        "max_buffer_bytes": 1024, "batch_max_records": 2, "batch_timeout_ms": 1000
    })
    .to_string();
    let (status, body) = oneshot(
        state,
        auth_json("POST", "/v1/groups", "tok", Some(&synthetic)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let view: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(view["ordering_contract"], "synthetic-u64");
}

#[tokio::test]
async fn accepts_reconciled_consumption_mode_on_synthetic() {
    let (_dir, state) = test_state("tok");
    let body = serde_json::json!({
        "group_id": "rec", "total_records": 4, "payload_size": 4,
        "max_buffer_records": 8, "max_buffer_bytes": 1024,
        "batch_max_records": 2, "batch_timeout_ms": 1000,
        "consumption_mode": "reconciled",
        "reconcile": { "lookback_keys": 10 }
    })
    .to_string();
    let (status, resp) = oneshot(state, auth_json("POST", "/v1/groups", "tok", Some(&body))).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&resp));
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["consumption_mode"], "reconciled");
}

#[tokio::test]
async fn create_exposes_consumption_fields_and_finite_completes() {
    let (_dir, state) = test_state("tok");
    let svc = Arc::clone(&state.service);
    let mut req = synthetic_group("finite", 3, 8, 1);
    req.consumption_mode = Some(crate::core::ConsumptionMode::Sealed);
    let view = svc.create_group(req).await.unwrap();
    assert_eq!(view.consumption_mode.unwrap().as_str(), "sealed");
    assert!(view.run_fingerprint.is_some());
    assert!(matches!(
        view.source_boundary,
        Some(crate::core::SourceBoundary::SyntheticTotal { total_records: 3 })
    ));
    svc.start_group("finite").await.unwrap();
    svc.advance_for_test("finite", "w", 3).await.unwrap();
    // Wait for drain/complete after empty fetch.
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let g = svc.get_group("finite").await.unwrap();
        if !g.running {
            assert_eq!(g.run_outcome.unwrap().as_str(), "completed");
            return;
        }
    }
    panic!("finite group did not complete");
}

#[tokio::test]
async fn finite_run_completes_with_exceptions_after_quarantine() {
    let (_dir, state) = test_state("tok");
    let svc = Arc::clone(&state.service);
    let mut req = synthetic_group("exc", 2, 8, 1);
    req.consumption_mode = Some(crate::core::ConsumptionMode::Sealed);
    svc.create_group(req).await.unwrap();
    svc.start_group("exc").await.unwrap();
    let gid = crate::core::GroupId::new("exc").unwrap();
    let cid = crate::core::ConsumerId::new("w").unwrap();
    let handle = svc.supervisor().lock().await.get_handle(&gid).unwrap();
    handle.join(cid.clone()).await.unwrap();
    let mut poisoned = false;
    let mut acked = false;
    for _ in 0..500 {
        match handle.assign(&cid).await {
            Ok(batch) => {
                if !poisoned {
                    handle
                        .nack_classified(batch.id, None, true, "poison".into(), None)
                        .await
                        .unwrap();
                    poisoned = true;
                } else {
                    handle.ack(batch.id).await.unwrap();
                    acked = true;
                }
            }
            Err(crate::runtime::RuntimeError::Core(crate::core::CoreError::NoWork)) => {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            Err(e) => panic!("{e}"),
        }
        if poisoned && acked {
            break;
        }
    }
    assert!(poisoned && acked, "poisoned={poisoned} acked={acked}");
    for _ in 0..200 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let g = svc.get_group("exc").await.unwrap();
        if !g.running {
            assert_eq!(g.run_outcome.unwrap().as_str(), "completed_with_exceptions");
            return;
        }
    }
    panic!("finite group did not complete with exceptions");
}

#[tokio::test]
async fn fingerprint_mismatch_fails_closed_on_start() {
    let (_dir, state) = test_state("tok");
    let svc = Arc::clone(&state.service);
    svc.create_group(synthetic_group("fp", 5, 8, 2))
        .await
        .unwrap();
    // Mutate stored fingerprint while a checkpoint exists.
    {
        let store = Arc::clone(svc.store());
        let gid = GroupId::new("fp").unwrap();
        let mut rec = store.get_group(&gid).unwrap().unwrap();
        let mut run = rec.run.take().unwrap();
        run.fingerprint = "deadbeef".repeat(8);
        rec.run = Some(run);
        store.put_group(&rec).unwrap();
    }
    let err = svc.start_group("fp").await.unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("fingerprint") || msg.contains("contract"),
        "{msg}"
    );
}

#[tokio::test]
async fn quarantine_list_redrive_and_reconcile_routes() {
    use crate::core::{OrderingValue, QuarantineEntry, QuarantineReason};

    let (_dir, state) = test_state("tok");
    let svc = Arc::clone(&state.service);

    let body = serde_json::json!({
        "group_id": "rec", "total_records": 4, "payload_size": 4,
        "max_buffer_records": 8, "max_buffer_bytes": 1024,
        "batch_max_records": 2, "batch_timeout_ms": 1000,
        "consumption_mode": "reconciled",
        "reconcile": { "lookback_keys": 10 }
    })
    .to_string();
    let (status, _) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups", "tok", Some(&body)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Empty quarantine list.
    let (status, resp) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/groups/rec/quarantine", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&resp));
    let listed: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(listed["group_id"], "rec");
    assert_eq!(listed["entries"].as_array().unwrap().len(), 0);

    // Seed a quarantine row and redrive it.
    let identity = OrderingValue::single_u64(2);
    {
        let store = Arc::clone(svc.store());
        let gid = GroupId::new("rec").unwrap();
        store
            .put_quarantine(
                &gid,
                &QuarantineEntry {
                    identity: identity.clone(),
                    reason: QuarantineReason::MaxAttempts,
                    attempts: 3,
                    quarantined_at_ms: 1,
                    note: Some("test".into()),
                    history: Vec::new(),
                },
            )
            .unwrap();
    }
    let (status, resp) = oneshot(
        state.clone(),
        auth_json("GET", "/v1/groups/rec/quarantine", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listed: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(listed["entries"].as_array().unwrap().len(), 1);

    let redrive = serde_json::json!({ "identity": identity }).to_string();
    let (status, resp) = oneshot(
        state.clone(),
        auth_json(
            "POST",
            "/v1/groups/rec/quarantine/redrive",
            "tok",
            Some(&redrive),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&resp));
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["redriven"], true);

    // Idempotent miss.
    let (status, resp) = oneshot(
        state.clone(),
        auth_json(
            "POST",
            "/v1/groups/rec/quarantine/redrive",
            "tok",
            Some(&redrive),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["redriven"], false);

    // Dry-run reconcile while stopped.
    let dry = serde_json::json!({ "dry_run": true }).to_string();
    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/rec/reconcile", "tok", Some(&dry)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&resp));
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["tick_requested"], false);

    // Live reconcile requires a running group.
    let live = serde_json::json!({ "dry_run": false }).to_string();
    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/rec/reconcile", "tok", Some(&live)),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "{}",
        String::from_utf8_lossy(&resp)
    );

    let bad = serde_json::json!({ "identity": "not-an-ordering" }).to_string();
    let (status, resp) = oneshot(
        state.clone(),
        auth_json(
            "POST",
            "/v1/groups/rec/quarantine/redrive",
            "tok",
            Some(&bad),
        ),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "{}",
        String::from_utf8_lossy(&resp)
    );

    svc.start_group("rec").await.unwrap();
    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/rec/reconcile", "tok", Some(&live)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&resp));
    let view: serde_json::Value = serde_json::from_slice(&resp).unwrap();
    assert_eq!(view["tick_requested"], true);
    assert_eq!(view["queued"], true);

    // Non-reconciled group rejects reconcile.
    svc.create_group(synthetic_group("be", 4, 8, 2))
        .await
        .unwrap();
    let (status, resp) = oneshot(
        state.clone(),
        auth_json("POST", "/v1/groups/be/reconcile", "tok", Some(&dry)),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "{}",
        String::from_utf8_lossy(&resp)
    );

    // Missing group.
    let (status, _) = oneshot(
        state,
        auth_json("GET", "/v1/groups/missing/quarantine", "tok", None),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn summary_is_computed_once_per_second() {
    let (_dir, state) = test_state("tok");
    state
        .service
        .create_group(synthetic_group("g", 2, 8, 1))
        .await
        .unwrap();
    state.service.set_now_ms(5_000);
    let first = state
        .service
        .group_summary(None, Some(50), None, false)
        .await
        .unwrap();
    let second = state
        .service
        .group_summary(None, Some(50), None, false)
        .await
        .unwrap();
    assert_eq!(state.service.summary_fills(), 1);
    assert_eq!(first.total, second.total);
    state.service.set_now_ms(6_000);
    let _ = state
        .service
        .group_summary(None, Some(50), None, false)
        .await
        .unwrap();
    assert_eq!(state.service.summary_fills(), 2);
}

#[cfg(not(feature = "console"))]
#[tokio::test]
async fn console_is_absent_without_the_feature() {
    let (_dir, state) = test_state("tok");
    let app = crate::control::router_with(state, true);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/console")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
