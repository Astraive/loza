#[test]
fn client_creation_and_alias_helpers_work() {
    let logger = loza::create_loza(loza::Config::test("catalog"));
    assert_eq!(logger.config().service, "catalog");

    let _ = loza::configure(loza::Config::test("default"));
    let aliased = loza::alias("audit");
    assert_eq!(aliased.config().service, "default");
    assert_eq!(aliased.config().alias, "audit");
}

#[test]
fn direct_basic_auth_rejects_remote_plaintext_http() {
    let client = loza::core::CollectorHttpClient::new("http://collector.example.com")
        .with_basic_auth("key-id", "secret");
    let error = client
        .ingest(&[])
        .expect_err("remote Basic auth must not use plaintext HTTP");
    assert!(
        error.contains("credentialed HTTP requires TLS"),
        "unexpected error: {error}"
    );
}

#[test]
fn direct_api_key_auth_rejects_remote_plaintext_http() {
    let client = loza::core::CollectorHttpClient::new("http://collector.example.com")
        .with_api_key("lz_sec_live_secret");
    let error = client
        .ingest(&[])
        .expect_err("remote Bearer API key auth must not use plaintext HTTP");
    assert!(
        error.contains("credentialed HTTP requires TLS"),
        "unexpected error: {error}"
    );
}

#[test]
fn direct_api_key_auth_allows_loopback_plaintext_http() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
    let addr = listener.local_addr().expect("local addr");
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let mut buf = [0_u8; 1024];
        let _ = stream.read(&mut buf);
        let body = r#"{"status":"ok"}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = stream.write_all(response.as_bytes());
    });

    let client = loza::core::CollectorHttpClient::new(format!("http://{addr}"))
        .with_api_key("lz_sec_live_secret")
        .with_timeout_ms(1_000);
    let response = client
        .health()
        .expect("loopback Bearer auth over HTTP must stay allowed");
    assert_eq!(response.status_code, 200);
    handle.join().expect("server thread");
}

#[test]
fn config_rejects_api_key_over_plaintext_http() {
    let remote = loza::Config::dev("catalog")
        .with_collector_endpoint("http://collector.example.com:80")
        .with_api_key("lz_sec_live_key");
    assert!(remote.validate().is_err());

    // A DSN with tls=false resolves to a plaintext endpoint and is rejected.
    let dsn = loza::Config::dev("catalog")
        .with_collector_endpoint("loza://collector.example.com/events?tls=false")
        .with_api_key("lz_sec_live_key");
    assert!(dsn.validate().is_err());

    // Loopback remains permitted for local development.
    let local = loza::Config::dev("catalog")
        .with_collector_endpoint("http://localhost:9308")
        .with_api_key("local-key");
    assert!(local.validate().is_ok());

    // Uppercase HTTP to a remote host is still rejected.
    let upper_remote = loza::Config::dev("catalog")
        .with_collector_endpoint("HTTP://collector.example.com:80")
        .with_api_key("lz_sec_live_key");
    assert!(upper_remote.validate().is_err());

    // Uppercase LOCALHOST and bracketed IPv6 loopback are allowed automatically.
    for endpoint in [
        "HTTP://LOCALHOST:9308",
        "http://127.0.0.1:9308",
        "http://[::1]:9308",
    ] {
        let local_variant = loza::Config::dev("catalog")
            .with_collector_endpoint(endpoint)
            .with_api_key("local-key");
        assert!(
            local_variant.validate().is_ok(),
            "loopback endpoint {endpoint} must be allowed without insecure"
        );
    }
}

#[test]
fn direct_client_rejects_remote_plaintext_http_even_when_insecure() {
    for endpoint in [
        "http://collector.example.com",
        "HTTP://collector.example.com",
    ] {
        let api_key_client = loza::core::CollectorHttpClient::new(endpoint)
            .with_api_key("lz_sec_live_secret")
            .with_insecure(true);
        let err = api_key_client
            .ingest(&[])
            .expect_err("remote Bearer auth must be rejected even with insecure=true");
        assert!(
            err.contains("credentialed HTTP requires TLS"),
            "unexpected error for {endpoint}: {err}"
        );

        let basic_client = loza::core::CollectorHttpClient::new(endpoint)
            .with_basic_auth("key-id", "secret")
            .with_insecure(true);
        let err = basic_client
            .ingest(&[])
            .expect_err("remote Basic auth must be rejected even with insecure=true");
        assert!(
            err.contains("credentialed HTTP requires TLS"),
            "unexpected error for {endpoint}: {err}"
        );
    }
}

#[test]
fn config_allows_credentialed_loopback_http_sink_without_insecure() {
    for endpoint in [
        "http://localhost:9308/events",
        "HTTP://LOCALHOST:9308/events",
        "http://127.0.0.1:9308/events",
        "http://[::1]:9308/events",
    ] {
        let cfg = loza::Config::test("catalog").with_sink(loza::SinkConfig::HttpBatch {
            endpoint: endpoint.to_string(),
            api_key: Some("local-key".to_string()),
            basic_username: None,
            basic_password: None,
            insecure: false,
            timeout_ms: 2_000,
            max_batch_bytes: 256 * 1024,
            max_retries: 3,
            enable_compression: true,
            ndjson: false,
            headers: std::collections::BTreeMap::new(),
        });
        assert!(
            cfg.validate().is_ok(),
            "loopback HTTP sink {endpoint} must validate without insecure"
        );
    }

    let embedded_userinfo = loza::Config::test("catalog").with_sink(loza::SinkConfig::HttpBatch {
        endpoint: "https://user:pass@collector.example.com/events".to_string(),
        api_key: Some("lz_sec_live_key".to_string()),
        basic_username: None,
        basic_password: None,
        insecure: false,
        timeout_ms: 2_000,
        max_batch_bytes: 256 * 1024,
        max_retries: 3,
        enable_compression: true,
        ndjson: false,
        headers: std::collections::BTreeMap::new(),
    });
    assert!(
        embedded_userinfo.validate().is_err(),
        "embedded URL userinfo must be rejected"
    );
}
