use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn start_capture_server(
    status_line: &'static str,
    body: &'static str,
) -> (String, Arc<Mutex<Vec<String>>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind test listener");
    let addr = listener.local_addr().expect("local addr");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = requests.clone();

    let handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap_or(0);
            let req_text = String::from_utf8_lossy(&buf[..n]).to_string();
            captured.lock().unwrap().push(req_text);
            let resp = format!(
                "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    (format!("http://{addr}"), requests, handle)
}

#[test]
fn production_collector_auto_discovers_loza_api_key_and_fallback() {
    let _guard = ENV_LOCK.lock().unwrap();

    // 1. Primary LOZA_API_KEY
    std::env::set_var("LOZA_API_KEY", "lz_sec_live_rs_primary");
    std::env::set_var("LOZA_COLLECTOR_API_KEY", "lz_sec_live_rs_secondary");

    let (url, requests, handle) = start_capture_server(
        "HTTP/1.1 202 Accepted",
        r#"{"status":"accepted","accepted":1}"#,
    );

    let cfg = loza::Config::production("checkout")
        .with_collector_endpoint(&url)
        .with_silent_errors(true);
    let logger = loza::create_loza(cfg);
    let mut ctx = logger.start_event(loza::Params::new("checkout.request"));
    logger.finish(&mut ctx, "success").expect("finish");
    logger.emit(&ctx).expect("emit");
    let _ = logger.shutdown();
    let _ = handle.join();

    let reqs = requests.lock().unwrap();
    assert!(!reqs.is_empty(), "expected collector request");
    assert!(
        reqs[0].contains("POST /events "),
        "expected POST /events, got: {}",
        reqs[0]
    );
    assert!(
        reqs[0]
            .to_ascii_lowercase()
            .contains("authorization: bearer lz_sec_live_rs_primary"),
        "expected LOZA_API_KEY bearer auth, got: {}",
        reqs[0]
    );

    // 2. Secondary fallback LOZA_COLLECTOR_API_KEY when LOZA_API_KEY is unset
    std::env::remove_var("LOZA_API_KEY");
    let (url2, requests2, handle2) = start_capture_server(
        "HTTP/1.1 202 Accepted",
        r#"{"status":"accepted","accepted":1}"#,
    );
    let cfg2 = loza::Config::production("checkout")
        .with_collector_endpoint(&url2)
        .with_silent_errors(true);
    let logger2 = loza::create_loza(cfg2);
    let mut ctx2 = logger2.start_event(loza::Params::new("checkout.request"));
    logger2.finish(&mut ctx2, "success").expect("finish");
    logger2.emit(&ctx2).expect("emit");
    let _ = logger2.shutdown();
    let _ = handle2.join();

    let reqs2 = requests2.lock().unwrap();
    assert!(!reqs2.is_empty(), "expected second collector request");
    assert!(
        reqs2[0]
            .to_ascii_lowercase()
            .contains("authorization: bearer lz_sec_live_rs_secondary"),
        "expected LOZA_COLLECTOR_API_KEY fallback bearer auth, got: {}",
        reqs2[0]
    );

    std::env::remove_var("LOZA_COLLECTOR_API_KEY");
}

#[test]
fn test_preset_does_not_install_http_batch_sink() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::set_var("LOZA_API_KEY", "lz_sec_live_unused");
    let logger = loza::create_loza(
        loza::Config::test("checkout").with_collector_endpoint("http://127.0.0.1:9308"),
    );
    assert!(
        logger.sink_names().is_empty(),
        "test preset must not install HttpBatch sink: {:?}",
        logger.sink_names()
    );
    std::env::remove_var("LOZA_API_KEY");
}
