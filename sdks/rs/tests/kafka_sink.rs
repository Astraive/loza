use flate2::read::GzDecoder;
use loza::{Config, KafkaSink, New, Params, KAFKA_TOPIC_HEADER};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const ACCEPTED_RESPONSE: &str = r#"{"accepted":1,"rejected":0,"invalid":0,"acks":[]}"#;

fn find_headers_end(raw: &[u8]) -> Option<usize> {
    raw.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_content_length(head: &str) -> usize {
    head.lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                return value.trim().parse::<usize>().ok();
            }
            None
        })
        .unwrap_or(0)
}

fn read_http_request(stream: &mut TcpStream) -> (String, Vec<u8>) {
    let mut raw = Vec::new();
    let mut chunk = [0u8; 4096];
    let mut header_end = None;
    let mut content_length = 0usize;
    let deadline = Instant::now() + Duration::from_secs(5);

    while Instant::now() < deadline {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&chunk[..n]);
                if header_end.is_none() {
                    if let Some(pos) = find_headers_end(&raw) {
                        header_end = Some(pos + 4);
                        let head = String::from_utf8_lossy(&raw[..pos]);
                        content_length = parse_content_length(&head);
                    }
                }
                if let Some(end) = header_end {
                    if raw.len() >= end + content_length {
                        break;
                    }
                }
            }
            Err(err)
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.kind() == std::io::ErrorKind::TimedOut =>
            {
                break;
            }
            Err(err) => panic!("failed reading request: {err}"),
        }
    }

    let end = header_end.expect("missing HTTP header terminator");
    let head = String::from_utf8_lossy(&raw[..end - 4]).into_owned();
    let body = raw[end..].to_vec();
    (head, body)
}

fn header_value(head: &str, name: &str) -> Option<String> {
    head.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        if k.eq_ignore_ascii_case(name) {
            Some(v.trim().to_string())
        } else {
            None
        }
    })
}

fn decode_body(head: &str, body: &[u8]) -> serde_json::Value {
    let bytes =
        if header_value(head, "content-encoding").is_some_and(|v| v.eq_ignore_ascii_case("gzip")) {
            let mut decoder = GzDecoder::new(body);
            let mut out = Vec::new();
            decoder.read_to_end(&mut out).expect("gunzip body");
            out
        } else {
            body.to_vec()
        };
    serde_json::from_slice(&bytes).expect("parse collector envelope json")
}

type CapturedRequest = (String, Vec<u8>);

fn spawn_capture_server() -> (
    String,
    mpsc::Receiver<CapturedRequest>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept connection");
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let captured = read_http_request(&mut stream);
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            ACCEPTED_RESPONSE.len(),
            ACCEPTED_RESPONSE
        );
        stream
            .write_all(response.as_bytes())
            .expect("write response");
        let _ = tx.send(captured);
    });
    (format!("http://{addr}/events"), rx, handle)
}

#[test]
fn kafka_sink_attaches_topic_header_without_mutating_source_service() {
    let (endpoint, rx, handle) = spawn_capture_server();
    let cfg = Config::test("checkout").with_sink(KafkaSink(&endpoint, "orders-events"));
    let logger = New(cfg);

    let mut ev = logger.start_event(Params::new("order.created"));
    ev.finish("success").expect("finish event");
    logger.emit(&ev).expect("emit event");

    let (head, body) = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("receive request");
    handle.join().expect("server thread");

    assert_eq!(
        header_value(&head, KAFKA_TOPIC_HEADER).as_deref(),
        Some("orders-events")
    );
    let envelope = decode_body(&head, &body);
    assert_eq!(envelope["source"]["service"], serde_json::json!("checkout"));
    assert_eq!(
        envelope["events"][0]["service"],
        serde_json::json!("checkout")
    );
}

#[test]
fn kafka_sink_omits_topic_header_when_empty_or_whitespace() {
    for topic in ["", "   \t\n  "] {
        let (endpoint, rx, handle) = spawn_capture_server();
        let cfg = Config::test("checkout").with_sink(KafkaSink(&endpoint, topic));
        let logger = New(cfg);

        let mut ev = logger.start_event(Params::new("order.created"));
        ev.finish("success").expect("finish event");
        logger.emit(&ev).expect("emit event");

        let (head, _body) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("receive request");
        handle.join().expect("server thread");

        assert_eq!(
            header_value(&head, KAFKA_TOPIC_HEADER),
            None,
            "expected {KAFKA_TOPIC_HEADER} to be omitted for topic {topic:?}"
        );
    }
}
