//! Regression tests: capturing a request must surface the real `LozaError`
//! from `Logger::emit` instead of fabricating a `serde_json::Error` I/O error.

use loza::middleware::tower::{capture_request, capture_request_with_config, MiddlewareConfig};
use loza::{Config, LozaError, MemorySinkStore, SinkConfig};

#[test]
fn capture_helpers_return_transport_error_as_loza_error() {
    // A paused sink makes `Logger::emit` fail with a genuine
    // `LozaError::Transport`. Both capture paths must preserve that variant.
    let sink = SinkConfig::Memory(MemorySinkStore::new());
    let logger = loza::New(Config::test("web").with_sink(sink.clone()));

    loza::Pause(&sink);
    let plain = capture_request(&logger, "GET", "/health", 200);
    let configured =
        capture_request_with_config(&logger, &MiddlewareConfig::default(), "GET", "/health", 200);
    loza::Resume(&sink);

    for (name, result) in [
        ("capture_request", plain),
        ("capture_request_with_config", configured),
    ] {
        let err: LozaError = result.expect_err("expected a transport error from the paused sink");
        match err {
            LozaError::Transport(message) => {
                assert!(
                    message.contains("delivery_failed"),
                    "unexpected {name} transport message: {message}"
                );
            }
            other => panic!("expected {name} to return LozaError::Transport, got {other:?}"),
        }
    }
}
