#[cfg(test)]
mod tests {
    use super::super::*;
    use serde_json::json;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    // Serializes the tests that mutate the process-wide custom id generator.
    static ID_GEN_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn internal_core_helpers_cover_parsing_and_transitions() {
        assert_eq!(core::level::Level::parse("DEBUG").as_str(), "debug");
        assert_eq!(core::level::Level::parse("warn").as_str(), "warn");
        assert_eq!(core::level::Level::parse("error").as_str(), "error");
        assert_eq!(core::level::Level::parse("fatal").as_str(), "fatal");
        assert_eq!(core::level::Level::parse("unknown").as_str(), "info");
        assert_eq!(core::pipeline_order().len(), 8);
        assert!(core::canonical::is_canonical("service"));
        assert!(!core::canonical::is_canonical("custom"));
        assert_eq!(
            core::dotkey::split_dot_key(".user..name."),
            vec!["user", "name"]
        );
        assert_eq!(core::dotkey::snake_key("user.name"), "user_name");
        assert_eq!(core::dotkey::camel_key("user.first_name"), "userFirst_name");

        for (raw, expected) in [
            (
                "canonical_wins",
                core::duplicate_policy::DuplicatePolicy::CanonicalWins,
            ),
            (
                "user_wins",
                core::duplicate_policy::DuplicatePolicy::UserWins,
            ),
            (
                "first_wins",
                core::duplicate_policy::DuplicatePolicy::FirstWins,
            ),
            (
                "last_wins",
                core::duplicate_policy::DuplicatePolicy::LastWins,
            ),
            (
                "keep_both",
                core::duplicate_policy::DuplicatePolicy::KeepBoth,
            ),
            (
                "error_on_duplicate",
                core::duplicate_policy::DuplicatePolicy::ErrorOnDuplicate,
            ),
        ] {
            assert_eq!(
                core::duplicate_policy::DuplicatePolicy::parse(raw).unwrap(),
                expected
            );
        }
        assert!(core::duplicate_policy::DuplicatePolicy::parse("other").is_err());
        assert_eq!(
            core::duplicate_policy::StrictMode::parse("warn").unwrap(),
            core::duplicate_policy::StrictMode::Warn
        );
        assert_eq!(
            core::duplicate_policy::StrictMode::parse("enforce").unwrap(),
            core::duplicate_policy::StrictMode::Enforce
        );
        assert_eq!(
            core::duplicate_policy::StrictMode::parse("off").unwrap(),
            core::duplicate_policy::StrictMode::Off
        );
        assert!(core::duplicate_policy::StrictMode::parse("invalid").is_err());
        use self::core::duplicate_policy::DuplicatePolicy::*;
        assert_eq!(
            core::duplicate::resolve_duplicate(json!("old"), json!("new"), CanonicalWins).unwrap(),
            json!("old")
        );
        assert_eq!(
            core::duplicate::resolve_duplicate(json!("old"), json!("new"), FirstWins).unwrap(),
            json!("old")
        );
        assert_eq!(
            core::duplicate::resolve_duplicate(json!("old"), json!("new"), UserWins).unwrap(),
            json!("new")
        );
        assert_eq!(
            core::duplicate::resolve_duplicate(json!("old"), json!("new"), LastWins).unwrap(),
            json!("new")
        );
        assert_eq!(
            core::duplicate::resolve_duplicate(json!("old"), json!("new"), KeepBoth).unwrap(),
            json!(["old", "new"])
        );
        assert_eq!(
            core::duplicate::resolve_duplicate(json!(["old"]), json!("new"), KeepBoth).unwrap(),
            json!(["old", "new"])
        );
        assert!(
            core::duplicate::resolve_duplicate(json!("old"), json!("new"), ErrorOnDuplicate)
                .is_err()
        );

        let _id_gen_guard = ID_GEN_TEST_LOCK.lock().unwrap();
        clock::freeze_at(1234);
        assert_eq!(clock::unix_millis(), 1234);
        clock::unfreeze();
        assert!(clock::unix_millis() > 0);
        core::uuidv7::set_id_generator(Box::new(|| "evt_test".to_string()));
        assert_eq!(core::uuidv7::new_event_id(), "evt_test");
        core::uuidv7::reset_id_generator();
        let default_id = core::uuidv7::new_event_id();
        assert_eq!(default_id.len(), 36);
        assert_eq!(default_id.as_bytes()[14], b'7');
        assert!(matches!(
            default_id.as_bytes()[19],
            b'8' | b'9' | b'a' | b'b'
        ));
    }

    #[test]
    fn reentrant_id_generator_does_not_deadlock() {
        let _id_gen_guard = ID_GEN_TEST_LOCK.lock().unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let handle = thread::spawn(move || {
            // The generator override is thread-local, so install it on the
            // same thread that calls `new_event_id`. The reentrant calls below
            // used to re-acquire the mutex `new_event_id` held while invoking
            // this closure (deadlocking); they must now return normally.
            core::uuidv7::set_id_generator(Box::new(|| {
                core::uuidv7::reset_id_generator();
                core::uuidv7::set_id_generator(Box::new(|| "inner".to_string()));
                "outer".to_string()
            }));
            let id = core::uuidv7::new_event_id();
            core::uuidv7::reset_id_generator();
            tx.send(id).unwrap();
        });

        let id = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("new_event_id deadlocked while calling a reentrant generator");
        handle.join().unwrap();
        assert_eq!(id, "outer");

        core::uuidv7::reset_id_generator();
    }

    #[test]
    fn camel_key_capitalizes_non_ascii_segment_starts() {
        // Regression: non-ASCII segment starts must be capitalized with the
        // Unicode-aware char::to_uppercase(), not to_ascii_uppercase().
        assert_eq!(core::dotkey::camel_key("user.éclair"), "userÉclair");
        // ASCII behavior is unchanged.
        assert_eq!(core::dotkey::camel_key("user.first_name"), "userFirst_name");
        // to_uppercase can yield multiple chars when a segment starts with
        // a character such as sharp s ("ß" -> "SS").
        assert_eq!(core::dotkey::camel_key("user.ßeta"), "userSSeta");
        assert_eq!(core::dotkey::camel_key("a.b.élan"), "aBÉlan");
    }

    #[test]
    fn internal_encoding_pool_retry_safe_and_environment_helpers_cover_edges() {
        assert_eq!(jsonenc::compact(&json!({"a": 1})).unwrap(), r#"{"a":1}"#);
        assert!(jsonenc::pretty(&json!({"a": 1})).unwrap().contains('\n'));
        assert_eq!(jsonenc::json_encoder(&json!(true)).unwrap(), "true");
        assert!(jsonenc::pretty_json_encoder(&json!([1, 2])).is_ok());
        assert_eq!(jsonenc::string::escape_control_chars("a\nb\tc"), "abc");
        assert_eq!(jsonenc::string::truncate_utf8("abc", 4), "abc");
        assert_eq!(jsonenc::string::truncate_utf8("aébc", 2), "a");
        assert_eq!(jsonenc::number::finite_f64(1.5), Some(1.5));
        assert_eq!(jsonenc::number::finite_f64(f64::NAN), None);
        assert_eq!(jsonenc::number::clamp_u64(u64::MAX as u128 + 1), u64::MAX);

        let mut pool = pool::StringPool::default();
        assert_eq!(pool.take(), "");
        pool.put("reused".to_string());
        assert_eq!(pool.take(), "");
        assert_eq!(pool.take(), "");

        let policy = retry::RetryPolicy::default();
        assert_eq!(policy.delay(0), Duration::ZERO);
        assert_eq!(policy.delay(1), Duration::from_millis(100));
        assert_eq!(policy.delay(20), policy.max_delay);

        assert_eq!(safe::recover_to_error(|| 7).unwrap(), 7);
        assert_eq!(
            safe::recover_to_error(|| panic!("boom")).unwrap_err(),
            "boom"
        );
        assert_eq!(
            safe::recover_to_error(|| std::panic::panic_any(42_u8)).unwrap_err(),
            "panic"
        );
        let security = safe::SecurityConfig::default();
        assert!(security.redact_by_default);
        assert!(!security.allow_pii);

        let key = "LOZA_INTERNAL_TEST_BOOL";
        std::env::remove_var(key);
        assert!(env::bool_var(key, true));
        std::env::set_var(key, "yes");
        assert!(env::bool_var(key, false));
        std::env::set_var(key, "off");
        assert!(!env::bool_var(key, true));
        std::env::set_var(key, "invalid");
        assert!(env::bool_var(key, true));
        assert_eq!(env::var(key).as_deref(), Some("invalid"));
        std::env::remove_var(key);
    }

    #[test]
    fn disk_buffer_keeps_events_enqueued_in_the_same_millisecond() {
        let dir =
            std::env::temp_dir().join(format!("loza-rs-queue-same-ms-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let disk = queue::DiskOfflineBuffer::new(&dir, 16);

        // With the clock frozen, the old `{millis}.json` naming scheme made
        // every write target the same path and overwrite the previous event.
        clock::freeze_at(1_700_000_000_000);
        for index in 0..3 {
            disk.enqueue(&format!("event-{index}")).unwrap();
        }
        clock::unfreeze();

        let mut drained = disk.drain().unwrap();
        drained.sort();
        assert_eq!(drained, vec!["event-0", "event-1", "event-2"]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn internal_queue_and_transport_cover_delivery_and_http_shapes() {
        let mut batcher = queue::ByteBatcher::with_limits(3, 2);
        assert!(batcher.push("ab".into()).is_none());
        assert_eq!(batcher.push("c".into()), None);
        assert_eq!(batcher.push("d".into()).unwrap(), vec!["ab", "c"]);
        assert_eq!(batcher.len(), 1);
        assert_eq!(batcher.drain(), vec!["d"]);
        assert!(batcher.is_empty());
        let mut bounded = queue::ByteBatcher::new(0);
        assert!(bounded.push("x".into()).is_none());
        assert_eq!(bounded.push("y".into()).unwrap(), vec!["x"]);

        let offline = queue::MemoryOfflineBuffer::new(1);
        assert!(offline.enqueue("first".into()));
        assert!(!offline.enqueue("second".into()));
        assert_eq!(offline.len(), 1);
        assert_eq!(offline.drain(), vec!["second"]);
        assert!(offline.is_empty());

        let dir = std::env::temp_dir().join(format!("loza-rs-queue-{}", std::process::id()));
        let disk = queue::DiskOfflineBuffer::new(&dir, 1);
        disk.enqueue("event").unwrap();
        assert_eq!(disk.drain().unwrap(), vec!["event"]);
        std::fs::remove_dir_all(&dir).ok();
        assert_eq!(queue::DeliveryStats::default().snapshot().enqueued, 0);

        let unsupported = transport::Transport::new()
            .send(&transport::HttpRequest::new("PATCH", "http://127.0.0.1:1"));
        assert_eq!(
            unsupported.unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        for method in ["GET", "POST", "PUT", "DELETE"] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let server = thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                let mut chunk = [0_u8; 512];
                loop {
                    let count = stream.read(&mut chunk).unwrap();
                    if count == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..count]);
                    if let Some(header_end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..header_end]);
                        let body_len = headers
                            .lines()
                            .find_map(|line| line.strip_prefix("Content-Length:"))
                            .and_then(|value| value.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        if request.len() >= header_end + 4 + body_len {
                            break;
                        }
                    }
                }
                stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Request-Id: req\r\nX-Deduped: 1\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .unwrap();
                stream.flush().unwrap();
            });
            let mut request = transport::HttpRequest::new(method, format!("http://{address}"))
                .with_header("X-Test", "yes");
            if method == "POST" || method == "PUT" {
                request = request.with_body("{}");
            }
            let response = transport::Transport::with_timeout_ms(1_000)
                .send(&request)
                .unwrap();
            assert_eq!(response.status_code, 200);
            assert_eq!(response.body, "{}");
            assert_eq!(response.headers["x-request-id"], "req");
            server.join().unwrap();
        }
    }

    #[test]
    fn disk_buffer_eviction_preserves_non_json_files() {
        let dir = std::env::temp_dir().join(format!(
            "loza-rs-evict-json-only-{}-{}",
            std::process::id(),
            fastrand::u64(..)
        ));
        let disk = queue::DiskOfflineBuffer::new(&dir, 1);

        // A non-JSON file whose name sorts before the timestamp-named JSON files.
        let unrelated = dir.join("!keep-me.txt");
        std::fs::write(&unrelated, "do not delete").unwrap();

        // Each enqueue writes a JSON file and triggers eviction (max_files = 1).
        disk.enqueue("first").unwrap();
        disk.enqueue("second").unwrap();

        assert!(
            unrelated.exists(),
            "eviction must not delete unrelated non-JSON files"
        );

        let json_files = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|entry| entry.ok())
            .filter(|entry| {
                entry
                    .path()
                    .extension()
                    .map(|ext| ext == "json")
                    .unwrap_or(false)
            })
            .count();
        assert_eq!(json_files, 1, "eviction must still cap JSON files");

        std::fs::remove_dir_all(&dir).ok();
    }
}
