use loza::{
    Attr, Config, HashKeys, MemorySinkStore, Params, RedactKeyPatterns, RedactKeys,
    RedactValuePatterns, RedactorConfig, SinkConfig, TryNew, TryRedactKeyPatterns,
    TryRedactValuePatterns,
};
use serde_json::Value;
use std::path::PathBuf;

fn load_fixture() -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("spec")
        .join("fixtures")
        .join("redaction")
        .join("redaction-contract.json");
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read fixture {}: {e}", path.display()));
    serde_json::from_str(&raw).expect("valid redaction fixture json")
}

fn emit_with_redactor(redactor: RedactorConfig, attrs: Vec<Attr>) -> Value {
    let store = MemorySinkStore::new();
    let cfg = Config::test("svc")
        .with_sink(SinkConfig::Memory(store.clone()))
        .with_redactor(redactor);
    let logger = TryNew(cfg).expect("logger creation should succeed");
    let mut ctx = logger.start_event(Params::new("redaction.test").with_kind("event"));
    for attr in attrs {
        logger.append(&mut ctx, attr);
    }
    logger
        .finish(&mut ctx, "success")
        .expect("finish should succeed");
    let raw = logger.emit(&ctx).expect("emit should succeed");
    serde_json::from_str(&raw).expect("valid emitted json")
}

fn lookup_emitted_str<'a>(emitted: &'a Value, key: &str) -> Option<&'a str> {
    if let Some(val) = emitted["attrs"].get(key).and_then(Value::as_str) {
        return Some(val);
    }
    if let Some(rest) = key.strip_prefix("user.") {
        if let Some(val) = emitted["user"].get(rest).and_then(Value::as_str) {
            return Some(val);
        }
    }
    // Walk dot-expanded nested objects in attrs (e.g. "db.password.reset" -> attrs.db.password = "[REDACTED]").
    let mut cur = &emitted["attrs"];
    for seg in key.split('.') {
        if let Some(s) = cur.as_str() {
            return Some(s);
        }
        cur = cur.get(seg)?;
    }
    cur.as_str()
}

#[test]
fn redaction_conformance_key_matching() {
    let fixture = load_fixture();
    let redacted = fixture["redacted_value"].as_str().unwrap();

    for key_val in fixture["key_matching"]["default_redactor_positive"]
        .as_array()
        .unwrap()
    {
        let key = key_val.as_str().unwrap();
        let emitted =
            emit_with_redactor(RedactorConfig::Default, vec![Attr::new(key, "sensitive")]);
        assert_eq!(
            lookup_emitted_str(&emitted, key),
            Some(redacted),
            "expected positive key {key:?} to be redacted"
        );
    }

    for key_val in fixture["key_matching"]["default_redactor_negative"]
        .as_array()
        .unwrap()
    {
        let key = key_val.as_str().unwrap();
        if key == "service" {
            // "service" is a reserved top-level canonical field (dropped from attrs under
            // strictMode=warn); verify neither the canonical top-level field nor a nested
            // "service" key is redacted by DefaultRedactor.
            let emitted = emit_with_redactor(
                RedactorConfig::Default,
                vec![Attr::new(
                    "nested",
                    serde_json::json!({ "service": "safe" }),
                )],
            );
            assert_eq!(
                emitted["service"].as_str(),
                Some("svc"),
                "expected canonical top-level key {key:?} NOT to be redacted"
            );
            assert_eq!(
                emitted["attrs"]["nested"]["service"].as_str(),
                Some("safe"),
                "expected nested key {key:?} NOT to be redacted"
            );
            continue;
        }
        let emitted = emit_with_redactor(RedactorConfig::Default, vec![Attr::new(key, "safe")]);
        assert_eq!(
            lookup_emitted_str(&emitted, key),
            Some("safe"),
            "expected negative key {key:?} NOT to be redacted"
        );
    }

    for tc in fixture["key_matching"]["custom_key_cases"]
        .as_array()
        .unwrap()
    {
        let wanted: Vec<&str> = tc["wanted"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        for key_val in tc["match"].as_array().unwrap() {
            let key = key_val.as_str().unwrap();
            let emitted = emit_with_redactor(RedactKeys(&wanted), vec![Attr::new(key, "v")]);
            assert_eq!(
                lookup_emitted_str(&emitted, key),
                Some(redacted),
                "expected {key:?} to match {wanted:?}"
            );
        }
        for key_val in tc["no_match"].as_array().unwrap() {
            let key = key_val.as_str().unwrap();
            let emitted = emit_with_redactor(RedactKeys(&wanted), vec![Attr::new(key, "v")]);
            assert_eq!(
                lookup_emitted_str(&emitted, key),
                Some("v"),
                "expected {key:?} NOT to match {wanted:?}"
            );
        }
    }
}

#[cfg(feature = "regex")]
#[test]
fn redaction_conformance_key_patterns_and_validation() {
    let fixture = load_fixture();
    let kp = &fixture["key_patterns"];
    let patterns: Vec<&str> = kp["patterns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    let redactor = TryRedactKeyPatterns(&patterns).expect("valid key patterns");

    let mut attrs = Vec::new();
    for (k, v) in kp["input"].as_object().unwrap() {
        attrs.push(Attr::new(k, v.clone()));
    }
    let emitted = emit_with_redactor(redactor, attrs);
    for (k, expected_val) in kp["expected"].as_object().unwrap() {
        assert_eq!(
            &emitted["attrs"][k], expected_val,
            "key pattern mismatch for {k:?}"
        );
    }

    for invalid_val in kp["invalid_patterns"].as_array().unwrap() {
        let invalid = invalid_val.as_str().unwrap();
        assert!(
            TryRedactKeyPatterns(&[invalid]).is_err(),
            "expected TryRedactKeyPatterns({invalid:?}) to error"
        );
        let cfg = Config::test("svc").with_redactor(RedactKeyPatterns(&[invalid]));
        assert!(
            TryNew(cfg).is_err(),
            "expected TryNew to reject invalid RedactKeyPatterns({invalid:?}) without panicking"
        );
    }
}

#[cfg(feature = "regex")]
#[test]
fn redaction_conformance_value_patterns_and_validation() {
    let fixture = load_fixture();
    let vp = &fixture["value_patterns"];
    let patterns: Vec<&str> = vp["patterns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    let redactor = TryRedactValuePatterns(&patterns).expect("valid value patterns");

    let mut attrs = Vec::new();
    for (k, v) in vp["input"].as_object().unwrap() {
        attrs.push(Attr::new(k, v.clone()));
    }
    let emitted = emit_with_redactor(redactor, attrs);
    for (k, expected_val) in vp["expected"].as_object().unwrap() {
        assert_eq!(
            &emitted["attrs"][k], expected_val,
            "value pattern mismatch for {k:?}"
        );
    }

    for invalid_val in vp["invalid_patterns"].as_array().unwrap() {
        let invalid = invalid_val.as_str().unwrap();
        assert!(
            TryRedactValuePatterns(&[invalid]).is_err(),
            "expected TryRedactValuePatterns({invalid:?}) to error"
        );
        let cfg = Config::test("svc").with_redactor(RedactValuePatterns(&[invalid]));
        assert!(
            TryNew(cfg).is_err(),
            "expected TryNew to reject invalid RedactValuePatterns({invalid:?}) without panicking"
        );
        // Legacy Patterns variant must also fail during config validation, never panic on emit.
        let legacy_cfg =
            Config::test("svc").with_redactor(RedactorConfig::Patterns(vec![invalid.to_string()]));
        assert!(
            TryNew(legacy_cfg).is_err(),
            "expected TryNew to reject invalid legacy Patterns({invalid:?})"
        );
    }
}

#[test]
fn redaction_conformance_hashing_with_env_secret() {
    let fixture = load_fixture();
    let h = &fixture["hashing"];
    let env_var = h["env_var"].as_str().unwrap();
    let secret = h["secret"].as_str().unwrap();
    let key = h["key"].as_str().unwrap();
    let value = h["value"].as_str().unwrap();
    let expected = h["expected_hmac_sha256"].as_str().unwrap();
    let bare = h["bare_sha256"].as_str().unwrap();

    let prev = std::env::var(env_var).ok();
    std::env::set_var(env_var, secret);
    let emitted = emit_with_redactor(HashKeys(&[key]), vec![Attr::new(key, value)]);
    match prev {
        Some(v) => std::env::set_var(env_var, v),
        None => std::env::remove_var(env_var),
    }

    let got = emitted["attrs"][key].as_str().expect("hashed string");
    assert_eq!(got, expected);
    assert_ne!(got, bare);
    assert_eq!(got.len(), 64);
}
