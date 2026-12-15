use loza::Config;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

static ENV_LOCK: Mutex<()> = Mutex::new(());

const MANAGED_ENV_VARS: &[&str] = &[
    "HOME",
    "LOZA_RS_DEFAULTS",
    "LOZA_RS_CONFIG",
    "LOZA_DSN",
    "LOZA_SERVICE_NAME",
    "LOZA_SERVICE",
    "LOZA_SERVICE_VERSION",
    "LOZA_VERSION",
    "LOZA_ENVIRONMENT",
    "LOZA_ENV",
    "LOZA_REGION",
    "LOZA_LOG_LEVEL",
    "LOZA_LEVEL",
    "LOZA_API_KEY",
    "LOZA_COLLECTOR_API_KEY",
    "LOZA_COLLECTOR_URL",
    "LOZA_COLLECTOR_ENDPOINT",
    "LOZA_BATCH_SIZE",
    "LOZA_FLUSH_INTERVAL",
    "LOZA_MAX_BUFFER_SIZE",
    "LOZA_MAX_RETRIES",
    "LOZA_TIMEOUT",
    "SERVICE",
    "LOG_LEVEL",
    "API_KEY",
    "COLLECTOR_URL",
    "VERSION",
    "ENVIRONMENT",
    "RELEASE",
    "NAMESPACE",
];

struct EnvGuard {
    saved_env: HashMap<String, Option<String>>,
    saved_cwd: PathBuf,
}

impl EnvGuard {
    fn new() -> Self {
        let mut saved_env = HashMap::new();
        for &key in MANAGED_ENV_VARS {
            saved_env.insert(key.to_string(), std::env::var(key).ok());
            std::env::remove_var(key);
        }
        let saved_cwd = std::env::current_dir().expect("current_dir");
        Self {
            saved_env,
            saved_cwd,
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        let _ = std::env::set_current_dir(&self.saved_cwd);
        for (key, value) in &self.saved_env {
            match value {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }
}

fn spec_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("spec")
}

fn load_fixture(relative_path: &str) -> Value {
    let full = spec_dir().join(relative_path);
    let raw = fs::read_to_string(&full)
        .unwrap_or_else(|e| panic!("failed to read fixture {}: {e}", full.display()));
    serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("failed to parse fixture {}: {e}", full.display()))
}

fn make_temp_dir(label: &str) -> PathBuf {
    let unique = format!(
        "loza-rs-conformance-{}-{}-{}",
        label,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn write_yaml_map(path: &Path, map: &serde_json::Map<String, Value>) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent dir");
    }
    let mut out = String::new();
    for (k, v) in map {
        match v {
            Value::String(s) => out.push_str(&format!("{k}: \"{s}\"\n")),
            Value::Number(n) => out.push_str(&format!("{k}: {n}\n")),
            Value::Bool(b) => out.push_str(&format!("{k}: {b}\n")),
            _ => {}
        }
    }
    fs::write(path, out).expect("write yaml");
}

fn normalize_level(s: &str) -> String {
    match s.to_ascii_lowercase().as_str() {
        "warning" => "warn".to_string(),
        other => other.to_string(),
    }
}

#[test]
fn config_conformance_precedence_fixture() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let fixture = load_fixture("fixtures/config/precedence.json");
    let cases = fixture["cases"].as_array().expect("cases array");

    for case in cases {
        let _guard = EnvGuard::new();
        let id = case["id"].as_str().expect("case id");
        let work_dir = make_temp_dir(id);
        let home_dir = work_dir.join("home");
        fs::create_dir_all(&home_dir).expect("create home");
        std::env::set_var("HOME", &home_dir);
        std::env::set_current_dir(&work_dir).expect("chdir");

        if let Some(file_cfg) = case["file_config"].as_object() {
            if !file_cfg.is_empty() {
                write_yaml_map(&work_dir.join("loza.yaml"), file_cfg);
            }
        }

        if let Some(env_map) = case["env"].as_object() {
            for (k, v) in env_map {
                if let Some(s) = v.as_str() {
                    std::env::set_var(k, s);
                }
            }
        }

        let mut code_cfg = Config::default();
        if let Some(obj) = case["code_config"].as_object() {
            if let Some(s) = obj.get("service").and_then(Value::as_str) {
                code_cfg = code_cfg.with_service(s);
            }
            if let Some(s) = obj.get("collector_url").and_then(Value::as_str) {
                code_cfg = code_cfg.with_collector_endpoint(s);
            }
            if let Some(s) = obj.get("environment").and_then(Value::as_str) {
                code_cfg = code_cfg.with_environment(s);
            }
            if let Some(s) = obj.get("level").and_then(Value::as_str) {
                code_cfg.level = s.to_string();
            }
        }

        let logger = loza::new_client(code_cfg)
            .unwrap_or_else(|e| panic!("case {id}: new_client failed: {e}"));
        let resolved = logger.config();
        let expected = case["expected"].as_object().expect("expected map");

        if let Some(svc) = expected.get("service").and_then(Value::as_str) {
            assert_eq!(resolved.service, svc, "case {id}: service mismatch");
        }
        if let Some(url) = expected.get("collector_url").and_then(Value::as_str) {
            assert_eq!(
                resolved.collector_endpoint, url,
                "case {id}: collector_endpoint mismatch"
            );
        }
        if let Some(env) = expected.get("environment").and_then(Value::as_str) {
            assert_eq!(resolved.environment, env, "case {id}: environment mismatch");
        }
        if let Some(lvl) = expected.get("level").and_then(Value::as_str) {
            assert_eq!(
                normalize_level(&resolved.level),
                lvl,
                "case {id}: level mismatch"
            );
        }

        let _ = fs::remove_dir_all(&work_dir);
    }
}

#[test]
fn config_conformance_home_discovery_fixture() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let fixture = load_fixture("fixtures/config/home_config_discovery.json");
    let home_rel = fixture["home_relative_path"]
        .as_str()
        .expect("home_relative_path");

    // 1) Only ~/.loza/config.yaml present
    {
        let _guard = EnvGuard::new();
        let work_dir = make_temp_dir("home-only");
        let home_dir = work_dir.join("home");
        fs::create_dir_all(&home_dir).expect("create home");
        std::env::set_var("HOME", &home_dir);
        std::env::set_current_dir(&work_dir).expect("chdir");

        write_yaml_map(
            &home_dir.join(home_rel),
            fixture["home_config"].as_object().expect("home_config"),
        );

        let cfg = Config::try_from_env().expect("try_from_env with home config");
        let expected = fixture["expected_home_only"].as_object().unwrap();
        assert_eq!(cfg.service, expected["service"].as_str().unwrap());
        assert_eq!(
            cfg.collector_endpoint,
            expected["collector_url"].as_str().unwrap()
        );
        assert_eq!(cfg.environment, expected["environment"].as_str().unwrap());

        let _ = fs::remove_dir_all(&work_dir);
    }

    // 2) Working-directory loza.yaml overrides ~/.loza/config.yaml
    {
        let _guard = EnvGuard::new();
        let work_dir = make_temp_dir("home-and-cwd");
        let home_dir = work_dir.join("home");
        fs::create_dir_all(&home_dir).expect("create home");
        std::env::set_var("HOME", &home_dir);
        std::env::set_current_dir(&work_dir).expect("chdir");

        write_yaml_map(
            &home_dir.join(home_rel),
            fixture["home_config"].as_object().expect("home_config"),
        );
        write_yaml_map(
            &work_dir.join("loza.yaml"),
            fixture["cwd_config"].as_object().expect("cwd_config"),
        );

        let cfg = Config::try_from_env().expect("try_from_env with cwd config");
        let expected = fixture["expected_with_cwd"].as_object().unwrap();
        assert_eq!(cfg.service, expected["service"].as_str().unwrap());
        assert_eq!(
            cfg.collector_endpoint,
            expected["collector_url"].as_str().unwrap()
        );

        let _ = fs::remove_dir_all(&work_dir);
    }
}

#[test]
fn config_conformance_canonical_env_vars_fixture() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let fixture = load_fixture("fixtures/config/canonical_env_vars.json");

    // 1) Canonical LOZA_* vars are applied
    {
        let _guard = EnvGuard::new();
        let work_dir = make_temp_dir("canonical-env");
        let home_dir = work_dir.join("home");
        fs::create_dir_all(&home_dir).expect("create home");
        std::env::set_var("HOME", &home_dir);
        std::env::set_current_dir(&work_dir).expect("chdir");

        for (k, v) in fixture["canonical_env"].as_object().unwrap() {
            std::env::set_var(k, v.as_str().unwrap());
        }

        let cfg = Config::try_from_env().expect("try_from_env canonical");
        let expected = fixture["expected_canonical"].as_object().unwrap();
        assert_eq!(cfg.service, expected["service"].as_str().unwrap());
        assert_eq!(
            normalize_level(&cfg.level),
            expected["level"].as_str().unwrap()
        );
        assert_eq!(cfg.api_key, expected["api_key"].as_str().unwrap());
        assert_eq!(
            cfg.collector_endpoint,
            expected["collector_url"].as_str().unwrap()
        );

        let _ = fs::remove_dir_all(&work_dir);
    }

    // 2) Unprefixed env vars are ignored
    {
        let _guard = EnvGuard::new();
        let work_dir = make_temp_dir("unprefixed-env");
        let home_dir = work_dir.join("home");
        fs::create_dir_all(&home_dir).expect("create home");
        std::env::set_var("HOME", &home_dir);
        std::env::set_current_dir(&work_dir).expect("chdir");

        for (k, v) in fixture["unprefixed_env"].as_object().unwrap() {
            std::env::set_var(k, v.as_str().unwrap());
        }

        let cfg = Config::try_from_env().expect("try_from_env unprefixed");
        assert_ne!(cfg.service, "unprefixed-svc");
        assert_ne!(normalize_level(&cfg.level), "fatal");
        assert_ne!(cfg.api_key, "unprefixed-key");
        assert_ne!(cfg.collector_endpoint, "https://unprefixed.example.com");

        let _ = fs::remove_dir_all(&work_dir);
    }
}

#[test]
fn config_conformance_default_timeout_and_defaults_yaml_keys() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let fixture = load_fixture("fixtures/config/default_timeout.json");
    let expected_timeout_ms = fixture["expected_timeout_ms"].as_u64().unwrap();

    let _guard = EnvGuard::new();
    let work_dir = make_temp_dir("defaults-yaml");
    let home_dir = work_dir.join("home");
    fs::create_dir_all(&home_dir).expect("create home");
    std::env::set_var("HOME", &home_dir);
    std::env::set_current_dir(&work_dir).expect("chdir");

    // Verify default timeout without any files
    let base_cfg = Config::default();
    assert_eq!(base_cfg.timeout_ms, expected_timeout_ms);

    // Verify all 6 keys in sdks/rs/loza-rs.defaults.yaml load into Config
    let defaults_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("loza-rs.defaults.yaml");
    std::env::set_var("LOZA_RS_DEFAULTS", &defaults_path);
    let cfg = Config::try_from_env().expect("try_from_env with loza-rs.defaults.yaml");
    assert_eq!(cfg.collector_endpoint, "http://localhost:9308");
    assert_eq!(cfg.collector_name, "default");
    assert_eq!(cfg.async_config.batch_size, 100);
    assert_eq!(cfg.async_config.flush_interval_ms, 5000);
    assert_eq!(cfg.async_config.queue_size, 10000);
    assert_eq!(cfg.async_config.max_retries, 3);
    assert_eq!(cfg.timeout_ms, expected_timeout_ms);

    let _ = fs::remove_dir_all(&work_dir);
}

#[test]
fn config_conformance_malformed_dsn_fixture() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let fixture = load_fixture("fixtures/config/malformed_dsn.json");
    let invalid_dsns = fixture["invalid_dsns"].as_array().expect("invalid_dsns");

    for raw in invalid_dsns {
        let dsn = raw.as_str().expect("dsn str");
        let _guard = EnvGuard::new();
        let work_dir = make_temp_dir("malformed-dsn");
        let home_dir = work_dir.join("home");
        fs::create_dir_all(&home_dir).expect("create home");
        std::env::set_var("HOME", &home_dir);
        std::env::set_current_dir(&work_dir).expect("chdir");

        std::env::set_var("LOZA_DSN", dsn);

        // Fallible entrypoints must return Err
        assert!(
            Config::try_from_env().is_err(),
            "Config::try_from_env() should fail for malformed LOZA_DSN={dsn:?}"
        );
        assert!(
            loza::new_client(Config::default()).is_err(),
            "new_client(Config::default()) should fail for malformed LOZA_DSN={dsn:?}"
        );

        // Infallible constructors must remain panic-free
        let _ = Config::from_env();
        let _ = Config::dev("svc");
        let _ = Config::production("svc");
        let _ = Config::test("svc");

        let _ = fs::remove_dir_all(&work_dir);
    }
}
