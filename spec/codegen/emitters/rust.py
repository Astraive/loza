from __future__ import annotations

import json
from typing import Any


def _rust_raw_string(text: str) -> str:
    """Wrap ``text`` in a Rust raw string literal with a safe hash delimiter.

    Raw strings do not interpret backslash escapes, so ``text`` (the JSON
    produced by ``json.dumps``) must be inserted verbatim. The only sequence
    that can close the literal is ``"`` followed by the chosen run of ``#``,
    so use one more ``#`` than the longest run present in the payload.
    """
    hashes = 1
    run = 0
    for char in text:
        if char == "#":
            run += 1
            hashes = max(hashes, run + 1)
        else:
            run = 0
    delim = "#" * hashes
    return f'r{delim}"{text}"{delim}'


def _render_rust_collector_routes(collector_routes: dict[str, Any]) -> str:
    routes = collector_routes["routes"]
    scope_variant = {
        "dataRoute": "CollectorRouteScope::DataRoute",
        "globalRoute": "CollectorRouteScope::GlobalRoute",
        "public": "CollectorRouteScope::Public",
    }
    lines = [
        "#[derive(Clone, Copy, Debug, Eq, PartialEq)]",
        "pub enum CollectorRouteScope {",
        "    DataRoute,",
        "    GlobalRoute,",
        "    Public,",
        "}",
        "",
        "#[derive(Clone, Copy, Debug, Eq, PartialEq)]",
        "pub struct CollectorRoute {",
        "    pub method: &'static str,",
        "    pub path: &'static str,",
        "    pub scope: CollectorRouteScope,",
        "}",
        "",
    ]
    for key, spec in routes.items():
        const_name = "ROUTE_" + key.upper()
        lines.extend(
            [
                f"pub const {const_name}: CollectorRoute = CollectorRoute {{",
                f'    method: {json.dumps(spec["method"])},',
                f'    path: {json.dumps(spec["path"])},',
                f'    scope: {scope_variant[spec["scope"]]},',
                "};",
            ]
        )
    lines.append("")
    return "\n".join(lines)


def render_rust_contract(contract: dict[str, Any]) -> str:
    transport = contract["transport"]
    limits = contract["limits"]
    collector_routes = contract.get("collector_routes", {"scope_prefix": "/collectors/{collector}", "routes": {}})
    routes_block = _render_rust_collector_routes(collector_routes)
    return (
        "use serde::{Deserialize, Serialize};\n"
        "use std::collections::{HashMap, HashSet};\n"
        + "pub const CONTRACT_JSON: &str = "
        + _rust_raw_string(json.dumps(contract, indent=2))
        + ";\n"
        + f'pub const LOZA_SPEC_VERSION: &str = "{contract["spec_version"]}";\n'
        + f'pub const LOZA_INGEST_API_VERSION: &str = "{contract["api_version"]}";\n'
        + f'pub const LOZA_EVENT_VERSION: &str = "{contract["event_version"]}";\n'
        + f'pub const MAX_EVENT_BYTES: usize = {limits["max_event_size_bytes"]};\n'
        + f'pub const MAX_BATCH_EVENTS: usize = {limits["max_batch_events"]};\n'
        + f'pub const MAX_BATCH_BYTES: usize = {limits["max_batch_size_bytes"]};\n'
        + f'pub const MAX_COLLECTOR_RESPONSE_BYTES: usize = {limits.get("max_collector_response_bytes", 10485760)};\n'
        + f'pub const MAX_ATTRS_DEPTH: usize = {limits.get("max_attrs_depth", 8)};\n'
        + f'pub const MAX_ATTR_KEY_LENGTH: usize = {limits.get("max_attr_key_length", 128)};\n'
        + f'pub const MAX_ATTR_VALUE_LENGTH: usize = {limits.get("max_attr_value_length", 4096)};\n'
        + f'pub const MAX_ERROR_STACK_LENGTH: usize = {limits.get("max_error_stack_length", 16384)};\n'
        + f'pub const COLLECTOR_SCOPE_PREFIX: &str = {json.dumps(collector_routes["scope_prefix"])};\n'
        + f'pub const DEFAULT_CONTENT_TYPE: &str = "{transport["default_content_type"]}";\n'
        + f'pub const DEFAULT_ENCODING: &str = "{transport["default_encoding"]}";\n'
        + f'pub const DEFAULT_COMPRESSION: bool = {str(transport["default_compression"]).lower()};\n'
        + f'pub const DEFAULT_NDJSON: bool = {str(transport["default_ndjson"]).lower()};\n'
        + f'pub const DEFAULT_BATCH_SIZE: usize = {transport["default_batch_size"]};\n'
        + f'pub const DEFAULT_FLUSH_INTERVAL_MS: u64 = {transport["default_flush_interval_ms"]};\n'
        + f'pub const DEFAULT_MAX_RETRIES: u32 = {transport["default_max_retries"]};\n'
        + f'pub const DEFAULT_TOTAL_ATTEMPTS: u32 = {transport["default_total_attempts"]};\n'
        + f'pub const DEFAULT_BASE_DELAY_MS: u64 = {transport["default_base_delay_ms"]};\n'
        + f'pub const DEFAULT_MAX_DELAY_MS: u64 = {transport["default_max_delay_ms"]};\n'
        + f'pub const DEFAULT_TIMEOUT_MS: u64 = {transport["default_timeout_ms"]};\n'
        + routes_block
        + "#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]\n"
        + "pub struct ValidationError { pub field: String, pub code: String, pub message: String, #[serde(default)] pub event_id: String, #[serde(default)] pub retryable: bool }\n"
        + "#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]\n"
        + "pub struct CollectorAck { #[serde(default)] pub index: Option<u64>, #[serde(default)] pub event_id: String, #[serde(default)] pub status: String, #[serde(default)] pub retryable: bool, #[serde(default)] pub reason: String, #[serde(default)] pub code: String, #[serde(default)] pub message: String, #[serde(default)] pub duplicate: bool }\n"
        + "#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]\n"
        + "pub struct CollectorError { #[serde(default)] pub index: Option<u64>, #[serde(default)] pub code: String, #[serde(default)] pub message: String, #[serde(default)] pub retryable: bool, #[serde(default)] pub field: String, #[serde(default)] pub event_id: String }\n"
        + "#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]\n"
        + "pub struct CollectorResponse { #[serde(default)] pub request_id: String, #[serde(default)] pub status: String, #[serde(default)] pub accepted: u64, #[serde(default)] pub rejected: u64, #[serde(default)] pub invalid: u64, #[serde(default)] pub quarantined: u64, #[serde(default)] pub duplicates: u64, #[serde(default)] pub deduped: u64, #[serde(default)] pub retry_after_ms: Option<u64>, #[serde(default)] pub reason: String, #[serde(default)] pub error: String, #[serde(default)] pub acks: Vec<CollectorAck>, #[serde(default)] pub errors: Vec<CollectorError> }\n"
        + """
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CollectorClassification {
    Success,
    Retryable(String),
    Permanent(String),
}

pub fn clamp_retry_delay_ms(delay_ms: u64, max_delay_ms: u64) -> u64 {
    delay_ms.min(max_delay_ms)
}

impl CollectorResponse {
    pub fn retryable_error(&self) -> Option<String> {
        if let Some(item) = self.errors.iter().find(|item| item.retryable) {
            return Some(if !item.message.is_empty() {
                item.message.clone()
            } else if !item.code.is_empty() {
                item.code.clone()
            } else {
                "retryable_error".to_string()
            });
        }
        if let Some(ack) = self.acks.iter().find(|ack| ack.retryable) {
            return Some(if !ack.message.is_empty() {
                ack.message.clone()
            } else if !ack.reason.is_empty() {
                ack.reason.clone()
            } else if !ack.status.is_empty() {
                ack.status.clone()
            } else {
                "retryable_ack".to_string()
            });
        }
        None
    }

    fn matched_quarantined_errors(&self) -> Vec<bool> {
        let mut matched = vec![false; self.errors.len()];
        if self.quarantined == 0
            || self.rejected > 0
            || self.invalid > 0
            || matches!(self.status.as_str(), "rejected" | "invalid")
        {
            return matched;
        }
        let mut event_indexes: HashMap<&str, HashSet<u64>> = HashMap::new();
        for ack in &self.acks {
            if !ack.event_id.is_empty() {
                if let Some(idx) = ack.index {
                    event_indexes.entry(ack.event_id.as_str()).or_default().insert(idx);
                }
            }
        }
        for item in &self.errors {
            if !item.event_id.is_empty() {
                if let Some(idx) = item.index {
                    event_indexes.entry(item.event_id.as_str()).or_default().insert(idx);
                }
            }
        }
        let mut quarantine_keys: Vec<String> = vec![String::new(); self.acks.len()];
        let mut quarantine_key_ids: HashMap<String, String> = HashMap::new();
        let mut conflicting_keys: HashSet<String> = HashSet::new();
        let mut ambiguous = false;
        for (i, ack) in self.acks.iter().enumerate() {
            if ack.status != "quarantined" || ack.retryable {
                continue;
            }
            let key = if let Some(idx) = ack.index {
                format!("index:{idx}")
            } else if !ack.event_id.is_empty() {
                match event_indexes.get(ack.event_id.as_str()).map(|s| s.len()).unwrap_or(0) {
                    0 => format!("event:{}", ack.event_id),
                    1 => {
                        let idx = *event_indexes[ack.event_id.as_str()].iter().next().unwrap();
                        format!("index:{idx}")
                    }
                    _ => {
                        ambiguous = true;
                        format!("ambiguous-event:{i}")
                    }
                }
            } else {
                format!("position:{i}")
            };
            quarantine_keys[i] = key.clone();
            if let Some(prev) = quarantine_key_ids.get(&key) {
                if !prev.is_empty() && !ack.event_id.is_empty() && prev != &ack.event_id {
                    conflicting_keys.insert(key);
                }
            } else if !ack.event_id.is_empty() {
                quarantine_key_ids.insert(key, ack.event_id.clone());
            }
        }
        let distinct: HashSet<&str> = quarantine_keys.iter().filter(|k| !k.is_empty()).map(|s| s.as_str()).collect();
        if !ambiguous && distinct.len() as u64 == self.quarantined {
            for (i, ack) in self.acks.iter().enumerate() {
                let key = &quarantine_keys[i];
                if key.is_empty() || conflicting_keys.contains(key) {
                    continue;
                }
                for (j, item) in self.errors.iter().enumerate() {
                    if item.retryable {
                        continue;
                    }
                    let ids_agree = item.event_id.is_empty() || ack.event_id.is_empty() || item.event_id == ack.event_id;
                    let same_index = item.index.is_some() && ack.index.is_some() && item.index == ack.index;
                    let same_event_id = !item.event_id.is_empty()
                        && item.event_id == ack.event_id
                        && event_indexes.get(item.event_id.as_str()).map(|s| s.len()).unwrap_or(0) <= 1
                        && (item.index.is_none() || ack.index.is_none() || item.index == ack.index);
                    if ids_agree && (same_index || same_event_id) {
                        matched[j] = true;
                    }
                }
            }
        }
        matched
    }

    pub fn permanent_failure(&self) -> Option<String> {
        let matched = self.matched_quarantined_errors();
        for (i, item) in self.errors.iter().enumerate() {
            if item.retryable || matched[i] {
                continue;
            }
            return Some(if !item.message.is_empty() {
                item.message.clone()
            } else if !item.code.is_empty() {
                item.code.clone()
            } else {
                "permanent collector error".to_string()
            });
        }
        if let Some(ack) = self
            .acks
            .iter()
            .find(|ack| !ack.retryable && matches!(ack.status.as_str(), "rejected" | "invalid"))
        {
            return Some(if !ack.reason.is_empty() {
                ack.reason.clone()
            } else if !ack.message.is_empty() {
                ack.message.clone()
            } else {
                ack.status.clone()
            });
        }
        if matches!(self.status.as_str(), "rejected" | "invalid") || self.rejected > 0 || self.invalid > 0 {
            return Some(self.summary_message());
        }
        if matches!(self.status.as_str(), "partial" | "quarantined") {
            if self.quarantined > 0 && self.rejected == 0 && self.invalid == 0 {
                return None;
            }
            return Some(self.summary_message());
        }
        None
    }

    pub fn summary_message(&self) -> String {
        if !self.error.is_empty() {
            self.error.clone()
        } else if !self.reason.is_empty() {
            self.reason.clone()
        } else {
            format!(
                "accepted={} rejected={} invalid={}",
                self.accepted, self.rejected, self.invalid
            )
        }
    }
}

pub fn classify_collector_response(status_code: u16, response: &CollectorResponse) -> CollectorClassification {
    if let Some(detail) = response.retryable_error() {
        return CollectorClassification::Retryable(detail);
    }
    if status_code == 429 || status_code == 503 {
        return CollectorClassification::Retryable(response.summary_message());
    }
    let perm = response.permanent_failure();
    if status_code >= 300 {
        return CollectorClassification::Permanent(perm.unwrap_or_else(|| response.summary_message()));
    }
    if let Some(detail) = perm {
        return CollectorClassification::Permanent(detail);
    }
    CollectorClassification::Success
}
"""
    )


def _rust_str_slice(values: list[str]) -> str:
    joined = ", ".join(json.dumps(v) for v in values)
    if len(joined) <= 60:
        return f"&[{joined}]"
    lines = "\n".join(f"    {json.dumps(v)}," for v in values)
    return f"&[\n{lines}\n]"


def render_rust_sdk_contract(contract: dict[str, Any]) -> str:
    """Render sdks/rs/src/generated/spec_contract.rs from the canonical spec contract."""
    transport = contract["transport"]
    limits = contract["limits"]
    enums = contract["enums"]
    collector_routes = contract["collector_routes"]
    routes_block = _render_rust_collector_routes(collector_routes)
    retryable_statuses = ", ".join(str(s) for s in transport["retryable_http_statuses"])
    top_level_fields = sorted(
        set(contract["allowed_top_level_fields"])
        | {"deployment_id", "host", "parent_id", "region", "runtime"}
    )
    canonical_fields = sorted(
        set(contract["canonical_fields"])
        | {"deployment_id", "host", "parent_id", "region", "runtime"}
    )
    collector_statuses = contract["collector_statuses"]

    return (
        "#![allow(dead_code)]\n"
        "// Code generated by spec/codegen/generate.py. DO NOT EDIT BY HAND.\n\n"
        "use serde::{Deserialize, Serialize};\n"
        "use serde_json::{json, Map, Value};\n"
        "use std::collections::{BTreeSet, HashMap, HashSet};\n\n"
        f'pub const LOZA_SPEC_VERSION: &str = "{contract["spec_version"]}";\n'
        f'pub const LOZA_INGEST_API_VERSION: &str = "{contract["api_version"]}";\n'
        f'pub const LOZA_EVENT_VERSION: &str = "{contract["event_version"]}";\n'
        f'pub const MAX_EVENT_BYTES: usize = {limits["max_event_size_bytes"]};\n'
        f'pub const MAX_BATCH_EVENTS: usize = {limits["max_batch_events"]};\n'
        f'pub const MAX_BATCH_SIZE_BYTES: usize = {limits["max_batch_size_bytes"]};\n'
        f'pub const MAX_COLLECTOR_RESPONSE_BYTES: usize = {limits["max_collector_response_bytes"]};\n'
        f'pub const MAX_ATTRS_DEPTH: usize = {limits["max_attrs_depth"]};\n'
        f'pub const MAX_ATTR_KEY_LENGTH: usize = {limits["max_attr_key_length"]};\n'
        f'pub const MAX_ATTR_VALUE_LENGTH: usize = {limits["max_attr_value_length"]};\n'
        f'pub const MAX_ERROR_STACK_LENGTH: usize = {limits["max_error_stack_length"]};\n'
        f'pub const COLLECTOR_SCOPE_PREFIX: &str = {json.dumps(collector_routes["scope_prefix"])};\n\n'
        f'pub const DEFAULT_CONTENT_TYPE: &str = "{transport["default_content_type"]}";\n'
        f'pub const DEFAULT_ENCODING: &str = "{transport["default_encoding"]}";\n'
        f'pub const DEFAULT_COMPRESSION: bool = {str(transport["default_compression"]).lower()};\n'
        f'pub const DEFAULT_NDJSON: bool = {str(transport["default_ndjson"]).lower()};\n'
        f'pub const DEFAULT_BATCH_SIZE: usize = {transport["default_batch_size"]};\n'
        f'pub const DEFAULT_FLUSH_INTERVAL_MS: u64 = {transport["default_flush_interval_ms"]};\n'
        f'pub const DEFAULT_MAX_RETRIES: u32 = {transport["default_max_retries"]};\n'
        f'pub const DEFAULT_TOTAL_ATTEMPTS: u32 = {transport["default_total_attempts"]};\n'
        f'pub const DEFAULT_BASE_DELAY_MS: u64 = {transport["default_base_delay_ms"]};\n'
        f'pub const DEFAULT_MAX_DELAY_MS: u64 = {transport["default_max_delay_ms"]};\n'
        f'pub const DEFAULT_TIMEOUT_MS: u64 = {transport["default_timeout_ms"]};\n'
        f"pub const RETRYABLE_HTTP_STATUSES: &[u16] = &[{retryable_statuses}];\n\n"
        f"{routes_block}"
        f'pub const ALLOWED_KINDS: &[&str] = {_rust_str_slice(enums["kinds"])};\n'
        f'pub const ALLOWED_LEVELS: &[&str] = {_rust_str_slice(enums["levels"])};\n'
        f'pub const ALLOWED_OUTCOMES: &[&str] = {_rust_str_slice(enums["outcomes"])};\n'
        f'pub const ALLOWED_PARTIAL_REASONS: &[&str] = {_rust_str_slice(enums["partial_reasons"])};\n'
        f'pub const ALLOWED_EVENT_STATES: &[&str] = {_rust_str_slice(enums["event_states"])};\n'
        f"pub const ALLOWED_COLLECTOR_STATUSES: &[&str] =\n"
        f"    {_rust_str_slice(collector_statuses)};\n\n"
        f"pub const ALLOWED_TOP_LEVEL_FIELDS: &[&str] = {_rust_str_slice(top_level_fields)};\n\n"
        f"pub const CANONICAL_FIELDS: &[&str] = {_rust_str_slice(canonical_fields)};\n"
        + r"""
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CollectorAck {
    #[serde(default)]
    pub index: Option<i64>,
    #[serde(default)]
    pub event_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub retryable: bool,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub message: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CollectorError {
    #[serde(default)]
    pub index: Option<i64>,
    #[serde(default)]
    pub event_id: String,
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CollectorResponse {
    #[serde(default)]
    pub request_id: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub accepted: u64,
    #[serde(default)]
    pub rejected: u64,
    #[serde(default)]
    pub invalid: u64,
    #[serde(default)]
    pub quarantined: u64,
    #[serde(default)]
    pub deduped: u64,
    #[serde(default)]
    pub duplicates: u64,
    #[serde(default)]
    pub retry_after_ms: Option<u64>,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub error: String,
    #[serde(default)]
    pub acks: Vec<CollectorAck>,
    #[serde(default)]
    pub errors: Vec<CollectorError>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CollectorClassification {
    Success,
    Retryable(String),
    Permanent(String),
}

pub fn clamp_retry_delay_ms(delay_ms: u64, max_delay_ms: u64) -> u64 {
    delay_ms.min(max_delay_ms)
}

impl CollectorResponse {
    pub fn summary(&self) -> String {
        if !self.error.is_empty() {
            self.error.clone()
        } else if !self.reason.is_empty() {
            self.reason.clone()
        } else {
            format!(
                "accepted={} rejected={} invalid={}",
                self.accepted, self.rejected, self.invalid
            )
        }
    }

    pub fn retryable_error(&self) -> Option<String> {
        self.errors
            .iter()
            .find(|item| item.retryable)
            .map(|item| {
                if !item.message.is_empty() {
                    item.message.clone()
                } else if !item.code.is_empty() {
                    item.code.clone()
                } else {
                    "retryable_error".to_string()
                }
            })
            .or_else(|| {
                self.acks.iter().find(|ack| ack.retryable).map(|ack| {
                    if !ack.message.is_empty() {
                        ack.message.clone()
                    } else if !ack.reason.is_empty() {
                        ack.reason.clone()
                    } else if !ack.status.is_empty() {
                        ack.status.clone()
                    } else {
                        "retryable_ack".to_string()
                    }
                })
            })
    }

    fn matched_quarantined_errors(&self) -> Vec<bool> {
        let mut matched = vec![false; self.errors.len()];
        if self.quarantined == 0
            || self.rejected > 0
            || self.invalid > 0
            || matches!(self.status.as_str(), "rejected" | "invalid")
        {
            return matched;
        }
        let mut event_indexes: HashMap<&str, HashSet<i64>> = HashMap::new();
        for ack in &self.acks {
            if !ack.event_id.is_empty() {
                if let Some(idx) = ack.index.filter(|v| *v >= 0) {
                    event_indexes.entry(&ack.event_id).or_default().insert(idx);
                }
            }
        }
        for item in &self.errors {
            if !item.event_id.is_empty() {
                if let Some(idx) = item.index.filter(|v| *v >= 0) {
                    event_indexes.entry(&item.event_id).or_default().insert(idx);
                }
            }
        }
        let mut quarantine_keys = vec![String::new(); self.acks.len()];
        let mut key_ids: HashMap<String, String> = HashMap::new();
        let mut conflicting: HashSet<String> = HashSet::new();
        let mut ambiguous = false;
        for (i, ack) in self.acks.iter().enumerate() {
            if ack.status != "quarantined" || ack.retryable {
                continue;
            }
            let key = if let Some(idx) = ack.index.filter(|v| *v >= 0) {
                format!("index:{idx}")
            } else if !ack.event_id.is_empty() {
                match event_indexes.get(ack.event_id.as_str()) {
                    None => format!("event:{}", ack.event_id),
                    Some(idxs) if idxs.is_empty() => format!("event:{}", ack.event_id),
                    Some(idxs) if idxs.len() == 1 => {
                        format!("index:{}", idxs.iter().next().unwrap())
                    }
                    Some(_) => {
                        ambiguous = true;
                        format!("ambiguous-event:{i}")
                    }
                }
            } else {
                format!("position:{i}")
            };
            if let Some(prev) = key_ids.get(&key) {
                if !ack.event_id.is_empty() && prev != &ack.event_id {
                    conflicting.insert(key.clone());
                }
            } else if !ack.event_id.is_empty() {
                key_ids.insert(key.clone(), ack.event_id.clone());
            }
            quarantine_keys[i] = key;
        }
        let distinct: HashSet<&String> = quarantine_keys.iter().filter(|k| !k.is_empty()).collect();
        if !ambiguous && distinct.len() as u64 == self.quarantined {
            for (i, ack) in self.acks.iter().enumerate() {
                let key = &quarantine_keys[i];
                if key.is_empty() || conflicting.contains(key) {
                    continue;
                }
                for (j, item) in self.errors.iter().enumerate() {
                    if item.retryable {
                        continue;
                    }
                    let ids_agree = item.event_id.is_empty()
                        || ack.event_id.is_empty()
                        || item.event_id == ack.event_id;
                    let same_index = item.index.is_some() && item.index == ack.index;
                    let same_event_id = !item.event_id.is_empty()
                        && item.event_id == ack.event_id
                        && event_indexes
                            .get(item.event_id.as_str())
                            .map(|s| s.len())
                            .unwrap_or(0)
                            <= 1
                        && (item.index.is_none() || ack.index.is_none() || item.index == ack.index);
                    if ids_agree && (same_index || same_event_id) {
                        matched[j] = true;
                    }
                }
            }
        }
        matched
    }

    pub fn permanent_failure(&self) -> Option<String> {
        let matched = self.matched_quarantined_errors();
        for (i, item) in self.errors.iter().enumerate() {
            if item.retryable || matched[i] {
                continue;
            }
            return Some(if !item.message.is_empty() {
                item.message.clone()
            } else if !item.code.is_empty() {
                item.code.clone()
            } else {
                "permanent collector error".to_string()
            });
        }
        if let Some(ack) = self
            .acks
            .iter()
            .find(|ack| !ack.retryable && matches!(ack.status.as_str(), "rejected" | "invalid"))
        {
            return Some(if !ack.reason.is_empty() {
                ack.reason.clone()
            } else if !ack.message.is_empty() {
                ack.message.clone()
            } else {
                ack.status.clone()
            });
        }
        if matches!(self.status.as_str(), "rejected" | "invalid")
            || self.rejected > 0
            || self.invalid > 0
        {
            return Some(self.summary());
        }
        if matches!(self.status.as_str(), "partial" | "quarantined") {
            if self.quarantined > 0 && self.rejected == 0 && self.invalid == 0 {
                return None;
            }
            return Some(self.summary());
        }
        None
    }
}

pub fn classify_collector_response(
    status_code: u16,
    response: &CollectorResponse,
) -> CollectorClassification {
    if let Some(detail) = response.retryable_error() {
        return CollectorClassification::Retryable(detail);
    }
    if RETRYABLE_HTTP_STATUSES.contains(&status_code) {
        return CollectorClassification::Retryable(response.summary());
    }
    let permanent = response.permanent_failure();
    if status_code >= 300 {
        return CollectorClassification::Permanent(permanent.unwrap_or_else(|| response.summary()));
    }
    if let Some(detail) = permanent {
        return CollectorClassification::Permanent(detail);
    }
    CollectorClassification::Success
}

pub fn is_canonical(key: &str) -> bool {
    CANONICAL_FIELDS.contains(&key)
}

pub fn looks_like_loza_event(payload: &Map<String, Value>) -> bool {
    payload.contains_key("schema_version")
        || payload.contains_key("event_version")
        || payload.contains_key("event")
        || payload.contains_key("event_type")
}

pub fn normalize_event_aliases_copy(payload: &Map<String, Value>) -> (Map<String, Value>, bool) {
    let mut normalized = payload.clone();
    if normalized
        .get("event")
        .and_then(Value::as_str)
        .map(|value| !value.trim().is_empty())
        == Some(true)
    {
        let changed = normalized.remove("event_type").is_some();
        return (normalized, changed);
    }
    if let Some(alias) = normalized
        .get("event_type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        normalized.insert("event".to_string(), Value::String(alias.to_string()));
        normalized.remove("event_type");
        return (normalized, true);
    }
    (normalized, false)
}

pub fn normalize_event_aliases(payload: &mut Map<String, Value>) -> bool {
    let (normalized, changed) = normalize_event_aliases_copy(payload);
    *payload = normalized;
    changed
}

pub fn build_ingest_envelope(
    events: &[Value],
    sdk_name: &str,
    sdk_version: &str,
    service: &str,
) -> Value {
    let normalized_events: Vec<Value> = events
        .iter()
        .map(|event| {
            if let Some(obj) = event.as_object() {
                let (normalized, _) = normalize_event_aliases_copy(obj);
                Value::Object(normalized)
            } else {
                event.clone()
            }
        })
        .collect();
    json!({
        "api_version": LOZA_INGEST_API_VERSION,
        "source": {
            "sdk": sdk_name,
            "version": sdk_version,
            "service": if service.trim().is_empty() { infer_service(&normalized_events) } else { service.trim().to_string() },
        },
        "events": normalized_events,
    })
}

pub fn parse_collector_response_value(
    value: &Value,
) -> Result<CollectorResponse, serde_json::Error> {
    serde_json::from_value(value.clone())
}

pub fn validate_event_value(
    value: &Value,
    strict: bool,
) -> Result<(), crate::errors::ValidationError> {
    let object = value.as_object().ok_or_else(|| {
        crate::errors::ValidationError::new(
            None,
            "invalid_type",
            "event payload must be a JSON object".to_string(),
        )
    })?;
    let (normalized, _) = normalize_event_aliases_copy(object);
    if strict {
        let allowed: BTreeSet<&str> = ALLOWED_TOP_LEVEL_FIELDS.iter().copied().collect();
        for key in normalized.keys() {
            if !allowed.contains(key.as_str()) {
                return Err(crate::errors::ValidationError::new(
                    Some(key.as_str()),
                    "not_allowed_by_strict_schema",
                    format!("field \"{}\" is not allowed by strict schema", key),
                ));
            }
        }
    }
    require_enum(&normalized, "schema_version", &[LOZA_SPEC_VERSION])?;
    require_enum(&normalized, "event_version", &[LOZA_EVENT_VERSION])?;
    require_non_empty_string(&normalized, "event_id")?;
    require_rfc3339(&normalized, "timestamp")?;
    require_service(&normalized)?;
    require_non_empty_string(&normalized, "event")?;
    require_enum(&normalized, "kind", ALLOWED_KINDS)?;
    optional_enum(&normalized, "level", ALLOWED_LEVELS)?;
    optional_enum(&normalized, "outcome", ALLOWED_OUTCOMES)?;
    optional_enum(&normalized, "partial_reason", ALLOWED_PARTIAL_REASONS)?;
    optional_enum(&normalized, "event_state", ALLOWED_EVENT_STATES)?;
    optional_non_negative_integer(&normalized, "duration_ms")?;
    optional_status_code(&normalized, "status_code")?;
    for key in [
        "http",
        "error",
        "user",
        "tenant",
        "resource",
        "deployment",
        "source",
        "workspace",
        "organization",
        "attrs",
        "pii",
    ] {
        optional_object(&normalized, key)?;
    }
    if let Some(http) = normalized.get("http").and_then(Value::as_object) {
        optional_status_code(http, "status_code")?;
    }
    Ok(())
}

fn infer_service(events: &[Value]) -> String {
    events
        .iter()
        .find_map(|event| event.get("service").and_then(Value::as_str))
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("unknown")
        .to_string()
}

fn require_non_empty_string(
    object: &Map<String, Value>,
    key: &str,
) -> Result<(), crate::errors::ValidationError> {
    match object.get(key).and_then(Value::as_str).map(str::trim) {
        Some(value) if !value.is_empty() => Ok(()),
        _ => Err(crate::errors::ValidationError::new(
            Some(key),
            "required",
            format!("field \"{}\" must be a non-empty string", key),
        )),
    }
}

fn require_enum(
    object: &Map<String, Value>,
    key: &str,
    allowed: &[&str],
) -> Result<(), crate::errors::ValidationError> {
    require_non_empty_string(object, key)?;
    let value = object
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    if allowed.contains(&value) {
        Ok(())
    } else {
        Err(crate::errors::ValidationError::new(
            Some(key),
            "unsupported_value",
            format!("field \"{}\" has unsupported value \"{}\"", key, value),
        ))
    }
}

fn optional_enum(
    object: &Map<String, Value>,
    key: &str,
    allowed: &[&str],
) -> Result<(), crate::errors::ValidationError> {
    if !object.contains_key(key) {
        return Ok(());
    }
    let value = object
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            crate::errors::ValidationError::new(
                Some(key),
                "invalid_value",
                format!("field \"{}\" must be a non-empty string when set", key),
            )
        })?;
    if allowed.contains(&value) {
        Ok(())
    } else {
        Err(crate::errors::ValidationError::new(
            Some(key),
            "unsupported_value",
            format!("field \"{}\" has unsupported value \"{}\"", key, value),
        ))
    }
}

fn optional_non_negative_integer(
    object: &Map<String, Value>,
    key: &str,
) -> Result<(), crate::errors::ValidationError> {
    if !object.contains_key(key) {
        return Ok(());
    }
    let value = object.get(key).ok_or_else(|| {
        crate::errors::ValidationError::new(
            Some(key),
            "invalid_integer",
            format!("field \"{}\" must be a non-negative integer", key),
        )
    })?;
    if let Some(number) = value.as_i64() {
        if number >= 0 {
            return Ok(());
        }
    }
    if let Some(number) = value.as_u64() {
        let _ = number;
        return Ok(());
    }
    Err(crate::errors::ValidationError::new(
        Some(key),
        "invalid_integer",
        format!("field \"{}\" must be a non-negative integer", key),
    ))
}

fn optional_status_code(
    object: &Map<String, Value>,
    key: &str,
) -> Result<(), crate::errors::ValidationError> {
    if !object.contains_key(key) {
        return Ok(());
    }
    let value = object.get(key).ok_or_else(|| {
        crate::errors::ValidationError::new(
            Some(key),
            "invalid_status_code",
            format!("field \"{}\" must be between 100 and 599", key),
        )
    })?;
    let code = value.as_i64().ok_or_else(|| {
        crate::errors::ValidationError::new(
            Some(key),
            "invalid_status_code",
            format!("field \"{}\" must be between 100 and 599", key),
        )
    })?;
    if (100..=599).contains(&code) {
        Ok(())
    } else {
        Err(crate::errors::ValidationError::new(
            Some(key),
            "invalid_status_code",
            format!("field \"{}\" must be between 100 and 599", key),
        ))
    }
}

fn optional_object(
    object: &Map<String, Value>,
    key: &str,
) -> Result<(), crate::errors::ValidationError> {
    if !object.contains_key(key) {
        return Ok(());
    }
    if object.get(key).and_then(Value::as_object).is_some() {
        Ok(())
    } else {
        Err(crate::errors::ValidationError::new(
            Some(key),
            "invalid_type",
            format!("field \"{}\" must be an object", key),
        ))
    }
}

fn require_service(object: &Map<String, Value>) -> Result<(), crate::errors::ValidationError> {
    if let Some(value) = object.get("service") {
        if let Some(text) = value.as_str() {
            if !text.trim().is_empty() {
                return Ok(());
            }
        }
        if let Some(service) = value.as_object() {
            if service
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .is_some()
            {
                return Ok(());
            }
        }
    }
    Err(crate::errors::ValidationError::new(
        Some("service"),
        "required",
        "field \"service\" must be a non-empty string or object with name".to_string(),
    ))
}

fn require_rfc3339(
    object: &Map<String, Value>,
    key: &str,
) -> Result<(), crate::errors::ValidationError> {
    let value = object
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            crate::errors::ValidationError::new(
                Some(key),
                "invalid_timestamp",
                format!("field \"{}\" must be RFC3339", key),
            )
        })?;
    time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
        .map(|_| ())
        .map_err(|_| {
            crate::errors::ValidationError::new(
                Some(key),
                "invalid_timestamp",
                format!("field \"{}\" must be RFC3339", key),
            )
        })
}
"""
    )


