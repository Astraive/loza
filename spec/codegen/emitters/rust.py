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


def render_rust_contract(contract: dict[str, Any]) -> str:
    transport = contract["transport"]
    limits = contract["limits"]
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

