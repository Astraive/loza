pub use crate::errors::{LozaError, ValidationError};

use serde_json::{Map, Value};

/// Canonical maximum length (in bytes) of `error.stack` per loza-contract.json.
pub const MAX_ERROR_STACK_LENGTH: usize = 16_384;

/// Truncate an error stack string to at most `MAX_ERROR_STACK_LENGTH` bytes on a UTF-8 char boundary.
pub fn truncate_error_stack(stack: &str) -> String {
    if stack.len() <= MAX_ERROR_STACK_LENGTH {
        return stack.to_string();
    }
    let mut cut = MAX_ERROR_STACK_LENGTH;
    while cut > 0 && !stack.is_char_boundary(cut) {
        cut -= 1;
    }
    stack[..cut].to_string()
}

/// Normalize a serialized `error` JSON object in place: rename legacy `retryable`
/// to canonical `retriable` and truncate `stack` to `MAX_ERROR_STACK_LENGTH`.
pub(crate) fn normalize_error_map(map: &mut Map<String, Value>) {
    if let Some(legacy) = map.remove("retryable") {
        map.entry("retriable".to_string()).or_insert(legacy);
    }
    if let Some(Value::String(stack)) = map.get("stack") {
        if stack.len() > MAX_ERROR_STACK_LENGTH {
            let truncated = truncate_error_stack(stack);
            map.insert("stack".to_string(), Value::String(truncated));
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ErrorInfo {
    pub error_type: String,
    pub message: String,
    pub code: String,
    pub retriable: Option<bool>,
    pub cause: Option<String>,
    pub stack: Option<String>,
}

impl ErrorInfo {
    pub fn new(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
            code: String::new(),
            retriable: None,
            cause: None,
            stack: None,
        }
    }

    pub fn from_std_error(err: &(dyn std::error::Error + 'static)) -> Self {
        Self {
            error_type: "error".to_string(),
            message: err.to_string(),
            code: String::new(),
            retriable: None,
            cause: err.source().map(|s| s.to_string()),
            stack: None,
        }
    }

    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = code.into();
        self
    }

    pub fn with_retriable(mut self, retriable: bool) -> Self {
        self.retriable = Some(retriable);
        self
    }

    pub fn with_cause(mut self, cause: impl Into<String>) -> Self {
        self.cause = Some(cause.into());
        self
    }

    pub fn with_stack(mut self, stack: impl Into<String>) -> Self {
        self.stack = Some(truncate_error_stack(&stack.into()));
        self
    }

    pub fn to_map(&self) -> Map<String, Value> {
        let mut out = Map::new();
        let error_type = if self.error_type.is_empty() {
            "error".to_string()
        } else {
            self.error_type.clone()
        };
        out.insert("type".to_string(), Value::String(error_type));
        out.insert("message".to_string(), Value::String(self.message.clone()));
        if !self.code.is_empty() {
            out.insert("code".to_string(), Value::String(self.code.clone()));
        }
        if let Some(retriable) = self.retriable {
            out.insert("retriable".to_string(), Value::Bool(retriable));
        }
        if let Some(cause) = &self.cause {
            if !cause.is_empty() {
                out.insert("cause".to_string(), Value::String(cause.clone()));
            }
        }
        if let Some(stack) = &self.stack {
            if !stack.is_empty() {
                out.insert(
                    "stack".to_string(),
                    Value::String(truncate_error_stack(stack)),
                );
            }
        }
        out
    }

    pub fn to_json(&self) -> Value {
        Value::Object(self.to_map())
    }
}
