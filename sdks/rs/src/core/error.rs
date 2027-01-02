pub use crate::errors::{LozaError, ValidationError};

use serde_json::{Map, Value};
use std::sync::Arc;

/// Canonical maximum length (in UTF-8 bytes) of `error.stack` per loza-contract.json.
pub const MAX_ERROR_STACK_LENGTH: usize = 16_384;

/// Custom error extractor hook converting a `std::error::Error` into structured `ErrorInfo`.
pub type ErrorExtractor =
    Arc<dyn Fn(&(dyn std::error::Error + 'static)) -> ErrorInfo + Send + Sync>;

/// Truncate an error stack string to at most `MAX_ERROR_STACK_LENGTH` UTF-8 bytes on a char boundary.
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
    pub retriable: bool,
    pub cause: Option<String>,
    pub stack: Option<String>,
}

impl ErrorInfo {
    pub fn new(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
            code: String::new(),
            retriable: false,
            cause: None,
            stack: None,
        }
    }

    pub fn from_std_error<E: std::error::Error + ?Sized>(err: &E) -> Self {
        Self::from_std_error_with_stack(err, false)
    }

    pub fn from_std_error_with_stack<E: std::error::Error + ?Sized>(
        err: &E,
        include_stack: bool,
    ) -> Self {
        let error_type = std::any::type_name_of_val(err).to_string();
        let stack = if include_stack {
            let bt = std::backtrace::Backtrace::force_capture().to_string();
            if bt.is_empty() {
                None
            } else {
                Some(truncate_error_stack(&bt))
            }
        } else {
            None
        };
        Self {
            error_type,
            message: err.to_string(),
            code: String::new(),
            retriable: false,
            cause: err.source().map(|s| s.to_string()),
            stack,
        }
    }

    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = code.into();
        self
    }

    pub fn with_retriable(mut self, retriable: bool) -> Self {
        self.retriable = retriable;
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
        out.insert("retriable".to_string(), Value::Bool(self.retriable));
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

/// Conversion trait allowing `FinishError`, `Logger::finish_error`, and
/// `EventContext::finish_error` to accept structured `std::error::Error` values,
/// `ErrorInfo`, and plain strings without dropping concrete types or causes.
pub trait IntoErrorInfo: Sized {
    fn into_error_info(self) -> ErrorInfo {
        self.into_error_info_with_options(false, None)
    }

    fn into_error_info_with_options(
        self,
        include_stack: bool,
        extractor: Option<&ErrorExtractor>,
    ) -> ErrorInfo;
}

impl IntoErrorInfo for &str {
    fn into_error_info_with_options(
        self,
        _include_stack: bool,
        _extractor: Option<&ErrorExtractor>,
    ) -> ErrorInfo {
        ErrorInfo::new("", self)
    }
}

impl IntoErrorInfo for String {
    fn into_error_info_with_options(
        self,
        _include_stack: bool,
        _extractor: Option<&ErrorExtractor>,
    ) -> ErrorInfo {
        ErrorInfo::new("", self)
    }
}

impl IntoErrorInfo for ErrorInfo {
    fn into_error_info_with_options(
        mut self,
        include_stack: bool,
        _extractor: Option<&ErrorExtractor>,
    ) -> ErrorInfo {
        if !include_stack {
            self.stack = None;
        } else if let Some(stack) = self.stack {
            self.stack = Some(truncate_error_stack(&stack));
        }
        self
    }
}

fn finalize_extracted_info(mut info: ErrorInfo, include_stack: bool) -> ErrorInfo {
    if !include_stack {
        info.stack = None;
    } else if let Some(stack) = info.stack {
        info.stack = Some(truncate_error_stack(&stack));
    }
    info
}

fn extract_std_error_with_options<E: std::error::Error + 'static>(
    err: &E,
    include_stack: bool,
    extractor: Option<&ErrorExtractor>,
) -> ErrorInfo {
    let info = if let Some(ext) = extractor {
        ext(err)
    } else {
        ErrorInfo::from_std_error_with_stack(err, include_stack)
    };
    finalize_extracted_info(info, include_stack)
}

fn extract_dyn_error_with_options(
    err: &(dyn std::error::Error + 'static),
    include_stack: bool,
    extractor: Option<&ErrorExtractor>,
) -> ErrorInfo {
    let info = if let Some(ext) = extractor {
        ext(err)
    } else {
        ErrorInfo::from_std_error_with_stack(err, include_stack)
    };
    finalize_extracted_info(info, include_stack)
}

impl<E: std::error::Error + 'static> IntoErrorInfo for &E {
    fn into_error_info_with_options(
        self,
        include_stack: bool,
        extractor: Option<&ErrorExtractor>,
    ) -> ErrorInfo {
        extract_std_error_with_options(self, include_stack, extractor)
    }
}

impl IntoErrorInfo for &(dyn std::error::Error + 'static) {
    fn into_error_info_with_options(
        self,
        include_stack: bool,
        extractor: Option<&ErrorExtractor>,
    ) -> ErrorInfo {
        extract_dyn_error_with_options(self, include_stack, extractor)
    }
}

impl IntoErrorInfo for Box<dyn std::error::Error + 'static> {
    fn into_error_info_with_options(
        self,
        include_stack: bool,
        extractor: Option<&ErrorExtractor>,
    ) -> ErrorInfo {
        extract_dyn_error_with_options(self.as_ref(), include_stack, extractor)
    }
}

impl IntoErrorInfo for Box<dyn std::error::Error + Send + Sync + 'static> {
    fn into_error_info_with_options(
        self,
        include_stack: bool,
        extractor: Option<&ErrorExtractor>,
    ) -> ErrorInfo {
        extract_dyn_error_with_options(self.as_ref(), include_stack, extractor)
    }
}
