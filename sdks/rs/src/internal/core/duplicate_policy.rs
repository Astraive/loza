#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DuplicatePolicy {
    CanonicalWins,
    UserWins,
    FirstWins,
    LastWins,
    KeepBoth,
    ErrorOnDuplicate,
}

impl DuplicatePolicy {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "canonical_wins" | "drop_duplicate_attr" => Ok(Self::CanonicalWins),
            "user_wins" | "attr_wins" | "attrs_win" => Ok(Self::UserWins),
            "first_wins" => Ok(Self::FirstWins),
            "last_wins" => Ok(Self::LastWins),
            "keep_both" | "keep_both_under_attrs" => Ok(Self::KeepBoth),
            "error_on_duplicate" | "error" => Ok(Self::ErrorOnDuplicate),
            _ => Err(format!(
                "unknown duplicate policy: {value:?}; expected one of canonical_wins, user_wins, first_wins, last_wins, keep_both, error_on_duplicate"
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StrictMode {
    Warn,
    Enforce,
    Off,
}

impl StrictMode {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "warn" => Ok(Self::Warn),
            "enforce" => Ok(Self::Enforce),
            "off" => Ok(Self::Off),
            _ => Err(format!(
                "unknown strictMode: {value:?}; expected one of warn, enforce, off"
            )),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Warn => "warn",
            Self::Enforce => "enforce",
            Self::Off => "off",
        }
    }

    pub const fn from_legacy_policy(policy: DuplicatePolicy) -> Self {
        match policy {
            DuplicatePolicy::ErrorOnDuplicate => Self::Enforce,
            DuplicatePolicy::CanonicalWins
            | DuplicatePolicy::UserWins
            | DuplicatePolicy::FirstWins
            | DuplicatePolicy::LastWins
            | DuplicatePolicy::KeepBoth => Self::Warn,
        }
    }
}
