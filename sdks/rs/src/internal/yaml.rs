//! Minimal built-in YAML mapping parser for SDK metadata and flat config files.
//!
//! Replaces the archived `serde_yaml` crate for the two small YAML parsing call
//! sites in the Rust SDK (`loza-rs.yaml` version loading and flat `FileConfig`
//! files). Malformed syntax (unterminated quotes/flow collections, missing
//! colons, invalid indentation) is rejected with an error rather than silently
//! defaulted.

use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum YamlValue {
    Null,
    Scalar { value: String, quoted: bool },
    Block,
}

impl YamlValue {
    pub(crate) fn as_string(&self, field: &str) -> Result<Option<String>, String> {
        match self {
            Self::Null => Ok(None),
            Self::Scalar { value, .. } => Ok(Some(value.clone())),
            Self::Block => Err(format!("invalid type for `{field}`: expected string")),
        }
    }

    pub(crate) fn as_bool(&self, field: &str) -> Result<Option<bool>, String> {
        match self {
            Self::Null => Ok(None),
            Self::Scalar {
                value,
                quoted: false,
            } => match value.as_str() {
                "true" => Ok(Some(true)),
                "false" => Ok(Some(false)),
                _ => Err(format!("invalid boolean value `{value}` for `{field}`")),
            },
            Self::Scalar {
                value,
                quoted: true,
            } => Err(format!(
                "invalid type for `{field}`: expected boolean, got string `{value}`"
            )),
            Self::Block => Err(format!("invalid type for `{field}`: expected boolean")),
        }
    }

    pub(crate) fn as_usize(&self, field: &str) -> Result<Option<usize>, String> {
        match self {
            Self::Null => Ok(None),
            Self::Scalar {
                value,
                quoted: false,
            } => value
                .parse::<usize>()
                .map(Some)
                .map_err(|_| format!("invalid integer value `{value}` for `{field}`")),
            Self::Scalar {
                value,
                quoted: true,
            } => Err(format!(
                "invalid type for `{field}`: expected integer, got string `{value}`"
            )),
            Self::Block => Err(format!("invalid type for `{field}`: expected integer")),
        }
    }

    pub(crate) fn as_u64(&self, field: &str) -> Result<Option<u64>, String> {
        match self {
            Self::Null => Ok(None),
            Self::Scalar {
                value,
                quoted: false,
            } => value
                .parse::<u64>()
                .map(Some)
                .map_err(|_| format!("invalid integer value `{value}` for `{field}`")),
            Self::Scalar {
                value,
                quoted: true,
            } => Err(format!(
                "invalid type for `{field}`: expected integer, got string `{value}`"
            )),
            Self::Block => Err(format!("invalid type for `{field}`: expected integer")),
        }
    }

    pub(crate) fn as_u32(&self, field: &str) -> Result<Option<u32>, String> {
        match self {
            Self::Null => Ok(None),
            Self::Scalar {
                value,
                quoted: false,
            } => value
                .parse::<u32>()
                .map(Some)
                .map_err(|_| format!("invalid integer value `{value}` for `{field}`")),
            Self::Scalar {
                value,
                quoted: true,
            } => Err(format!(
                "invalid type for `{field}`: expected integer, got string `{value}`"
            )),
            Self::Block => Err(format!("invalid type for `{field}`: expected integer")),
        }
    }
}

/// Parse top-level `key: value` entries from a YAML mapping document.
///
/// Indented child lines belonging to nested mappings/sequences are accepted as
/// `YamlValue::Block` entries so documents like `loza-rs.yaml` parse cleanly
/// without leaking nested keys to the top level.
pub(crate) fn parse_top_level_mapping(input: &str) -> Result<BTreeMap<String, YamlValue>, String> {
    let input = input.strip_prefix('\u{feff}').unwrap_or(input);
    let mut map = BTreeMap::new();
    let mut in_block = false;
    let mut last_empty_key: Option<String> = None;

    for (idx, line) in input.lines().enumerate() {
        let line_no = idx + 1;
        if line.starts_with('\t') {
            return Err(format!(
                "line {line_no}: tabs are not allowed for indentation"
            ));
        }

        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed == "---" || trimmed == "..." {
            continue;
        }

        let indent = line.bytes().take_while(|&b| b == b' ').count();
        if indent > 0 {
            if !in_block {
                return Err(format!("line {line_no}: unexpected indentation"));
            }
            if let Some(key) = last_empty_key.take() {
                map.insert(key, YamlValue::Block);
            }
            continue;
        }

        in_block = false;
        last_empty_key = None;

        let Some(colon_idx) = find_mapping_colon(line) else {
            return Err(format!(
                "line {line_no}: expected `key: value` mapping entry"
            ));
        };

        let raw_key = line[..colon_idx].trim();
        let key = parse_key(raw_key, line_no)?;
        let rest = line[colon_idx + 1..].trim();

        if rest.is_empty() || rest.starts_with('#') {
            map.insert(key.clone(), YamlValue::Null);
            in_block = true;
            last_empty_key = Some(key);
            continue;
        }

        if matches!(rest, "|" | ">" | "|-" | ">-" | "|+" | ">+") {
            map.insert(key, YamlValue::Block);
            in_block = true;
            continue;
        }

        let value = parse_value(rest, line_no)?;
        map.insert(key, value);
    }

    Ok(map)
}

fn find_mapping_colon(line: &str) -> Option<usize> {
    let bytes = line.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;

    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_double {
            if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            continue;
        }
        match b {
            b'"' => in_double = true,
            b'\'' => in_single = true,
            b':' => {
                let next = bytes.get(i + 1).copied();
                if matches!(next, None | Some(b' ') | Some(b'\t')) {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

fn parse_key(raw: &str, line_no: usize) -> Result<String, String> {
    if raw.is_empty() {
        return Err(format!("line {line_no}: empty mapping key"));
    }
    if raw.starts_with('"') {
        let (s, rest) = parse_double_quoted(raw, line_no)?;
        if !rest.trim().is_empty() {
            return Err(format!(
                "line {line_no}: unexpected trailing content in key"
            ));
        }
        if s.is_empty() {
            return Err(format!("line {line_no}: empty mapping key"));
        }
        return Ok(s);
    }
    if raw.starts_with('\'') {
        let (s, rest) = parse_single_quoted(raw, line_no)?;
        if !rest.trim().is_empty() {
            return Err(format!(
                "line {line_no}: unexpected trailing content in key"
            ));
        }
        if s.is_empty() {
            return Err(format!("line {line_no}: empty mapping key"));
        }
        return Ok(s);
    }
    Ok(raw.to_string())
}

fn parse_value(raw: &str, line_no: usize) -> Result<YamlValue, String> {
    if raw.starts_with('"') {
        let (s, rest) = parse_double_quoted(raw, line_no)?;
        let trailing = rest.trim();
        if !trailing.is_empty() && !trailing.starts_with('#') {
            return Err(format!(
                "line {line_no}: unexpected trailing content after quoted string"
            ));
        }
        return Ok(YamlValue::Scalar {
            value: s,
            quoted: true,
        });
    }

    if raw.starts_with('\'') {
        let (s, rest) = parse_single_quoted(raw, line_no)?;
        let trailing = rest.trim();
        if !trailing.is_empty() && !trailing.starts_with('#') {
            return Err(format!(
                "line {line_no}: unexpected trailing content after quoted string"
            ));
        }
        return Ok(YamlValue::Scalar {
            value: s,
            quoted: true,
        });
    }

    if raw.starts_with('[') || raw.starts_with('{') {
        validate_balanced_flow(raw, line_no)?;
        return Ok(YamlValue::Block);
    }

    let stripped = strip_inline_comment(raw).trim();
    if stripped.is_empty() || stripped == "null" || stripped == "~" {
        return Ok(YamlValue::Null);
    }

    Ok(YamlValue::Scalar {
        value: stripped.to_string(),
        quoted: false,
    })
}

fn parse_double_quoted(raw: &str, line_no: usize) -> Result<(String, &str), String> {
    let mut out = String::new();
    let mut chars = raw[1..].char_indices();
    while let Some((i, ch)) = chars.next() {
        match ch {
            '"' => return Ok((out, &raw[1 + i + 1..])),
            '\\' => {
                let Some((_, esc)) = chars.next() else {
                    return Err(format!("line {line_no}: unterminated escape sequence"));
                };
                match esc {
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    other => {
                        out.push('\\');
                        out.push(other);
                    }
                }
            }
            other => out.push(other),
        }
    }
    Err(format!("line {line_no}: unterminated double-quoted string"))
}

fn parse_single_quoted(raw: &str, line_no: usize) -> Result<(String, &str), String> {
    let mut out = String::new();
    let bytes = raw.as_bytes();
    let mut i = 1;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                out.push('\'');
                i += 2;
                continue;
            }
            return Ok((out, &raw[i + 1..]));
        }
        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    Err(format!("line {line_no}: unterminated single-quoted string"))
}

fn validate_balanced_flow(raw: &str, line_no: usize) -> Result<(), String> {
    let mut stack = Vec::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;

    for ch in raw.chars() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_double {
            if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            if ch == '\'' {
                in_single = false;
            }
            continue;
        }
        match ch {
            '"' => in_double = true,
            '\'' => in_single = true,
            '[' | '{' => stack.push(ch),
            ']' => {
                if stack.pop() != Some('[') {
                    return Err(format!("line {line_no}: mismatched `]`"));
                }
            }
            '}' => {
                if stack.pop() != Some('{') {
                    return Err(format!("line {line_no}: mismatched `}}`"));
                }
            }
            '#' if stack.is_empty() => break,
            _ => {}
        }
    }

    if in_single || in_double || !stack.is_empty() {
        return Err(format!("line {line_no}: unterminated flow collection"));
    }
    Ok(())
}

fn strip_inline_comment(raw: &str) -> &str {
    let bytes = raw.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'#' && (i == 0 || bytes[i - 1] == b' ' || bytes[i - 1] == b'\t') {
            return &raw[..i];
        }
    }
    raw
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_flat_and_nested_yaml_top_level_keys() {
        let doc = "\
---
# comment
service: checkout
version: \"1.2.3\"
strict: true
max_event_bytes: 65536
collector_url: loza://localhost:9308/default # inline comment
nested:
  version: 9.9.9
  deep:
    key: value
empty_key:
null_key: null
tilde_key: ~
";
        let map = parse_top_level_mapping(doc).expect("valid yaml");
        assert_eq!(
            map["service"].as_string("service").unwrap().as_deref(),
            Some("checkout")
        );
        assert_eq!(
            map["version"].as_string("version").unwrap().as_deref(),
            Some("1.2.3")
        );
        assert_eq!(map["strict"].as_bool("strict").unwrap(), Some(true));
        assert_eq!(
            map["max_event_bytes"].as_usize("max_event_bytes").unwrap(),
            Some(65536)
        );
        assert_eq!(
            map["collector_url"]
                .as_string("collector_url")
                .unwrap()
                .as_deref(),
            Some("loza://localhost:9308/default")
        );
        assert_eq!(map["nested"], YamlValue::Block);
        assert_eq!(map["empty_key"], YamlValue::Null);
        assert_eq!(map["null_key"], YamlValue::Null);
        assert_eq!(map["tilde_key"], YamlValue::Null);
    }

    #[test]
    fn rejects_malformed_yaml() {
        assert!(parse_top_level_mapping("strict: [unterminated\n").is_err());
        assert!(parse_top_level_mapping("service: \"unterminated\n").is_err());
        assert!(parse_top_level_mapping("service: 'unterminated\n").is_err());
        assert!(parse_top_level_mapping("not a mapping line\n").is_err());
        assert!(parse_top_level_mapping("\tindented: true\n").is_err());
        assert!(parse_top_level_mapping("  orphan_indent: true\n").is_err());
    }
}
