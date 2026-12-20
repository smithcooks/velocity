use base64::{Engine as _, engine::general_purpose::STANDARD};
use encoding_rs::Encoding;
use percent_encoding::percent_decode_str;
use regex::Regex;
use std::collections::HashMap;
use std::sync::OnceLock;

pub fn decode_rfc2047_word(value: &str) -> String {
    static RE: OnceLock<Regex> = OnceLock::new();
    let trimmed = value.trim();
    let re = RE.get_or_init(|| Regex::new(r"^=\?([^?]+)\?([bBqQ])\?([^?]*)\?=$").unwrap());
    let Some(caps) = re.captures(trimmed) else {
        return value.to_string();
    };
    let charset = &caps[1];
    let encoding = caps[2].to_ascii_uppercase();
    let text = &caps[3];

    let bytes = if encoding == "B" {
        if !text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/' || b == b'=')
            || text.len() % 4 != 0
        {
            return value.to_string();
        }
        let Ok(decoded) = STANDARD.decode(text) else {
            return value.to_string();
        };
        if decoded.is_empty() && !text.trim_end_matches('=').is_empty() {
            return value.to_string();
        }
        let reencoded = STANDARD.encode(&decoded);
        if reencoded.trim_end_matches('=') != text.trim_end_matches('=') {
            return value.to_string();
        }
        decoded
    } else {
        let bytes_raw = text.as_bytes();
        let mut out = Vec::with_capacity(bytes_raw.len());
        let mut i = 0;
        while i < bytes_raw.len() {
            if bytes_raw[i] == b'_' {
                out.push(b' ');
                i += 1;
            } else if bytes_raw[i] == b'=' {
                if i + 2 >= bytes_raw.len() {
                    return value.to_string();
                }
                let hex_str = &text[i + 1..i + 3];
                let Ok(val) = u8::from_str_radix(hex_str, 16) else {
                    return value.to_string();
                };
                out.push(val);
                i += 3;
            } else {
                out.push(bytes_raw[i]);
                i += 1;
            }
        }
        out
    };

    let Some(enc) = Encoding::for_label(charset.as_bytes()) else {
        return value.to_string();
    };
    let (cow, had_errors) = enc.decode_without_bom_handling(&bytes);
    if had_errors {
        value.to_string()
    } else {
        cow.into_owned()
    }
}

fn is_encoded_word(part: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^=\?[^?]+\?[bBqQ]\?[^?]*\?=$").unwrap())
        .is_match(part)
}

pub fn decode_rfc2047_filename(name: &str) -> String {
    let trimmed = name.trim();
    static HAS_WORD: OnceLock<Regex> = OnceLock::new();
    if !HAS_WORD
        .get_or_init(|| Regex::new(r"=\?[^?]+\?[bBqQ]\?[^?]*\?=").unwrap())
        .is_match(trimmed)
    {
        return name.to_string();
    }

    let mut tokens: Vec<&str> = Vec::new();
    let mut start = 0;
    let mut in_ws = false;
    for (idx, ch) in trimmed.char_indices() {
        let ws = ch.is_whitespace();
        if idx == 0 {
            in_ws = ws;
        } else if ws != in_ws {
            tokens.push(&trimmed[start..idx]);
            start = idx;
            in_ws = ws;
        }
    }
    if start < trimmed.len() {
        tokens.push(&trimmed[start..]);
    }

    let mut out = String::new();
    let mut saw_encoded = false;
    for i in 0..tokens.len() {
        let part = tokens[i];
        if part.chars().all(char::is_whitespace) {
            let prev = i.checked_sub(1).and_then(|p| tokens.get(p)).copied();
            let next = tokens.get(i + 1).copied();
            if prev.is_some_and(is_encoded_word) && next.is_some_and(is_encoded_word) {
                continue;
            }
            out.push_str(part);
        } else if is_encoded_word(part) {
            let decoded = decode_rfc2047_word(part);
            if decoded == part {
                return name.to_string();
            }
            saw_encoded = true;
            out.push_str(&decoded);
        } else {
            out.push_str(part);
        }
    }
    if saw_encoded { out } else { name.to_string() }
}

pub fn parse_content_disposition_filename(disposition: &str) -> Option<String> {
    static PARAM_RE: OnceLock<Regex> = OnceLock::new();
    static EXT_RE: OnceLock<Regex> = OnceLock::new();

    let param_re = PARAM_RE.get_or_init(|| {
        Regex::new(r#"(?i)(?:^|;)[ \t]*([!#$%&'*+.^_`|~0-9a-z-]+)[ \t]*=[ \t]*(("(?:[^"\\]|\\.)*")|([^; \t](?:[^;]*[^; \t])?))"#).unwrap()
    });
    let ext_re = EXT_RE.get_or_init(|| Regex::new(r"^([a-zA-Z0-9_-]+)'[^']*'([^;\s]+)").unwrap());

    let mut parameters: HashMap<String, (String, bool)> = HashMap::new();
    let mut first_quoted_filename: Option<String> = None;

    for caps in param_re.captures_iter(disposition) {
        let key = caps[1].to_ascii_lowercase();
        let raw = caps[2].to_string();
        let quoted = caps.get(3).is_some();
        if key == "filename" && quoted && first_quoted_filename.is_none() {
            first_quoted_filename = Some(raw.clone());
        }
        if key == "filename*" && (quoted || !ext_re.is_match(&raw)) {
            continue;
        }
        parameters.entry(key).or_insert((raw, quoted));
    }

    let mut raw_extended: Option<String> = None;
    if let Some((ext_raw, _)) = parameters.get("filename*")
        && let Some(ext_caps) = ext_re.captures(ext_raw)
    {
        let charset = &ext_caps[1];
        let encoded_val = &ext_caps[2];
        if charset.eq_ignore_ascii_case("iso-8859-1") {
            let bytes = percent_decode_str(encoded_val).collect::<Vec<u8>>();
            let (decoded, _, _) = encoding_rs::WINDOWS_1252.decode(&bytes);
            return Some(decoded.into_owned());
        }
        let decoded_bytes = percent_decode_str(encoded_val).collect::<Vec<u8>>();
        if let Ok(s) = String::from_utf8(decoded_bytes) {
            return Some(s);
        }
        raw_extended = Some(encoded_val.to_string());
    }

    if let Some(quoted_raw) = first_quoted_filename {
        let inner = &quoted_raw[1..quoted_raw.len() - 1];
        if !inner.is_empty() {
            static UNESCAPE: OnceLock<Regex> = OnceLock::new();
            let unescaped = UNESCAPE
                .get_or_init(|| Regex::new(r"\\(.)").unwrap())
                .replace_all(inner, "$1");
            let decoded = percent_decode_str(&unescaped)
                .decode_utf8()
                .map(|c| c.into_owned())
                .unwrap_or_else(|_| unescaped.into_owned());
            return Some(decode_rfc2047_filename(&decoded));
        }
    }

    if let Some((token_raw, quoted)) = parameters.get("filename")
        && !*quoted
        && !token_raw.is_empty()
    {
        let decoded = percent_decode_str(token_raw)
            .decode_utf8()
            .map(|c| c.into_owned())
            .unwrap_or_else(|_| token_raw.clone());
        return Some(decode_rfc2047_filename(&decoded));
    }

    raw_extended
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rfc5987_utf8_filename() {
        let cd = r#"attachment; filename="fallback.txt"; filename*=UTF-8''hello%20world%20%F0%9F%9A%80.zip"#;
        assert_eq!(
            parse_content_disposition_filename(cd).as_deref(),
            Some("hello world 🚀.zip")
        );
    }

    #[test]
    fn parses_rfc2047_filename() {
        let cd = r#"attachment; filename="=?UTF-8?B?cmVwb3J0LnBkZg==?=""#;
        assert_eq!(
            parse_content_disposition_filename(cd).as_deref(),
            Some("report.pdf")
        );
    }
}
