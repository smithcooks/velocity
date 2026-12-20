#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileVersion {
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionCheck {
    Same,
    Size(String),
    Validators(String),
}

pub fn normalize_etag(etag: &str) -> String {
    let mut s = etag.trim();
    if let Some(rest) = s.strip_prefix("W/").or_else(|| s.strip_prefix("w/")) {
        s = rest;
    }
    if s.starts_with('"') && s.ends_with('"') && s.len() >= 2 {
        s = &s[1..s.len() - 1];
    }
    for suffix in ["-gzip", ";gzip", "-br", ";br", "-deflate", ";deflate", "-zstd", ";zstd"] {
        if s.len() >= suffix.len() && s[s.len() - suffix.len()..].eq_ignore_ascii_case(suffix) {
            s = &s[..s.len() - suffix.len()];
            break;
        }
    }
    s.to_string()
}

pub fn compare_version(accepted: &[FileVersion], seen: &FileVersion) -> VersionCheck {
    let expected_size = accepted.first().map(|v| v.total_bytes).unwrap_or(0);
    if expected_size > 0 && seen.total_bytes > 0 && seen.total_bytes != expected_size {
        return VersionCheck::Size(format!(
            "it is now {} bytes instead of {expected_size}",
            seen.total_bytes
        ));
    }

    let etags: Vec<String> = accepted
        .iter()
        .filter_map(|v| v.etag.as_deref().map(normalize_etag))
        .collect();
    if let Some(seen_etag) = seen.etag.as_deref()
        && !etags.is_empty()
    {
        let norm = normalize_etag(seen_etag);
        return if etags.iter().any(|e| e == &norm) {
            VersionCheck::Same
        } else {
            VersionCheck::Validators(format!("its ETag is now {seen_etag}"))
        };
    }

    let dates: Vec<&str> = accepted
        .iter()
        .filter_map(|v| v.last_modified.as_deref())
        .collect();
    if let Some(seen_lm) = seen.last_modified.as_deref()
        && !dates.is_empty()
    {
        return if dates.contains(&seen_lm) {
            VersionCheck::Same
        } else {
            VersionCheck::Validators(format!("it was modified at {seen_lm}"))
        };
    }

    VersionCheck::Same
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_weak_and_compression_suffix() {
        assert_eq!(normalize_etag(r#"W/"abc123-gzip""#), "abc123");
    }

    #[test]
    fn detects_size_and_etag_drift() {
        let base = vec![FileVersion {
            etag: Some("\"v1\"".into()),
            last_modified: None,
            total_bytes: 1000,
        }];
        assert_eq!(
            compare_version(
                &base,
                &FileVersion {
                    etag: Some("\"v1\"".into()),
                    last_modified: None,
                    total_bytes: 2000
                }
            ),
            VersionCheck::Size("it is now 2000 bytes instead of 1000".into())
        );
    }
}
