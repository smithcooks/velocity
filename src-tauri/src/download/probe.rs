use crate::download::browser_context::request_headers;
use crate::download::content_disposition::parse_content_disposition_filename;
use crate::download::nzb::nzb_file::{MAX_NZB_FILE_BYTES, describe_nzb, indexer_error};
use crate::download::paths::sanitize_file_name;
use crate::download::torrent::metadata::{
    MAX_TORRENT_FILE_BYTES, describe_torrent_bytes, magnet_fallback_probe, parse_magnet_link,
};
use crate::error::{VResult, VelocityError};
use crate::network::routes::{StreamConnection, compatible_interfaces, resolve_target, target_host};
use crate::types::{BrowserContext, NetworkInterfaceInfo, ProbeResult, ProxyConfig};
use http::{HeaderMap, StatusCode};
use http_body_util::BodyExt;
use percent_encoding::percent_decode_str;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use url::Url;

const PROBE_TIMEOUT_MS: u64 = 15_000;
const CONNECT_TIMEOUT_MS: u64 = 10_000;
const MAX_REDIRECTS: usize = 8;

#[derive(Debug, Clone)]
pub struct RangeSample {
    pub final_url: String,
    pub total_bytes: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

pub fn samples_match(a: &RangeSample, b: &RangeSample) -> bool {
    if let (Some(ta), Some(tb)) = (a.total_bytes, b.total_bytes)
        && ta != tb
    {
        return false;
    }
    if let (Some(ea), Some(eb)) = (&a.etag, &b.etag) {
        return ea == eb;
    }
    if let (Some(la), Some(lb)) = (&a.last_modified, &b.last_modified) {
        return la == lb;
    }
    true
}

pub fn header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

pub fn parse_content_range_total(value: &str) -> Option<u64> {
    let (_, rest) = value.trim().split_once('/')?;
    let total_str = rest.trim();
    if total_str == "*" {
        return None;
    }
    total_str.parse::<u64>().ok()
}

pub fn parse_retry_after_ms(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs.saturating_mul(1000));
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc2822(trimmed) {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let diff = dt.timestamp_millis() - now_ms;
        return Some(diff.max(0) as u64);
    }
    None
}

fn filename_from_url(url: &Url) -> Option<String> {
    let seg = url
        .path_segments()
        .and_then(|mut s| s.rfind(|part| !part.is_empty()))?;
    let decoded = percent_decode_str(seg).decode_utf8().ok()?.into_owned();
    let trimmed = decoded.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn pick_suggested_name(headers: &HeaderMap, final_url: &Url, requested_url: &Url) -> String {
    let raw = header_str(headers, "content-disposition")
        .and_then(|cd| parse_content_disposition_filename(&cd))
        .filter(|s| !s.trim().is_empty())
        .or_else(|| filename_from_url(final_url))
        .or_else(|| filename_from_url(requested_url))
        .unwrap_or_else(|| "download".to_string());
    sanitize_file_name(&raw)
}

fn looks_like_torrent(headers: &HeaderMap, url: &Url, suggested_name: &str) -> bool {
    let ct = header_str(headers, "content-type")
        .unwrap_or_default()
        .to_ascii_lowercase();
    let lower_name = suggested_name.to_ascii_lowercase();
    let lower_path = url.path().to_ascii_lowercase();
    ct.contains("bittorrent") || lower_name.ends_with(".torrent") || lower_path.ends_with(".torrent")
}

fn looks_like_nzb(headers: &HeaderMap, url: &Url, suggested_name: &str) -> bool {
    let ct = header_str(headers, "content-type")
        .unwrap_or_default()
        .to_ascii_lowercase();
    let lower_name = suggested_name.to_ascii_lowercase();
    let lower_path = url.path().to_ascii_lowercase();
    ct.contains("application/x-nzb")
        || ct.contains("nzb")
        || lower_name.ends_with(".nzb")
        || lower_path.ends_with(".nzb")
        || ct.contains("xml")
}

async fn read_body_limited(
    mut body: hyper::body::Incoming,
    max_bytes: usize,
) -> VResult<Vec<u8>> {
    let mut buf = Vec::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| VelocityError::Message(format!("Read error: {e}")))?;
        if let Some(chunk) = frame.data_ref() {
            if buf.len() + chunk.len() > max_bytes {
                return Err(VelocityError::Message("Metadata file is too large".into()));
            }
            buf.extend_from_slice(chunk);
        }
    }
    Ok(buf)
}

async fn select_probe_iface(
    ifaces: &[NetworkInterfaceInfo],
    url: &Url,
    proxy: Option<&ProxyConfig>,
) -> VResult<NetworkInterfaceInfo> {
    if ifaces.is_empty() {
        return Err(VelocityError::Message("No network is available".into()));
    }
    if proxy.is_some_and(|p| p.enabled) {
        return Ok(ifaces[0].clone());
    }
    let host = target_host(url);
    if let Ok(remote_addrs) = resolve_target(&host, PROBE_TIMEOUT_MS).await {
        let compat = compatible_interfaces(ifaces, &remote_addrs);
        if let Some(first) = compat.into_iter().next() {
            return Ok(first);
        }
        if !remote_addrs.is_empty() {
            return Err(VelocityError::Message(format!(
                "No selected network has an address compatible with {host}"
            )));
        }
    }
    Ok(ifaces[0].clone())
}

async fn open_probe_response(
    url: &Url,
    ifaces: &[NetworkInterfaceInfo],
    proxies: &HashMap<String, ProxyConfig>,
    browser: Option<&BrowserContext>,
    range_header: Option<&str>,
) -> VResult<(Url, hyper::Response<hyper::body::Incoming>)> {
    let mut current = url.clone();
    for _ in 0..=MAX_REDIRECTS {
        let scheme = current.scheme().to_ascii_lowercase();
        if scheme != "http" && scheme != "https" {
            return Err(VelocityError::Message(format!(
                "Unsupported link scheme: {scheme}"
            )));
        }
        let host = target_host(&current);
        let iface = select_probe_iface(ifaces, &current, None).await?;
        let proxy = proxies.get(&iface.id).filter(|p| p.enabled);
        let conn = StreamConnection::new(iface.id.clone(), PROBE_TIMEOUT_MS, CONNECT_TIMEOUT_MS);

        let mut headers = request_headers(&current, browser);
        headers.insert("Accept".into(), "*/*".into());
        headers.insert("Accept-Encoding".into(), "identity".into());
        if let Some(range) = range_header {
            headers.insert("Range".into(), range.to_string());
        }

        let _ = &host;
        let (resp, _) = conn.request(Some(&iface), proxy, &current, &headers).await?;
        let status = resp.status();

        if matches!(
            status,
            StatusCode::MOVED_PERMANENTLY
                | StatusCode::FOUND
                | StatusCode::SEE_OTHER
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT
        ) {
            let Some(loc) = header_str(resp.headers(), "location") else {
                return Ok((current, resp));
            };
            drop(resp);
            if loc.to_ascii_lowercase().starts_with("magnet:") {
                let magnet_url = Url::parse(&loc)?;
                return Err(VelocityError::Message(format!("__REDIRECT_MAGNET__:{magnet_url}")));
            }
            current = current.join(&loc)?;
            continue;
        }

        return Ok((current, resp));
    }

    Err(VelocityError::Message("Too many redirects".into()))
}

pub async fn probe_range_sample(
    url_str: &str,
    ifaces: &[NetworkInterfaceInfo],
    proxies: &HashMap<String, ProxyConfig>,
    browser: Option<&BrowserContext>,
    start: u64,
    end: u64,
) -> VResult<RangeSample> {
    let url = Url::parse(url_str)?;
    let range = format!("bytes={start}-{end}");
    let (final_url, resp) = open_probe_response(&url, ifaces, proxies, browser, Some(&range)).await?;
    let status = resp.status();
    if status != StatusCode::PARTIAL_CONTENT && status != StatusCode::OK {
        return Err(VelocityError::Message(format!(
            "HTTP status {} for range request",
            status.as_u16()
        )));
    }
    let headers = resp.headers().clone();
    drop(resp);
    let total_bytes = header_str(&headers, "content-range")
        .and_then(|cr| parse_content_range_total(&cr))
        .or_else(|| {
            if status == StatusCode::OK {
                header_str(&headers, "content-length").and_then(|s| s.parse::<u64>().ok())
            } else {
                None
            }
        });
    Ok(RangeSample {
        final_url: final_url.to_string(),
        total_bytes,
        etag: header_str(&headers, "etag"),
        last_modified: header_str(&headers, "last-modified"),
    })
}

pub async fn probe_url(
    url_str: &str,
    ifaces: &[NetworkInterfaceInfo],
    proxies: &HashMap<String, ProxyConfig>,
    browser: Option<&BrowserContext>,
) -> VResult<ProbeResult> {
    let trimmed = url_str.trim();
    if trimmed.to_ascii_lowercase().starts_with("magnet:") {
        let summary = parse_magnet_link(trimmed)?;
        return Ok(magnet_fallback_probe(&summary));
    }

    let requested_url = Url::parse(trimmed)?;
    let (final_url, resp) = match open_probe_response(
        &requested_url,
        ifaces,
        proxies,
        browser,
        Some("bytes=0-0"),
    )
    .await
    {
        Ok(pair) => pair,
        Err(VelocityError::Message(msg)) if msg.starts_with("__REDIRECT_MAGNET__:") => {
            let magnet_uri = msg.trim_start_matches("__REDIRECT_MAGNET__:");
            let summary = parse_magnet_link(magnet_uri)?;
            return Ok(magnet_fallback_probe(&summary));
        }
        Err(e) => return Err(e),
    };

    let (final_url, resp) = if matches!(
        resp.status(),
        StatusCode::RANGE_NOT_SATISFIABLE | StatusCode::NOT_IMPLEMENTED | StatusCode::BAD_REQUEST
    ) {
        drop(resp);
        open_probe_response(&requested_url, ifaces, proxies, browser, None).await?
    } else {
        (final_url, resp)
    };

    let status = resp.status();
    let headers = resp.headers().clone();

    if !status.is_success() {
        let body = read_body_limited(resp.into_body(), 64 * 1024).await.unwrap_or_default();
        let text = String::from_utf8_lossy(&body);
        if let Some(err) = indexer_error(&text) {
            return Err(VelocityError::Message(err));
        }
        return Err(VelocityError::Message(format!(
            "HTTP status {} for request",
            status.as_u16()
        )));
    }

    let suggested_file_name = pick_suggested_name(&headers, &final_url, &requested_url);
    let content_type = header_str(&headers, "content-type");
    let etag = header_str(&headers, "etag");
    let last_modified = header_str(&headers, "last-modified");

    let content_range = header_str(&headers, "content-range");
    let content_length = header_str(&headers, "content-length").and_then(|s| s.parse::<u64>().ok());
    let encoded = header_str(&headers, "content-encoding")
        .is_some_and(|e| !e.eq_ignore_ascii_case("identity"));

    let total_bytes = content_range
        .as_deref()
        .and_then(parse_content_range_total)
        .or_else(|| {
            if status == StatusCode::OK && !encoded {
                content_length
            } else {
                None
            }
        });

    let accept_ranges_bytes = header_str(&headers, "accept-ranges")
        .is_some_and(|v| v.to_ascii_lowercase().contains("bytes"));
    let supports_ranges =
        (status == StatusCode::PARTIAL_CONTENT || accept_ranges_bytes || content_range.is_some())
            && total_bytes.is_some();

    let is_torrent = looks_like_torrent(&headers, &final_url, &suggested_file_name);
    let is_nzb = looks_like_nzb(&headers, &final_url, &suggested_file_name);

    if is_torrent || is_nzb {
        let cap = if is_torrent {
            MAX_TORRENT_FILE_BYTES
        } else {
            MAX_NZB_FILE_BYTES
        } as usize;
        let bytes = if status == StatusCode::OK {
            read_body_limited(resp.into_body(), cap).await?
        } else {
            drop(resp);
            let (_, full_resp) =
                open_probe_response(&final_url, ifaces, proxies, browser, None).await?;
            if !full_resp.status().is_success() {
                return Err(VelocityError::Message(format!(
                    "HTTP status {} for request",
                    full_resp.status().as_u16()
                )));
            }
            read_body_limited(full_resp.into_body(), cap).await?
        };

        if is_torrent && let Ok(res) = describe_torrent_bytes(&bytes, requested_url.as_str(), final_url.as_str()) {
            return Ok(res);
        }
        let text = String::from_utf8_lossy(&bytes);
        if let Some(err) = indexer_error(&text) {
            return Err(VelocityError::Message(err));
        }
        if is_nzb && let Ok(res) = describe_nzb(&bytes, final_url.as_str(), &suggested_file_name) {
            return Ok(res);
        }
        // Only fail explicitly if the user clearly passed a .torrent or .nzb URL, otherwise treat XML/etc. as HTTP file.
        if !text.trim_start().starts_with('<') && is_torrent {
            describe_torrent_bytes(&bytes, requested_url.as_str(), final_url.as_str())?;
        }
        let lower_path = final_url.path().to_ascii_lowercase();
        if lower_path.ends_with(".nzb") {
            describe_nzb(&bytes, final_url.as_str(), &suggested_file_name)?;
        }
    } else {
        drop(resp);
    }

    Ok(ProbeResult::Http {
        requested_url: requested_url.to_string(),
        final_url: final_url.to_string(),
        supports_ranges,
        total_bytes,
        suggested_file_name,
        content_type,
        etag,
        last_modified,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_range_and_retry_after() {
        assert_eq!(parse_content_range_total("bytes 0-0/1048576"), Some(1048576));
        assert_eq!(parse_content_range_total("bytes */1024"), Some(1024));
        assert_eq!(parse_content_range_total("bytes 0-0/*"), None);
        assert_eq!(parse_retry_after_ms("12"), Some(12_000));
    }
}
