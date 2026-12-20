use crate::types::{BrowserContext, BrowserCookie};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use percent_encoding::percent_decode_str;
use std::collections::HashMap;
use url::Url;

const USER_AGENT: &str = "Velocity/1.0";

fn basic_authorization(url: &Url) -> Option<String> {
    let user = url.username();
    let pass = url.password().unwrap_or("");
    if user.is_empty() && pass.is_empty() {
        return None;
    }
    let decoded_user = percent_decode_str(user).decode_utf8_lossy();
    let decoded_pass = percent_decode_str(pass).decode_utf8_lossy();
    let token = STANDARD.encode(format!("{decoded_user}:{decoded_pass}").as_bytes());
    Some(format!("Basic {token}"))
}

pub fn cookie_header(url: &Url, cookies: &[BrowserCookie]) -> String {
    let Some(host) = url.host_str().map(|h| h.to_ascii_lowercase()) else {
        return String::new();
    };
    let path = if url.path().is_empty() { "/" } else { url.path() };
    let is_https = url.scheme().eq_ignore_ascii_case("https");

    let mut matched: Vec<&BrowserCookie> = cookies
        .iter()
        .filter(|cookie| {
            let domain = cookie.domain.trim_start_matches('.').to_ascii_lowercase();
            let domain_matches = if cookie.host_only {
                host == domain
            } else {
                host == domain || host.ends_with(&format!(".{domain}"))
            };
            let path_matches = path == cookie.path
                || (path.starts_with(&cookie.path)
                    && (cookie.path.ends_with('/')
                        || path.as_bytes().get(cookie.path.len()) == Some(&b'/')));
            domain_matches && path_matches && (!cookie.secure || is_https)
        })
        .collect();

    matched.sort_by_key(|a| std::cmp::Reverse(a.path.len()));
    matched
        .into_iter()
        .map(|c| {
            if c.name.is_empty() {
                c.value.clone()
            } else {
                format!("{}={}", c.name, c.value)
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}

pub fn request_headers(url: &Url, browser: Option<&BrowserContext>) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    let ua = browser
        .and_then(|b| b.user_agent.as_deref())
        .unwrap_or(USER_AGENT)
        .to_string();
    headers.insert("User-Agent".into(), ua);
    if let Some(auth) = basic_authorization(url) {
        headers.insert("Authorization".into(), auth);
    }
    if let Some(referer) = browser.and_then(|b| b.referer.as_deref()) {
        headers.insert("Referer".into(), referer.to_string());
    }
    if let Some(b) = browser {
        let cookie = cookie_header(url, &b.cookies);
        if !cookie.is_empty() {
            headers.insert("Cookie".into(), cookie);
        }
    }
    headers
}

const MAX_COOKIES: usize = 500;
const MAX_TEXT: usize = 8192;

fn is_safe_text(s: &str, allow_semicolon: bool) -> bool {
    if s.len() > MAX_TEXT {
        return false;
    }
    !s.bytes().any(|b| {
        b < 0x20 || b == 0x7f || (!allow_semicolon && b == b';')
    })
}

pub fn validate_browser_context(ctx: &BrowserContext) -> Option<BrowserContext> {
    if ctx.cookies.len() > MAX_COOKIES {
        return None;
    }
    if let Some(referer) = &ctx.referer
        && (!is_safe_text(referer, true)
            || !(referer.starts_with("http://") || referer.starts_with("https://")))
    {
        return None;
    }
    if let Some(ua) = &ctx.user_agent
        && !is_safe_text(ua, true)
    {
        return None;
    }
    if let Some(name) = &ctx.name
        && (!is_safe_text(name, true) || name.len() > 40)
    {
        return None;
    }
    for cookie in &ctx.cookies {
        if !is_safe_text(&cookie.name, false)
            || !is_safe_text(&cookie.value, false)
            || !is_safe_text(&cookie.domain, true)
            || !is_safe_text(&cookie.path, true)
            || !cookie.path.starts_with('/')
        {
            return None;
        }
    }
    Some(ctx.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cookie_header_respects_domain_path_and_secure() {
        let url = Url::parse("https://cdn.example.com/files/a.zip").unwrap();
        let cookies = vec![
            BrowserCookie {
                name: "sid".into(),
                value: "123".into(),
                domain: ".example.com".into(),
                host_only: false,
                path: "/files".into(),
                secure: true,
            },
            BrowserCookie {
                name: "other".into(),
                value: "no".into(),
                domain: "other.com".into(),
                host_only: false,
                path: "/".into(),
                secure: false,
            },
        ];
        assert_eq!(cookie_header(&url, &cookies), "sid=123");
    }
}
