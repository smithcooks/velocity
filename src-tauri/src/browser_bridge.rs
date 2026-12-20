use crate::download::browser_context::{request_headers, validate_browser_context};
use crate::download::manager::DownloadManager;
use crate::download::paths::sanitize_file_name;
use crate::download::transfer::now_ms;
use crate::open_links::Offer;
use crate::types::{BrowserContext, ProbeResult};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, options, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use url::Url;
use uuid::Uuid;

const BRIDGE_PORTS: [u16; 3] = [19288, 19289, 19290];
const HANDOFF_TTL_MS: i64 = 15_000;
const BRIDGE_DEADLINE_MS: u64 = 8_000;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BridgeDownloadPayload {
    pub url: String,
    pub browser: Option<BrowserContext>,
    pub page_url: Option<String>,
    pub min_bytes: Option<u64>,
    pub file_name: Option<String>,
    // Flat compatibility fields if invoked by external tools directly
    #[serde(default)]
    pub cookies: Vec<crate::types::BrowserCookie>,
    pub referer: Option<String>,
    pub user_agent: Option<String>,
    pub name: Option<String>,
    pub from: Option<String>,
    pub signed_in_to: Option<String>,
}

struct ParsedBridgePayload {
    url: String,
    browser: Option<BrowserContext>,
    page_url: Option<String>,
    min_bytes: Option<u64>,
    file_name: Option<String>,
    from: Option<String>,
    signed_in_to: Option<String>,
}

impl BridgeDownloadPayload {
    fn into_parsed(self) -> ParsedBridgePayload {
        let browser = if let Some(b) = self.browser {
            Some(b)
        } else {
            let has_flat = !self.cookies.is_empty()
                || self.referer.is_some()
                || self.user_agent.is_some()
                || self.name.is_some();
            has_flat.then_some(BrowserContext {
                cookies: self.cookies,
                referer: self.referer,
                user_agent: self.user_agent,
                name: self.name,
            })
        };
        ParsedBridgePayload {
            url: self.url,
            browser,
            page_url: self.page_url,
            min_bytes: self.min_bytes,
            file_name: self.file_name,
            from: self.from,
            signed_in_to: self.signed_in_to,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConfirmPayload {
    token: String,
}

#[derive(Debug, Clone)]
struct PendingHandoff {
    offer: Offer,
    created_at_ms: i64,
}

#[derive(Debug, Serialize)]
struct PingResponse {
    app: &'static str,
    version: &'static str,
    api: u32,
    active: usize,
}

#[derive(Clone)]
struct BridgeState {
    manager: Arc<DownloadManager>,
    handoffs: Arc<Mutex<HashMap<String, PendingHandoff>>>,
    port: u16,
}

fn origin_allowed(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
        return true;
    };
    let lower = origin.trim().to_ascii_lowercase();
    lower.starts_with("chrome-extension://")
        || lower.starts_with("moz-extension://")
        || lower.starts_with("extension://")
        || lower.starts_with("safari-web-extension://")
        || lower.starts_with("edge-extension://")
}

fn host_allowed(headers: &HeaderMap, port: u16) -> bool {
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return true;
    };
    let lower = host.trim().to_ascii_lowercase();
    lower == format!("127.0.0.1:{port}") || lower == format!("localhost:{port}")
}

fn request_allowed(headers: &HeaderMap, port: u16) -> bool {
    host_allowed(headers, port) && origin_allowed(headers)
}

fn with_cors(headers: &HeaderMap, mut resp: Response) -> Response {
    if let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok())
        && let Ok(val) = HeaderValue::from_str(origin)
    {
        let h = resp.headers_mut();
        h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, val);
        h.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("Content-Type"),
        );
        h.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, OPTIONS"),
        );
        h.insert(header::VARY, HeaderValue::from_static("Origin"));
    }
    resp
}

async fn handle_options(State(state): State<BridgeState>, headers: HeaderMap) -> Response {
    if !request_allowed(&headers, state.port) {
        return StatusCode::FORBIDDEN.into_response();
    }
    with_cors(&headers, StatusCode::NO_CONTENT.into_response())
}

fn json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("application/json"))
}

fn signed_in_host(
    browser: Option<&BrowserContext>,
    page_url: Option<&str>,
    final_url: &str,
) -> Option<String> {
    let b = browser?;
    let file_u = Url::parse(final_url).ok()?;
    let sent_headers = request_headers(&file_u, Some(b));
    if !sent_headers.contains_key("Cookie") {
        return None;
    }
    page_url
        .and_then(|u| Url::parse(u).ok())
        .or_else(|| b.referer.as_deref().and_then(|u| Url::parse(u).ok()))
        .unwrap_or(file_u)
        .host_str()
        .map(ToString::to_string)
}

async fn handle_ping(
    headers: HeaderMap,
    State(state): State<BridgeState>,
) -> Response {
    if !request_allowed(&headers, state.port) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    let _ = state.manager.mark_browser_extension_used();
    let resp = PingResponse {
        app: "velocity",
        version: env!("CARGO_PKG_VERSION"),
        api: 1,
        active: state.manager.active_download_count(),
    };
    with_cors(&headers, (StatusCode::OK, Json(resp)).into_response())
}

async fn handle_downloads(
    headers: HeaderMap,
    State(state): State<BridgeState>,
) -> Response {
    if !request_allowed(&headers, state.port) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    let active = state.manager.list_downloads();
    with_cors(&headers, (StatusCode::OK, Json(active)).into_response())
}

async fn handle_add_handoff(
    headers: HeaderMap,
    State(state): State<BridgeState>,
    body: String,
) -> Response {
    if !request_allowed(&headers, state.port) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    if !json_content_type(&headers) {
        return with_cors(
            &headers,
            (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                Json(serde_json::json!({ "reason": "expected application/json" })),
            )
                .into_response(),
        );
    }
    let Ok(payload) = serde_json::from_str::<BridgeDownloadPayload>(&body) else {
        return with_cors(
            &headers,
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "reason": "invalid payload" })),
            )
                .into_response(),
        );
    };

    let ParsedBridgePayload {
        url: raw_url,
        browser: raw_ctx,
        page_url,
        min_bytes,
        file_name,
        from: raw_from,
        signed_in_to: raw_signed_in,
    } = payload.into_parsed();
    let trimmed = raw_url.trim().to_string();
    let lower = trimmed.to_ascii_lowercase();
    if trimmed.is_empty()
        || !(lower.starts_with("http://")
            || lower.starts_with("https://")
            || lower.starts_with("magnet:?"))
    {
        return with_cors(
            &headers,
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(serde_json::json!({ "reason": "unsupported url" })),
            )
                .into_response(),
        );
    }
    let browser = raw_ctx.as_ref().and_then(validate_browser_context);
    let from = raw_from.or_else(|| browser.as_ref().and_then(|b| b.name.clone()));

    let offer = if lower.starts_with("magnet:?") {
        Offer {
            id: Uuid::new_v4().to_string(),
            url: trimmed,
            probe: None,
            from,
            signed_in_to: raw_signed_in,
            resumes: None,
            browser,
        }
    } else {
        let probed = tokio::time::timeout(
            Duration::from_millis(BRIDGE_DEADLINE_MS),
            state.manager.probe_for_bridge(&trimmed, browser.as_ref()),
        )
        .await;
        let mut probe = match probed {
            Ok(Ok(p)) => p,
            Ok(Err(e)) => {
                return with_cors(
                    &headers,
                    (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(serde_json::json!({ "reason": e.to_string() })),
                    )
                        .into_response(),
                );
            }
            Err(_) => {
                return with_cors(
                    &headers,
                    (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(serde_json::json!({ "reason": "The server took too long to answer." })),
                    )
                        .into_response(),
                );
            }
        };

        if let Some(ref fname) = file_name {
            let safe = sanitize_file_name(fname);
            if !safe.is_empty()
                && let ProbeResult::Http {
                    ref mut suggested_file_name,
                    ..
                } = probe
            {
                *suggested_file_name = safe;
            }
        }

        if let Some(min) = min_bytes
            && let ProbeResult::Http {
                total_bytes: Some(total),
                ..
            } = probe
            && total < min
        {
            return with_cors(
                &headers,
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(serde_json::json!({ "reason": "smaller than the minimum size" })),
                )
                    .into_response(),
            );
        }

        let signed_in_to = raw_signed_in.or_else(|| match &probe {
            ProbeResult::Http { final_url, .. } => {
                signed_in_host(browser.as_ref(), page_url.as_deref(), final_url)
            }
            _ => None,
        });
        let resumes = state.manager.failed_resume_hint(&probe);

        Offer {
            id: Uuid::new_v4().to_string(),
            url: trimmed,
            probe: Some(probe),
            from,
            signed_in_to,
            resumes,
            browser,
        }
    };

    let token = Uuid::new_v4().to_string();
    let now = now_ms();
    {
        let mut g = state.handoffs.lock().unwrap();
        g.retain(|_, v| now - v.created_at_ms <= HANDOFF_TTL_MS);
        g.insert(
            token.clone(),
            PendingHandoff {
                offer,
                created_at_ms: now,
            },
        );
    }
    let _ = state.manager.mark_browser_extension_used();
    with_cors(
        &headers,
        (StatusCode::OK, Json(serde_json::json!({ "token": token }))).into_response(),
    )
}

async fn handle_confirm_handoff(
    headers: HeaderMap,
    State(state): State<BridgeState>,
    Json(payload): Json<ConfirmPayload>,
) -> Response {
    if !request_allowed(&headers, state.port) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    let now = now_ms();
    let entry = {
        let mut g = state.handoffs.lock().unwrap();
        g.retain(|_, v| now - v.created_at_ms <= HANDOFF_TTL_MS);
        g.remove(&payload.token)
    };
    let Some(h) = entry else {
        return with_cors(
            &headers,
            (
                StatusCode::GONE,
                Json(serde_json::json!({ "error": "expired" })),
            )
                .into_response(),
        );
    };
    state.manager.offer_prepared_link(h.offer);
    with_cors(&headers, (StatusCode::OK, Json(serde_json::json!({}))).into_response())
}

async fn handle_direct_link(
    headers: HeaderMap,
    State(state): State<BridgeState>,
    Json(payload): Json<BridgeDownloadPayload>,
) -> Response {
    if !request_allowed(&headers, state.port) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    let ParsedBridgePayload {
        url: raw_url,
        browser: raw_ctx,
        page_url,
        min_bytes: _,
        file_name: _,
        from: raw_from,
        signed_in_to: raw_signed_in,
    } = payload.into_parsed();
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return with_cors(
            &headers,
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": "missing url" })),
            )
                .into_response(),
        );
    }
    let browser = raw_ctx.as_ref().and_then(validate_browser_context);
    let from = raw_from.or_else(|| browser.as_ref().and_then(|b| b.name.clone()));
    let signed_in_to = raw_signed_in
        .or_else(|| signed_in_host(browser.as_ref(), page_url.as_deref(), trimmed));

    state
        .manager
        .offer_external_link(trimmed.to_string(), browser, from, signed_in_to);
    let _ = state.manager.mark_browser_extension_used();
    with_cors(
        &headers,
        (StatusCode::OK, Json(serde_json::json!({ "ok": true }))).into_response(),
    )
}

pub fn build_bridge_router(manager: Arc<DownloadManager>, port: u16) -> Router {
    Router::new()
        .route("/ping", get(handle_ping).options(handle_options))
        .route("/status", get(handle_ping).options(handle_options))
        .route("/downloads", get(handle_downloads).options(handle_options))
        .route("/add", post(handle_add_handoff).options(handle_options))
        .route(
            "/confirm",
            post(handle_confirm_handoff).options(handle_options),
        )
        .route(
            "/download",
            post(handle_direct_link).options(handle_options),
        )
        .route("/links", post(handle_direct_link).options(handle_options))
        .route("/{*rest}", options(handle_options))
        .with_state(BridgeState {
            manager,
            handoffs: Arc::new(Mutex::new(HashMap::new())),
            port,
        })
}

pub fn start_browser_bridge(manager: Arc<DownloadManager>) {
    crate::runtime::spawn(async move {
        for port in BRIDGE_PORTS {
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
            if let Ok(listener) = TcpListener::bind(addr).await {
                let app = build_bridge_router(manager.clone(), port);
                let _ = axum::serve(listener, app).await;
                break;
            }
        }
    });
}
