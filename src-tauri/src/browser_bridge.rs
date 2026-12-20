use crate::download::browser_context::validate_browser_context;
use crate::download::manager::DownloadManager;
use crate::download::transfer::now_ms;
use crate::types::BrowserContext;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use uuid::Uuid;

const BRIDGE_PORTS: [u16; 3] = [19288, 19289, 19290];
const HANDOFF_TTL_MS: i64 = 15_000;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BridgeDownloadPayload {
    url: String,
    #[serde(default)]
    cookies: Vec<crate::types::BrowserCookie>,
    referer: Option<String>,
    user_agent: Option<String>,
    name: Option<String>,
    from: Option<String>,
    signed_in_to: Option<String>,
}

impl BridgeDownloadPayload {
    fn into_context(self) -> (String, Option<BrowserContext>, Option<String>, Option<String>) {
        let url = self.url;
        let has_ctx = !self.cookies.is_empty()
            || self.referer.is_some()
            || self.user_agent.is_some()
            || self.name.is_some();
        let ctx = has_ctx.then_some(BrowserContext {
            cookies: self.cookies,
            referer: self.referer,
            user_agent: self.user_agent,
            name: self.name,
        });
        (url, ctx, self.from, self.signed_in_to)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConfirmPayload {
    token: String,
}

#[derive(Debug, Clone)]
struct PendingHandoff {
    url: String,
    browser: Option<BrowserContext>,
    from: Option<String>,
    signed_in_to: Option<String>,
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

async fn handle_ping(
    headers: HeaderMap,
    State(state): State<BridgeState>,
) -> impl IntoResponse {
    if !origin_allowed(&headers) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    let resp = PingResponse {
        app: "velocity",
        version: env!("CARGO_PKG_VERSION"),
        api: 1,
        active: state.manager.active_download_count(),
    };
    (StatusCode::OK, Json(resp)).into_response()
}

async fn handle_downloads(
    headers: HeaderMap,
    State(state): State<BridgeState>,
) -> impl IntoResponse {
    if !origin_allowed(&headers) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    let active = state.manager.list_downloads();
    (StatusCode::OK, Json(active)).into_response()
}

async fn handle_add_handoff(
    headers: HeaderMap,
    State(state): State<BridgeState>,
    Json(payload): Json<BridgeDownloadPayload>,
) -> impl IntoResponse {
    if !origin_allowed(&headers) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    let (raw_url, raw_ctx, raw_from, signed_in_to) = payload.into_context();
    let trimmed = raw_url.trim().to_string();
    let lower = trimmed.to_ascii_lowercase();
    if trimmed.is_empty()
        || !(lower.starts_with("http://")
            || lower.starts_with("https://")
            || lower.starts_with("magnet:"))
    {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(serde_json::json!({ "error": "unsupported url" })),
        )
            .into_response();
    }
    let browser = raw_ctx
        .as_ref()
        .and_then(validate_browser_context);
    let from = raw_from
        .or_else(|| browser.as_ref().and_then(|b| b.name.clone()));

    let token = Uuid::new_v4().to_string();
    let now = now_ms();
    {
        let mut g = state.handoffs.lock().unwrap();
        g.retain(|_, v| now - v.created_at_ms <= HANDOFF_TTL_MS);
        g.insert(
            token.clone(),
            PendingHandoff {
                url: trimmed,
                browser,
                from,
                signed_in_to,
                created_at_ms: now,
            },
        );
    }
    let _ = state.manager.mark_browser_extension_used();
    (StatusCode::OK, Json(serde_json::json!({ "token": token }))).into_response()
}

async fn handle_confirm_handoff(
    headers: HeaderMap,
    State(state): State<BridgeState>,
    Json(payload): Json<ConfirmPayload>,
) -> impl IntoResponse {
    if !origin_allowed(&headers) {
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
        return (
            StatusCode::GONE,
            Json(serde_json::json!({ "error": "expired" })),
        )
            .into_response();
    };
    state
        .manager
        .offer_external_link(h.url, h.browser, h.from, h.signed_in_to);
    (StatusCode::OK, Json(serde_json::json!({ "ok": true }))).into_response()
}

async fn handle_direct_link(
    headers: HeaderMap,
    State(state): State<BridgeState>,
    Json(payload): Json<BridgeDownloadPayload>,
) -> impl IntoResponse {
    if !origin_allowed(&headers) {
        return (StatusCode::FORBIDDEN, Json(serde_json::json!({ "error": "forbidden origin" })))
            .into_response();
    }
    let (raw_url, raw_ctx, raw_from, signed_in_to) = payload.into_context();
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "missing url" })),
        )
            .into_response();
    }
    let browser = raw_ctx
        .as_ref()
        .and_then(validate_browser_context);
    let from = raw_from
        .or_else(|| browser.as_ref().and_then(|b| b.name.clone()));

    state
        .manager
        .offer_external_link(trimmed.to_string(), browser, from, signed_in_to);
    let _ = state.manager.mark_browser_extension_used();
    (StatusCode::OK, Json(serde_json::json!({ "ok": true }))).into_response()
}

pub fn start_browser_bridge(manager: Arc<DownloadManager>) {
    let app = Router::new()
        .route("/ping", get(handle_ping))
        .route("/status", get(handle_ping))
        .route("/downloads", get(handle_downloads))
        .route("/add", post(handle_add_handoff))
        .route("/confirm", post(handle_confirm_handoff))
        .route("/download", post(handle_direct_link))
        .route("/links", post(handle_direct_link))
        .with_state(BridgeState {
            manager,
            handoffs: Arc::new(Mutex::new(HashMap::new())),
        });

    tokio::spawn(async move {
        for port in BRIDGE_PORTS {
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
            if let Ok(listener) = TcpListener::bind(addr).await {
                let _ = axum::serve(listener, app).await;
                break;
            }
        }
    });
}
