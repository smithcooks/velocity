use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use std::sync::{Arc, Mutex};
use tokio::net::{TcpListener, TcpStream};
use tower_util_fallback::serve_test_server;
use velocity_lib::browser_bridge::{BridgeDownloadPayload, build_bridge_router};
use velocity_lib::download::manager::{DownloadManager, ManagerEvents};
use velocity_lib::download::nzb::yenc::decode_yenc;
use velocity_lib::download::plan::{PlanRequest, plan_blocks, plan_download};
use velocity_lib::open_links::{accepted_link, is_velocity_wake_uri};
use velocity_lib::settings::{SettingsStore, valid_schedule};
use velocity_lib::types::{
    DownloadSchedule, DownloadStatus, DownloadUpdate, FinishedDownload, NetworkInterfaceInfo,
    PendingLink, ProbeResult, StartDownloadRequest, TelegramAuthState,
};

mod tower_util_fallback {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    pub async fn serve_test_server(payload: &'static [u8]) -> (u16, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        let req_str = String::from_utf8_lossy(&buf[..n]);
                        let mut range_start = 0usize;
                        let mut range_end = payload.len().saturating_sub(1);
                        let mut is_range = false;
                        for line in req_str.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("range")
                                && let Some(spec) = v.trim().strip_prefix("bytes=")
                                && let Some((s, e)) = spec.split_once('-')
                            {
                                is_range = true;
                                range_start = s.trim().parse().unwrap_or(0);
                                if !e.trim().is_empty() {
                                    range_end = e
                                        .trim()
                                        .parse::<usize>()
                                        .unwrap_or(range_end)
                                        .min(payload.len().saturating_sub(1));
                                }
                            }
                        }
                        let is_head = req_str.starts_with("HEAD ");
                        let slice = &payload[range_start..=range_end.min(payload.len() - 1)];
                        let resp_hdr = if is_range {
                            format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nAccept-Ranges: bytes\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"velocity-test.bin\"\r\nConnection: keep-alive\r\n\r\n",
                                slice.len(),
                                range_start,
                                range_end,
                                payload.len()
                            )
                        } else {
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"velocity-test.bin\"\r\nConnection: keep-alive\r\n\r\n",
                                payload.len()
                            )
                        };
                        if sock.write_all(resp_hdr.as_bytes()).await.is_err() {
                            break;
                        }
                        if !is_head && sock.write_all(slice).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (port, handle)
    }
}

#[derive(Default)]
struct CaptureEvents {
    completed: Mutex<Vec<FinishedDownload>>,
    failed: Mutex<Vec<(String, String)>>,
    links: Mutex<Vec<PendingLink>>,
}

impl ManagerEvents for CaptureEvents {
    fn emit_downloads(&self, _updates: Vec<DownloadUpdate>) {}
    fn emit_completed(&self, entry: FinishedDownload) {
        self.completed.lock().unwrap().push(entry);
    }
    fn emit_history_changed(&self) {}
    fn emit_failed(&self, id: String, error: String) {
        self.failed.lock().unwrap().push((id, error));
    }
    fn emit_networks(&self, _interfaces: Vec<NetworkInterfaceInfo>) {}
    fn emit_pending_link(&self, link: PendingLink) {
        self.links.lock().unwrap().push(link);
    }
    fn emit_telegram_auth(&self, _state: TelegramAuthState) {}
    fn update_taskbar_progress(&self, _progress: Option<f64>) {}
    fn reveal_window(&self) {}
}

#[test]
fn accepts_velocity_deep_links_and_http_urls() {
    assert_eq!(
        accepted_link("velocity://add?url=https%3A%2F%2Fexample.com%2Ffile.zip").as_deref(),
        Some("https://example.com/file.zip")
    );
    assert_eq!(accepted_link("velocity://open"), None);
    assert!(is_velocity_wake_uri("velocity://open"));
    assert_eq!(
        accepted_link("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567").as_deref(),
        Some("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567")
    );
    assert_eq!(
        accepted_link("https://example.com/archive.tar.zst").as_deref(),
        Some("https://example.com/archive.tar.zst")
    );
    assert_eq!(accepted_link("ftp://example.com/file.zip"), None);
}

#[test]
fn parses_nested_extension_bridge_add_payload() {
    let raw = r#"{
        "url": "https://cdn.example.com/file.iso",
        "browser": {
            "cookies": [{"name": "sid", "value": "abc", "domain": "example.com", "hostOnly": false, "path": "/", "secure": true}],
            "referer": "https://example.com/dl",
            "userAgent": "Mozilla/5.0",
            "name": "Chrome"
        },
        "pageUrl": "https://example.com/dl",
        "minBytes": 1048576,
        "fileName": "distro.iso"
    }"#;
    let payload: BridgeDownloadPayload = serde_json::from_str(raw).expect("nested bridge payload");
    assert_eq!(payload.url, "https://cdn.example.com/file.iso");
    assert_eq!(payload.file_name.as_deref(), Some("distro.iso"));
    assert_eq!(payload.min_bytes, Some(1_048_576));
    assert_eq!(
        payload.browser.as_ref().and_then(|b| b.name.as_deref()),
        Some("Chrome")
    );

    let minimal = r#"{
        "url": "https://cdn.example.com/file.iso",
        "browser": { "name": "Chrome", "userAgent": "Mozilla/5.0" }
    }"#;
    let min_payload: BridgeDownloadPayload =
        serde_json::from_str(minimal).expect("nested bridge payload without cookies");
    assert!(min_payload.browser.is_some_and(|b| b.cookies.is_empty()));
}

#[test]
fn http_planner_allocates_blocks_for_enabled_networks() {
    let plan = plan_download(&PlanRequest {
        total_bytes: 64 * 1024 * 1024,
        splittable: true,
        network_count: 2,
        max_block_bytes: None,
    });
    assert!(plan.block_count > 1);
    let blocks = plan_blocks(64 * 1024 * 1024, plan.block_size_bytes);
    assert_eq!(blocks.len(), plan.block_count);
    assert_eq!(blocks[0].range_start, 0);
}

#[test]
fn settings_store_defaults_and_schedule_validation() {
    let dir = std::env::temp_dir().join(format!("velocity-test-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&dir);
    let store = SettingsStore::new(&dir);
    let settings = store.load();
    assert!(settings.downloads_at_once.is_none());

    let good = DownloadSchedule {
        enabled: true,
        start_minute: 60,
        end_minute: 120,
        days: vec![1, 2, 3],
        end_date: None,
    };
    assert!(valid_schedule(&good));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn yenc_decoder_decodes_valid_single_part_payload() {
    let raw_data: Vec<u8> = b"Hello Velocity!".iter().map(|&b| b.wrapping_add(42)).collect();
    let crc = crc32fast::hash(b"Hello Velocity!");
    let mut article = b"=ybegin line=128 size=15 name=hello.txt\r\n".to_vec();
    article.extend_from_slice(&raw_data);
    article.extend_from_slice(format!("\r\n=yend size=15 crc32={crc:08x}\r\n").as_bytes());
    let part = decode_yenc(&article).expect("valid yenc");
    assert_eq!(part.data, b"Hello Velocity!");
    assert_eq!(part.file_size, 15);
}

#[tokio::test]
async fn end_to_end_http_probe_download_and_bridge_handoff() {
    let data: &'static [u8] = Box::leak(
        (0..256 * 1024usize)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<u8>>()
            .into_boxed_slice(),
    );
    let (srv_port, srv_handle) = serve_test_server(data).await;

    let app_dir = std::env::temp_dir().join(format!("velocity-e2e-{}", uuid::Uuid::new_v4()));
    let dest_dir = app_dir.join("out");
    let _ = std::fs::create_dir_all(&dest_dir);

    let events = Arc::new(CaptureEvents::default());
    let manager = DownloadManager::new(app_dir.clone(), events.clone());

    // 1. Verify bridge router over real local HTTP connection
    let bridge_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bridge_port = bridge_listener.local_addr().unwrap().port();
    let router = build_bridge_router(manager.clone(), bridge_port);
    let bridge_handle = tokio::spawn(async move {
        let _ = axum::serve(bridge_listener, router).await;
    });

    let origin = "chrome-extension://abcdefghijklmnop";
    async fn send_bridge(
        port: u16,
        req: Request<Body>,
    ) -> hyper::Response<hyper::body::Incoming> {
        let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let (mut sender, conn) = http1::handshake(TokioIo::new(tcp)).await.unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.send_request(req).await.unwrap()
    }

    let ping_req = Request::builder()
        .method("GET")
        .uri("/ping")
        .header(header::HOST, format!("127.0.0.1:{bridge_port}"))
        .header(header::ORIGIN, origin)
        .body(Body::empty())
        .unwrap();
    let ping_res = send_bridge(bridge_port, ping_req).await;
    assert_eq!(ping_res.status(), StatusCode::OK);
    assert_eq!(
        ping_res
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some(origin)
    );
    let ping_body = ping_res.into_body().collect().await.unwrap().to_bytes();
    let ping_json: serde_json::Value = serde_json::from_slice(&ping_body).unwrap();
    assert_eq!(ping_json["app"], "velocity");
    assert_eq!(ping_json["api"], 1);

    // Bridge /add with fileName and nested browser context
    let url = format!("http://127.0.0.1:{srv_port}/test.bin");
    let add_payload = serde_json::json!({
        "url": url,
        "browser": {
            "cookies": [{"name": "session", "value": "tok", "domain": "127.0.0.1", "hostOnly": true, "path": "/", "secure": false}],
            "referer": "http://127.0.0.1/",
            "userAgent": "VelocityE2E/1.0",
            "name": "Chrome"
        },
        "pageUrl": format!("http://127.0.0.1:{srv_port}/download-page"),
        "minBytes": 1024,
        "fileName": "custom-e2e.bin"
    });
    let add_req = Request::builder()
        .method("POST")
        .uri("/add")
        .header(header::HOST, format!("127.0.0.1:{bridge_port}"))
        .header(header::ORIGIN, origin)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(add_payload.to_string()))
        .unwrap();
    let add_res = send_bridge(bridge_port, add_req).await;
    assert_eq!(add_res.status(), StatusCode::OK);
    let add_body = add_res.into_body().collect().await.unwrap().to_bytes();
    let add_json: serde_json::Value = serde_json::from_slice(&add_body).unwrap();
    let token = add_json["token"].as_str().expect("handoff token");

    let confirm_req = Request::builder()
        .method("POST")
        .uri("/confirm")
        .header(header::HOST, format!("127.0.0.1:{bridge_port}"))
        .header(header::ORIGIN, origin)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::json!({ "token": token }).to_string()))
        .unwrap();
    let confirm_res = send_bridge(bridge_port, confirm_req).await;
    assert_eq!(confirm_res.status(), StatusCode::OK);

    let links = manager.pending_links();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].from.as_deref(), Some("Chrome"));
    assert_eq!(links[0].signed_in_to.as_deref(), Some("127.0.0.1"));
    let Some(ProbeResult::Http {
        suggested_file_name,
        total_bytes,
        ..
    }) = &links[0].probe
    else {
        panic!("expected probed Http result in PendingLink");
    };
    assert_eq!(suggested_file_name, "custom-e2e.bin");
    assert_eq!(*total_bytes, Some(data.len() as u64));

    // 2. Verify full HTTP download execution if a non-loopback network interface exists OR local probe passes
    let ifaces = manager.networks.list();
    if let Some(first_iface) = ifaces.first() {
        let dl_id = manager
            .start_download(
                StartDownloadRequest::Http {
                    url: url.clone(),
                    destination_dir: dest_dir.to_string_lossy().into_owned(),
                    suggested_file_name: "e2e-downloaded.bin".into(),
                    total_bytes: data.len() as u64,
                    supports_ranges: true,
                    interface_ids: vec![first_iface.id.clone()],
                    etag: None,
                    last_modified: None,
                    requested_url: None,
                    streams_per_network: Some(2),
                    browser: None,
                },
                Some(links[0].id.clone()),
            )
            .await
            .unwrap();
        for _ in 0..80 {
            if !events.completed.lock().unwrap().is_empty()
                || manager
                    .list_downloads()
                    .iter()
                    .any(|u| match u {
                        DownloadUpdate::Http { state, .. } => matches!(
                            state,
                            velocity_lib::types::DownloadStateHeader::Http(h)
                                if h.id == dl_id && h.status == DownloadStatus::Completed
                        ),
                        _ => false,
                    })
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let out_file = dest_dir.join("e2e-downloaded.bin");
        assert!(out_file.is_file(), "expected downloaded output file to exist at {out_file:?}");
        let downloaded = std::fs::read(&out_file).unwrap();
        assert_eq!(downloaded.len(), data.len());
        assert_eq!(downloaded, data);
    }

    bridge_handle.abort();
    srv_handle.abort();
    manager.suspend_all();
    let _ = std::fs::remove_dir_all(&app_dir);
}
