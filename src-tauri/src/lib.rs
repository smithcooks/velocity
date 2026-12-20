pub mod autostart;
pub mod browser_bridge;
pub mod download;
pub mod error;
pub mod network;
pub mod open_links;
pub mod settings;
pub mod types;

use crate::download::manager::{DownloadManager, ManagerEvents};
use crate::download::nzb::nntp::test_usenet_connection;
use crate::download::nzb::nzb_file::MAX_NZB_FILE_BYTES;
use crate::download::torrent::metadata::MAX_TORRENT_FILE_BYTES;
use crate::error::{VResult, VelocityError};
use crate::open_links::link_from_args;
use crate::types::{
    AppSettings, DownloadSchedule, DownloadUpdate, FinishedDownload, InitialState, MagnetCheckStatus,
    NetworkInterfaceInfo, NetworkPreferences, PendingLink, ProbeResult, SpeedUnit,
    StartDownloadRequest, TelegramAuthState, TelegramCredentials, TelegramMediaPage, ThemeSource,
    TorrentFileEntry, TorrentTrackersResult, UpdateState, UpdateStatus, UsenetServer,
    UsenetServerInput,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tauri::menu::{MenuBuilder, MenuItemBuilder};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::window::{ProgressBarState, ProgressBarStatus};
use tauri::{AppHandle, Emitter, Manager, State, WindowEvent};
use tauri_plugin_clipboard_manager::ClipboardExt;
use tauri_plugin_deep_link::DeepLinkExt;
use tauri_plugin_dialog::DialogExt;
use tauri_plugin_opener::OpenerExt;

struct AppState {
    manager: Arc<DownloadManager>,
    exiting: AtomicBool,
    update_state: Mutex<UpdateState>,
}

struct TauriEvents {
    app: AppHandle,
}

impl ManagerEvents for TauriEvents {
    fn emit_downloads(&self, updates: Vec<DownloadUpdate>) {
        let _ = self.app.emit("downloads:update", &updates);
    }

    fn emit_completed(&self, entry: FinishedDownload) {
        let _ = self.app.emit("downloads:completed", &entry);
    }

    fn emit_history_changed(&self) {
        let _ = self.app.emit("history:changed", ());
    }

    fn emit_failed(&self, id: String, error: String) {
        let _ = self
            .app
            .emit("downloads:failed", serde_json::json!({ "id": id, "error": error }));
    }

    fn emit_networks(&self, interfaces: Vec<NetworkInterfaceInfo>) {
        let _ = self.app.emit("networks:changed", &interfaces);
    }

    fn emit_pending_link(&self, link: PendingLink) {
        let _ = self.app.emit("links:opened", &link);
    }

    fn emit_telegram_auth(&self, state: TelegramAuthState) {
        let _ = self.app.emit("telegram:auth", &state);
    }

    fn update_taskbar_progress(&self, progress: Option<f64>) {
        if let Some(win) = self.app.get_webview_window("main") {
            let state = match progress {
                Some(p) => ProgressBarState {
                    status: Some(ProgressBarStatus::Normal),
                    progress: Some((p.clamp(0.0, 1.0) * 100.0).round() as u64),
                },
                None => ProgressBarState {
                    status: Some(ProgressBarStatus::None),
                    progress: None,
                },
            };
            let _ = win.set_progress_bar(state);
        }
    }

    fn reveal_window(&self) {
        show_main_window(&self.app);
    }
}

fn show_main_window(app: &AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.unminimize();
        let _ = win.show();
        let _ = win.set_focus();
    }
}

#[tauri::command]
fn get_initial_state(state: State<'_, Arc<AppState>>) -> InitialState {
    state.manager.get_initial_state()
}

#[tauri::command]
fn free_space(dir: String) -> Option<u64> {
    fs2::available_space(std::path::Path::new(&dir)).ok()
}

#[tauri::command]
fn device_binding_supported() -> bool {
    crate::network::device_bind::device_binding_supported()
}

#[tauri::command]
async fn choose_download_file(app: AppHandle) -> VResult<Option<String>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    app.dialog()
        .file()
        .add_filter("Torrents & NZBs", &["torrent", "nzb"])
        .pick_file(move |picked| {
            let path = picked
                .and_then(|f| f.into_path().ok())
                .map(|p| p.to_string_lossy().into_owned());
            let _ = tx.send(path);
        });
    Ok(rx.await.unwrap_or(None))
}

#[tauri::command]
fn open_network_settings(app: AppHandle) -> VResult<()> {
    #[cfg(windows)]
    {
        let _ = app.opener().open_url("ms-settings:network-status", None::<&str>);
    }
    #[cfg(target_os = "macos")]
    {
        let _ = app
            .opener()
            .open_url("x-apple.systempreferences:com.apple.Network-Settings.extension", None::<&str>);
    }
    #[cfg(target_os = "linux")]
    {
        let _ = std::process::Command::new("nm-connection-editor").spawn();
    }
    let _ = &app;
    Ok(())
}

#[tauri::command]
async fn pick_directory(app: AppHandle, default_path: Option<String>) -> VResult<Option<String>> {
    let mut builder = app.dialog().file();
    if let Some(dp) = default_path
        && !dp.is_empty()
    {
        let p = PathBuf::from(&dp);
        if p.exists() {
            builder = builder.set_directory(p);
        }
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    builder.pick_folder(move |picked| {
        let path = picked.and_then(|f| f.into_path().ok()).map(|p| p.to_string_lossy().into_owned());
        let _ = tx.send(path);
    });
    Ok(rx.await.unwrap_or(None))
}

#[tauri::command]
async fn pick_torrent_file(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> VResult<Option<ProbeResult>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    app.dialog()
        .file()
        .add_filter("Torrent files", &["torrent"])
        .pick_file(move |picked| {
            let path = picked.and_then(|f| f.into_path().ok());
            let _ = tx.send(path);
        });
    let Some(path) = rx.await.unwrap_or(None) else {
        return Ok(None);
    };
    let res = state.manager.probe_torrent_file(&path)?;
    Ok(Some(res))
}

#[tauri::command]
async fn pick_nzb_file(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> VResult<Option<ProbeResult>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    app.dialog()
        .file()
        .add_filter("NZB files", &["nzb"])
        .pick_file(move |picked| {
            let path = picked.and_then(|f| f.into_path().ok());
            let _ = tx.send(path);
        });
    let Some(path) = rx.await.unwrap_or(None) else {
        return Ok(None);
    };
    let res = state.manager.probe_nzb_file(&path)?;
    Ok(Some(res))
}

#[tauri::command]
fn probe_torrent_file(state: State<'_, Arc<AppState>>, file_path: String) -> VResult<ProbeResult> {
    let p = PathBuf::from(&file_path);
    if std::fs::metadata(&p).is_ok_and(|m| m.len() > MAX_TORRENT_FILE_BYTES) {
        return Err(VelocityError::Message(
            "Velocity supports .torrent files up to 10 MB.".into(),
        ));
    }
    state.manager.probe_torrent_file(&p)
}

#[tauri::command]
fn probe_nzb_file(state: State<'_, Arc<AppState>>, file_path: String) -> VResult<ProbeResult> {
    let p = PathBuf::from(&file_path);
    if std::fs::metadata(&p).is_ok_and(|m| m.len() > MAX_NZB_FILE_BYTES) {
        return Err(VelocityError::Message(
            "Velocity supports NZB files up to 64 MB.".into(),
        ));
    }
    state.manager.probe_nzb_file(&p)
}

#[tauri::command]
async fn probe(state: State<'_, Arc<AppState>>, url: String) -> VResult<ProbeResult> {
    state.manager.probe_url_with_context(&url).await
}

#[tauri::command]
async fn check_magnet(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    link: String,
) -> VResult<MagnetCheckStatus> {
    let status = state.manager.check_magnet(&link).await?;
    let _ = app.emit("magnet:check", &status);
    Ok(status)
}

#[tauri::command]
fn torrent_trackers(state: State<'_, Arc<AppState>>, id: String) -> VResult<TorrentTrackersResult> {
    state.manager.torrent_trackers(&id)
}

#[tauri::command]
fn add_torrent_trackers(
    state: State<'_, Arc<AppState>>,
    id: String,
    trackers: Vec<String>,
) -> VResult<TorrentTrackersResult> {
    state.manager.add_torrent_trackers(&id, trackers)
}

#[tauri::command]
fn torrent_files(state: State<'_, Arc<AppState>>, id: String) -> VResult<Vec<TorrentFileEntry>> {
    state.manager.list_torrent_files(&id)
}

#[tauri::command]
async fn choose_torrent_files(
    state: State<'_, Arc<AppState>>,
    id: String,
    selected: Vec<usize>,
) -> VResult<()> {
    state.manager.set_torrent_files(&id, Some(selected)).await
}

#[tauri::command]
async fn start_download(
    state: State<'_, Arc<AppState>>,
    request: StartDownloadRequest,
    link_id: Option<String>,
) -> VResult<String> {
    state.manager.start_download(request, link_id).await
}

#[tauri::command]
fn resume_download(state: State<'_, Arc<AppState>>, id: String) -> Option<DownloadUpdate> {
    state.manager.resume_download(&id)
}

#[tauri::command]
async fn resume_from_link(
    state: State<'_, Arc<AppState>>,
    link_id: String,
    download_id: String,
) -> VResult<()> {
    state.manager.resume_from_link(&link_id, &download_id).await
}

#[tauri::command]
async fn relink_download(
    state: State<'_, Arc<AppState>>,
    id: String,
    link: String,
    force: Option<bool>,
) -> VResult<()> {
    state
        .manager
        .relink_download(&id, &link, force.unwrap_or(false))
        .await
}

#[tauri::command]
fn start_next(state: State<'_, Arc<AppState>>, id: String) {
    state.manager.start_next(&id);
}

#[tauri::command]
fn move_in_queue(state: State<'_, Arc<AppState>>, id: String, delta: i32) {
    state.manager.move_in_queue(&id, delta);
}

#[tauri::command]
fn pause_download(state: State<'_, Arc<AppState>>, id: String) {
    state.manager.pause_download(&id);
}

#[tauri::command]
fn cancel_download(state: State<'_, Arc<AppState>>, id: String) {
    state.manager.cancel_download(&id);
}

#[tauri::command]
fn remove_download(
    state: State<'_, Arc<AppState>>,
    id: String,
    trash_file: Option<bool>,
) -> VResult<()> {
    state.manager.remove_download(&id, trash_file.unwrap_or(false))
}

#[tauri::command]
fn clear_completed(state: State<'_, Arc<AppState>>) {
    state.manager.clear_completed();
}

#[tauri::command]
fn clear_history(state: State<'_, Arc<AppState>>) -> VResult<()> {
    state.manager.clear_history()
}

#[tauri::command]
fn open_download(app: AppHandle, state: State<'_, Arc<AppState>>, id: String) -> bool {
    let Some(path) = state.manager.download_destination(&id) else {
        return false;
    };
    if !path.exists() {
        return false;
    }
    app.opener()
        .open_path(path.to_string_lossy().as_ref(), None::<&str>)
        .is_ok()
}

#[tauri::command]
fn reveal_download(app: AppHandle, state: State<'_, Arc<AppState>>, id: String) -> bool {
    let Some(path) = state.manager.download_destination(&id) else {
        return false;
    };
    if !path.exists() {
        return false;
    }
    app.opener().reveal_item_in_dir(&path).is_ok()
}

#[tauri::command]
fn trash_download(state: State<'_, Arc<AppState>>, id: String) -> VResult<()> {
    state.manager.trash_download(&id)
}

#[tauri::command]
fn retry_download_network(state: State<'_, Arc<AppState>>, id: String, network_id: String) {
    state.manager.retry_download_network(&id, &network_id);
}

#[tauri::command]
fn set_download_network(
    state: State<'_, Arc<AppState>>,
    id: String,
    network_id: String,
    enabled: bool,
) {
    state.manager.set_download_network(&id, &network_id, enabled);
}

#[tauri::command]
fn set_download_networks(state: State<'_, Arc<AppState>>, id: String, interface_ids: Vec<String>) {
    state.manager.set_download_networks(&id, &interface_ids);
}

#[tauri::command]
fn update_settings(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    patch: serde_json::Value,
) -> VResult<()> {
    if let Some(open) = patch.get("openAtLogin").and_then(|v| v.as_bool()) {
        autostart::sync_open_at_login(&app, open);
    }
    state.manager.patch_settings(patch)
}

#[tauri::command]
fn list_downloads(state: State<'_, Arc<AppState>>) -> Vec<DownloadUpdate> {
    state.manager.list_downloads()
}

#[tauri::command]
fn list_history(state: State<'_, Arc<AppState>>) -> Vec<FinishedDownload> {
    state.manager.list_history()
}

#[tauri::command]
fn remove_history(state: State<'_, Arc<AppState>>, ids: Option<Vec<String>>) -> VResult<()> {
    state.manager.remove_history(ids)
}

#[tauri::command]
fn list_interfaces(state: State<'_, Arc<AppState>>) -> Vec<NetworkInterfaceInfo> {
    state.manager.networks.refresh()
}

#[tauri::command]
fn set_network_preferences(
    state: State<'_, Arc<AppState>>,
    prefs: NetworkPreferences,
) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "networkPreferences": prefs }))
}

#[tauri::command]
fn set_downloads_at_once(state: State<'_, Arc<AppState>>, n: usize) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "downloadsAtOnce": n }))
}

#[tauri::command]
fn set_speed_limit(state: State<'_, Arc<AppState>>, bytes_per_sec: Option<u64>) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "speedLimit": bytes_per_sec }))
}

#[tauri::command]
fn set_slow_mode(state: State<'_, Arc<AppState>>, enabled: bool) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "slowMode": enabled }))
}

#[tauri::command]
fn set_slow_mode_speed(state: State<'_, Arc<AppState>>, bytes_per_sec: u64) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "slowModeSpeed": bytes_per_sec }))
}

#[tauri::command]
fn set_speed_unit(state: State<'_, Arc<AppState>>, unit: SpeedUnit) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "speedUnit": unit }))
}

#[tauri::command]
fn set_theme_source(state: State<'_, Arc<AppState>>, theme: ThemeSource) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "themeSource": theme }))
}

#[tauri::command]
fn set_destination_dir(state: State<'_, Arc<AppState>>, dir: String) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "destinationDir": dir }))
}

#[tauri::command]
fn set_language(state: State<'_, Arc<AppState>>, lang: String) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "language": lang }))
}

#[tauri::command]
fn set_download_schedule(
    state: State<'_, Arc<AppState>>,
    schedule: Option<DownloadSchedule>,
) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "downloadSchedule": schedule }))
}

#[tauri::command]
fn set_auto_update(state: State<'_, Arc<AppState>>, enabled: bool) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "autoUpdate": enabled }))?;
    state.update_state.lock().unwrap().auto_update = enabled;
    Ok(())
}

#[tauri::command]
fn set_error_reporting(state: State<'_, Arc<AppState>>, enabled: bool) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "v1ErrorReporting": enabled }))
}

#[tauri::command]
fn set_open_at_login(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    enabled: bool,
) -> VResult<()> {
    autostart::sync_open_at_login(&app, enabled);
    state
        .manager
        .patch_settings(serde_json::json!({ "openAtLogin": enabled }))
}

#[tauri::command]
fn set_start_minimized(state: State<'_, Arc<AppState>>, enabled: bool) -> VResult<()> {
    state
        .manager
        .patch_settings(serde_json::json!({ "startMinimized": enabled }))
}

#[tauri::command]
fn get_data_usage(state: State<'_, Arc<AppState>>) -> HashMap<String, u64> {
    state.manager.limits.used_by_period()
}

#[tauri::command]
fn reset_network_data_usage(state: State<'_, Arc<AppState>>, network_id: String) -> VResult<()> {
    state.manager.reset_network_data_usage(&network_id)
}

#[tauri::command]
fn open_file(app: AppHandle, path: String) -> VResult<()> {
    app.opener()
        .open_path(&path, None::<&str>)
        .map_err(|e| VelocityError::Message(e.to_string()))
}

#[tauri::command]
fn show_in_folder(app: AppHandle, path: String) -> VResult<()> {
    app.opener()
        .reveal_item_in_dir(&path)
        .map_err(|e| VelocityError::Message(e.to_string()))
}

#[tauri::command]
fn open_external_url(app: AppHandle, url: String) -> VResult<()> {
    let lower = url.trim().to_ascii_lowercase();
    if !(lower.starts_with("https://") || lower.starts_with("http://")) {
        return Err(VelocityError::Message("Unsupported external URL".into()));
    }
    app.opener()
        .open_url(&url, None::<&str>)
        .map_err(|e| VelocityError::Message(e.to_string()))
}

#[tauri::command]
fn copy_to_clipboard(app: AppHandle, text: String) -> VResult<()> {
    app.clipboard()
        .write_text(text)
        .map_err(|e| VelocityError::Message(e.to_string()))
}

#[tauri::command]
fn read_clipboard_text(app: AppHandle) -> String {
    app.clipboard().read_text().unwrap_or_default()
}

#[tauri::command]
fn pending_links(state: State<'_, Arc<AppState>>) -> Vec<PendingLink> {
    state.manager.pending_links()
}

#[tauri::command]
fn take_pending_link(state: State<'_, Arc<AppState>>) -> Option<PendingLink> {
    state.manager.take_pending_link()
}

#[tauri::command]
fn dismiss_pending_link(state: State<'_, Arc<AppState>>, id: String) {
    state.manager.dismiss_pending_link(&id);
}

#[tauri::command]
fn get_usenet_server(state: State<'_, Arc<AppState>>) -> Option<UsenetServer> {
    state.manager.usenet.view()
}

#[tauri::command]
fn set_usenet_server(
    state: State<'_, Arc<AppState>>,
    input: Option<UsenetServerInput>,
) -> VResult<Option<UsenetServer>> {
    state.manager.usenet.set_main(input)
}

#[tauri::command]
fn set_usenet_backup(
    state: State<'_, Arc<AppState>>,
    input: Option<UsenetServerInput>,
) -> VResult<Option<UsenetServer>> {
    state.manager.usenet.set_backup(input)
}

#[tauri::command]
async fn test_usenet_server(
    state: State<'_, Arc<AppState>>,
    input: UsenetServerInput,
    backup: Option<bool>,
) -> VResult<()> {
    let srv = state
        .manager
        .usenet
        .resolve_for_test(&input, backup.unwrap_or(false))?;
    let ifaces = state.manager.networks.list();
    test_usenet_connection(&ifaces, &srv, None).await
}

#[tauri::command]
async fn get_telegram_auth_state(state: State<'_, Arc<AppState>>) -> VResult<TelegramAuthState> {
    Ok(state.manager.telegram.auth_state().await)
}

#[tauri::command]
async fn set_telegram_credentials(
    state: State<'_, Arc<AppState>>,
    creds: TelegramCredentials,
) -> VResult<TelegramAuthState> {
    state.manager.telegram.set_credentials(creds).await
}

#[tauri::command]
async fn send_telegram_code(
    state: State<'_, Arc<AppState>>,
    phone: Option<String>,
) -> VResult<TelegramAuthState> {
    state.manager.telegram.send_code(phone).await
}

#[tauri::command]
async fn submit_telegram_code(
    state: State<'_, Arc<AppState>>,
    code: String,
) -> VResult<TelegramAuthState> {
    state.manager.telegram.submit_code(&code).await
}

#[tauri::command]
async fn submit_telegram_password(
    state: State<'_, Arc<AppState>>,
    password: String,
) -> VResult<TelegramAuthState> {
    state.manager.telegram.submit_password(&password).await
}

#[tauri::command]
async fn start_telegram_qr_login(state: State<'_, Arc<AppState>>) -> VResult<TelegramAuthState> {
    state.manager.telegram.start_qr().await
}

#[tauri::command]
async fn sign_out_telegram(state: State<'_, Arc<AppState>>) -> VResult<TelegramAuthState> {
    state.manager.telegram.sign_out().await
}

#[tauri::command]
async fn list_telegram_media(
    state: State<'_, Arc<AppState>>,
    offset_id: Option<i32>,
) -> VResult<TelegramMediaPage> {
    state.manager.telegram.list_media(offset_id).await
}

#[tauri::command]
fn get_update_state(state: State<'_, Arc<AppState>>) -> UpdateState {
    state.update_state.lock().unwrap().clone()
}

#[tauri::command]
async fn check_for_updates(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> VResult<UpdateState> {
    {
        let mut g = state.update_state.lock().unwrap();
        g.status = UpdateStatus::Checking;
        let _ = app.emit("updates:state", g.clone());
    }
    let next = UpdateState {
        status: UpdateStatus::Idle,
        auto_update: state.update_state.lock().unwrap().auto_update,
        version: None,
        percent: None,
    };
    *state.update_state.lock().unwrap() = next.clone();
    let _ = app.emit("updates:state", &next);
    Ok(next)
}

#[tauri::command]
fn install_update(app: AppHandle) -> VResult<()> {
    let _ = app
        .opener()
        .open_url("https://github.com/smithcooks/velocity/releases", None::<&str>);
    Ok(())
}

#[tauri::command]
fn window_minimize(app: AppHandle) {
    if let Some(w) = app.get_webview_window("main") {
        let _ = w.minimize();
    }
}

#[tauri::command]
fn window_toggle_maximize(app: AppHandle) -> bool {
    if let Some(w) = app.get_webview_window("main") {
        if w.is_maximized().unwrap_or(false) {
            let _ = w.unmaximize();
            return false;
        }
        let _ = w.maximize();
        return true;
    }
    false
}

#[tauri::command]
fn window_is_maximized(app: AppHandle) -> bool {
    app.get_webview_window("main")
        .and_then(|w| w.is_maximized().ok())
        .unwrap_or(false)
}

#[tauri::command]
fn window_close(app: AppHandle) {
    if let Some(w) = app.get_webview_window("main") {
        let _ = w.close();
    }
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_deep_link::init())
        .plugin(tauri_plugin_autostart::init(
            tauri_plugin_autostart::MacosLauncher::LaunchAgent,
            Some(vec!["--hidden"]),
        ))
        .plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            show_main_window(app);
            if let Some(state) = app.try_state::<Arc<AppState>>()
                && let Some(link) = link_from_args(&args)
            {
                state.manager.handle_deep_link(&link);
            }
        }))
        .setup(|app| {
            let data_dir = app
                .path()
                .app_data_dir()
                .unwrap_or_else(|_| crate::download::paths::get_home_dir().join(".velocity"));
            let events = Arc::new(TauriEvents {
                app: app.handle().clone(),
            });
            let manager = DownloadManager::new(data_dir, events);
            let cfg: AppSettings = manager.settings.load();
            let auto_upd = cfg.auto_update.unwrap_or(true);
            let app_state = Arc::new(AppState {
                manager: manager.clone(),
                exiting: AtomicBool::new(false),
                update_state: Mutex::new(UpdateState {
                    status: UpdateStatus::Idle,
                    auto_update: auto_upd,
                    version: None,
                    percent: None,
                }),
            });
            app.manage(app_state.clone());

            browser_bridge::start_browser_bridge(manager.clone());

            // Check deep link URLs on initial launch
            if let Ok(Some(urls)) = app.deep_link().get_current() {
                for u in urls {
                    manager.handle_deep_link(u.as_str());
                }
            }
            let mgr_dl = manager.clone();
            app.deep_link().on_open_url(move |event| {
                for u in event.urls() {
                    mgr_dl.handle_deep_link(u.as_str());
                }
            });

            // Check CLI args on first launch
            let args: Vec<String> = std::env::args().collect();
            if let Some(link) = link_from_args(&args) {
                manager.handle_deep_link(&link);
            }

            // Build system tray menu
            let open_item = MenuItemBuilder::with_id("open", "Open Velocity").build(app)?;
            let quit_item = MenuItemBuilder::with_id("quit", "Quit Velocity").build(app)?;
            let tray_menu = MenuBuilder::new(app)
                .item(&open_item)
                .separator()
                .item(&quit_item)
                .build()?;

            let icon = tauri::image::Image::from_bytes(include_bytes!("../icons/tray.png"))
                .ok()
                .or_else(|| app.default_window_icon().cloned());

            let mut tray_builder = TrayIconBuilder::new()
                .menu(&tray_menu)
                .tooltip("Velocity")
                .on_menu_event(|app, event| {
                    if event.id() == "open" {
                        show_main_window(app);
                    } else if event.id() == "quit"
                        && let Some(st) = app.try_state::<Arc<AppState>>()
                    {
                        st.exiting.store(true, Ordering::SeqCst);
                        st.manager.suspend_all();
                        app.exit(0);
                    }
                })
                .on_tray_icon_event(|tray, event| {
                    if let TrayIconEvent::Click {
                        button: MouseButton::Left,
                        button_state: MouseButtonState::Up,
                        ..
                    } = event
                    {
                        show_main_window(tray.app_handle());
                    }
                });
            if let Some(ic) = icon {
                tray_builder = tray_builder.icon(ic);
            }
            let _tray = tray_builder.build(app)?;

            let hide_on_launch = autostart::launched_hidden(
                &args,
                cfg.open_at_login.unwrap_or(false),
                cfg.start_minimized.unwrap_or(false),
            );
            if !hide_on_launch {
                show_main_window(app.handle());
            }

            Ok(())
        })
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event
                && let Some(st) = window.try_state::<Arc<AppState>>()
            {
                let should_hide = !st.exiting.load(Ordering::SeqCst)
                    && (st.manager.active_download_count() > 0 || st.manager.browser_extension_used());
                if should_hide {
                    api.prevent_close();
                    let _ = window.hide();
                } else {
                    st.manager.suspend_all();
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            get_initial_state,
            free_space,
            device_binding_supported,
            choose_download_file,
            open_network_settings,
            pick_directory,
            pick_torrent_file,
            pick_nzb_file,
            probe_torrent_file,
            probe_nzb_file,
            probe,
            check_magnet,
            torrent_trackers,
            add_torrent_trackers,
            torrent_files,
            choose_torrent_files,
            start_download,
            resume_download,
            resume_from_link,
            relink_download,
            start_next,
            move_in_queue,
            pause_download,
            cancel_download,
            remove_download,
            clear_completed,
            clear_history,
            open_download,
            reveal_download,
            trash_download,
            retry_download_network,
            set_download_network,
            set_download_networks,
            update_settings,
            list_downloads,
            list_history,
            remove_history,
            list_interfaces,
            set_network_preferences,
            set_downloads_at_once,
            set_speed_limit,
            set_slow_mode,
            set_slow_mode_speed,
            set_speed_unit,
            set_theme_source,
            set_destination_dir,
            set_language,
            set_download_schedule,
            set_auto_update,
            set_error_reporting,
            set_open_at_login,
            set_start_minimized,
            get_data_usage,
            reset_network_data_usage,
            open_file,
            show_in_folder,
            open_external_url,
            copy_to_clipboard,
            read_clipboard_text,
            pending_links,
            take_pending_link,
            dismiss_pending_link,
            get_usenet_server,
            set_usenet_server,
            set_usenet_backup,
            test_usenet_server,
            get_telegram_auth_state,
            set_telegram_credentials,
            send_telegram_code,
            submit_telegram_code,
            submit_telegram_password,
            start_telegram_qr_login,
            sign_out_telegram,
            list_telegram_media,
            get_update_state,
            check_for_updates,
            install_update,
            window_minimize,
            window_toggle_maximize,
            window_is_maximized,
            window_close,
        ])
        .run(tauri::generate_context!())
        .expect("error while running Velocity");
}
