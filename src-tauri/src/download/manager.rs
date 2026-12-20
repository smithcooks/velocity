use crate::download::browser_context::validate_browser_context;
use crate::download::http_transfer::{
    HttpTransfer, SavedHttpMeta, make_http_network, remove_staged_artifacts,
};
use crate::download::nzb::nzb_file::{describe_nzb, parse_nzb, probed_nzb_file, read_nzb_file};
use crate::download::nzb::nzb_transfer::{NzbTransfer, SavedNzbMeta};
use crate::download::nzb::usenet_server::UsenetServerStore;
use crate::download::paths::{
    claim_destination_path, get_default_downloads_dir, get_home_dir, reserve_destination_path,
    staging_path_for,
};
use crate::download::plan::{PlanRequest, plan_blocks, plan_download};
use crate::download::probe::{RangeSample, probe_range_sample, probe_url, samples_match};
use crate::download::storage::{
    add_to_history, list_history as store_list_history, read_compressed_json, remove_from_history,
    write_compressed_json,
};
use crate::download::telegram::{SavedTelegramMeta, TelegramService, TelegramTransfer, make_telegram_network};
use crate::download::torrent::files::chosen_files;
use crate::download::torrent::metadata::{describe_torrent_bytes, parse_torrent_bytes, read_torrent_file};
use crate::download::torrent::torrent_transfer::{
    SavedTorrentMeta, TorrentTrackerStore, TorrentTransfer, check_magnet, make_torrent_network,
    probe_magnet,
};
use crate::download::transfer::{DownloadHost, TransferController, now_ms};
use crate::error::{VResult, VelocityError};
use crate::network::interfaces::{NetworkMonitor, list_network_interfaces};
use crate::network::limits::Limits;
use crate::open_links::{LinkInbox, Offer, accepted_link, is_velocity_wake_uri};
use crate::settings::{SettingsStore, can_seal_passwords, default_theme_source};
use crate::types::{
    AppSettings, BrowserContext, DOWNLOADS_AT_ONCE_DEFAULT, DEFAULT_SLOW_MODE_SPEED,
    DownloadNetwork, DownloadSchedule, DownloadStateHeader, DownloadStatus, DownloadUpdate,
    FinishedDownload, HttpDownloadHeader, InitialState, LinkResumeHint, MagnetCheckStatus,
    NetworkInterfaceInfo, NetworkStatus, NzbDownloadHeader, NzbFileState,
    PendingLink, ProbeResult, ProxyConfig, SpeedUnit, StartDownloadRequest,
    TelegramAuthState, TelegramDownloadHeader, TorrentDownloadHeader,
    TorrentFileEntry, TorrentFilesChoice, TorrentTrackersResult,
};
use chrono::{Datelike, Local, NaiveDate, Timelike};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::Notify;
use uuid::Uuid;

pub trait ManagerEvents: Send + Sync {
    fn emit_downloads(&self, updates: Vec<DownloadUpdate>);
    fn emit_completed(&self, entry: FinishedDownload);
    fn emit_history_changed(&self);
    fn emit_failed(&self, id: String, error: String);
    fn emit_networks(&self, interfaces: Vec<NetworkInterfaceInfo>);
    fn emit_pending_link(&self, link: PendingLink);
    fn emit_telegram_auth(&self, state: TelegramAuthState);
    fn update_taskbar_progress(&self, progress: Option<f64>);
    fn reveal_window(&self);
}

#[derive(Clone)]
pub enum ActiveTransfer {
    Http(Arc<HttpTransfer>),
    Torrent(Arc<TorrentTransfer>),
    Nzb(Arc<NzbTransfer>),
    Telegram(Arc<TelegramTransfer>),
}

impl ActiveTransfer {
    fn as_controller(&self) -> &dyn TransferController {
        match self {
            Self::Http(t) => t.as_ref(),
            Self::Torrent(t) => t.as_ref(),
            Self::Nzb(t) => t.as_ref(),
            Self::Telegram(t) => t.as_ref(),
        }
    }

    pub fn snapshot(&self) -> DownloadUpdate {
        self.as_controller().snapshot()
    }

    pub fn header(&self) -> DownloadStateHeader {
        self.as_controller().header()
    }

    pub fn pause(&self) {
        self.as_controller().pause();
    }

    pub fn cancel(&self) {
        self.as_controller().cancel();
    }

    pub fn resume_fields(&self) {
        self.as_controller().resume();
    }

    pub fn set_networks(&self, networks: Vec<DownloadNetwork>) {
        self.as_controller().set_networks(networks);
    }

    pub fn system_resumed(&self) {
        self.as_controller().system_resumed();
    }

    pub fn wake_networks(&self, ids: &[String]) {
        self.as_controller().wake_networks(ids);
    }

    pub fn set_queued_at(&self, queued_at: Option<i64>) {
        self.as_controller().set_queued_at(queued_at);
    }

    pub fn queued_at(&self) -> Option<i64> {
        match self.header() {
            DownloadStateHeader::Http(h) => h.queued_at.or(Some(h.started_at)),
            DownloadStateHeader::Torrent(h) => h.queued_at.or(Some(h.started_at)),
            DownloadStateHeader::Telegram(h) => h.queued_at.or(Some(h.started_at)),
            DownloadStateHeader::Nzb(h) => h.queued_at.or(Some(h.started_at)),
        }
    }

    pub fn status(&self) -> DownloadStatus {
        match self.header() {
            DownloadStateHeader::Http(h) => h.status,
            DownloadStateHeader::Torrent(h) => h.status,
            DownloadStateHeader::Telegram(h) => h.status,
            DownloadStateHeader::Nzb(h) => h.status,
        }
    }

    pub fn id(&self) -> String {
        match self.header() {
            DownloadStateHeader::Http(h) => h.id,
            DownloadStateHeader::Torrent(h) => h.id,
            DownloadStateHeader::Telegram(h) => h.id,
            DownloadStateHeader::Nzb(h) => h.id,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SavedDownloadEntry {
    header: DownloadStateHeader,
    nzb_bytes: Option<Vec<u8>>,
}

struct ManagerState {
    transfers: HashMap<String, ActiveTransfer>,
    order: Vec<String>,
    browser_by_url: HashMap<String, BrowserContext>,
    nzb_bytes_by_id: HashMap<String, Vec<u8>>,
}

pub struct DownloadManager {
    app_data_dir: PathBuf,
    events: Arc<dyn ManagerEvents>,
    pub settings: Arc<SettingsStore>,
    pub networks: Arc<NetworkMonitor>,
    pub limits: Arc<Limits>,
    pub usenet: Arc<UsenetServerStore>,
    pub trackers: Arc<TorrentTrackerStore>,
    pub telegram: Arc<TelegramService>,
    inbox: Arc<LinkInbox>,
    state: Mutex<ManagerState>,
    emit_notify: Arc<Notify>,
    self_weak: OnceLock<Weak<DownloadManager>>,
}

impl DownloadManager {
    pub fn new(app_data_dir: PathBuf, events: Arc<dyn ManagerEvents>) -> Arc<Self> {
        let _ = std::fs::create_dir_all(&app_data_dir);
        let settings = Arc::new(SettingsStore::new(&app_data_dir));
        settings.seal_proxy_passwords();
        let initial_settings = settings.load();

        let limits_weak: Arc<Mutex<Weak<DownloadManager>>> = Arc::new(Mutex::new(Weak::new()));
        let limits_weak_cb = limits_weak.clone();
        let limits = Arc::new(Limits::load(
            &app_data_dir,
            Arc::new(move || {
                if let Some(mgr) = limits_weak_cb.lock().unwrap().upgrade() {
                    mgr.on_data_limit_reached();
                }
            }),
        ));
        limits.configure(&initial_settings);

        let usenet = Arc::new(UsenetServerStore::load(&app_data_dir));
        let trackers = Arc::new(TorrentTrackerStore::load(&app_data_dir));
        let telegram = TelegramService::load(&app_data_dir);
        let events_tg = events.clone();
        telegram.on_auth_change(Arc::new(move |st| {
            events_tg.emit_telegram_auth(st);
        }));

        let net_weak: Arc<Mutex<Weak<DownloadManager>>> = Arc::new(Mutex::new(Weak::new()));
        let net_weak_cb = net_weak.clone();
        let networks = NetworkMonitor::start(Arc::new(move |ifaces| {
            if let Some(mgr) = net_weak_cb.lock().unwrap().upgrade() {
                mgr.on_interfaces_changed(ifaces);
            }
        }));
        let current_ifaces = networks.list();
        settings.carry_over(&current_ifaces);

        let manager = Arc::new(Self {
            app_data_dir,
            events,
            settings,
            networks,
            limits,
            usenet,
            trackers,
            telegram,
            inbox: Arc::new(LinkInbox::default()),
            state: Mutex::new(ManagerState {
                transfers: HashMap::new(),
                order: Vec::new(),
                browser_by_url: HashMap::new(),
                nzb_bytes_by_id: HashMap::new(),
            }),
            emit_notify: Arc::new(Notify::new()),
            self_weak: OnceLock::new(),
        });

        let _ = manager.self_weak.set(Arc::downgrade(&manager));
        *limits_weak.lock().unwrap() = Arc::downgrade(&manager);
        *net_weak.lock().unwrap() = Arc::downgrade(&manager);

        manager.restore_saved_downloads();
        manager.spawn_background_loops();
        manager
    }

    fn host_arc(&self) -> Arc<dyn DownloadHost> {
        self.self_weak
            .get()
            .and_then(|w| w.upgrade())
            .expect("manager must outlive transfers")
    }

    fn active_file_path(&self) -> PathBuf {
        self.app_data_dir.join("active-downloads.json.gz")
    }

    fn save_active_list(&self) {
        let entries: Vec<SavedDownloadEntry> = {
            let g = self.state.lock().unwrap();
            g.order
                .iter()
                .filter_map(|id| g.transfers.get(id).map(|t| (id, t)))
                .filter(|(_, t)| {
                    !matches!(
                        t.status(),
                        DownloadStatus::Completed | DownloadStatus::Cancelled
                    )
                })
                .map(|(id, t)| SavedDownloadEntry {
                    header: t.header(),
                    nzb_bytes: g.nzb_bytes_by_id.get(id).cloned(),
                })
                .collect()
        };
        let path = self.active_file_path();
        crate::runtime::spawn_blocking(move || {
            let _ = write_compressed_json(&path, &entries);
        });
    }

    fn restore_saved_downloads(&self) {
        let entries: Vec<SavedDownloadEntry> =
            read_compressed_json(&self.active_file_path())
                .ok()
                .flatten()
                .unwrap_or_default();

        let host = self.host_arc();
        for entry in entries {
            match entry.header {
                DownloadStateHeader::Http(mut hdr) => {
                    if matches!(hdr.status, DownloadStatus::Downloading | DownloadStatus::Queued) {
                        hdr.status = DownloadStatus::Paused;
                    }
                    let meta: Option<SavedHttpMeta> = read_compressed_json(
                        &crate::download::paths::meta_path_for(Path::new(&hdr.destination_path)),
                    )
                    .ok()
                    .flatten();
                    let blocks = meta
                        .as_ref()
                        .and_then(|m| {
                            m.blocks
                                .restore_http(hdr.total_bytes, hdr.block_size_bytes, hdr.total_blocks)
                        })
                        .unwrap_or_else(|| plan_blocks(hdr.total_bytes, hdr.block_size_bytes));
                    let t = HttpTransfer::new(
                        host.clone(),
                        hdr.clone(),
                        blocks,
                        meta.as_ref().and_then(|m| m.browser.clone()),
                        meta.as_ref().and_then(|m| m.requested_streams_per_network),
                        meta.as_ref().and_then(|m| m.etag.clone()),
                        meta.as_ref().and_then(|m| m.last_modified.clone()),
                    );
                    let mut g = self.state.lock().unwrap();
                    g.order.push(hdr.id.clone());
                    g.transfers.insert(hdr.id, ActiveTransfer::Http(t));
                }
                DownloadStateHeader::Torrent(mut hdr) => {
                    if matches!(hdr.status, DownloadStatus::Downloading | DownloadStatus::Queued) {
                        hdr.status = DownloadStatus::Paused;
                    }
                    let meta: Option<SavedTorrentMeta> = read_compressed_json(
                        &crate::download::paths::meta_path_for(Path::new(&hdr.destination_path)),
                    )
                    .ok()
                    .flatten();
                    if let Some(m) = meta {
                        let pieces = m
                            .blocks
                            .restore_pieces(hdr.total_bytes, hdr.piece_length, hdr.total_pieces);
                        let tr = self.trackers.custom_for(&m.info_hash);
                        let t = TorrentTransfer::new(
                            host.clone(),
                            hdr.clone(),
                            m.files,
                            m.info_hash,
                            m.folder,
                            pieces,
                            tr,
                        );
                        let mut g = self.state.lock().unwrap();
                        g.order.push(hdr.id.clone());
                        g.transfers.insert(hdr.id, ActiveTransfer::Torrent(t));
                    }
                }
                DownloadStateHeader::Nzb(mut hdr) => {
                    if matches!(hdr.status, DownloadStatus::Downloading | DownloadStatus::Queued) {
                        hdr.status = DownloadStatus::Paused;
                    }
                    if let Some(bytes) = entry.nzb_bytes
                        && let Ok(parsed) = parse_nzb(&bytes)
                    {
                        let meta: Option<SavedNzbMeta> = read_compressed_json(
                            &crate::download::paths::meta_path_for(Path::new(&hdr.destination_path)),
                        )
                        .ok()
                        .flatten();
                        let planned = crate::download::nzb::nzb_file::plan_segments(&parsed);
                        let restored = meta.as_ref().and_then(|m| {
                            m.blocks.restore_segments(
                                planned,
                                hdr.total_bytes,
                                hdr.total_blocks,
                                &m.missing,
                            )
                        });
                        if let Ok(t) = NzbTransfer::new(host.clone(), hdr.clone(), &parsed, restored)
                        {
                            let mut g = self.state.lock().unwrap();
                            g.nzb_bytes_by_id.insert(hdr.id.clone(), bytes);
                            g.order.push(hdr.id.clone());
                            g.transfers.insert(hdr.id, ActiveTransfer::Nzb(t));
                        }
                    }
                }
                DownloadStateHeader::Telegram(mut hdr) => {
                    if matches!(hdr.status, DownloadStatus::Downloading | DownloadStatus::Queued) {
                        hdr.status = DownloadStatus::Paused;
                    }
                    let meta: Option<SavedTelegramMeta> = read_compressed_json(
                        &crate::download::paths::meta_path_for(Path::new(&hdr.destination_path)),
                    )
                    .ok()
                    .flatten();
                    if let Some(m) = meta {
                        let blocks = m
                            .blocks
                            .restore_http(hdr.total_bytes, hdr.block_size_bytes, hdr.total_blocks);
                        let t = TelegramTransfer::new(
                            host.clone(),
                            self.telegram.clone(),
                            hdr.clone(),
                            m.message_id,
                            blocks,
                        );
                        let mut g = self.state.lock().unwrap();
                        g.order.push(hdr.id.clone());
                        g.transfers.insert(hdr.id, ActiveTransfer::Telegram(t));
                    }
                }
            }
        }
    }

    fn spawn_background_loops(self: &Arc<Self>) {
        // Throttled UI update dispatcher (~100ms coalesce window)
        let me = self.clone();
        crate::runtime::spawn(async move {
            loop {
                me.emit_notify.notified().await;
                tokio::time::sleep(std::time::Duration::from_millis(85)).await;
                let updates = me.list_downloads();
                let progress = me.aggregate_progress();
                me.events.emit_downloads(updates);
                me.events.update_taskbar_progress(progress);
            }
        });

        // Download schedule window monitor (ticks every 15s)
        let me_sched = self.clone();
        crate::runtime::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(15));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                me_sched.enforce_schedule_and_queue();
            }
        });
    }

    fn aggregate_progress(&self) -> Option<f64> {
        let g = self.state.lock().unwrap();
        let mut total = 0u64;
        let mut done = 0u64;
        let mut any_active = false;
        for t in g.transfers.values() {
            if matches!(t.status(), DownloadStatus::Downloading | DownloadStatus::Queued) {
                any_active = true;
                match t.header() {
                    DownloadStateHeader::Http(h) => {
                        total += h.total_bytes;
                        done += h.bytes_downloaded;
                    }
                    DownloadStateHeader::Torrent(h) => {
                        let wanted = h.total_bytes.saturating_sub(h.skipped_bytes);
                        total += wanted;
                        done += h.bytes_downloaded;
                    }
                    DownloadStateHeader::Telegram(h) => {
                        total += h.total_bytes;
                        done += h.bytes_downloaded;
                    }
                    DownloadStateHeader::Nzb(h) => {
                        let wanted = h.total_bytes.saturating_sub(h.missing_bytes);
                        total += wanted;
                        done += h.bytes_downloaded;
                    }
                }
            }
        }
        if !any_active || total == 0 {
            None
        } else {
            Some((done as f64 / total as f64).clamp(0.0, 1.0))
        }
    }

    pub fn active_download_count(&self) -> usize {
        self.state
            .lock()
            .unwrap()
            .transfers
            .values()
            .filter(|t| matches!(t.status(), DownloadStatus::Downloading | DownloadStatus::Queued))
            .count()
    }

    pub fn browser_extension_used(&self) -> bool {
        self.settings.load().browser_extension_used == Some(true)
    }

    pub fn mark_browser_extension_used(&self) -> VResult<()> {
        self.settings.save_patch(AppSettings {
            browser_extension_used: Some(true),
            ..Default::default()
        })?;
        Ok(())
    }

    pub fn get_initial_state(&self) -> InitialState {
        let s = self.settings.load();
        let home = get_home_dir().to_string_lossy().into_owned();
        let downloads = get_default_downloads_dir().to_string_lossy().into_owned();
        InitialState {
            v1_error_reporting: s.v1_error_reporting,
            reporting_availability: "off".into(),
            download_schedule: s.download_schedule.clone(),
            home_dir: home,
            downloads_dir: downloads.clone(),
            theme_source: default_theme_source(&s),
            network_preferences: crate::settings::network_preferences_for_window(
                &s.network_preferences.unwrap_or_default(),
            ),
            downloads_at_once: s.downloads_at_once.unwrap_or(DOWNLOADS_AT_ONCE_DEFAULT),
            speed_limit: s.speed_limit,
            slow_mode: s.slow_mode.unwrap_or(false),
            slow_mode_speed: s.slow_mode_speed.unwrap_or(DEFAULT_SLOW_MODE_SPEED),
            speed_unit: s.speed_unit.unwrap_or(SpeedUnit::Bytes),
            language: s.language.unwrap_or_else(|| "en".into()),
            destination_dir: s.destination_dir.or(Some(downloads)),
            default_destination_dir: s.default_destination_dir,
            no_keychain: (!can_seal_passwords()).then_some(true),
            open_at_login: s.open_at_login,
            start_minimized: s.start_minimized,
        }
    }

    pub fn list_downloads(&self) -> Vec<DownloadUpdate> {
        let g = self.state.lock().unwrap();
        g.order
            .iter()
            .filter_map(|id| g.transfers.get(id).map(|t| t.snapshot()))
            .collect()
    }

    pub fn list_history(&self) -> Vec<FinishedDownload> {
        store_list_history(&self.app_data_dir)
    }

    pub fn remove_history(&self, ids: Option<Vec<String>>) -> VResult<()> {
        remove_from_history(&self.app_data_dir, ids.as_deref())?;
        self.events.emit_history_changed();
        Ok(())
    }

    pub fn clear_history(&self) -> VResult<()> {
        self.remove_history(None)
    }

    fn enabled_proxies(&self) -> HashMap<String, ProxyConfig> {
        let s = self.settings.load();
        let mut out = HashMap::new();
        if let Some(prefs) = s.network_preferences {
            for (id, pref) in prefs {
                if let Some(px) = pref.proxy
                    && px.enabled
                {
                    out.insert(id, px);
                }
            }
        }
        out
    }

    pub async fn probe_for_bridge(
        &self,
        url: &str,
        browser: Option<&BrowserContext>,
    ) -> VResult<ProbeResult> {
        let ifaces = self.networks.list();
        let proxies = self.enabled_proxies();
        probe_url(url, &ifaces, &proxies, browser).await
    }

    pub fn failed_resume_hint(&self, probe: &ProbeResult) -> Option<LinkResumeHint> {
        let (final_url, req_url, total) = match probe {
            ProbeResult::Http {
                final_url,
                requested_url,
                total_bytes,
                ..
            } => (final_url.as_str(), requested_url.as_str(), *total_bytes),
            _ => return None,
        };
        let g = self.state.lock().unwrap();
        g.order
            .iter()
            .filter_map(|id| g.transfers.get(id))
            .find_map(|tr| {
                if let DownloadStateHeader::Http(h) = tr.header()
                    && matches!(h.status, DownloadStatus::Error | DownloadStatus::Paused)
                    && (h.url == final_url
                        || h.url == req_url
                        || h.requested_url.as_deref() == Some(req_url)
                        || (total.is_some()
                            && Some(h.total_bytes) == total
                            && total != Some(0)
                            && h.file_name == match probe {
                                ProbeResult::Http { suggested_file_name, .. } => suggested_file_name,
                                _ => "",
                            }))
                {
                    Some(LinkResumeHint {
                        id: h.id,
                        file_name: h.file_name,
                    })
                } else {
                    None
                }
            })
    }

    pub async fn probe_url_with_context(&self, url: &str) -> VResult<ProbeResult> {
        let trimmed = url.trim();
        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("magnet:") {
            return probe_magnet(trimmed, 15_000).await;
        }
        let local_path = if lower.starts_with("file://") {
            url::Url::parse(trimmed)
                .ok()
                .and_then(|u| u.to_file_path().ok())
        } else {
            let p = Path::new(trimmed);
            (p.is_absolute() && p.is_file()).then(|| p.to_path_buf())
        };
        if let Some(p) = local_path {
            if p.extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("nzb"))
            {
                return self.probe_nzb_file(&p);
            }
            if p.extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("torrent"))
            {
                return self.probe_torrent_file(&p);
            }
        }
        let browser = {
            let g = self.state.lock().unwrap();
            g.browser_by_url.get(trimmed).cloned()
        };
        let ifaces = self.networks.list();
        let proxies = self.enabled_proxies();
        probe_url(trimmed, &ifaces, &proxies, browser.as_ref()).await
    }

    pub fn probe_torrent_file(&self, file_path: &Path) -> VResult<ProbeResult> {
        let bytes = read_torrent_file(file_path)?;
        let url = format!("file://{}", file_path.to_string_lossy());
        describe_torrent_bytes(&bytes, &url, &url)
    }

    pub fn probe_nzb_file(&self, file_path: &Path) -> VResult<ProbeResult> {
        let bytes = read_nzb_file(file_path)?;
        let name = file_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("Usenet download");
        let url = format!("file://{}", file_path.to_string_lossy());
        describe_nzb(&bytes, &url, name)
    }

    pub async fn check_magnet(&self, link: &str) -> VResult<MagnetCheckStatus> {
        check_magnet(link).await
    }

    pub fn torrent_trackers(&self, id: &str) -> VResult<TorrentTrackersResult> {
        let info_hash = {
            let g = self.state.lock().unwrap();
            let Some(ActiveTransfer::Torrent(t)) = g.transfers.get(id) else {
                return Err(VelocityError::Message("Torrent download not found".into()));
            };
            t.info_hash()
        };
        Ok(self.trackers.get(&info_hash, false))
    }

    pub fn add_torrent_trackers(
        &self,
        id: &str,
        added: Vec<String>,
    ) -> VResult<TorrentTrackersResult> {
        let info_hash = {
            let g = self.state.lock().unwrap();
            let Some(ActiveTransfer::Torrent(t)) = g.transfers.get(id) else {
                return Err(VelocityError::Message("Torrent download not found".into()));
            };
            t.info_hash()
        };
        let mut combined = self.trackers.custom_for(&info_hash);
        for tr in added {
            let clean = tr.trim().to_string();
            if !clean.is_empty() && !combined.contains(&clean) {
                combined.push(clean);
            }
        }
        self.trackers.set(&info_hash, combined)?;
        Ok(self.trackers.get(&info_hash, false))
    }

    pub fn list_torrent_files(&self, id: &str) -> VResult<Vec<TorrentFileEntry>> {
        let g = self.state.lock().unwrap();
        let Some(ActiveTransfer::Torrent(t)) = g.transfers.get(id) else {
            return Err(VelocityError::Message("Torrent download not found".into()));
        };
        Ok(t.list_files())
    }

    pub async fn set_torrent_files(&self, id: &str, selected: Option<Vec<usize>>) -> VResult<()> {
        let t = {
            let g = self.state.lock().unwrap();
            let Some(ActiveTransfer::Torrent(t)) = g.transfers.get(id) else {
                return Err(VelocityError::Message("Torrent download not found".into()));
            };
            t.clone()
        };
        t.set_selected_files(selected).await
    }

    pub async fn start_download(
        &self,
        req: StartDownloadRequest,
        link_id: Option<String>,
    ) -> VResult<String> {
        let dest_dir = PathBuf::from(req.destination_dir());
        let all_ifaces = self.networks.list();
        let requested_ids: HashSet<String> = req.interface_ids().iter().cloned().collect();
        let scheduled = self.is_schedule_active();
        let id = Uuid::new_v4().to_string();
        let now = now_ms();
        let host = self.host_arc();

        let transfer = match req {
            StartDownloadRequest::Http {
                url,
                suggested_file_name,
                total_bytes,
                supports_ranges,
                etag,
                last_modified,
                requested_url,
                streams_per_network,
                browser,
                ..
            } => {
                let final_dest = reserve_destination_path(&dest_dir, &suggested_file_name)?;
                let final_name = final_dest
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(&suggested_file_name)
                    .to_string();
                let mut chosen_nets: Vec<DownloadNetwork> = all_ifaces
                    .iter()
                    .map(|iface| {
                        make_http_network(
                            iface,
                            requested_ids.is_empty() || requested_ids.contains(&iface.id),
                        )
                    })
                    .collect();
                if chosen_nets.is_empty() {
                    return Err(VelocityError::Message("Select at least one network".into()));
                }
                if !chosen_nets.iter().any(|n| n.enabled()) {
                    chosen_nets[0].set_enabled(true);
                }

                let net_count = chosen_nets.iter().filter(|n| n.enabled()).count();
                let plan = plan_download(&PlanRequest {
                    total_bytes,
                    splittable: supports_ranges && total_bytes > 0,
                    network_count: net_count,
                    max_block_bytes: None,
                });
                let blocks = plan_blocks(total_bytes, plan.block_size_bytes);

                let browser_ctx = browser.or_else(|| {
                    let g = self.state.lock().unwrap();
                    g.browser_by_url
                        .get(&url)
                        .or_else(|| requested_url.as_ref().and_then(|u| g.browser_by_url.get(u)))
                        .cloned()
                });
                let from_browser = browser_ctx.as_ref().and_then(|b| b.name.clone());

                let header = HttpDownloadHeader {
                    id: id.clone(),
                    url,
                    requested_url,
                    file_name: final_name,
                    destination_path: final_dest.to_string_lossy().into_owned(),
                    total_bytes,
                    bytes_downloaded: 0,
                    speed_bytes_per_sec: 0.0,
                    time_left_seconds: None,
                    status: DownloadStatus::Queued,
                    error: None,
                    resumable: Some(supports_ranges),
                    started_at: now,
                    scheduled: scheduled.then_some(true),
                    queued_at: Some(now),
                    paused_at: None,
                    total_paused_ms: None,
                    completed_at: None,
                    speed_history: None,
                    peak_speed_bytes_per_sec: None,
                    seq: Some(1),
                    networks: chosen_nets,
                    streams: Vec::new(),
                    peak_streams: 0,
                    total_blocks: blocks.len(),
                    block_size_bytes: plan.block_size_bytes,
                    disk_limited: None,
                    from_browser,
                };
                ActiveTransfer::Http(HttpTransfer::new(
                    host,
                    header,
                    blocks,
                    browser_ctx,
                    streams_per_network,
                    etag,
                    last_modified,
                ))
            }
            StartDownloadRequest::Torrent {
                url,
                suggested_file_name,
                total_bytes,
                info_hash,
                selected_files,
                ..
            } => {
                let parsed_bytes = crate::download::torrent::metadata::probed_torrent_bytes(&info_hash);
                let meta = parsed_bytes.as_deref().and_then(|b| parse_torrent_bytes(b).ok());
                let (files, folder, piece_length, actual_total) = match &meta {
                    Some(m) => (m.files.clone(), !m.single_file, m.piece_length, m.total_bytes),
                    None => (Vec::new(), true, 0, total_bytes),
                };
                if let Some(ref sel) = selected_files
                    && !files.is_empty()
                {
                    let _ = chosen_files(Some(sel), files.len())?;
                }
                let final_dest = claim_destination_path(&dest_dir, &suggested_file_name, folder)?;
                let final_name = final_dest
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(&suggested_file_name)
                    .to_string();

                let mut chosen_nets: Vec<DownloadNetwork> = all_ifaces
                    .iter()
                    .map(|iface| {
                        make_torrent_network(
                            iface,
                            requested_ids.is_empty() || requested_ids.contains(&iface.id),
                        )
                    })
                    .collect();
                if chosen_nets.is_empty() {
                    chosen_nets.push(make_torrent_network(
                        &NetworkInterfaceInfo {
                            id: "torrent".into(),
                            device: "default".into(),
                            display_name: "Default Network".into(),
                            addresses: Vec::new(),
                            kind: crate::types::NetworkInterfaceKind::Other,
                            mac: None,
                        },
                        true,
                    ));
                } else if !chosen_nets.iter().any(|n| n.enabled()) {
                    chosen_nets[0].set_enabled(true);
                }

                let total_pieces = if piece_length > 0 && actual_total > 0 {
                    actual_total.div_ceil(piece_length) as usize
                } else {
                    1
                };
                let chosen_count = selected_files
                    .as_ref()
                    .map_or(files.len(), |s| s.len());
                let header = TorrentDownloadHeader {
                    id: id.clone(),
                    url,
                    file_name: final_name,
                    destination_path: final_dest.to_string_lossy().into_owned(),
                    total_bytes: actual_total,
                    bytes_downloaded: 0,
                    speed_bytes_per_sec: 0.0,
                    time_left_seconds: None,
                    status: DownloadStatus::Queued,
                    error: None,
                    resumable: Some(true),
                    started_at: now,
                    scheduled: scheduled.then_some(true),
                    queued_at: Some(now),
                    paused_at: None,
                    total_paused_ms: None,
                    completed_at: None,
                    speed_history: None,
                    peak_speed_bytes_per_sec: None,
                    seq: Some(1),
                    networks: chosen_nets,
                    peers: Vec::new(),
                    peak_peers: 0,
                    total_pieces,
                    piece_length,
                    files: TorrentFilesChoice {
                        chosen: chosen_count,
                        total: files.len(),
                        selected: selected_files,
                    },
                    folder,
                    skipped_bytes: 0,
                    bytes_uploaded: 0,
                    upload_speed_bytes_per_sec: 0.0,
                };
                let custom_trackers = self.trackers.custom_for(&info_hash);
                ActiveTransfer::Torrent(TorrentTransfer::new(
                    host,
                    header,
                    files,
                    info_hash,
                    folder,
                    None,
                    custom_trackers,
                ))
            }
            StartDownloadRequest::Nzb {
                url,
                suggested_file_name,
                nzb_hash,
                ..
            } => {
                let raw_nzb = probed_nzb_file(&nzb_hash)
                    .ok_or_else(|| VelocityError::Message("NZB data expired; probe the file again".into()))?;
                let parsed = parse_nzb(&raw_nzb)?;
                let server = self.usenet.resolve_for_download()?;
                let final_dest = claim_destination_path(&dest_dir, &suggested_file_name, true)?;
                let final_name = final_dest
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(&suggested_file_name)
                    .to_string();

                let mut chosen_nets: Vec<DownloadNetwork> = all_ifaces
                    .iter()
                    .map(|iface| {
                        make_http_network(
                            iface,
                            requested_ids.is_empty() || requested_ids.contains(&iface.id),
                        )
                    })
                    .collect();
                if chosen_nets.is_empty() {
                    return Err(VelocityError::Message("Select at least one network".into()));
                }
                if !chosen_nets.iter().any(|n| n.enabled()) {
                    chosen_nets[0].set_enabled(true);
                }

                let segments = crate::download::nzb::nzb_file::plan_segments(&parsed);
                let nzb_files: Vec<NzbFileState> = parsed
                    .files
                    .iter()
                    .map(|f| NzbFileState {
                        name: f.name.clone(),
                        bytes: f.segments.iter().map(|s| s.bytes).sum(),
                        size: None,
                        segments: f.segments.len(),
                        missing: 0,
                    })
                    .collect();
                let total_bytes: u64 = nzb_files.iter().map(|f| f.bytes).sum();

                let header = NzbDownloadHeader {
                    id: id.clone(),
                    url,
                    file_name: final_name,
                    destination_path: final_dest.to_string_lossy().into_owned(),
                    total_bytes,
                    bytes_downloaded: 0,
                    speed_bytes_per_sec: 0.0,
                    time_left_seconds: None,
                    status: DownloadStatus::Queued,
                    error: None,
                    resumable: Some(true),
                    started_at: now,
                    scheduled: scheduled.then_some(true),
                    queued_at: Some(now),
                    paused_at: None,
                    total_paused_ms: None,
                    completed_at: None,
                    speed_history: None,
                    peak_speed_bytes_per_sec: None,
                    seq: Some(1),
                    networks: chosen_nets,
                    streams: Vec::new(),
                    peak_streams: 0,
                    total_blocks: segments.len(),
                    nzb_files,
                    missing_bytes: 0,
                    from_backup: None,
                    backup_error: None,
                    server: server.main.host,
                    post_process: None,
                };
                let t = NzbTransfer::new(host, header, &parsed, Some(segments))?;
                self.state.lock().unwrap().nzb_bytes_by_id.insert(id.clone(), raw_nzb);
                ActiveTransfer::Nzb(t)
            }
            StartDownloadRequest::Telegram {
                url,
                suggested_file_name,
                total_bytes,
                message_id,
                ..
            } => {
                let final_dest = reserve_destination_path(&dest_dir, &suggested_file_name)?;
                let final_name = final_dest
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(&suggested_file_name)
                    .to_string();
                let (block_size_bytes, blocks) = TelegramTransfer::plan_tg_blocks(total_bytes);
                let first_iface = all_ifaces.first();
                let header = TelegramDownloadHeader {
                    id: id.clone(),
                    url,
                    file_name: final_name,
                    destination_path: final_dest.to_string_lossy().into_owned(),
                    total_bytes,
                    bytes_downloaded: 0,
                    speed_bytes_per_sec: 0.0,
                    time_left_seconds: None,
                    status: DownloadStatus::Queued,
                    error: None,
                    resumable: Some(true),
                    started_at: now,
                    scheduled: scheduled.then_some(true),
                    queued_at: Some(now),
                    paused_at: None,
                    total_paused_ms: None,
                    completed_at: None,
                    speed_history: None,
                    peak_speed_bytes_per_sec: None,
                    seq: Some(1),
                    networks: vec![make_telegram_network(first_iface)],
                    readers: Vec::new(),
                    peak_readers: 0,
                    total_blocks: blocks.len(),
                    block_size_bytes,
                };
                ActiveTransfer::Telegram(TelegramTransfer::new(
                    host,
                    self.telegram.clone(),
                    header,
                    message_id,
                    Some(blocks),
                ))
            }
        };

        let dl_id = id.clone();
        {
            let mut g = self.state.lock().unwrap();
            g.order.insert(0, id.clone());
            g.transfers.insert(id, transfer);
        }
        if let Some(lid) = link_id {
            self.inbox.release(&lid);
        }

        self.enforce_schedule_and_queue();
        self.save_active_list();
        self.emit_notify.notify_one();
        Ok(dl_id)
    }

    pub fn pause_download(&self, id: &str) {
        let t = self.state.lock().unwrap().transfers.get(id).cloned();
        if let Some(tr) = t {
            tr.pause();
            self.save_active_list();
            self.enforce_schedule_and_queue();
        }
    }

    pub fn resume_download(&self, id: &str) -> Option<DownloadUpdate> {
        let tr = self.state.lock().unwrap().transfers.get(id).cloned()?;
        tr.resume_fields();
        self.start_transfer(&tr);
        self.save_active_list();
        Some(tr.snapshot())
    }

    pub async fn relink_download(
        &self,
        id: &str,
        new_link: &str,
        force: bool,
    ) -> VResult<()> {
        let tr = {
            let g = self.state.lock().unwrap();
            g.transfers.get(id).cloned()
        };
        let Some(ActiveTransfer::Http(http)) = tr else {
            return Err(VelocityError::Message("Only link downloads can be relinked".into()));
        };
        let trimmed = new_link.trim();
        let hdr = match http.header() {
            DownloadStateHeader::Http(h) => h,
            _ => unreachable!(),
        };
        let ifaces = self.networks.list();
        let proxies = self.enabled_proxies();
        let browser = self.state.lock().unwrap().browser_by_url.get(trimmed).cloned();
        let sample = probe_range_sample(trimmed, &ifaces, &proxies, browser.as_ref(), 0, 0).await?;
        if !force {
            let old_sample = RangeSample {
                final_url: hdr.url.clone(),
                total_bytes: Some(hdr.total_bytes),
                etag: None,
                last_modified: None,
            };
            if !samples_match(&old_sample, &sample) {
                return Err(VelocityError::Message(
                    "That link points to a different file or size than the paused download".into(),
                ));
            }
        }
        http.update_link(sample.final_url, sample.etag, sample.last_modified, browser, force);
        http.resume_and_start();
        self.save_active_list();
        self.emit_notify.notify_one();
        Ok(())
    }

    pub async fn resume_from_link(&self, link_id: &str, download_id: &str) -> VResult<()> {
        let offer = self
            .inbox
            .get(link_id)
            .ok_or_else(|| VelocityError::Message("That opened link is no longer pending".into()))?;
        if let Some(ref b) = offer.browser
            && let Some(clean) = validate_browser_context(b)
        {
            self.state
                .lock()
                .unwrap()
                .browser_by_url
                .insert(offer.url.clone(), clean);
        }
        self.relink_download(download_id, &offer.url, false).await?;
        self.inbox.release(link_id);
        Ok(())
    }

    pub fn start_next(&self, id: &str) {
        let queued: Vec<ActiveTransfer> = {
            let g = self.state.lock().unwrap();
            g.order
                .iter()
                .filter_map(|x| g.transfers.get(x))
                .filter(|t| t.status() == DownloadStatus::Queued)
                .cloned()
                .collect()
        };
        let min_q = queued
            .iter()
            .filter_map(ActiveTransfer::queued_at)
            .min()
            .unwrap_or_else(now_ms);
        let tr = self.state.lock().unwrap().transfers.get(id).cloned();
        if let Some(t) = tr
            && t.status() == DownloadStatus::Queued
        {
            t.set_queued_at(Some(min_q.saturating_sub(1)));
            self.enforce_schedule_and_queue();
            self.save_active_list();
            self.emit_notify.notify_one();
        }
    }

    pub fn move_in_queue(&self, id: &str, delta: i32) {
        if delta != -1 && delta != 1 {
            return;
        }
        let mut queued: Vec<ActiveTransfer> = {
            let g = self.state.lock().unwrap();
            g.order
                .iter()
                .filter_map(|x| g.transfers.get(x))
                .filter(|t| t.status() == DownloadStatus::Queued)
                .cloned()
                .collect()
        };
        queued.sort_by(|a, b| a.queued_at().cmp(&b.queued_at()).then_with(|| a.id().cmp(&b.id())));
        let Some(pos) = queued.iter().position(|t| t.id() == id) else {
            return;
        };
        let target_pos = if delta < 0 {
            let Some(p) = pos.checked_sub(1) else {
                return;
            };
            p
        } else if pos + 1 < queued.len() {
            pos + 1
        } else {
            return;
        };
        // Ensure distinct monotonic timestamps if two items shared the exact same millisecond
        let mut times: Vec<i64> = queued
            .iter()
            .enumerate()
            .map(|(i, t)| t.queued_at().unwrap_or(now_ms() + i as i64))
            .collect();
        for i in 1..times.len() {
            if times[i] <= times[i - 1] {
                times[i] = times[i - 1] + 1;
            }
        }
        queued[pos].set_queued_at(Some(times[target_pos]));
        queued[target_pos].set_queued_at(Some(times[pos]));
        for (i, item) in queued.iter().enumerate() {
            if i != pos && i != target_pos {
                item.set_queued_at(Some(times[i]));
            }
        }
        self.save_active_list();
        self.emit_notify.notify_one();
    }

    pub fn remove_download(&self, id: &str, trash_file: bool) -> VResult<()> {
        if trash_file {
            let res = self.trash_download(id);
            self.events.emit_history_changed();
            return res;
        }
        let is_active = self.state.lock().unwrap().transfers.contains_key(id);
        if is_active {
            self.cancel_download(id);
        } else {
            self.remove_history(Some(vec![id.to_string()]))?;
        }
        Ok(())
    }

    pub fn download_destination(&self, id: &str) -> Option<PathBuf> {
        {
            let g = self.state.lock().unwrap();
            if let Some(tr) = g.transfers.get(id) {
                let dest = match tr.header() {
                    DownloadStateHeader::Http(h) => h.destination_path,
                    DownloadStateHeader::Torrent(h) => h.destination_path,
                    DownloadStateHeader::Telegram(h) => h.destination_path,
                    DownloadStateHeader::Nzb(h) => h.destination_path,
                };
                return Some(PathBuf::from(dest));
            }
        }
        crate::download::storage::find_in_history(&self.app_data_dir, id).map(|hist| {
            let dest = match hist.header {
                DownloadStateHeader::Http(h) => h.destination_path,
                DownloadStateHeader::Torrent(h) => h.destination_path,
                DownloadStateHeader::Telegram(h) => h.destination_path,
                DownloadStateHeader::Nzb(h) => h.destination_path,
            };
            PathBuf::from(dest)
        })
    }

    pub fn set_download_network(&self, id: &str, network_id: &str, enabled: bool) {
        let tr = self.state.lock().unwrap().transfers.get(id).cloned();
        if let Some(t) = tr {
            let nets = match t.header() {
                DownloadStateHeader::Http(h) => h.networks,
                DownloadStateHeader::Torrent(h) => h.networks,
                DownloadStateHeader::Telegram(h) => h.networks,
                DownloadStateHeader::Nzb(h) => h.networks,
            };
            let mut ids: Vec<String> = nets
                .iter()
                .filter(|n| {
                    if n.id() == network_id {
                        enabled
                    } else {
                        n.enabled()
                    }
                })
                .map(|n| n.id().to_string())
                .collect();
            if enabled && !ids.iter().any(|x| x == network_id) {
                ids.push(network_id.to_string());
            }
            self.set_download_networks(id, &ids);
        }
    }

    pub fn pending_links(&self) -> Vec<PendingLink> {
        self.inbox.list()
    }

    pub fn cancel_download(&self, id: &str) {
        let tr = {
            let mut g = self.state.lock().unwrap();
            g.order.retain(|x| x != id);
            g.nzb_bytes_by_id.remove(id);
            g.transfers.remove(id)
        };
        if let Some(t) = tr {
            t.cancel();
            self.save_active_list();
            self.enforce_schedule_and_queue();
            self.emit_notify.notify_one();
        }
    }

    pub fn clear_completed(&self) {
        let mut g = self.state.lock().unwrap();
        let finished_ids: HashSet<String> = g
            .transfers
            .iter()
            .filter(|(_, t)| {
                matches!(
                    t.status(),
                    DownloadStatus::Completed | DownloadStatus::Cancelled
                )
            })
            .map(|(k, _)| k.clone())
            .collect();
        g.order.retain(|id| !finished_ids.contains(id));
        for id in finished_ids {
            g.transfers.remove(&id);
            g.nzb_bytes_by_id.remove(&id);
        }
        drop(g);
        self.save_active_list();
        self.emit_notify.notify_one();
    }

    pub fn trash_download(&self, id: &str) -> VResult<()> {
        let active = {
            let mut g = self.state.lock().unwrap();
            let t = g.transfers.remove(id);
            if t.is_some() {
                g.order.retain(|x| x != id);
                g.nzb_bytes_by_id.remove(id);
            }
            t
        };

        if let Some(t) = active {
            let dest = match t.header() {
                DownloadStateHeader::Http(h) => PathBuf::from(h.destination_path),
                DownloadStateHeader::Torrent(h) => PathBuf::from(h.destination_path),
                DownloadStateHeader::Telegram(h) => PathBuf::from(h.destination_path),
                DownloadStateHeader::Nzb(h) => PathBuf::from(h.destination_path),
            };
            t.cancel();
            if dest.exists() {
                let _ = trash::delete(&dest);
            }
            let stg = staging_path_for(&dest);
            if stg.exists() {
                let _ = trash::delete(&stg);
            }
            remove_staged_artifacts(&dest);
        } else if let Some(hist) = crate::download::storage::find_in_history(&self.app_data_dir, id) {
            let dest = match hist.header {
                DownloadStateHeader::Http(h) => PathBuf::from(h.destination_path),
                DownloadStateHeader::Torrent(h) => PathBuf::from(h.destination_path),
                DownloadStateHeader::Telegram(h) => PathBuf::from(h.destination_path),
                DownloadStateHeader::Nzb(h) => PathBuf::from(h.destination_path),
            };
            if dest.exists() {
                trash::delete(&dest).map_err(|e| VelocityError::Message(e.to_string()))?;
            }
            let _ = remove_from_history(&self.app_data_dir, Some(&[id.to_string()]));
        }
        self.save_active_list();
        self.emit_notify.notify_one();
        Ok(())
    }

    pub fn retry_download_network(&self, id: &str, network_id: &str) {
        let tr = self.state.lock().unwrap().transfers.get(id).cloned();
        if let Some(t) = tr {
            let mut nets = match t.header() {
                DownloadStateHeader::Http(h) => h.networks,
                DownloadStateHeader::Torrent(h) => h.networks,
                DownloadStateHeader::Telegram(h) => h.networks,
                DownloadStateHeader::Nzb(h) => h.networks,
            };
            for n in &mut nets {
                if n.id() == network_id {
                    n.set_enabled(true);
                    n.set_status(NetworkStatus::On, None);
                }
            }
            t.set_networks(nets);
            t.wake_networks(&[network_id.to_string()]);
            self.emit_notify.notify_one();
        }
    }

    pub fn set_download_networks(&self, id: &str, interface_ids: &[String]) {
        let tr = self.state.lock().unwrap().transfers.get(id).cloned();
        if let Some(t) = tr {
            let wanted: HashSet<&str> = interface_ids.iter().map(String::as_str).collect();
            let mut nets = match t.header() {
                DownloadStateHeader::Http(h) => h.networks,
                DownloadStateHeader::Torrent(h) => h.networks,
                DownloadStateHeader::Telegram(h) => h.networks,
                DownloadStateHeader::Nzb(h) => h.networks,
            };
            let current_ifaces = self.networks.list();
            for iface in &current_ifaces {
                if !nets.iter().any(|n| n.id() == iface.id) {
                    let net = match t {
                        ActiveTransfer::Torrent(_) => make_torrent_network(iface, wanted.contains(iface.id.as_str())),
                        ActiveTransfer::Telegram(_) => make_telegram_network(Some(iface)),
                        _ => make_http_network(iface, wanted.contains(iface.id.as_str())),
                    };
                    nets.push(net);
                }
            }
            for n in &mut nets {
                let enable = wanted.contains(n.id());
                n.set_enabled(enable);
                if enable && n.status() == NetworkStatus::Off {
                    n.set_status(NetworkStatus::On, None);
                } else if !enable && n.status() == NetworkStatus::On {
                    n.set_status(NetworkStatus::Off, None);
                }
            }
            t.set_networks(nets);
            t.wake_networks(interface_ids);
            self.save_active_list();
            self.emit_notify.notify_one();
        }
    }

    fn start_transfer(&self, tr: &ActiveTransfer) {
        match tr {
            ActiveTransfer::Http(t) => t.start(),
            ActiveTransfer::Torrent(t) => t.start(),
            ActiveTransfer::Telegram(t) => t.start(),
            ActiveTransfer::Nzb(t) => {
                if let Ok(resolved) = self.usenet.resolve_for_download() {
                    t.start(resolved);
                } else if let Err(err) = self.usenet.resolve_for_download() {
                    let id = tr.id();
                    self.events.emit_failed(id, err.to_string());
                }
            }
        }
    }

    fn is_schedule_active(&self) -> bool {
        self.settings
            .load()
            .download_schedule
            .is_some_and(|s| s.enabled)
    }

    fn schedule_window_open_now(schedule: &Option<DownloadSchedule>) -> bool {
        let Some(sched) = schedule else {
            return true;
        };
        if !sched.enabled {
            return true;
        }
        let now = Local::now();
        if let Some(end_date) = &sched.end_date
            && let Ok(end) = NaiveDate::parse_from_str(end_date, "%Y-%m-%d")
            && now.date_naive() > end
        {
            return false;
        }
        let weekday = now.weekday().num_days_from_sunday() as u8;
        if !sched.days.contains(&weekday) {
            return false;
        }
        let minute = (now.hour() * 60 + now.minute()) as u16;
        if sched.start_minute < sched.end_minute {
            minute >= sched.start_minute && minute < sched.end_minute
        } else {
            minute >= sched.start_minute || minute < sched.end_minute
        }
    }

    fn enforce_schedule_and_queue(&self) {
        let s = self.settings.load();
        let max_concurrent = s
            .downloads_at_once
            .unwrap_or(DOWNLOADS_AT_ONCE_DEFAULT)
            .clamp(1, 4);
        let sched_open = Self::schedule_window_open_now(&s.download_schedule);

        let (to_start, to_pause) = {
            let g = self.state.lock().unwrap();
            let mut active = 0usize;
            let mut pause_list = Vec::new();
            let mut queued_list = Vec::new();

            for id in g.order.iter().rev() {
                if let Some(tr) = g.transfers.get(id) {
                    let is_sched = match tr.header() {
                        DownloadStateHeader::Http(h) => h.scheduled == Some(true),
                        DownloadStateHeader::Torrent(h) => h.scheduled == Some(true),
                        DownloadStateHeader::Telegram(h) => h.scheduled == Some(true),
                        DownloadStateHeader::Nzb(h) => h.scheduled == Some(true),
                    };
                    match tr.status() {
                        DownloadStatus::Downloading => {
                            if !sched_open && is_sched {
                                pause_list.push(tr.clone());
                            } else {
                                active += 1;
                            }
                        }
                        DownloadStatus::Queued if (sched_open || !is_sched) => {
                            queued_list.push(tr.clone());
                        }
                        DownloadStatus::Queued => {}
                        _ => {}
                    }
                }
            }

            queued_list.sort_by(|a, b| a.queued_at().cmp(&b.queued_at()).then_with(|| a.id().cmp(&b.id())));
            let mut start_list = Vec::new();
            for tr in queued_list {
                if active >= max_concurrent {
                    break;
                }
                start_list.push(tr);
                active += 1;
            }
            (start_list, pause_list)
        };

        for tr in to_pause {
            tr.pause();
        }
        for tr in to_start {
            self.start_transfer(&tr);
        }
    }

    fn on_interfaces_changed(&self, ifaces: Vec<NetworkInterfaceInfo>) {
        self.settings.carry_over(&ifaces);
        self.events.emit_networks(ifaces.clone());
        let online: HashSet<String> = ifaces.iter().map(|i| i.id.clone()).collect();

        let items: Vec<ActiveTransfer> = self
            .state
            .lock()
            .unwrap()
            .transfers
            .values()
            .cloned()
            .collect();
        for tr in items {
            let mut nets = match tr.header() {
                DownloadStateHeader::Http(h) => h.networks,
                DownloadStateHeader::Torrent(h) => h.networks,
                DownloadStateHeader::Telegram(h) => h.networks,
                DownloadStateHeader::Nzb(h) => h.networks,
            };
            let mut woke = Vec::new();
            for n in &mut nets {
                if online.contains(n.id()) {
                    if n.status() == NetworkStatus::Offline {
                        n.set_status(NetworkStatus::On, None);
                        woke.push(n.id().to_string());
                    }
                } else if n.status() == NetworkStatus::On {
                    n.set_status(NetworkStatus::Offline, None);
                }
            }
            tr.set_networks(nets);
            if !woke.is_empty() {
                tr.wake_networks(&woke);
            }
        }
        self.emit_notify.notify_one();
    }

    fn on_data_limit_reached(&self) {
        let items: Vec<ActiveTransfer> = self
            .state
            .lock()
            .unwrap()
            .transfers
            .values()
            .cloned()
            .collect();
        for tr in items {
            let mut nets = match tr.header() {
                DownloadStateHeader::Http(h) => h.networks,
                DownloadStateHeader::Torrent(h) => h.networks,
                DownloadStateHeader::Telegram(h) => h.networks,
                DownloadStateHeader::Nzb(h) => h.networks,
            };
            for n in &mut nets {
                if self.limits.limit_reached(n.id()) {
                    n.set_status(NetworkStatus::Limit, None);
                }
            }
            tr.set_networks(nets);
        }
        self.emit_notify.notify_one();
    }

    pub fn system_resumed(&self) {
        let items: Vec<ActiveTransfer> = self
            .state
            .lock()
            .unwrap()
            .transfers
            .values()
            .cloned()
            .collect();
        for tr in items {
            tr.system_resumed();
        }
    }

    pub fn suspend_all(&self) {
        let items: Vec<ActiveTransfer> = self
            .state
            .lock()
            .unwrap()
            .transfers
            .values()
            .cloned()
            .collect();
        for tr in items {
            if tr.status() == DownloadStatus::Downloading {
                tr.pause();
            }
        }
        let _ = self.limits.save();
        self.save_active_list();
        self.networks.stop();
    }

    // Settings updates
    pub fn patch_settings(&self, json_patch: serde_json::Value) -> VResult<()> {
        let updated = self.settings.update_raw_patch(&json_patch)?;
        self.limits.configure(&updated);
        self.enforce_schedule_and_queue();
        self.emit_notify.notify_one();
        Ok(())
    }

    pub fn reset_network_data_usage(&self, network_id: &str) -> VResult<()> {
        self.limits.reset_usage(network_id)?;
        let items: Vec<ActiveTransfer> = self
            .state
            .lock()
            .unwrap()
            .transfers
            .values()
            .cloned()
            .collect();
        for tr in items {
            let mut nets = match tr.header() {
                DownloadStateHeader::Http(h) => h.networks,
                DownloadStateHeader::Torrent(h) => h.networks,
                DownloadStateHeader::Telegram(h) => h.networks,
                DownloadStateHeader::Nzb(h) => h.networks,
            };
            for n in &mut nets {
                if n.id() == network_id && n.status() == NetworkStatus::Limit {
                    n.set_status(NetworkStatus::On, None);
                }
            }
            tr.set_networks(nets);
            tr.wake_networks(&[network_id.to_string()]);
        }
        Ok(())
    }

    pub fn offer_prepared_link(&self, mut offer: Offer) {
        if let Some(ref b) = offer.browser
            && let Some(clean) = validate_browser_context(b)
        {
            self.state
                .lock()
                .unwrap()
                .browser_by_url
                .insert(offer.url.clone(), clean.clone());
            offer.browser = Some(clean);
        }
        if offer.resumes.is_none() {
            offer.resumes = self.find_resume_hint(&offer.url);
        }
        let id = self.inbox.push(offer);
        if let Some(saved) = self.inbox.get(&id) {
            self.events.emit_pending_link(saved.to_pending_link());
            self.events.reveal_window();
        }
    }

    fn find_resume_hint(&self, url: &str) -> Option<LinkResumeHint> {
        let g = self.state.lock().unwrap();
        g.order
            .iter()
            .filter_map(|id| g.transfers.get(id))
            .find_map(|tr| {
                if let DownloadStateHeader::Http(h) = tr.header()
                    && matches!(h.status, DownloadStatus::Error | DownloadStatus::Paused)
                    && (h.url == url || h.requested_url.as_deref() == Some(url))
                {
                    Some(LinkResumeHint {
                        id: h.id,
                        file_name: h.file_name,
                    })
                } else {
                    None
                }
            })
    }

    pub fn offer_external_link(
        &self,
        url: String,
        browser: Option<BrowserContext>,
        from: Option<String>,
        signed_in_to: Option<String>,
    ) {
        self.offer_prepared_link(Offer {
            id: Uuid::new_v4().to_string(),
            url,
            probe: None,
            from,
            signed_in_to,
            resumes: None,
            browser,
        });
    }

    pub fn take_pending_link(&self) -> Option<PendingLink> {
        let first = self.inbox.list().into_iter().next()?;
        self.inbox.release(&first.id);
        Some(first)
    }

    pub fn dismiss_pending_link(&self, id: &str) {
        self.inbox.release(id);
    }

    pub fn handle_deep_link(&self, raw: &str) {
        if let Some(link) = accepted_link(raw) {
            self.offer_external_link(link, None, None, None);
        } else if is_velocity_wake_uri(raw) {
            self.events.reveal_window();
        }
    }
}

impl DownloadStateHeader {
    pub fn id(&self) -> String {
        match self {
            Self::Http(h) => h.id.clone(),
            Self::Torrent(h) => h.id.clone(),
            Self::Telegram(h) => h.id.clone(),
            Self::Nzb(h) => h.id.clone(),
        }
    }
}

impl DownloadHost for DownloadManager {
    fn schedule_update(&self, _download_id: &str) {
        self.emit_notify.notify_one();
    }

    fn on_network_failed(&self, download_id: &str, network_id: &str, error: String) {
        let tr = self.state.lock().unwrap().transfers.get(download_id).cloned();
        if let Some(t) = tr {
            let mut nets = match t.header() {
                DownloadStateHeader::Http(h) => h.networks,
                DownloadStateHeader::Torrent(h) => h.networks,
                DownloadStateHeader::Telegram(h) => h.networks,
                DownloadStateHeader::Nzb(h) => h.networks,
            };
            let mut remaining = 0usize;
            for n in &mut nets {
                if n.id() == network_id {
                    n.set_status(NetworkStatus::Failed, Some(error.clone()));
                } else if n.enabled() && matches!(n.status(), NetworkStatus::On | NetworkStatus::Unreachable) {
                    remaining += 1;
                }
            }
            t.set_networks(nets);
            if remaining == 0 {
                t.pause();
                self.events.emit_failed(download_id.to_string(), error);
            }
            self.emit_notify.notify_one();
        }
    }

    fn on_completed(&self, download_id: &str, units_written: usize, downloaded_files: Option<Vec<String>>) {
        let finished = {
            let g = self.state.lock().unwrap();
            let Some(tr) = g.transfers.get(download_id) else {
                return;
            };
            FinishedDownload {
                header: tr.header(),
                units_written,
                missing: None,
                downloaded_files,
            }
        };
        let _ = add_to_history(&self.app_data_dir, finished.clone());
        self.events.emit_completed(finished);
        self.events.emit_history_changed();
        self.save_active_list();
        self.enforce_schedule_and_queue();
        self.emit_notify.notify_one();
    }

    fn on_failed(&self, download_id: &str, message: String, _terminal: bool) {
        self.events.emit_failed(download_id.to_string(), message);
        self.save_active_list();
        self.enforce_schedule_and_queue();
        self.emit_notify.notify_one();
    }

    fn before_publish(&self, _download_id: &str, _final_path: &Path) {}

    fn interface_info(&self, id: &str) -> Option<NetworkInterfaceInfo> {
        self.networks.get(id)
    }

    fn all_interfaces(&self) -> Vec<NetworkInterfaceInfo> {
        list_network_interfaces()
    }

    fn proxy_for(&self, network_id: &str) -> Option<ProxyConfig> {
        self.enabled_proxies().remove(network_id)
    }

    fn limits(&self) -> Arc<Limits> {
        self.limits.clone()
    }

    fn app_data_dir(&self) -> &Path {
        &self.app_data_dir
    }
}
