use crate::download::paths::{meta_path_for, staging_path_for};
use crate::download::plan::plan_pieces;
use crate::download::storage::{SavedBlocks, read_json_file, write_atomic_json, write_compressed_json};
use crate::download::torrent::files::{chosen_files, wanted_pieces};
use crate::download::torrent::metadata::{
    describe_torrent_bytes, magnet_fallback_probe, parse_magnet_link, parse_torrent_bytes,
    probed_magnet_uri, probed_torrent_bytes,
};
use crate::download::transfer::{
    DownloadHost, Meter, TransferController, clear_speeds, now_ms, update_time_left,
};
use crate::error::{VResult, VelocityError};
use crate::types::{
    DownloadNetwork, DownloadStateHeader, DownloadStatus, DownloadUpdate, MagnetCheckStatus,
    NetworkInterfaceInfo, NetworkStatus, PeerStatus, ProbeResult, SPEED_HISTORY_SECONDS,
    TorrentDownloadHeader, TorrentDownloadNetwork, TorrentFileEntry, TorrentFileInfo,
    TorrentFilesChoice, TorrentInfo, TorrentPeerState, TorrentPieceState, TorrentPieceStatus,
    TorrentTrackersResult,
};
use librqbit::api::TorrentIdOrHash;
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Api, ConnectionOptions, ManagedTorrent,
    PeerConnectionOptions, Session, SessionOptions, TorrentStatsState,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

pub const DEFAULT_TORRENT_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.openbittorrent.com:6969/announce",
    "https://tracker.tamersunion.org:443/announce",
];

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredTrackers {
    by_hash: HashMap<String, Vec<String>>,
}

pub struct TorrentTrackerStore {
    path: PathBuf,
    data: Mutex<StoredTrackers>,
}

impl TorrentTrackerStore {
    pub fn load(app_data_dir: &Path) -> Self {
        let path = app_data_dir.join("torrent-trackers.json");
        let data: StoredTrackers = read_json_file(&path).ok().flatten().unwrap_or_default();
        Self {
            path,
            data: Mutex::new(data),
        }
    }

    pub fn custom_for(&self, info_hash: &str) -> Vec<String> {
        self.data
            .lock()
            .unwrap()
            .by_hash
            .get(&info_hash.to_lowercase())
            .cloned()
            .unwrap_or_default()
    }

    pub fn get(&self, info_hash: &str, is_private: bool) -> TorrentTrackersResult {
        TorrentTrackersResult {
            default_trackers: if is_private {
                Vec::new()
            } else {
                DEFAULT_TORRENT_TRACKERS
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect()
            },
            custom_trackers: self.custom_for(info_hash),
            is_private,
        }
    }

    pub fn set(&self, info_hash: &str, trackers: Vec<String>) -> VResult<()> {
        let clean: Vec<String> = trackers
            .into_iter()
            .map(|t| t.trim().to_string())
            .filter(|t| {
                !t.is_empty()
                    && (t.starts_with("udp://")
                        || t.starts_with("http://")
                        || t.starts_with("https://")
                        || t.starts_with("ws://")
                        || t.starts_with("wss://"))
            })
            .collect();
        let mut g = self.data.lock().unwrap();
        let key = info_hash.to_lowercase();
        if clean.is_empty() {
            g.by_hash.remove(&key);
        } else {
            g.by_hash.insert(key, clean);
        }
        write_atomic_json(&self.path, &*g)
    }
}

pub async fn probe_magnet(uri: &str, timeout_ms: u64) -> VResult<ProbeResult> {
    let summary = parse_magnet_link(uri)?;
    let fallback = magnet_fallback_probe(&summary);

    let tmp_dir = std::env::temp_dir().join(format!("velocity-probe-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(&tmp_dir);

    let mut trackers: HashSet<url::Url> = HashSet::new();
    for t in DEFAULT_TORRENT_TRACKERS {
        if let Ok(u) = url::Url::parse(t) {
            trackers.insert(u);
        }
    }
    let opts = SessionOptions {
        disable_local_service_discovery: true,
        trackers,
        connect: Some(ConnectionOptions {
            peer_opts: Some(PeerConnectionOptions {
                connect_timeout: Some(std::time::Duration::from_secs(5)),
                read_write_timeout: Some(std::time::Duration::from_secs(10)),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    let Ok(session) = Session::new_with_opts(tmp_dir.clone(), opts).await else {
        let _ = std::fs::remove_dir_all(&tmp_dir);
        return Ok(fallback);
    };

    let add_opts = AddTorrentOptions {
        list_only: true,
        ..Default::default()
    };
    let res = tokio::time::timeout(
        std::time::Duration::from_millis(timeout_ms),
        session.add_torrent(AddTorrent::from_url(&summary.uri), Some(add_opts)),
    )
    .await;

    session.stop().await;
    let _ = std::fs::remove_dir_all(&tmp_dir);

    if let Ok(Ok(AddTorrentResponse::ListOnly(info))) = res {
        let bytes = info.torrent_bytes.to_vec();
        if let Ok(probed) = describe_torrent_bytes(&bytes, &summary.uri, &summary.uri) {
            return Ok(probed);
        }
    }

    Ok(fallback)
}

pub async fn check_magnet(uri: &str) -> VResult<MagnetCheckStatus> {
    let probe = probe_magnet(uri, 5_000).await?;
    let no_peers_yet = match probe {
        ProbeResult::Torrent { torrent, .. } => torrent.files.is_empty(),
        _ => true,
    };
    Ok(MagnetCheckStatus {
        link: uri.to_string(),
        no_peers_yet,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedTorrentMeta {
    pub info_hash: String,
    pub selected_files: Option<Vec<usize>>,
    pub files: Vec<TorrentFileInfo>,
    pub folder: bool,
    pub blocks: SavedBlocks,
}

struct Inner {
    header: TorrentDownloadHeader,
    pieces: Vec<TorrentPieceState>,
    files: Vec<TorrentFileInfo>,
    selected_indices: Option<Vec<usize>>,
    info_hash: String,
    folder: bool,
    session: Option<Arc<Session>>,
    handle: Option<Arc<ManagedTorrent>>,
    down_meter: Meter,
    up_meter: Meter,
    last_downloaded: u64,
    last_uploaded: u64,
    last_tick_ms: i64,
    peer_prev: HashMap<String, (u64, u64, i64)>,
    custom_trackers: Vec<String>,
    run_id: u64,
    seq: u64,
    publishing: bool,
    run_cancel: Option<watch::Sender<bool>>,
}

pub struct TorrentTransfer {
    host: Arc<dyn DownloadHost>,
    destination_path: PathBuf,
    meta_path: PathBuf,
    inner: Mutex<Inner>,
}

impl TorrentTransfer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        host: Arc<dyn DownloadHost>,
        header: TorrentDownloadHeader,
        files: Vec<TorrentFileInfo>,
        info_hash: String,
        folder: bool,
        restored_pieces: Option<Vec<TorrentPieceState>>,
        custom_trackers: Vec<String>,
    ) -> Arc<Self> {
        let dest = PathBuf::from(&header.destination_path);
        let meta = meta_path_for(&dest);
        let pieces = restored_pieces
            .unwrap_or_else(|| plan_pieces(header.total_bytes, header.piece_length));
        let selected_indices = header.files.selected.clone();
        let now = now_ms();

        let mut transfer = Self {
            host,
            destination_path: dest,
            meta_path: meta,
            inner: Mutex::new(Inner {
                header,
                pieces,
                files,
                selected_indices,
                info_hash,
                folder,
                session: None,
                handle: None,
                down_meter: Meter::default(),
                up_meter: Meter::default(),
                last_downloaded: 0,
                last_uploaded: 0,
                last_tick_ms: now,
                peer_prev: HashMap::new(),
                custom_trackers,
                run_id: 0,
                seq: 1,
                publishing: false,
                run_cancel: None,
            }),
        };
        transfer.apply_file_selection_locked();
        Arc::new(transfer)
    }

    fn apply_file_selection_locked(&mut self) {
        let g = self.inner.get_mut().unwrap();
        Self::recompute_selection(g);
    }

    fn recompute_selection(g: &mut Inner) {
        let piece_len = g.header.piece_length;
        let selected_set = chosen_files(g.selected_indices.as_deref(), g.files.len()).unwrap_or_default();
        let wanted = selected_set
            .as_ref()
            .map(|chosen| wanted_pieces(&g.files, piece_len, chosen));
        let skipped_bytes: u64 = if let Some(chosen) = &selected_set {
            g.files
                .iter()
                .enumerate()
                .filter(|(i, _)| !chosen.contains(i))
                .map(|(_, f)| f.length)
                .sum()
        } else {
            0
        };
        let chosen_count = selected_set
            .as_ref()
            .map_or(g.files.len(), |c| c.len());
        g.header.files = TorrentFilesChoice {
            chosen: chosen_count,
            total: g.files.len(),
            selected: g.selected_indices.clone(),
        };
        g.header.skipped_bytes = skipped_bytes;

        for p in &mut g.pieces {
            if let Some(w) = &wanted
                && !w.get(p.index).copied().unwrap_or(true)
            {
                p.status = TorrentPieceStatus::Skipped;
            } else if p.status == TorrentPieceStatus::Skipped {
                let len = p.range_end.map_or(0, |e| e - p.range_start + 1);
                if p.bytes_downloaded >= len && len > 0 {
                    p.status = TorrentPieceStatus::Completed;
                } else {
                    p.status = TorrentPieceStatus::Pending;
                }
            }
        }
    }

    pub fn info_hash(&self) -> String {
        self.inner.lock().unwrap().info_hash.clone()
    }

    pub fn list_files(&self) -> Vec<TorrentFileEntry> {
        let g = self.inner.lock().unwrap();
        let chosen = chosen_files(g.selected_indices.as_deref(), g.files.len())
            .ok()
            .flatten();
        g.files
            .iter()
            .enumerate()
            .map(|(i, f)| TorrentFileEntry {
                path: f.path.clone(),
                length: f.length,
                chosen: chosen.as_ref().is_none_or(|c| c.contains(&i)),
            })
            .collect()
    }

    pub async fn set_selected_files(
        &self,
        selected: Option<Vec<usize>>,
    ) -> VResult<()> {
        let handle_and_session = {
            let mut g = self.inner.lock().unwrap();
            let _ = chosen_files(selected.as_deref(), g.files.len())?;
            g.selected_indices = selected.clone();
            Self::recompute_selection(&mut g);
            g.seq += 1;
            let set: HashSet<usize> = chosen_files(g.selected_indices.as_deref(), g.files.len())?
                .unwrap_or_else(|| (0..g.files.len()).collect());
            (g.session.clone(), g.handle.clone(), set, g.header.id.clone())
        };

        if let (Some(sess), Some(handle), set, id) = handle_and_session {
            sess.update_only_files(&handle, &set)
                .await
                .map_err(|e| VelocityError::Message(format!("Failed to update files: {e}")))?;
            self.host.schedule_update(&id);
        }
        self.save_checkpoint();
        Ok(())
    }

    pub fn save_checkpoint(&self) {
        let (path, meta) = {
            let g = self.inner.lock().unwrap();
            (
                self.meta_path.clone(),
                SavedTorrentMeta {
                    info_hash: g.info_hash.clone(),
                    selected_files: g.selected_indices.clone(),
                    files: g.files.clone(),
                    folder: g.folder,
                    blocks: SavedBlocks::from_torrent(&g.pieces),
                },
            )
        };
        let _ = write_compressed_json(&path, &meta);
    }

    pub fn start(self: &Arc<Self>) {
        let (run_id, mut cancel_rx, url, info_hash, dest, folder, only_files, trackers, id, existing_handle, existing_sess) = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.run_id += 1;
            let run_id = g.run_id;
            let (tx, rx) = watch::channel(false);
            g.run_cancel = Some(tx);
            g.header.status = DownloadStatus::Downloading;
            g.header.error = None;
            g.last_tick_ms = now_ms();
            g.publishing = false;
            g.seq += 1;

            let only_files = g.selected_indices.clone();
            let mut tr = g.custom_trackers.clone();
            for dt in DEFAULT_TORRENT_TRACKERS {
                if !tr.iter().any(|x| x == dt) {
                    tr.push((*dt).to_string());
                }
            }
            (
                run_id,
                rx,
                g.header.url.clone(),
                g.info_hash.clone(),
                self.destination_path.clone(),
                g.folder,
                only_files,
                tr,
                g.header.id.clone(),
                g.handle.clone(),
                g.session.clone(),
            )
        };

        let me = self.clone();
        crate::runtime::spawn(async move {
            if let (Some(sess), Some(handle)) = (existing_sess, existing_handle) {
                if let Err(e) = sess.unpause(&handle).await {
                    me.fail_terminal(&format!("Could not resume torrent: {e}"));
                    return;
                }
            } else {
                let output_folder = if folder {
                    dest.clone()
                } else {
                    dest.parent()
                        .map(Path::to_path_buf)
                        .unwrap_or_else(|| dest.clone())
                };
                let _ = std::fs::create_dir_all(&output_folder);

                let mut parsed_trackers: HashSet<url::Url> = HashSet::new();
                for t in &trackers {
                    if let Ok(u) = url::Url::parse(t) {
                        parsed_trackers.insert(u);
                    }
                }
                let opts = SessionOptions {
                    trackers: parsed_trackers,
                    ..Default::default()
                };

                let session = match Session::new_with_opts(output_folder.clone(), opts).await {
                    Ok(s) => s,
                    Err(e) => {
                        me.fail_terminal(&format!("Could not start torrent engine: {e}"));
                        return;
                    }
                };

                let add_source = if let Some(bytes) = probed_torrent_bytes(&info_hash) {
                    AddTorrent::from_bytes(bytes)
                } else if let Some(mag) = probed_magnet_uri(&info_hash) {
                    AddTorrent::from_url(mag)
                } else {
                    AddTorrent::from_url(url)
                };

                let add_opts = AddTorrentOptions {
                    paused: false,
                    only_files,
                    overwrite: true,
                    output_folder: Some(output_folder.to_string_lossy().into_owned()),
                    trackers: Some(trackers),
                    ..Default::default()
                };

                let resp = match session.add_torrent(add_source, Some(add_opts)).await {
                    Ok(r) => r,
                    Err(e) => {
                        session.stop().await;
                        me.fail_terminal(&format!("Could not start torrent: {e}"));
                        return;
                    }
                };
                let Some(handle) = resp.into_handle() else {
                    session.stop().await;
                    me.fail_terminal("Torrent engine returned no torrent handle");
                    return;
                };

                // Hydrate metadata if this came from a magnet link without pre-parsed files
                {
                    let mut g = me.inner.lock().unwrap();
                    g.session = Some(session.clone());
                    g.handle = Some(handle.clone());
                }
            }

            let mut ticker = tokio::time::interval(std::time::Duration::from_millis(500));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut tick_count = 0u64;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = cancel_rx.changed() => {
                        if *cancel_rx.borrow() { break; }
                    }
                }
                if *cancel_rx.borrow() {
                    break;
                }
                tick_count += 1;
                if me.poll_stats(run_id, tick_count).await {
                    break;
                }
            }
        });
        self.host.schedule_update(&id);
    }

    async fn poll_stats(self: &Arc<Self>, run_id: u64, tick_count: u64) -> bool {
        let (handle, session_opt) = {
            let g = self.inner.lock().unwrap();
            if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                return true;
            }
            (g.handle.clone(), g.session.clone())
        };
        let Some(handle) = handle else {
            return false;
        };

        let stats = handle.stats();
        if let TorrentStatsState::Error = stats.state {
            let msg = stats
                .error
                .unwrap_or_else(|| "Torrent download failed".to_string());
            self.fail_terminal(&msg);
            return true;
        }

        // Update file list/piece geometry once magnet resolves metadata
        if let Some(meta) = &*handle.metadata.load() {
            let parsed_bytes = meta.torrent_bytes.to_vec();
            let parsed_info = parse_torrent_bytes(&parsed_bytes).ok();
            let mut g = self.inner.lock().unwrap();
            if g.files.is_empty()
                && let Some(parsed) = parsed_info
            {
                g.files = parsed.files;
                g.folder = !parsed.single_file;
                g.header.total_bytes = parsed.total_bytes;
                g.header.piece_length = parsed.piece_length;
                g.header.file_name = parsed.name;
                g.header.total_pieces = if parsed.piece_length > 0 && parsed.total_bytes > 0 {
                    parsed.total_bytes.div_ceil(parsed.piece_length) as usize
                } else {
                    1
                };
                g.pieces = plan_pieces(g.header.total_bytes, g.header.piece_length);
                Self::recompute_selection(&mut g);
            }
        }

        #[derive(Deserialize)]
        struct PeerCountersDto {
            fetched_bytes: u64,
            uploaded_bytes: u64,
        }
        #[derive(Deserialize)]
        struct PeerStatsDto {
            counters: PeerCountersDto,
            state: String,
            client_name: Option<String>,
        }
        #[derive(Deserialize)]
        struct PeerSnapDto {
            peers: HashMap<String, PeerStatsDto>,
        }

        let peer_snap: Option<PeerSnapDto> = session_opt.and_then(|sess| {
            let filter = serde_json::from_value(serde_json::json!({ "state": "all" })).ok()?;
            let api = Api::new(sess, None);
            let snap = api
                .api_peer_stats(TorrentIdOrHash::Id(handle.id()), filter)
                .ok()?;
            let val = serde_json::to_value(snap).ok()?;
            serde_json::from_value(val).ok()
        });

        let (id, finished, units) = {
            let mut g = self.inner.lock().unwrap();
            if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                return true;
            }
            let now = now_ms();
            let elapsed = ((now - g.last_tick_ms).max(50) as f64) / 1000.0;
            g.last_tick_ms = now;

            let dl_total = stats.progress_bytes;
            let ul_total = stats.uploaded_bytes;
            let d_delta = dl_total.saturating_sub(g.last_downloaded);
            let u_delta = ul_total.saturating_sub(g.last_uploaded);
            g.last_downloaded = dl_total;
            g.last_uploaded = ul_total;
            g.down_meter.add(d_delta);
            g.up_meter.add(u_delta);

            let mut down_spd = g.down_meter.read(now);
            let mut up_spd = g.up_meter.read(now);
            if let Some(live) = &stats.live {
                if down_spd == 0.0 && live.download_speed.mbps > 0.0 {
                    down_spd = live.download_speed.mbps * 125_000.0;
                }
                if up_spd == 0.0 && live.upload_speed.mbps > 0.0 {
                    up_spd = live.upload_speed.mbps * 125_000.0;
                }
            }

            if d_delta > 0 {
                self.host.limits().take(
                    g.header
                        .networks
                        .first()
                        .map(|n| n.id())
                        .unwrap_or("torrent"),
                    d_delta,
                );
            }

            g.header.bytes_downloaded = dl_total;
            g.header.bytes_uploaded = ul_total;
            g.header.speed_bytes_per_sec = down_spd;
            g.header.upload_speed_bytes_per_sec = up_spd;

            // Mirror speed/bytes onto primary enabled network
            let active_id = g
                .header
                .networks
                .iter()
                .find(|n| n.enabled())
                .map(|n| n.id().to_string())
                .unwrap_or_else(|| "torrent".to_string());
            for net in &mut g.header.networks {
                if net.id() == active_id {
                    if let DownloadNetwork::Torrent(tn) = net {
                        tn.bytes_downloaded = dl_total;
                        tn.speed_bytes_per_sec = down_spd;
                        tn.bytes_uploaded = ul_total;
                        tn.upload_speed_bytes_per_sec = up_spd;
                    }
                } else if let DownloadNetwork::Torrent(tn) = net {
                    tn.speed_bytes_per_sec = 0.0;
                    tn.upload_speed_bytes_per_sec = 0.0;
                }
            }

            // Update peer telemetry
            if let Some(ps) = peer_snap {
                let mut next_prev = HashMap::with_capacity(ps.peers.len());
                let mut peers_vec = Vec::with_capacity(ps.peers.len());
                for (idx, (addr, p)) in ps.peers.into_iter().enumerate() {
                    if p.state != "live" && p.counters.fetched_bytes == 0 {
                        continue;
                    }
                    let dl_bytes = p.counters.fetched_bytes;
                    let ul_bytes = p.counters.uploaded_bytes;
                    let (dl_spd, ul_spd) = match g.peer_prev.get(&addr) {
                        Some(&(prev_dl, prev_ul, prev_ms)) if now > prev_ms => {
                            let dt = ((now - prev_ms) as f64) / 1000.0;
                            (
                                (dl_bytes.saturating_sub(prev_dl) as f64) / dt,
                                (ul_bytes.saturating_sub(prev_ul) as f64) / dt,
                            )
                        }
                        _ => (0.0, 0.0),
                    };
                    next_prev.insert(addr.clone(), (dl_bytes, ul_bytes, now));
                    peers_vec.push(TorrentPeerState {
                        id: (idx + 1) as u32,
                        interface_id: active_id.clone(),
                        status: if p.state == "live" && dl_bytes > 0 {
                            PeerStatus::Receiving
                        } else {
                            PeerStatus::Connected
                        },
                        client: p.client_name.or(Some(addr)),
                        bytes_downloaded: dl_bytes,
                        speed_bytes_per_sec: dl_spd,
                        bytes_uploaded: ul_bytes,
                        upload_speed_bytes_per_sec: ul_spd,
                    });
                }
                g.peer_prev = next_prev;
                g.header.peak_peers = g.header.peak_peers.max(peers_vec.len());
                g.header.peers = peers_vec;
            }

            // Map file progress into piece progress cleanly
            let piece_len = g.header.piece_length;
            if piece_len > 0 && !stats.file_progress.is_empty() && !g.files.is_empty() {
                let mut offset = 0u64;
                for f_idx in 0..g.files.len() {
                    let f_len = g.files[f_idx].length;
                    let f_done = stats.file_progress.get(f_idx).copied().unwrap_or(0);
                    let f_end = offset + f_len;
                    let p_start = (offset / piece_len) as usize;
                    let p_end = if f_len > 0 {
                        ((f_end - 1) / piece_len) as usize
                    } else {
                        p_start
                    };
                    let mut filled = f_done;
                    for pi in p_start..=p_end {
                        if let Some(piece) = g.pieces.get_mut(pi)
                            && piece.status != TorrentPieceStatus::Skipped
                        {
                            let len = piece.range_end.map_or(0, |e| e - piece.range_start + 1);
                            let take = filled.min(len);
                            filled = filled.saturating_sub(take);
                            piece.bytes_downloaded = take;
                            if take > 0 {
                                piece.interface_id = Some(active_id.clone());
                                piece.bytes_by_interface.insert(active_id.clone(), take);
                            }
                            piece.status = if take >= len && len > 0 {
                                TorrentPieceStatus::Completed
                            } else if take > 0 {
                                TorrentPieceStatus::Downloading
                            } else {
                                TorrentPieceStatus::Pending
                            };
                        }
                    }
                    offset = f_end;
                }
            }

            if tick_count.is_multiple_of(2) {
                let peak = g.header.peak_speed_bytes_per_sec.unwrap_or(0.0);
                g.header.peak_speed_bytes_per_sec = Some(peak.max(down_spd));
                let net_speeds: Vec<(String, f64)> = g
                    .header
                    .networks
                    .iter()
                    .map(|n| (n.id().to_string(), n.speed_bytes_per_sec()))
                    .collect();
                let hist = g.header.speed_history.get_or_insert_with(HashMap::new);
                for (nid, spd) in net_speeds {
                    let arr = hist.entry(nid).or_default();
                    arr.push(spd);
                    if arr.len() > SPEED_HISTORY_SECONDS {
                        let ex = arr.len() - SPEED_HISTORY_SECONDS;
                        arr.drain(0..ex);
                    }
                }
            }

            let mut hdr = DownloadStateHeader::Torrent(g.header.clone());
            update_time_left(&mut hdr, elapsed);
            if let DownloadStateHeader::Torrent(h) = hdr {
                g.header = h;
            }
            g.seq += 1;

            let is_finished = stats.finished && !g.publishing && g.header.total_bytes > 0;
            if is_finished {
                g.publishing = true;
            }
            (g.header.id.clone(), is_finished, g.pieces.len())
        };

        if tick_count.is_multiple_of(4) {
            self.save_checkpoint();
        }
        self.host.schedule_update(&id);

        if finished {
            let (sess_opt, downloaded_files) = {
                let mut g = self.inner.lock().unwrap();
                if let Some(c) = g.run_cancel.take() {
                    let _ = c.send(true);
                }
                g.header.status = DownloadStatus::Completed;
                g.header.completed_at = Some(now_ms());
                let mut hdr = DownloadStateHeader::Torrent(g.header.clone());
                clear_speeds(&mut hdr);
                if let DownloadStateHeader::Torrent(h) = hdr {
                    g.header = h;
                }
                let chosen = chosen_files(g.selected_indices.as_deref(), g.files.len())
                    .ok()
                    .flatten();
                let df: Vec<String> = g
                    .files
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| chosen.as_ref().is_none_or(|c| c.contains(i)))
                    .map(|(_, f)| f.path.clone())
                    .collect();
                (g.session.take(), (!df.is_empty()).then_some(df))
            };
            if let Some(sess) = sess_opt {
                sess.stop().await;
            }
            let _ = std::fs::remove_file(&self.meta_path);
            let _ = std::fs::remove_file(staging_path_for(&self.destination_path));
            self.host.on_completed(&id, units, downloaded_files);
            return true;
        }
        false
    }

    fn fail_terminal(&self, msg: &str) {
        let (id, sess) = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.header.status = DownloadStatus::Error;
            g.header.error = Some(msg.to_string());
            let mut hdr = DownloadStateHeader::Torrent(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Torrent(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            (g.header.id.clone(), g.session.take())
        };
        if let Some(s) = sess {
            crate::runtime::spawn(async move {
                s.stop().await;
            });
        }
        self.save_checkpoint();
        self.host.on_failed(&id, msg.to_string(), true);
    }
}

impl TransferController for TorrentTransfer {
    fn snapshot(&self) -> DownloadUpdate {
        let g = self.inner.lock().unwrap();
        DownloadUpdate::Torrent {
            seq: g.seq,
            state: DownloadStateHeader::Torrent(g.header.clone()),
            pieces: g.pieces.clone(),
        }
    }

    fn header(&self) -> DownloadStateHeader {
        DownloadStateHeader::Torrent(self.inner.lock().unwrap().header.clone())
    }

    fn pause(&self) {
        let (id, sess, handle) = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.header.status = DownloadStatus::Paused;
            g.header.paused_at = Some(now_ms());
            let mut hdr = DownloadStateHeader::Torrent(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Torrent(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            (g.header.id.clone(), g.session.clone(), g.handle.clone())
        };
        if let (Some(sess), Some(h)) = (sess, handle) {
            crate::runtime::spawn(async move {
                let _ = sess.pause(&h).await;
            });
        }
        self.save_checkpoint();
        self.host.schedule_update(&id);
    }

    fn cancel(&self) {
        let (id, sess, handle) = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.header.status = DownloadStatus::Cancelled;
            let mut hdr = DownloadStateHeader::Torrent(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Torrent(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            (g.header.id.clone(), g.session.take(), g.handle.take())
        };
        let meta = self.meta_path.clone();
        let staging = staging_path_for(&self.destination_path);
        crate::runtime::spawn(async move {
            if let Some(s) = sess {
                if let Some(h) = handle {
                    let _ = s.delete(TorrentIdOrHash::Id(h.id()), true).await;
                }
                s.stop().await;
            }
            let _ = std::fs::remove_file(meta);
            let _ = std::fs::remove_file(staging);
        });
        self.host.schedule_update(&id);
    }

    fn resume(&self) {
        let now = now_ms();
        let mut g = self.inner.lock().unwrap();
        if let Some(paused) = g.header.paused_at.take() {
            let acc = g.header.total_paused_ms.unwrap_or(0);
            g.header.total_paused_ms = Some(acc + (now - paused).max(0));
        }
    }

    fn set_queued_at(&self, queued_at: Option<i64>) {
        let mut g = self.inner.lock().unwrap();
        g.header.queued_at = queued_at;
        g.seq += 1;
    }

    fn set_networks(&self, networks: Vec<DownloadNetwork>) {
        let mut g = self.inner.lock().unwrap();
        g.header.networks = networks;
        g.seq += 1;
    }

    fn system_resumed(&self) {}

    fn wake_networks(&self, _ids: &[String]) {}
}

pub fn make_torrent_network(iface: &NetworkInterfaceInfo, enabled: bool) -> DownloadNetwork {
    DownloadNetwork::Torrent(TorrentDownloadNetwork {
        id: iface.id.clone(),
        label: iface.display_name.clone(),
        kind: iface.kind,
        enabled,
        status: NetworkStatus::On,
        error: None,
        bytes_downloaded: 0,
        speed_bytes_per_sec: 0.0,
        retries: 0,
        bytes_uploaded: 0,
        upload_speed_bytes_per_sec: 0.0,
    })
}

pub fn describe_torrent_info_only(info: &TorrentInfo, url: &str) -> ProbeResult {
    let total_bytes = info.files.iter().map(|f| f.length).sum();
    ProbeResult::Torrent {
        requested_url: url.to_string(),
        final_url: url.to_string(),
        supports_ranges: true,
        total_bytes: Some(total_bytes),
        suggested_file_name: info
            .files
            .first()
            .and_then(|f| f.path.split(['/', '\\']).next())
            .unwrap_or("Torrent download")
            .to_string(),
        content_type: Some("application/x-bittorrent".into()),
        etag: None,
        last_modified: None,
        torrent: info.clone(),
    }
}
