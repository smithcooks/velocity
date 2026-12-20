use crate::download::block_progress::{advance_block, retract_block};
use crate::download::browser_context::request_headers;
use crate::download::concurrency::{
    Action, ConcurrencyController, DiskReading, DiskSnapshot, DiskWatch, NetworkSnapshot, Snapshot,
};
use crate::download::paths::{meta_path_for, staging_path_for};
use crate::download::plan::{MAX_STREAMS_PER_NETWORK, starting_streams};
use crate::download::probe::parse_retry_after_ms;
use crate::download::scheduler::{
    AttemptKind, AttemptView, Requester, SchedulerPolicy, SchedulerState, Segment, part_end,
    pick_work,
};
use crate::download::storage::{DownloadFile, SavedBlocks, write_compressed_json};
use crate::download::transfer::{
    DownloadHost, Meters, TransferController, clear_speeds, now_ms, recompute_http_aggregates,
    retry_delay_ms, update_time_left,
};
use crate::error::{VResult, VelocityError, link_refused};
use crate::network::routes::{StreamConnection, compatible_interfaces, resolve_target, target_host};
use crate::types::{
    BrowserContext, DownloadNetwork, DownloadStateHeader, DownloadStatus, DownloadUpdate,
    HttpBlockState, HttpBlockStatus, HttpDownloadHeader, HttpDownloadNetwork, HttpStreamState,
    HttpStreamStatus, NetworkInterfaceInfo, NetworkStatus, SPEED_HISTORY_SECONDS,
};
use http::StatusCode;
use http_body_util::BodyExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, watch};
use url::Url;

const COALESCE_BYTES: usize = 64 * 1024;
const MAX_HELD_BYTES: usize = 8 * 1024 * 1024;
const STREAM_STALL_MS: u64 = 20_000;
const CONNECT_TIMEOUT_MS: u64 = 10_000;
const HEDGE_AFTER_MS: i64 = 12_000;
const MAX_HEDGES_PER_BLOCK: usize = 2;
const STARTUP_MS: f64 = 600.0;
const MAX_STRIKES: u32 = 8;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedHttpMeta {
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub browser: Option<BrowserContext>,
    pub requested_streams_per_network: Option<usize>,
    pub blocks: SavedBlocks,
}

#[derive(Debug, Clone)]
struct ActiveAttempt {
    attempt_id: u64,
    kind: AttemptKind,
    block_index: usize,
    stream_id: u32,
    network_id: String,
    started_at: i64,
    write_waiting: bool,
    start_offset: Option<u64>,
    end: Option<u64>,
    network_received: u64,
    aborting: bool,
    cancel_tx: watch::Sender<bool>,
}

struct StreamSlot {
    cancel_tx: watch::Sender<bool>,
    retiring: bool,
    answered: bool,
    refused: bool,
    served: bool,
    failures: u32,
    nudge: Arc<Notify>,
}

struct Inner {
    header: HttpDownloadHeader,
    blocks: Vec<HttpBlockState>,
    meters: Meters,
    last_tick_ms: i64,
    browser: Option<BrowserContext>,
    requested_streams_per_network: Option<usize>,
    etag: Option<String>,
    last_modified: Option<String>,
    attempts: HashMap<usize, Vec<ActiveAttempt>>,
    segments: HashMap<usize, Vec<Segment>>,
    avoid: HashMap<usize, String>,
    hedges_used: HashMap<usize, usize>,
    retry_after_until: HashMap<String, i64>,
    concurrency: ConcurrencyController,
    disk_watch: DiskWatch,
    held_bytes: usize,
    writing_tasks: usize,
    stream_slots: HashMap<u32, StreamSlot>,
    next_stream_id: u32,
    next_attempt_id: u64,
    run_id: u64,
    strikes: u32,
    seq: u64,
    publishing: bool,
    disk_space_notifier: Arc<Notify>,
    run_cancel: Option<watch::Sender<bool>>,
}

pub struct HttpTransfer {
    host: Arc<dyn DownloadHost>,
    file: DownloadFile,
    destination_path: PathBuf,
    meta_path: PathBuf,
    inner: Mutex<Inner>,
}

impl HttpTransfer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        host: Arc<dyn DownloadHost>,
        header: HttpDownloadHeader,
        blocks: Vec<HttpBlockState>,
        browser: Option<BrowserContext>,
        requested_streams_per_network: Option<usize>,
        etag: Option<String>,
        last_modified: Option<String>,
    ) -> Arc<Self> {
        let dest = PathBuf::from(&header.destination_path);
        let staging = staging_path_for(&dest);
        let meta = meta_path_for(&dest);
        let splittable = header.resumable == Some(true) && header.total_bytes > 0;
        let max_per_net = requested_streams_per_network
            .unwrap_or(MAX_STREAMS_PER_NETWORK)
            .clamp(1, MAX_STREAMS_PER_NETWORK);
        let now = now_ms();

        Arc::new(Self {
            host,
            file: DownloadFile::new(staging),
            destination_path: dest,
            meta_path: meta,
            inner: Mutex::new(Inner {
                header,
                blocks,
                meters: Meters::default(),
                last_tick_ms: now,
                browser,
                requested_streams_per_network,
                etag,
                last_modified,
                attempts: HashMap::new(),
                segments: HashMap::new(),
                avoid: HashMap::new(),
                hedges_used: HashMap::new(),
                retry_after_until: HashMap::new(),
                concurrency: ConcurrencyController::new(max_per_net, splittable),
                disk_watch: DiskWatch::default(),
                held_bytes: 0,
                writing_tasks: 0,
                stream_slots: HashMap::new(),
                next_stream_id: 1,
                next_attempt_id: 1,
                run_id: 0,
                strikes: 0,
                seq: 1,
                publishing: false,
                disk_space_notifier: Arc::new(Notify::new()),
                run_cancel: None,
            }),
        })
    }

    pub fn update_link(
        &self,
        url: String,
        etag: Option<String>,
        last_modified: Option<String>,
        browser: Option<BrowserContext>,
        force: bool,
    ) {
        let mut g = self.inner.lock().unwrap();
        g.header.url = url;
        g.etag = etag;
        g.last_modified = last_modified;
        if browser.is_some() {
            g.browser = browser;
        }
        if force {
            crate::download::block_progress::rewind_blocks(&mut g.blocks, 4);
            let blocks_c = g.blocks.clone();
            let mut hdr = DownloadStateHeader::Http(g.header.clone());
            recompute_http_aggregates(&mut hdr, &blocks_c);
            if let DownloadStateHeader::Http(h) = hdr {
                g.header = h;
            }
        }
        g.header.error = None;
        g.strikes = 0;
        g.avoid.clear();
        g.seq += 1;
    }

    pub fn save_checkpoint(&self) {
        let (meta_path, snapshot) = {
            let g = self.inner.lock().unwrap();
            let blocks = SavedBlocks::from_http(&g.blocks);
            (
                self.meta_path.clone(),
                SavedHttpMeta {
                    etag: g.etag.clone(),
                    last_modified: g.last_modified.clone(),
                    browser: g.browser.clone(),
                    requested_streams_per_network: g.requested_streams_per_network,
                    blocks,
                },
            )
        };
        let _ = write_compressed_json(&meta_path, &snapshot);
    }

    pub fn start(self: &Arc<Self>) {
        let (run_id, cancel_tx, mut cancel_rx, to_spawn, total_bytes, staging_path) = {
            let mut g = self.inner.lock().unwrap();
            if let Some(prev) = g.run_cancel.take() {
                let _ = prev.send(true);
            }
            g.run_id += 1;
            let run_id = g.run_id;
            let (tx, rx) = watch::channel(false);
            g.run_cancel = Some(tx.clone());
            g.header.status = DownloadStatus::Downloading;
            g.header.error = None;
            g.last_tick_ms = now_ms();
            g.attempts.clear();
            g.stream_slots.clear();
            g.header.streams.clear();
            g.strikes = 0;
            g.publishing = false;

            for block in &mut g.blocks {
                if block.status == HttpBlockStatus::Downloading {
                    block.status = HttpBlockStatus::Pending;
                }
            }

            let pending = g
                .blocks
                .iter()
                .filter(|b| b.status == HttpBlockStatus::Pending)
                .count();
            if pending == 0 && !g.blocks.is_empty() {
                // Already complete on resume
                let units = g.blocks.len();
                let staging = self.file.path.clone();
                let _ = staging;
                drop(g);
                let me = self.clone();
                crate::runtime::spawn(async move {
                    me.try_finish(units).await;
                });
                return;
            }

            let active_nets: Vec<String> = g
                .header
                .networks
                .iter()
                .filter(|n| n.enabled() && n.status() == NetworkStatus::On)
                .map(|n| n.id().to_string())
                .collect();

            let initial_per_net = if g.header.resumable == Some(true) && g.header.total_bytes > 0 {
                starting_streams(pending, active_nets.len(), g.requested_streams_per_network)
            } else {
                1
            };

            let mut spawned = Vec::new();
            for net_id in active_nets {
                if self.host.limits().limit_reached(&net_id) {
                    continue;
                }
                let share = if g.header.resumable == Some(true) && g.header.total_bytes > 0 {
                    initial_per_net
                } else if spawned.is_empty() {
                    1
                } else {
                    0
                };
                for _ in 0..share {
                    spawned.push(Self::alloc_stream_locked(&mut g, net_id.clone()));
                }
                if g.header.resumable != Some(true) && !spawned.is_empty() {
                    break;
                }
            }
            g.seq += 1;
            (
                run_id,
                tx,
                rx,
                spawned,
                g.header.total_bytes,
                self.file.path.clone(),
            )
        };

        if let Some(parent) = staging_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if !staging_path.exists() {
            let _ = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&staging_path);
        }
        let _ = total_bytes;

        for (stream_id, stream_rx) in to_spawn {
            let me = self.clone();
            crate::runtime::spawn(async move {
                me.worker_loop(run_id, stream_id, stream_rx).await;
            });
        }

        let me = self.clone();
        crate::runtime::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_millis(250));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut tick_count = 0u64;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = cancel_rx.changed() => {
                        if *cancel_rx.borrow() {
                            break;
                        }
                    }
                }
                if *cancel_rx.borrow() {
                    break;
                }
                tick_count += 1;
                me.on_tick(run_id, tick_count, &cancel_tx).await;
            }
        });
        self.host.schedule_update(self.id_str());
    }

    fn id_str(&self) -> &str {
        // Safe leak-free shortcut via header id: store id on struct in next pass or helper?
        // Instead look up inside caller? Better: we only invoke on_completed from helper reading id cleanly.
        ""
    }

    fn download_id(&self) -> String {
        self.inner.lock().unwrap().header.id.clone()
    }

    fn alloc_stream_locked(g: &mut Inner, network_id: String) -> (u32, watch::Receiver<bool>) {
        let id = g.next_stream_id;
        g.next_stream_id += 1;
        let (tx, rx) = watch::channel(false);
        g.stream_slots.insert(
            id,
            StreamSlot {
                cancel_tx: tx,
                retiring: false,
                answered: false,
                refused: false,
                served: false,
                failures: 0,
                nudge: Arc::new(Notify::new()),
            },
        );
        g.header.streams.push(HttpStreamState {
            id,
            interface_id: network_id,
            range_start: 0,
            range_end: None,
            bytes_downloaded: 0,
            speed_bytes_per_sec: 0.0,
            status: HttpStreamStatus::Pending,
            current_block_index: None,
            hedge: None,
            split: None,
        });
        g.header.peak_streams = g.header.peak_streams.max(g.header.streams.len());
        (id, rx)
    }

    async fn on_tick(self: &Arc<Self>, run_id: u64, tick_count: u64, _cancel: &watch::Sender<bool>) {
        let (id, actions, is_done, units_written) = {
            let mut g = self.inner.lock().unwrap();
            if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                return;
            }
            let now = now_ms();
            let elapsed_secs = ((now - g.last_tick_ms).max(10) as f64) / 1000.0;
            g.last_tick_ms = now;

            // Update per-stream and per-network speed meters every tick (250ms)
            let stream_ids: Vec<u32> = g.header.streams.iter().map(|s| s.id).collect();
            for sid in stream_ids {
                let spd = g.meters.connections.entry(sid).or_default().read(now);
                if let Some(st) = g.header.streams.iter_mut().find(|s| s.id == sid) {
                    st.speed_bytes_per_sec = spd;
                }
            }
            let mut total_speed = 0.0f64;
            let net_ids: Vec<String> = g.header.networks.iter().map(|n| n.id().to_string()).collect();
            for nid in net_ids {
                let spd = g.meters.networks.entry(nid.clone()).or_default().read(now);
                if let Some(net) = g.header.networks.iter_mut().find(|n| n.id() == nid) {
                    net.set_speed(spd);
                }
                total_speed += spd;
            }
            g.header.speed_bytes_per_sec = total_speed;
            if tick_count.is_multiple_of(4) {
                // Record 1Hz speed history sample matching SPEED_HISTORY_SECONDS
                let prev_peak = g.header.peak_speed_bytes_per_sec.unwrap_or(0.0);
                g.header.peak_speed_bytes_per_sec = Some(prev_peak.max(total_speed));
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
                        let excess = arr.len() - SPEED_HISTORY_SECONDS;
                        arr.drain(0..excess);
                    }
                }
            }

            let mut hdr_enum = DownloadStateHeader::Http(g.header.clone());
            update_time_left(&mut hdr_enum, elapsed_secs);
            if let DownloadStateHeader::Http(updated_hdr) = hdr_enum {
                g.header = updated_hdr;
            }

            let writing = g.writing_tasks;
            let held = g.held_bytes;
            g.disk_watch.sample(now, writing, held);
            let disk_snap = DiskSnapshot {
                reading: g.disk_watch.reading,
                since: g.disk_watch.since,
            };
            g.header.disk_limited = (disk_snap.reading == DiskReading::Behind
                && g.disk_watch.lasted(DiskReading::Behind, now) >= 500)
                .then_some(true);

            let spare_work = g
                .blocks
                .iter()
                .filter(|b| b.status == HttpBlockStatus::Pending)
                .count();

            let net_snaps: Vec<NetworkSnapshot> = g
                .header
                .networks
                .iter()
                .filter(|n| n.enabled() && n.status() == NetworkStatus::On)
                .map(|n| {
                    let nid = n.id();
                    let mut streams = 0usize;
                    let mut answered = 0usize;
                    let mut refused = 0usize;
                    let mut served = 0usize;
                    for s in &g.header.streams {
                        if s.interface_id == nid
                            && let Some(slot) = g.stream_slots.get(&s.id)
                            && !slot.retiring
                        {
                            streams += 1;
                            if slot.answered {
                                answered += 1;
                            }
                            if slot.refused {
                                refused += 1;
                            }
                            if slot.served {
                                served += 1;
                            }
                        }
                    }
                    NetworkSnapshot {
                        id: nid.to_string(),
                        streams,
                        answered,
                        refused,
                        served,
                    }
                })
                .collect();

            let acts = if g.header.resumable == Some(true) && g.header.total_bytes > 0 {
                let mut actions = g.concurrency.tick(
                    &Snapshot {
                        now,
                        networks: net_snaps,
                        spare_work,
                        disk: Some(disk_snap),
                    },
                    |_| MAX_STREAMS_PER_NETWORK,
                );
                // Reset transient per-interval refused counters
                for slot in g.stream_slots.values_mut() {
                    slot.refused = false;
                }
                let mut spawned = Vec::new();
                for act in actions.drain(..) {
                    match act {
                        Action::Add { network_id, count } => {
                            if !self.host.limits().limit_reached(&network_id) {
                                for _ in 0..count {
                                    spawned.push(Self::alloc_stream_locked(&mut g, network_id.clone()));
                                }
                            }
                        }
                        Action::Retire { network_id, count } => {
                            let mut rem = count;
                            let candidate_ids: Vec<u32> = g
                                .header
                                .streams
                                .iter()
                                .filter(|s| s.interface_id == network_id)
                                .map(|s| s.id)
                                .collect();
                            for sid in candidate_ids {
                                if rem == 0 {
                                    break;
                                }
                                if let Some(slot) = g.stream_slots.get_mut(&sid)
                                    && !slot.retiring
                                {
                                    slot.retiring = true;
                                    let _ = slot.cancel_tx.send(true);
                                    rem -= 1;
                                }
                            }
                        }
                    }
                }
                spawned
            } else {
                Vec::new()
            };

            let done = !g.blocks.is_empty()
                && g.blocks
                    .iter()
                    .all(|b| b.status == HttpBlockStatus::Completed)
                && g.writing_tasks == 0
                && !g.publishing;
            if done {
                g.publishing = true;
            }
            g.seq += 1;
            (g.header.id.clone(), acts, done, g.blocks.len())
        };

        if tick_count.is_multiple_of(8) {
            self.save_checkpoint();
        }

        for (sid, srx) in actions {
            let me = self.clone();
            crate::runtime::spawn(async move {
                me.worker_loop(run_id, sid, srx).await;
            });
        }

        self.host.schedule_update(&id);

        if is_done {
            self.try_finish(units_written).await;
        }
    }

    async fn try_finish(self: &Arc<Self>, units_written: usize) {
        let (id, expected_bytes, dest, meta_path) = {
            let g = self.inner.lock().unwrap();
            (
                g.header.id.clone(),
                g.header.total_bytes,
                self.destination_path.clone(),
                self.meta_path.clone(),
            )
        };

        let file = self.file.clone();
        let host = self.host.clone();
        let dl_id = id.clone();
        let res = crate::runtime::spawn_blocking(move || {
            file.publish(&dest, expected_bytes, |candidate| {
                host.before_publish(&dl_id, candidate);
                Ok(())
            })
        })
        .await;

        match res {
            Ok(Ok(final_path)) => {
                let _ = std::fs::remove_file(&meta_path);
                {
                    let mut g = self.inner.lock().unwrap();
                    if let Some(cancel) = g.run_cancel.take() {
                        let _ = cancel.send(true);
                    }
                    g.header.destination_path = final_path.to_string_lossy().into_owned();
                    g.header.file_name = final_path
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_else(|| g.header.file_name.clone());
                    g.header.status = DownloadStatus::Completed;
                    g.header.completed_at = Some(now_ms());
                    let mut hdr = DownloadStateHeader::Http(g.header.clone());
                    clear_speeds(&mut hdr);
                    if let DownloadStateHeader::Http(h) = hdr {
                        g.header = h;
                    }
                    g.seq += 1;
                }
                self.host.on_completed(&id, units_written, None);
            }
            Ok(Err(e)) => {
                self.fail_terminal(&e.to_string());
            }
            Err(e) => {
                self.fail_terminal(&format!("Publish task failed: {e}"));
            }
        }
    }

    fn fail_terminal(&self, msg: &str) {
        let id = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            g.header.status = DownloadStatus::Error;
            g.header.error = Some(msg.to_string());
            let mut hdr = DownloadStateHeader::Http(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Http(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            g.header.id.clone()
        };
        self.save_checkpoint();
        self.host.on_failed(&id, msg.to_string(), true);
    }

    async fn worker_loop(
        self: &Arc<Self>,
        run_id: u64,
        stream_id: u32,
        mut stream_rx: watch::Receiver<bool>,
    ) {
        let network_id = {
            let g = self.inner.lock().unwrap();
            match g.header.streams.iter().find(|s| s.id == stream_id) {
                Some(s) => s.interface_id.clone(),
                None => return,
            }
        };
        let conn = StreamConnection::new(network_id.clone(), STREAM_STALL_MS, CONNECT_TIMEOUT_MS);

        loop {
            if *stream_rx.borrow() {
                break;
            }

            let wait_retry = {
                let g = self.inner.lock().unwrap();
                if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                    break;
                }
                if g.stream_slots
                    .get(&stream_id)
                    .is_some_and(|s| s.retiring)
                {
                    break;
                }
                let net_ok = g
                    .header
                    .networks
                    .iter()
                    .find(|n| n.id() == network_id)
                    .is_some_and(|n| n.enabled() && n.status() == NetworkStatus::On);
                if !net_ok || self.host.limits().limit_reached(&network_id) {
                    break;
                }
                let now = now_ms();
                g.retry_after_until
                    .get(&network_id)
                    .map(|&until| (until - now).max(0) as u64)
                    .unwrap_or(0)
            };

            if wait_retry > 0 {
                let nudge = {
                    self.inner
                        .lock()
                        .unwrap()
                        .stream_slots
                        .get(&stream_id)
                        .map(|s| s.nudge.clone())
                };
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_millis(wait_retry.min(30_000))) => {}
                    _ = async {
                        if let Some(n) = nudge {
                            n.notified().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {}
                    _ = stream_rx.changed() => {
                        if *stream_rx.borrow() { break; }
                    }
                }
                continue;
            }

            let assignment = self.claim_work(run_id, stream_id, &network_id);
            let Some(attempt) = assignment else {
                // No work right now; sleep briefly or finish if no active attempts remain anywhere
                let any_unfinished = {
                    let mut g = self.inner.lock().unwrap();
                    if let Some(st) = g.header.streams.iter_mut().find(|s| s.id == stream_id) {
                        st.status = HttpStreamStatus::Pending;
                        st.current_block_index = None;
                        st.hedge = None;
                        st.split = None;
                        st.speed_bytes_per_sec = 0.0;
                    }
                    g.blocks
                        .iter()
                        .any(|b| b.status != HttpBlockStatus::Completed)
                };
                if !any_unfinished {
                    if let Some(st) = self
                        .inner
                        .lock()
                        .unwrap()
                        .header
                        .streams
                        .iter_mut()
                        .find(|s| s.id == stream_id)
                    {
                        st.status = HttpStreamStatus::Completed;
                    }
                    break;
                }
                let nudge = self
                    .inner
                    .lock()
                    .unwrap()
                    .stream_slots
                    .get(&stream_id)
                    .map(|s| s.nudge.clone());
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
                    _ = async {
                        if let Some(n) = nudge {
                            n.notified().await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {}
                    _ = stream_rx.changed() => {
                        if *stream_rx.borrow() { break; }
                    }
                }
                continue;
            };

            let res = self
                .execute_attempt(run_id, stream_id, &network_id, &conn, &attempt, &mut stream_rx)
                .await;

            self.finish_attempt_cleanup(&attempt);

            if let Err(err_msg) = res {
                let err_str = err_msg.to_string();
                let stop_worker = self
                    .handle_attempt_error(run_id, stream_id, &network_id, &attempt, &err_str)
                    .await;
                conn.reconnect().await;
                if stop_worker {
                    break;
                }
            } else {
                let mut g = self.inner.lock().unwrap();
                if let Some(slot) = g.stream_slots.get_mut(&stream_id) {
                    slot.failures = 0;
                    slot.served = true;
                    slot.answered = true;
                }
                g.strikes = 0;
            }
        }

        // Remove retired or ended stream cleanly
        let mut g = self.inner.lock().unwrap();
        let retired = g.stream_slots.remove(&stream_id).is_some_and(|s| s.retiring);
        g.meters.connections.remove(&stream_id);
        let header_status = g.header.status;
        if retired || header_status == DownloadStatus::Downloading {
            g.header.streams.retain(|s| s.id != stream_id);
        } else if let Some(st) = g.header.streams.iter_mut().find(|s| s.id == stream_id) {
            st.status = match header_status {
                DownloadStatus::Completed => HttpStreamStatus::Completed,
                DownloadStatus::Paused | DownloadStatus::Queued => HttpStreamStatus::Paused,
                _ => HttpStreamStatus::Cancelled,
            };
            st.current_block_index = None;
            st.speed_bytes_per_sec = 0.0;
        }
    }

    fn claim_work(&self, run_id: u64, stream_id: u32, network_id: &str) -> Option<ActiveAttempt> {
        let mut g = self.inner.lock().unwrap();
        if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
            return None;
        }
        let now = now_ms();
        let disk_behind = g.disk_watch.reading == DiskReading::Behind
            && g.disk_watch.lasted(DiskReading::Behind, now) >= 500;
        let policy = SchedulerPolicy {
            hedge_after_ms: HEDGE_AFTER_MS,
            max_hedges_per_block: MAX_HEDGES_PER_BLOCK,
            startup_ms: STARTUP_MS,
            min_split_bytes: if g.header.resumable == Some(true) {
                Some((g.header.block_size_bytes / 2).max(256 * 1024))
            } else {
                None
            },
        };

        let attempts_view: HashMap<usize, Vec<AttemptView>> = g
            .attempts
            .iter()
            .map(|(&idx, vec)| {
                (
                    idx,
                    vec.iter()
                        .map(|a| AttemptView {
                            kind: a.kind,
                            stream_id: a.stream_id,
                            network_id: a.network_id.clone(),
                            started_at: a.started_at,
                            write_waiting: a.write_waiting,
                            start_offset: a.start_offset,
                            end: a.end,
                            network_received: a.network_received,
                            aborting: a.aborting,
                        })
                        .collect(),
                )
            })
            .collect();

        let my_speed = g
            .header
            .streams
            .iter()
            .find(|s| s.id == stream_id)
            .map(|s| s.speed_bytes_per_sec)
            .filter(|&v| v > 0.0);

        let sched_state = SchedulerState {
            blocks: &g.blocks,
            streams: &g.header.streams,
            attempts: &attempts_view,
            avoid: &g.avoid,
            hedges_used: &g.hedges_used,
            disk_behind,
            segments: &g.segments,
        };
        let who = Requester {
            id: stream_id,
            network_id,
            speed_bytes_per_sec: my_speed,
        };

        let work = pick_work(&sched_state, &who, now, &policy)?;
        let idx = work.block_index;

        let (start_offset, end) = match work.kind {
            AttemptKind::Primary | AttemptKind::Hedge => {
                let start = g.blocks.get(idx)?.bytes_downloaded;
                let block_att = g.attempts.get(&idx).map(Vec::as_slice).unwrap_or(&[]);
                let segs = g.segments.get(&idx).map(Vec::as_slice).unwrap_or(&[]);
                let att_views: Vec<AttemptView> = block_att
                    .iter()
                    .map(|a| AttemptView {
                        kind: a.kind,
                        stream_id: a.stream_id,
                        network_id: a.network_id.clone(),
                        started_at: a.started_at,
                        write_waiting: a.write_waiting,
                        start_offset: a.start_offset,
                        end: a.end,
                        network_received: a.network_received,
                        aborting: a.aborting,
                    })
                    .collect();
                let limit_end = {
                    let block_ref = g.blocks.get(idx)?;
                    part_end(block_ref, &att_views, segs, start)
                };
                if work.kind == AttemptKind::Hedge {
                    *g.hedges_used.entry(idx).or_insert(0) += 1;
                }
                (Some(start), limit_end)
            }
            AttemptKind::Split => {
                // Trim the donor attempt's end so two streams never duplicate downloads for the same range!
                if let Some(split_start) = work.start
                    && let Some(list) = g.attempts.get_mut(&idx)
                {
                    for other in list.iter_mut() {
                        if let (Some(os), Some(oe)) = (other.start_offset, other.end)
                            && os < split_start
                            && oe > split_start
                        {
                            other.end = Some(split_start);
                        }
                    }
                }
                (work.start, work.end)
            }
        };

        let block = g.blocks.get_mut(idx)?;
        block.status = HttpBlockStatus::Downloading;
        if block.interface_id.is_none() {
            block.interface_id = Some(network_id.to_string());
        }

        let block_range_start = g.blocks[idx].range_start;
        let block_range_end = g.blocks[idx].range_end;
        let attempt_id = g.next_attempt_id;
        g.next_attempt_id += 1;
        let (cancel_tx, _) = watch::channel(false);

        let attempt = ActiveAttempt {
            attempt_id,
            kind: work.kind,
            block_index: idx,
            stream_id,
            network_id: network_id.to_string(),
            started_at: now,
            write_waiting: false,
            start_offset,
            end,
            network_received: 0,
            aborting: false,
            cancel_tx,
        };
        g.attempts.entry(idx).or_default().push(attempt.clone());

        if let Some(st) = g.header.streams.iter_mut().find(|s| s.id == stream_id) {
            st.status = HttpStreamStatus::Downloading;
            st.current_block_index = Some(idx);
            st.range_start = block_range_start + start_offset.unwrap_or(0);
            st.range_end = end.map(|e| block_range_start + e.saturating_sub(1)).or(block_range_end);
            st.hedge = (work.kind == AttemptKind::Hedge).then_some(true);
            st.split = (work.kind == AttemptKind::Split).then_some(true);
        }
        Some(attempt)
    }

    async fn execute_attempt(
        self: &Arc<Self>,
        run_id: u64,
        stream_id: u32,
        network_id: &str,
        conn: &StreamConnection,
        initial: &ActiveAttempt,
        stream_rx: &mut watch::Receiver<bool>,
    ) -> VResult<()> {
        let mut attempt_rx = initial.cancel_tx.subscribe();
        let (mut current_url, browser, resumable, block_range_start, block_len, expected_etag, expected_lm) = {
            let g = self.inner.lock().unwrap();
            let block = &g.blocks[initial.block_index];
            let block_len = block.range_end.map(|e| e - block.range_start + 1);
            (
                g.header.url.clone(),
                g.browser.clone(),
                g.header.resumable == Some(true) && g.header.total_bytes > 0,
                block.range_start,
                block_len,
                g.etag.clone(),
                g.last_modified.clone(),
            )
        };

        let rel_start = initial.start_offset.unwrap_or(0);
        let rel_end = initial.end.or(block_len);
        let abs_start = block_range_start + rel_start;
        let abs_end = rel_end.map(|e| block_range_start + e.saturating_sub(1));

        let mut url = Url::parse(&current_url)?;
        let mut resp = None;
        for _ in 0..=8 {
            let Some(iface) = self.host.interface_info(network_id) else {
                return Err(VelocityError::Message("The network is not connected".into()));
            };
            let proxy = self.host.proxy_for(network_id);
            let host = target_host(&url);
            if proxy.is_none()
                && let Ok(remotes) = resolve_target(&host, CONNECT_TIMEOUT_MS).await
                && compatible_interfaces(std::slice::from_ref(&iface), &remotes).is_empty()
                && !remotes.is_empty()
            {
                return Err(VelocityError::Message(format!(
                    "No selected network has an address compatible with {host}"
                )));
            }
            let mut headers = request_headers(&url, browser.as_ref());
            headers.insert("Accept".into(), "*/*".into());
            headers.insert("Accept-Encoding".into(), "identity".into());
            if resumable && let Some(ae) = abs_end {
                headers.insert("Range".into(), format!("bytes={abs_start}-{ae}"));
            }
            let (r, _) = conn
                .request(Some(&iface), proxy.as_ref(), &url, &headers)
                .await?;
            let status = r.status();
            if matches!(
                status,
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) && let Some(loc) = r.headers().get("location").and_then(|v| v.to_str().ok())
            {
                url = url.join(loc.trim())?;
                current_url = url.to_string();
                continue;
            }
            resp = Some(r);
            break;
        }
        let _ = current_url;
        let resp = resp.ok_or_else(|| VelocityError::Message("Too many redirects".into()))?;
        let status = resp.status();

        if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::SERVICE_UNAVAILABLE {
            let ra = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(parse_retry_after_ms)
                .unwrap_or(5_000);
            let mut g = self.inner.lock().unwrap();
            g.retry_after_until
                .insert(network_id.to_string(), now_ms() + (ra as i64).min(60_000));
            return Err(VelocityError::Message(format!(
                "Server asked to slow down (HTTP {})",
                status.as_u16()
            )));
        }

        if resumable && status != StatusCode::PARTIAL_CONTENT {
            return Err(VelocityError::Message(format!(
                "HTTP status {} for range request",
                status.as_u16()
            )));
        }
        if !status.is_success() {
            return Err(VelocityError::Message(format!(
                "HTTP status {} for request",
                status.as_u16()
            )));
        }

        if let (Some(exp), Some(got)) = (
            &expected_etag,
            resp.headers()
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .map(str::trim),
        ) && !got.is_empty()
            && !exp.eq(got)
        {
            return Err(VelocityError::Message(
                "HTTP status 416 for range request (file version changed on server)".into(),
            ));
        }
        let _ = &expected_lm;

        {
            let mut g = self.inner.lock().unwrap();
            if let Some(slot) = g.stream_slots.get_mut(&stream_id) {
                slot.answered = true;
            }
        }

        let mut body = resp.into_body();
        let mut buffer = Vec::with_capacity(COALESCE_BYTES);
        let mut write_rel = rel_start;
        let mut received_in_attempt = 0u64;

        loop {
            if *stream_rx.borrow() || *attempt_rx.borrow() {
                break;
            }

            // Read dynamic end limit (may have been shortened by a work-stealing Split!)
            let current_end = {
                let g = self.inner.lock().unwrap();
                if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                    break;
                }
                g.attempts
                    .get(&initial.block_index)
                    .and_then(|list| {
                        list.iter()
                            .find(|a| a.attempt_id == initial.attempt_id)
                            .and_then(|a| a.end)
                    })
                    .or(rel_end)
            };

            let remaining_cap = current_end.map(|end| end.saturating_sub(rel_start + received_in_attempt));
            if remaining_cap == Some(0) {
                break;
            }

            let next_frame = tokio::select! {
                f = body.frame() => f,
                _ = stream_rx.changed() => break,
                _ = attempt_rx.changed() => break,
            };

            let Some(frame_res) = next_frame else {
                break;
            };
            let frame = frame_res.map_err(|e| VelocityError::Message(format!("Stream read error: {e}")))?;
            let Some(chunk) = frame.data_ref() else {
                continue;
            };
            if chunk.is_empty() {
                continue;
            }

            let take_len = match remaining_cap {
                Some(cap) => (chunk.len() as u64).min(cap) as usize,
                None => chunk.len(),
            };
            if take_len == 0 {
                break;
            }
            let slice = &chunk[..take_len];
            received_in_attempt += slice.len() as u64;
            buffer.extend_from_slice(slice);

            let wait_ms = self.host.limits().take(network_id, slice.len() as u64);
            {
                let mut g = self.inner.lock().unwrap();
                g.meters.add(stream_id, network_id, slice.len() as u64);
                if let Some(list) = g.attempts.get_mut(&initial.block_index)
                    && let Some(att) = list.iter_mut().find(|a| a.attempt_id == initial.attempt_id)
                {
                    att.network_received = received_in_attempt;
                }
                if let Some(net) = g.header.networks.iter_mut().find(|n| n.id() == network_id)
                    && net.status() != NetworkStatus::On
                {
                    net.set_status(NetworkStatus::On, None);
                }
            }

            if wait_ms > 0 {
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_millis(wait_ms)) => {}
                    _ = stream_rx.changed() => break,
                    _ = attempt_rx.changed() => break,
                }
            }

            if self.host.limits().limit_reached(network_id) {
                break;
            }

            if buffer.len() >= COALESCE_BYTES {
                let to_write = std::mem::replace(&mut buffer, Vec::with_capacity(COALESCE_BYTES));
                let write_len = to_write.len() as u64;
                self.flush_buffer(
                    initial,
                    stream_id,
                    network_id,
                    block_range_start + write_rel,
                    write_rel,
                    to_write,
                )
                .await?;
                write_rel += write_len;
            }
        }

        if !buffer.is_empty() && !*stream_rx.borrow() && !*attempt_rx.borrow() {
            let len = buffer.len() as u64;
            self.flush_buffer(
                initial,
                stream_id,
                network_id,
                block_range_start + write_rel,
                write_rel,
                buffer,
            )
            .await?;
            write_rel += len;
        }

        // Verify full requested slice or non-range EOF arrived cleanly
        if !*stream_rx.borrow()
            && !*attempt_rx.borrow()
            && resumable
            && let Some(expected_end) = {
                let g = self.inner.lock().unwrap();
                g.attempts
                    .get(&initial.block_index)
                    .and_then(|list| {
                        list.iter()
                            .find(|a| a.attempt_id == initial.attempt_id)
                            .and_then(|a| a.end)
                    })
                    .or(rel_end)
            }
            && rel_start + received_in_attempt < expected_end
        {
            return Err(VelocityError::Message("Connection closed before range completed".into()));
        }

        let _ = write_rel;
        if !*stream_rx.borrow() && !*attempt_rx.borrow() {
            self.mark_segment_written(initial.block_index, network_id, initial.attempt_id);
        }
        Ok(())
    }

    async fn flush_buffer(
        self: &Arc<Self>,
        attempt: &ActiveAttempt,
        stream_id: u32,
        network_id: &str,
        abs_offset: u64,
        rel_offset: u64,
        data: Vec<u8>,
    ) -> VResult<()> {
        let len = data.len();
        let disk_wait = loop {
            let (waiter, exceed) = {
                let mut g = self.inner.lock().unwrap();
                if g.held_bytes < MAX_HELD_BYTES {
                    g.held_bytes += len;
                    g.writing_tasks += 1;
                    if let Some(list) = g.attempts.get_mut(&attempt.block_index)
                        && let Some(a) = list.iter_mut().find(|x| x.attempt_id == attempt.attempt_id)
                    {
                        a.write_waiting = false;
                    }
                    break None::<Arc<Notify>>;
                }
                if let Some(list) = g.attempts.get_mut(&attempt.block_index)
                    && let Some(a) = list.iter_mut().find(|x| x.attempt_id == attempt.attempt_id)
                {
                    a.write_waiting = true;
                }
                (g.disk_space_notifier.clone(), true)
            };
            if exceed {
                waiter.notified().await;
            }
        };
        let _ = disk_wait;

        let file = self.file.clone();
        let write_res = crate::runtime::spawn_blocking(move || file.write_at(abs_offset, &data)).await;

        let (notifier, abort_loser) = {
            let mut g = self.inner.lock().unwrap();
            g.held_bytes = g.held_bytes.saturating_sub(len);
            g.writing_tasks = g.writing_tasks.saturating_sub(1);
            g.disk_watch.landed(now_ms());
            let n = g.disk_space_notifier.clone();
            match write_res {
                Err(e) => return Err(VelocityError::Message(format!("Disk write task error: {e}"))),
                Ok(Err(e)) => return Err(e),
                Ok(Ok(())) => {}
            }
            let gained = self.record_written_range(
                &mut g,
                attempt.block_index,
                stream_id,
                network_id,
                rel_offset,
                rel_offset + len as u64,
            );
            let _ = gained;
            // If this attempt's write finished past another racer (hedged), cancel slower siblings!
            let loser_cancel = if let Some(b) = g.blocks.get(attempt.block_index)
                && b.status == HttpBlockStatus::Completed
                && let Some(list) = g.attempts.get_mut(&attempt.block_index)
            {
                let mut cancels = Vec::new();
                for other in list.iter_mut() {
                    if other.attempt_id != attempt.attempt_id && !other.aborting {
                        other.aborting = true;
                        cancels.push(other.cancel_tx.clone());
                    }
                }
                cancels
            } else {
                Vec::new()
            };
            (n, loser_cancel)
        };

        notifier.notify_waiters();
        for c in abort_loser {
            let _ = c.send(true);
        }
        Ok(())
    }

    fn record_written_range(
        &self,
        g: &mut Inner,
        block_index: usize,
        stream_id: u32,
        network_id: &str,
        start: u64,
        end: u64,
    ) -> u64 {
        let Some(block) = g.blocks.get_mut(block_index) else {
            return 0;
        };
        let segs = g.segments.entry(block_index).or_default();
        segs.push(Segment { start, end });
        segs.sort_by_key(|s| s.start);

        let mut merged: Vec<Segment> = Vec::with_capacity(segs.len());
        for s in segs.drain(..) {
            if let Some(last) = merged.last_mut()
                && s.start <= last.end
            {
                last.end = last.end.max(s.end);
            } else {
                merged.push(s);
            }
        }

        let mut gained = 0u64;
        if let Some(first) = merged.first()
            && first.start <= block.bytes_downloaded
            && first.end > block.bytes_downloaded
        {
            gained = advance_block(block, network_id, first.end);
        }

        // Prune segments completely covered by `block.bytes_downloaded`
        let downloaded = block.bytes_downloaded;
        merged.retain(|s| s.end > downloaded);
        if merged.is_empty() {
            g.segments.remove(&block_index);
        } else {
            *segs = merged;
        }

        if let Some(len) = block.range_end.map(|e| e - block.range_start + 1) {
            if block.bytes_downloaded >= len {
                block.status = HttpBlockStatus::Completed;
            }
        } else if g.header.resumable != Some(true) {
            block.bytes_downloaded = block.bytes_downloaded.max(end);
            block.bytes_by_interface.insert(network_id.to_string(), block.bytes_downloaded);
        }

        if let Some(st) = g.header.streams.iter_mut().find(|s| s.id == stream_id) {
            st.bytes_downloaded += gained;
        }
        let blocks_clone = g.blocks.clone();
        let mut hdr = DownloadStateHeader::Http(g.header.clone());
        recompute_http_aggregates(&mut hdr, &blocks_clone);
        if let DownloadStateHeader::Http(h) = hdr {
            g.header = h;
        }
        gained
    }

    fn mark_segment_written(&self, block_index: usize, network_id: &str, _attempt_id: u64) {
        let mut g = self.inner.lock().unwrap();
        if g.header.resumable != Some(true) {
            let total_zero = g.header.total_bytes == 0;
            let mut new_total = None;
            if let Some(block) = g.blocks.get_mut(block_index) {
                block.status = HttpBlockStatus::Completed;
                if total_zero {
                    new_total = Some(block.bytes_downloaded);
                    block.range_end = block.bytes_downloaded.checked_sub(1);
                }
                if !block.bytes_by_interface.contains_key(network_id) {
                    block
                        .bytes_by_interface
                        .insert(network_id.to_string(), block.bytes_downloaded);
                }
            } else {
                return;
            }
            if let Some(t) = new_total {
                g.header.total_bytes = t;
            }
            let blocks_clone = g.blocks.clone();
            let mut hdr = DownloadStateHeader::Http(g.header.clone());
            recompute_http_aggregates(&mut hdr, &blocks_clone);
            if let DownloadStateHeader::Http(h) = hdr {
                g.header = h;
            }
        }
    }

    fn finish_attempt_cleanup(&self, attempt: &ActiveAttempt) {
        let mut g = self.inner.lock().unwrap();
        if let Some(list) = g.attempts.get_mut(&attempt.block_index) {
            list.retain(|a| a.attempt_id != attempt.attempt_id);
            let empty = list.is_empty();
            if empty {
                g.attempts.remove(&attempt.block_index);
                if let Some(b) = g.blocks.get_mut(attempt.block_index)
                    && b.status == HttpBlockStatus::Downloading
                {
                    b.status = HttpBlockStatus::Pending;
                }
            }
        }
        // Notify other workers in case there is now a free block or gap to pick up
        for slot in g.stream_slots.values() {
            slot.nudge.notify_one();
        }
    }

    async fn handle_attempt_error(
        &self,
        run_id: u64,
        stream_id: u32,
        network_id: &str,
        attempt: &ActiveAttempt,
        err_msg: &str,
    ) -> bool {
        let (should_fail_download, should_fail_network, wait_ms) = {
            let mut g = self.inner.lock().unwrap();
            if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                return true;
            }

            if g.header.resumable != Some(true)
                && let Some(b) = g.blocks.get_mut(attempt.block_index)
            {
                retract_block(b, 0, Some(network_id));
                b.status = HttpBlockStatus::Pending;
            }

            if link_refused(Some(err_msg)) {
                (true, false, 0)
            } else if err_msg.contains("compatible") || err_msg.contains("not connected") {
                (false, true, 0)
            } else if err_msg.contains("slow down") {
                if let Some(slot) = g.stream_slots.get_mut(&stream_id) {
                    slot.refused = true;
                }
                (false, false, 0)
            } else {
                g.avoid.insert(attempt.block_index, network_id.to_string());
                let failures = if let Some(slot) = g.stream_slots.get_mut(&stream_id) {
                    slot.failures += 1;
                    slot.failures
                } else {
                    1
                };
                if let Some(DownloadNetwork::Http(hn)) =
                    g.header.networks.iter_mut().find(|n| n.id() == network_id)
                {
                    hn.retries += 1;
                }
                g.strikes += 1;
                if failures > MAX_STRIKES && g.header.networks.iter().filter(|n| n.enabled()).count() <= 1 {
                    (true, false, 0)
                } else {
                    if let Some(st) = g.header.streams.iter_mut().find(|s| s.id == stream_id) {
                        st.status = HttpStreamStatus::Retrying;
                    }
                    (false, false, retry_delay_ms(failures))
                }
            }
        };

        if should_fail_download {
            self.fail_terminal(err_msg);
            return true;
        }
        if should_fail_network {
            let dl_id = self.download_id();
            self.host.on_network_failed(&dl_id, network_id, err_msg.to_string());
            return true;
        }
        if wait_ms > 0 {
            let nudge = self
                .inner
                .lock()
                .unwrap()
                .stream_slots
                .get(&stream_id)
                .map(|s| s.nudge.clone());
            let mut rx = self.inner.lock().unwrap().stream_slots.get(&stream_id).map(|s| s.cancel_tx.subscribe());
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_millis(wait_ms)) => {}
                _ = async {
                    if let Some(n) = nudge {
                        n.notified().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
                _ = async {
                    if let Some(ref mut r) = rx {
                        let _ = r.changed().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        }
        false
    }
}

impl HttpTransfer {
    pub fn resume_and_start(self: &Arc<Self>) {
        self.resume();
        self.start();
    }
}

impl TransferController for HttpTransfer {
    fn snapshot(&self) -> DownloadUpdate {
        let g = self.inner.lock().unwrap();
        DownloadUpdate::Http {
            seq: g.seq,
            state: DownloadStateHeader::Http(g.header.clone()),
            blocks: g.blocks.clone(),
        }
    }

    fn header(&self) -> DownloadStateHeader {
        DownloadStateHeader::Http(self.inner.lock().unwrap().header.clone())
    }

    fn pause(&self) {
        {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            for slot in g.stream_slots.values() {
                let _ = slot.cancel_tx.send(true);
            }
            for list in g.attempts.values() {
                for a in list {
                    let _ = a.cancel_tx.send(true);
                }
            }
            g.header.status = DownloadStatus::Paused;
            g.header.paused_at = Some(now_ms());
            for b in &mut g.blocks {
                if b.status == HttpBlockStatus::Downloading {
                    b.status = HttpBlockStatus::Pending;
                }
            }
            let mut hdr = DownloadStateHeader::Http(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Http(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
        }
        self.save_checkpoint();
        self.host.schedule_update(&self.download_id());
    }

    fn cancel(&self) {
        {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            for slot in g.stream_slots.values() {
                let _ = slot.cancel_tx.send(true);
            }
            for list in g.attempts.values() {
                for a in list {
                    let _ = a.cancel_tx.send(true);
                }
            }
            g.header.status = DownloadStatus::Cancelled;
            let mut hdr = DownloadStateHeader::Http(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Http(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
        }
        let _ = self.file.discard();
        let _ = std::fs::remove_file(&self.meta_path);
        self.host.schedule_update(&self.download_id());
    }

    fn resume(&self) {
        let now = now_ms();
        {
            let mut g = self.inner.lock().unwrap();
            if let Some(paused) = g.header.paused_at.take() {
                let acc = g.header.total_paused_ms.unwrap_or(0);
                g.header.total_paused_ms = Some(acc + (now - paused).max(0));
            }
        }
        // Caller must hold an `Arc<Self>`; resume via DownloadManager invokes `start()` directly,
        // or set status to Queued/Downloading.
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

    fn system_resumed(&self) {
        let mut g = self.inner.lock().unwrap();
        g.retry_after_until.clear();
        for slot in g.stream_slots.values() {
            slot.nudge.notify_waiters();
        }
    }

    fn wake_networks(&self, ids: &[String]) {
        let mut g = self.inner.lock().unwrap();
        for id in ids {
            g.retry_after_until.remove(id);
        }
        for s in &g.header.streams {
            if ids.contains(&s.interface_id)
                && let Some(slot) = g.stream_slots.get(&s.id)
            {
                slot.nudge.notify_waiters();
            }
        }
    }
}

pub fn make_http_network(iface: &NetworkInterfaceInfo, enabled: bool) -> DownloadNetwork {
    DownloadNetwork::Http(HttpDownloadNetwork {
        id: iface.id.clone(),
        label: iface.display_name.clone(),
        kind: iface.kind,
        enabled,
        status: NetworkStatus::On,
        error: None,
        bytes_downloaded: 0,
        speed_bytes_per_sec: 0.0,
        retries: 0,
    })
}

pub fn remove_staged_artifacts(destination_path: &Path) {
    let _ = std::fs::remove_file(staging_path_for(destination_path));
    let _ = std::fs::remove_file(meta_path_for(destination_path));
}
