use crate::download::block_progress::{advance_block, retract_block};
use crate::download::nzb::nntp::{NntpConnection, NntpErrorKind};
use crate::download::nzb::nzb_file::{Article, ParsedNzb, plan_segments, segment_articles};
use crate::download::nzb::post_process::run_post_process;
use crate::download::nzb::usenet_server::ResolvedUsenet;
use crate::download::nzb::yenc::decode_yenc;
use crate::download::paths::{ensure_directory, meta_path_for, staging_path_for};
use crate::download::storage::{DownloadFile, SavedBlocks, rename_with_retry, write_compressed_json};
use crate::download::transfer::{
    DownloadHost, Meters, TransferController, clear_speeds, now_ms, recompute_nzb_aggregates,
    retry_delay_ms, update_time_left,
};
use crate::error::VelocityError;
use crate::types::{
    DownloadNetwork, DownloadStateHeader, DownloadStatus, DownloadUpdate, HttpStreamState,
    HttpStreamStatus, NetworkStatus, NzbDownloadHeader, NzbSegmentState, NzbSegmentStatus,
    SPEED_HISTORY_SECONDS,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, watch};

const STALL_TIMEOUT_MS: u64 = 30_000;
const IDLE_POLL_MS: u64 = 250;
const BACKUP_LINGER_MS: i64 = 10_000;
const SILENT_AFTER_MS: i64 = 15_000;
const UNREACHABLE_RETRY_MS: u64 = 5_000;
const DAMAGED_TRIES: u32 = 2;
const MAX_STRIKES: u32 = 5;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedNzbMeta {
    pub blocks: SavedBlocks,
    pub missing: Vec<usize>,
    pub file_sizes: Vec<Option<u64>>,
}

struct NzbDestWriter {
    staging_dir: PathBuf,
    files: Vec<PathBuf>,
}

impl NzbDestWriter {
    fn new(destination_dir: &Path, file_names: &[String]) -> std::io::Result<Self> {
        let staging_dir = staging_path_for(destination_dir);
        let _ = ensure_directory(&staging_dir);
        let files = file_names
            .iter()
            .map(|name| staging_dir.join(name))
            .collect();
        Ok(Self { staging_dir, files })
    }

    fn write(&self, file_index: usize, offset: u64, data: &[u8]) -> Result<(), VelocityError> {
        let Some(path) = self.files.get(file_index) else {
            return Err(VelocityError::Message("Invalid NZB file index".into()));
        };
        if !path.exists() {
            let _ = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(path);
        }
        let f = DownloadFile::new(path.clone());
        f.write_at(offset, data)
    }

    fn discard(&self) {
        let _ = std::fs::remove_dir_all(&self.staging_dir);
    }
}

struct ConnSlot {
    retiring: bool,
    cancel_tx: watch::Sender<bool>,
    nudge: Arc<Notify>,
    failures: u32,
    strikes: u32,
}

struct Inner {
    header: NzbDownloadHeader,
    blocks: Vec<NzbSegmentState>,
    articles: Vec<Article>,
    password: Option<String>,
    server: Option<ResolvedUsenet>,
    meters: Meters,
    last_tick_ms: i64,
    in_flight: HashSet<usize>,
    for_backup: HashSet<usize>,
    damaged: HashMap<usize, u32>,
    backup_streams: Vec<HttpStreamState>,
    conn_slots: HashMap<u32, ConnSlot>,
    alive_at: HashMap<String, i64>,
    allowed: usize,
    backup_allowed: usize,
    backup_down: bool,
    backup_failing_since: Option<i64>,
    no_route_to_backup: HashSet<String>,
    run_id: u64,
    seq: u64,
    publishing: bool,
    run_cancel: Option<watch::Sender<bool>>,
}

pub struct NzbTransfer {
    host: Arc<dyn DownloadHost>,
    writer: Arc<NzbDestWriter>,
    destination_dir: PathBuf,
    meta_path: PathBuf,
    inner: Mutex<Inner>,
}

impl NzbTransfer {
    pub fn new(
        host: Arc<dyn DownloadHost>,
        header: NzbDownloadHeader,
        nzb: &ParsedNzb,
        restored_blocks: Option<Vec<NzbSegmentState>>,
    ) -> std::io::Result<Arc<Self>> {
        let dest = PathBuf::from(&header.destination_path);
        let meta = meta_path_for(&dest);
        let names: Vec<String> = nzb.files.iter().map(|f| f.name.clone()).collect();
        let writer = Arc::new(NzbDestWriter::new(&dest, &names)?);
        let blocks = restored_blocks.unwrap_or_else(|| plan_segments(nzb));
        let articles = segment_articles(nzb);
        let now = now_ms();

        Ok(Arc::new(Self {
            host,
            writer,
            destination_dir: dest,
            meta_path: meta,
            inner: Mutex::new(Inner {
                header,
                blocks,
                articles,
                password: nzb.password.clone(),
                server: None,
                meters: Meters::default(),
                last_tick_ms: now,
                in_flight: HashSet::new(),
                for_backup: HashSet::new(),
                damaged: HashMap::new(),
                backup_streams: Vec::new(),
                conn_slots: HashMap::new(),
                alive_at: HashMap::new(),
                allowed: usize::MAX,
                backup_allowed: usize::MAX,
                backup_down: false,
                backup_failing_since: None,
                no_route_to_backup: HashSet::new(),
                run_id: 0,
                seq: 1,
                publishing: false,
                run_cancel: None,
            }),
        }))
    }

    pub fn save_checkpoint(&self) {
        let (path, meta) = {
            let g = self.inner.lock().unwrap();
            let missing: Vec<usize> = g
                .blocks
                .iter()
                .filter(|b| b.status == NzbSegmentStatus::Missing)
                .map(|b| b.index)
                .collect();
            let file_sizes: Vec<Option<u64>> = g.header.nzb_files.iter().map(|f| f.size).collect();
            (
                self.meta_path.clone(),
                SavedNzbMeta {
                    blocks: SavedBlocks::from_nzb(&g.blocks),
                    missing,
                    file_sizes,
                },
            )
        };
        let _ = write_compressed_json(&path, &meta);
    }

    pub fn start(self: &Arc<Self>, resolved: ResolvedUsenet) {
        let (run_id, mut cancel_rx, to_spawn, id) = {
            let mut g = self.inner.lock().unwrap();
            if let Some(prev) = g.run_cancel.take() {
                let _ = prev.send(true);
            }
            g.run_id += 1;
            let run_id = g.run_id;
            let (tx, rx) = watch::channel(false);
            g.run_cancel = Some(tx);
            g.header.status = DownloadStatus::Downloading;
            g.header.error = None;
            g.header.server = resolved.main.host.clone();
            g.server = Some(resolved);
            g.last_tick_ms = now_ms();
            g.in_flight.clear();
            g.for_backup.clear();
            g.damaged.clear();
            g.conn_slots.clear();
            g.header.streams.clear();
            g.backup_streams.clear();
            g.allowed = usize::MAX;
            g.backup_allowed = usize::MAX;
            g.backup_down = false;
            g.backup_failing_since = None;
            g.no_route_to_backup.clear();
            g.publishing = false;

            for b in &mut g.blocks {
                if b.status == NzbSegmentStatus::Downloading {
                    b.status = NzbSegmentStatus::Pending;
                    let _ = retract_block(b, 0, None);
                }
            }
            let cloned_blocks = g.blocks.clone();
            let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
            recompute_nzb_aggregates(&mut hdr, &cloned_blocks);
            if let DownloadStateHeader::Nzb(h) = hdr {
                g.header = h;
            }

            let pending = g
                .blocks
                .iter()
                .filter(|b| b.status == NzbSegmentStatus::Pending)
                .count();
            if pending == 0 {
                g.publishing = true;
                let id = g.header.id.clone();
                drop(g);
                let me = self.clone();
                crate::runtime::spawn(async move {
                    me.finish_nzb().await;
                });
                let _ = id;
                return;
            }

            let main_total = g
                .server
                .as_ref()
                .map_or(1, |s| s.main.connections)
                .min(pending);
            let targets = share_connections(&g.header.networks, main_total);
            let mut spawned = Vec::new();
            for (net_id, count) in targets {
                if self.host.limits().limit_reached(&net_id) {
                    continue;
                }
                for _ in 0..count {
                    spawned.push(Self::alloc_stream_locked(&mut g, net_id.clone(), false));
                }
            }
            g.seq += 1;
            (run_id, rx, spawned, g.header.id.clone())
        };

        for (sid, srx, is_backup) in to_spawn {
            let me = self.clone();
            crate::runtime::spawn(async move {
                me.worker_loop(run_id, sid, srx, is_backup).await;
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
                        if *cancel_rx.borrow() { break; }
                    }
                }
                if *cancel_rx.borrow() {
                    break;
                }
                tick_count += 1;
                me.on_tick(run_id, tick_count).await;
            }
        });
        self.host.schedule_update(&id);
    }

    fn alloc_stream_locked(
        g: &mut Inner,
        network_id: String,
        backup: bool,
    ) -> (u32, watch::Receiver<bool>, bool) {
        let id = if backup {
            0x8000_0000u32
                + g.backup_streams
                    .iter()
                    .map(|s| s.id.saturating_sub(0x8000_0000))
                    .max()
                    .unwrap_or(0)
                + 1
        } else {
            g.header.streams.iter().map(|s| s.id).max().unwrap_or(0) + 1
        };
        let (tx, rx) = watch::channel(false);
        g.conn_slots.insert(
            id,
            ConnSlot {
                retiring: false,
                cancel_tx: tx,
                nudge: Arc::new(Notify::new()),
                failures: 0,
                strikes: 0,
            },
        );
        let st = HttpStreamState {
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
        };
        if backup {
            g.backup_streams.push(st);
        } else {
            g.header.streams.push(st);
            g.header.peak_streams = g.header.peak_streams.max(g.header.streams.len());
        }
        (id, rx, backup)
    }

    async fn on_tick(self: &Arc<Self>, run_id: u64, tick_count: u64) {
        let (id, to_spawn, done) = {
            let mut g = self.inner.lock().unwrap();
            if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                return;
            }
            let now = now_ms();
            let elapsed = ((now - g.last_tick_ms).max(10) as f64) / 1000.0;
            g.last_tick_ms = now;

            for i in 0..g.header.streams.len() {
                let sid = g.header.streams[i].id;
                let spd = g.meters.connections.entry(sid).or_default().read(now);
                g.header.streams[i].speed_bytes_per_sec = spd;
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

            let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
            update_time_left(&mut hdr, elapsed);
            if let DownloadStateHeader::Nzb(h) = hdr {
                g.header = h;
            }

            // Reconcile main & backup streams
            let mut spawned = Vec::new();
            let main_waiting = g
                .blocks
                .iter()
                .filter(|b| !g.for_backup.contains(&b.index) && b.status == NzbSegmentStatus::Pending)
                .count();
            let main_cap = g
                .server
                .as_ref()
                .map_or(0, |s| s.main.connections)
                .min(g.allowed)
                .min(main_waiting + g.header.streams.len());
            let main_targets = share_connections(&g.header.networks, main_cap);
            for (nid, target) in main_targets {
                let cur: Vec<u32> = g
                    .header
                    .streams
                    .iter()
                    .filter(|s| {
                        s.interface_id == nid && g.conn_slots.get(&s.id).is_some_and(|c| !c.retiring)
                    })
                    .map(|s| s.id)
                    .collect();
                if cur.len() > target {
                    for sid in cur.into_iter().skip(target) {
                        if let Some(c) = g.conn_slots.get_mut(&sid) {
                            c.retiring = true;
                            let _ = c.cancel_tx.send(true);
                        }
                    }
                } else if cur.len() < target && !self.host.limits().limit_reached(&nid) {
                    let add = (target - cur.len()).min(main_waiting);
                    for _ in 0..add {
                        spawned.push(Self::alloc_stream_locked(&mut g, nid.clone(), false));
                    }
                }
            }

            if !g.backup_down && !g.for_backup.is_empty()
                && let Some(backup_cfg) = g.server.as_ref().and_then(|s| s.backup.clone())
            {
                let backup_nets: Vec<DownloadNetwork> = g
                    .header
                    .networks
                    .iter()
                    .filter(|n| !g.no_route_to_backup.contains(n.id()))
                    .cloned()
                    .collect();
                let b_waiting = g.for_backup.len();
                let b_cap = backup_cfg
                    .connections
                    .min(g.backup_allowed)
                    .min(b_waiting + g.backup_streams.len());
                let b_targets = share_connections(&backup_nets, b_cap);
                for (nid, target) in b_targets {
                    let cur: Vec<u32> = g
                        .backup_streams
                        .iter()
                        .filter(|s| {
                            s.interface_id == nid
                                && g.conn_slots.get(&s.id).is_some_and(|c| !c.retiring)
                        })
                        .map(|s| s.id)
                        .collect();
                    if cur.len() < target && !self.host.limits().limit_reached(&nid) {
                        for _ in 0..(target - cur.len()).min(b_waiting) {
                            spawned.push(Self::alloc_stream_locked(&mut g, nid.clone(), true));
                        }
                    }
                }
            }

            let is_done = g
                .blocks
                .iter()
                .all(|b| matches!(b.status, NzbSegmentStatus::Completed | NzbSegmentStatus::Missing))
                && !g.publishing;
            if is_done {
                g.publishing = true;
            }
            g.seq += 1;
            (g.header.id.clone(), spawned, is_done)
        };

        if tick_count.is_multiple_of(8) {
            self.save_checkpoint();
        }

        for (sid, srx, is_backup) in to_spawn {
            let me = self.clone();
            crate::runtime::spawn(async move {
                me.worker_loop(run_id, sid, srx, is_backup).await;
            });
        }

        self.host.schedule_update(&id);

        if done {
            self.finish_nzb().await;
        }
    }

    async fn worker_loop(
        self: &Arc<Self>,
        run_id: u64,
        stream_id: u32,
        mut stream_rx: watch::Receiver<bool>,
        backup: bool,
    ) {
        let network_id = {
            let g = self.inner.lock().unwrap();
            let list = if backup {
                &g.backup_streams
            } else {
                &g.header.streams
            };
            let Some(s) = list.iter().find(|s| s.id == stream_id) else {
                return;
            };
            s.interface_id.clone()
        };

        let mut conn: Option<NntpConnection> = None;
        let mut last_article_at = now_ms();

        loop {
            if *stream_rx.borrow() {
                break;
            }

            let claimed = {
                let mut g = self.inner.lock().unwrap();
                if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                    break;
                }
                if g.conn_slots.get(&stream_id).is_some_and(|c| c.retiring) {
                    break;
                }
                if backup && g.backup_down {
                    break;
                }
                let net_on = g
                    .header
                    .networks
                    .iter()
                    .find(|n| n.id() == network_id)
                    .is_some_and(|n| {
                        n.enabled()
                            && matches!(n.status(), NetworkStatus::On | NetworkStatus::Unreachable)
                    });
                if !net_on || self.host.limits().limit_reached(&network_id) {
                    break;
                }
                let maybe_idx = g
                    .blocks
                    .iter()
                    .find(|b| {
                        b.status == NzbSegmentStatus::Pending
                            && !g.in_flight.contains(&b.index)
                            && g.for_backup.contains(&b.index) == backup
                    })
                    .map(|b| b.index);

                if let Some(idx) = maybe_idx {
                    g.in_flight.insert(idx);
                    g.blocks[idx].status = NzbSegmentStatus::Downloading;
                    g.blocks[idx].interface_id = Some(network_id.clone());
                    let r_start = g.blocks[idx].range_start;
                    let r_end = g.blocks[idx].range_end;
                    let list = if backup {
                        &mut g.backup_streams
                    } else {
                        &mut g.header.streams
                    };
                    if let Some(st) = list.iter_mut().find(|s| s.id == stream_id) {
                        st.status = HttpStreamStatus::Downloading;
                        st.current_block_index = Some(idx);
                        st.range_start = r_start;
                        st.range_end = r_end;
                    }
                    let art = g.articles[idx].clone();
                    Ok((idx, art, r_end.unwrap_or(r_start) - r_start + 1))
                } else {
                    let more = if backup {
                        now_ms() - last_article_at < BACKUP_LINGER_MS
                            && g.blocks.iter().any(|b| {
                                !g.for_backup.contains(&b.index)
                                    && matches!(
                                        b.status,
                                        NzbSegmentStatus::Pending | NzbSegmentStatus::Downloading
                                    )
                            })
                    } else {
                        !g.in_flight.is_empty()
                    };
                    Err(more)
                }
            };

            let (idx, article, seg_len) = match claimed {
                Ok(v) => v,
                Err(true) => {
                    let nudge = self
                        .inner
                        .lock()
                        .unwrap()
                        .conn_slots
                        .get(&stream_id)
                        .map(|s| s.nudge.clone());
                    tokio::select! {
                        _ = tokio::time::sleep(std::time::Duration::from_millis(IDLE_POLL_MS)) => {}
                        _ = async {
                            if let Some(n) = nudge { n.notified().await }
                            else { std::future::pending::<()>().await }
                        } => {}
                        _ = stream_rx.changed() => {
                            if *stream_rx.borrow() { break; }
                        }
                    }
                    continue;
                }
                Err(false) => break,
            };

            if conn.is_none() {
                let (iface_opt, server_opt, proxy_opt) = {
                    let g = self.inner.lock().unwrap();
                    let srv = g.server.as_ref().and_then(|s| {
                        if backup {
                            s.backup.clone()
                        } else {
                            Some(s.main.clone())
                        }
                    });
                    (
                        self.host.interface_info(&network_id),
                        srv,
                        self.host.proxy_for(&network_id),
                    )
                };
                match (iface_opt, server_opt) {
                    (Some(iface), Some(srv)) => {
                        match NntpConnection::connect(
                            &iface,
                            &srv,
                            proxy_opt.as_ref(),
                            STALL_TIMEOUT_MS,
                        )
                        .await
                        {
                            Ok(c) => {
                                conn = Some(c);
                            }
                            Err(e) => {
                                let stop = self
                                    .handle_article_error(
                                        run_id,
                                        stream_id,
                                        &network_id,
                                        idx,
                                        backup,
                                        e.kind,
                                    )
                                    .await;
                                if stop {
                                    break;
                                }
                                continue;
                            }
                        }
                    }
                    _ => {
                        self.release_segment(stream_id, idx, &network_id, backup);
                        break;
                    }
                }
            }

            let c = conn.as_mut().unwrap();
            let mut received = 0u64;
            let body_res = tokio::select! {
                res = c.fetch_body(&article.segment.message_id, |bytes| {
                    received += bytes;
                    let mut g = self.inner.lock().unwrap();
                    g.meters.add(stream_id, &network_id, bytes);
                    let pos = received.min(seg_len.saturating_sub(1));
                    let gained = advance_block(&mut g.blocks[idx], &network_id, pos);
                    let list = if backup { &mut g.backup_streams } else { &mut g.header.streams };
                    if let Some(st) = list.iter_mut().find(|s| s.id == stream_id) {
                        st.bytes_downloaded += gained;
                    }
                    if backup {
                        g.backup_failing_since = None;
                    } else {
                        g.alive_at.insert(network_id.clone(), now_ms());
                        if let Some(net) = g.header.networks.iter_mut().find(|n| n.id() == network_id)
                            && net.status() != NetworkStatus::On
                        {
                            net.set_status(NetworkStatus::On, None);
                        }
                    }
                    let blocks_c = g.blocks.clone();
                    let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
                    recompute_nzb_aggregates(&mut hdr, &blocks_c);
                    if let DownloadStateHeader::Nzb(h) = hdr { g.header = h; }
                    self.host.limits().take(&network_id, bytes)
                }) => Some(res),
                _ = stream_rx.changed() => None,
            };

            let Some(body_res) = body_res else {
                self.release_segment(stream_id, idx, &network_id, backup);
                if let Some(c_owned) = conn.take() {
                    c_owned.close().await;
                }
                break;
            };

            match body_res {
                Ok(body) => match decode_yenc(&body) {
                    Ok(part) => {
                        let writer = self.writer.clone();
                        let file_idx = article.file;
                        let part_offset = part.offset;
                        let part_data = part.data;
                        let part_size = part.file_size;
                        match crate::runtime::spawn_blocking(move || {
                            writer.write(file_idx, part_offset, &part_data)
                        })
                        .await
                        {
                            Ok(Ok(())) => {
                                let mut g = self.inner.lock().unwrap();
                                g.in_flight.remove(&idx);
                                g.damaged.remove(&idx);
                                g.for_backup.remove(&idx);
                                if let Some(entry) = g.header.nzb_files.get_mut(file_idx)
                                    && entry.size.is_none()
                                {
                                    entry.size = Some(part_size);
                                }
                                let gained =
                                    advance_block(&mut g.blocks[idx], &network_id, seg_len);
                                g.blocks[idx].status = NzbSegmentStatus::Completed;
                                if backup {
                                    g.header.from_backup =
                                        Some(g.header.from_backup.unwrap_or(0) + 1);
                                }
                                if let Some(slot) = g.conn_slots.get_mut(&stream_id) {
                                    slot.failures = 0;
                                    slot.strikes = 0;
                                }
                                let list = if backup {
                                    &mut g.backup_streams
                                } else {
                                    &mut g.header.streams
                                };
                                if let Some(st) = list.iter_mut().find(|s| s.id == stream_id) {
                                    st.bytes_downloaded += gained;
                                    st.status = HttpStreamStatus::Pending;
                                    st.current_block_index = None;
                                }
                                let blocks_c = g.blocks.clone();
                                let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
                                recompute_nzb_aggregates(&mut hdr, &blocks_c);
                                if let DownloadStateHeader::Nzb(h) = hdr {
                                    g.header = h;
                                }
                                last_article_at = now_ms();
                            }
                            Ok(Err(e)) => {
                                self.release_segment(stream_id, idx, &network_id, backup);
                                self.fail_terminal(&e.to_string());
                                break;
                            }
                            Err(e) => {
                                self.release_segment(stream_id, idx, &network_id, backup);
                                self.fail_terminal(&format!("Write error: {e}"));
                                break;
                            }
                        }
                    }
                    Err(_) => {
                        let send_to_backup_or_missing = {
                            let mut g = self.inner.lock().unwrap();
                            let tries = g.damaged.entry(idx).or_insert(0);
                            *tries += 1;
                            *tries >= DAMAGED_TRIES
                        };
                        self.release_segment(stream_id, idx, &network_id, backup);
                        if send_to_backup_or_missing {
                            self.handle_missing_article(idx, backup);
                        }
                    }
                },
                Err(e) => {
                    if let NntpErrorKind::MissingArticle(_) = e.kind {
                        self.release_segment(stream_id, idx, &network_id, backup);
                        self.handle_missing_article(idx, backup);
                        if !backup {
                            let mut g = self.inner.lock().unwrap();
                            g.alive_at.insert(network_id.clone(), now_ms());
                        }
                    } else {
                        conn.take();
                        let stop = self
                            .handle_article_error(run_id, stream_id, &network_id, idx, backup, e.kind)
                            .await;
                        if stop {
                            break;
                        }
                    }
                }
            }
        }

        if let Some(c) = conn.take() {
            c.close().await;
        }
        let mut g = self.inner.lock().unwrap();
        g.conn_slots.remove(&stream_id);
        g.meters.connections.remove(&stream_id);
        let header_status = g.header.status;
        if backup {
            g.backup_streams.retain(|s| s.id != stream_id);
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

    fn release_segment(&self, stream_id: u32, idx: usize, network_id: &str, backup: bool) {
        let mut g = self.inner.lock().unwrap();
        g.in_flight.remove(&idx);
        if let Some(b) = g.blocks.get_mut(idx) {
            if b.status == NzbSegmentStatus::Downloading {
                b.status = NzbSegmentStatus::Pending;
            }
            retract_block(b, 0, Some(network_id));
        }
        let blocks_c = g.blocks.clone();
        let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
        recompute_nzb_aggregates(&mut hdr, &blocks_c);
        if let DownloadStateHeader::Nzb(h) = hdr {
            g.header = h;
        }
        let list = if backup {
            &mut g.backup_streams
        } else {
            &mut g.header.streams
        };
        if let Some(st) = list.iter_mut().find(|s| s.id == stream_id) {
            st.status = HttpStreamStatus::Pending;
            st.current_block_index = None;
            st.speed_bytes_per_sec = 0.0;
        }
    }

    fn handle_missing_article(&self, idx: usize, from_backup: bool) {
        let (all_missing, dl_id) = {
            let mut g = self.inner.lock().unwrap();
            g.damaged.remove(&idx);
            let has_backup = !from_backup
                && !g.backup_down
                && g.server.as_ref().is_some_and(|s| s.backup.is_some());
            if has_backup {
                g.for_backup.insert(idx);
                (false, g.header.id.clone())
            } else {
                g.for_backup.remove(&idx);
                let len = g.blocks[idx]
                    .range_end
                    .map_or(0, |e| e - g.blocks[idx].range_start + 1);
                g.blocks[idx].status = NzbSegmentStatus::Missing;
                let file_idx = g.articles[idx].file;
                if let Some(f) = g.header.nzb_files.get_mut(file_idx) {
                    f.missing += 1;
                }
                g.header.missing_bytes += len;
                let all_gone = g
                    .blocks
                    .iter()
                    .all(|b| b.status == NzbSegmentStatus::Missing);
                (all_gone, g.header.id.clone())
            }
        };
        if all_missing {
            self.fail_terminal(
                "The news server has none of this NZB’s articles. They may have expired, or been taken down.",
            );
        } else {
            self.host.schedule_update(&dl_id);
        }
    }

    async fn handle_article_error(
        &self,
        run_id: u64,
        stream_id: u32,
        network_id: &str,
        idx: usize,
        backup: bool,
        kind: NntpErrorKind,
    ) -> bool {
        self.release_segment(stream_id, idx, network_id, backup);

        let (fail_dl, fail_net, wait_ms) = {
            let mut g = self.inner.lock().unwrap();
            if g.run_id != run_id || g.header.status != DownloadStatus::Downloading {
                return true;
            }
            if backup {
                match kind {
                    NntpErrorKind::Auth(msg) => {
                        g.backup_down = true;
                        g.header.backup_error = Some(format!(
                            "The backup server didn’t accept the username or password. ({msg})"
                        ));
                        return true;
                    }
                    NntpErrorKind::Refused(_) => {
                        let live = g
                            .backup_streams
                            .iter()
                            .filter(|s| g.conn_slots.get(&s.id).is_some_and(|c| !c.retiring))
                            .count();
                        if live > 1 {
                            g.backup_allowed = g.backup_allowed.min(live - 1);
                            if let Some(slot) = g.conn_slots.get_mut(&stream_id) {
                                slot.retiring = true;
                            }
                            return true;
                        }
                    }
                    _ => {}
                }
                let f = if let Some(slot) = g.conn_slots.get_mut(&stream_id) {
                    slot.failures += 1;
                    slot.strikes += 1;
                    if slot.strikes > MAX_STRIKES {
                        g.backup_down = true;
                        g.header.backup_error =
                            Some("The backup server couldn’t be used.".to_string());
                        return true;
                    }
                    slot.failures
                } else {
                    1
                };
                (None, None, retry_delay_ms(f))
            } else {
                match kind {
                    NntpErrorKind::Auth(msg) => (
                        Some(format!(
                            "The news server didn’t accept the username or password. Check them in the server’s settings, then try again. ({msg})"
                        )),
                        None,
                        0,
                    ),
                    NntpErrorKind::Refused(_) => {
                        let live = g
                            .header
                            .streams
                            .iter()
                            .filter(|s| g.conn_slots.get(&s.id).is_some_and(|c| !c.retiring))
                            .count();
                        if live > 1 {
                            g.allowed = g.allowed.min(live - 1);
                            if let Some(slot) = g.conn_slots.get_mut(&stream_id) {
                                slot.retiring = true;
                            }
                            return true;
                        }
                        let f = g
                            .conn_slots
                            .get_mut(&stream_id)
                            .map(|s| {
                                s.failures += 1;
                                s.failures
                            })
                            .unwrap_or(1);
                        (None, None, retry_delay_ms(f))
                    }
                    NntpErrorKind::Protocol(ref msg) => {
                        if msg.contains("compatible") || msg.contains("not connected") {
                            (None, Some(msg.clone()), 0)
                        } else {
                            let now = now_ms();
                            let alive = *g.alive_at.get(network_id).unwrap_or(&now);
                            let mut fail_net = None;
                            if now - alive >= SILENT_AFTER_MS
                                && let Some(net) =
                                    g.header.networks.iter_mut().find(|n| n.id() == network_id)
                            {
                                net.set_status(NetworkStatus::Unreachable, None);
                            }
                            if let Some(net) =
                                g.header.networks.iter_mut().find(|n| n.id() == network_id)
                                && let DownloadNetwork::Http(hn) = net
                                && hn.status == NetworkStatus::On
                            {
                                hn.retries += 1;
                            }
                            let failures = if let Some(slot) = g.conn_slots.get_mut(&stream_id) {
                                slot.failures += 1;
                                slot.strikes += 1;
                                if slot.strikes > MAX_STRIKES && !msg.contains("timed out") {
                                    fail_net = Some(msg.clone());
                                }
                                slot.failures
                            } else {
                                1
                            };
                            let w = retry_delay_ms(failures).min(UNREACHABLE_RETRY_MS);
                            (None, fail_net, w)
                        }
                    }
                    NntpErrorKind::MissingArticle(_) => (None, None, 0),
                }
            }
        };

        if let Some(err) = fail_dl {
            self.fail_terminal(&err);
            return true;
        }
        if let Some(err) = fail_net {
            let dl_id = self.inner.lock().unwrap().header.id.clone();
            self.host.on_network_failed(&dl_id, network_id, err);
            return true;
        }
        if wait_ms > 0 {
            let nudge = self
                .inner
                .lock()
                .unwrap()
                .conn_slots
                .get(&stream_id)
                .map(|s| s.nudge.clone());
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_millis(wait_ms)) => {}
                _ = async {
                    if let Some(n) = nudge { n.notified().await }
                    else { std::future::pending::<()>().await }
                } => {}
            }
        }
        false
    }

    async fn finish_nzb(self: &Arc<Self>) {
        let (id, has_missing, password, staging, dest, meta_path, units_written) = {
            let g = self.inner.lock().unwrap();
            (
                g.header.id.clone(),
                g.header.missing_bytes > 0,
                g.password.clone(),
                self.writer.staging_dir.clone(),
                self.destination_dir.clone(),
                self.meta_path.clone(),
                g.blocks.len(),
            )
        };

        let me = self.clone();
        let pp = run_post_process(&staging, has_missing, password.as_deref(), move |state| {
            let mut g = me.inner.lock().unwrap();
            g.header.post_process = Some(state);
            g.seq += 1;
            let did = g.header.id.clone();
            drop(g);
            me.host.schedule_update(&did);
        })
        .await;

        let publish_res = if dest.exists() {
            let mut candidate = dest.clone();
            for i in 1..1000 {
                let alt = PathBuf::from(format!("{} ({i})", dest.display()));
                if !alt.exists() {
                    candidate = alt;
                    break;
                }
            }
            self.host.before_publish(&id, &candidate);
            rename_with_retry(&staging, &candidate).map(|()| candidate)
        } else {
            self.host.before_publish(&id, &dest);
            rename_with_retry(&staging, &dest).map(|()| dest)
        };

        match publish_res {
            Ok(final_dir) => {
                let _ = std::fs::remove_file(&meta_path);
                let downloaded_files = pp.downloaded_files.clone();
                {
                    let mut g = self.inner.lock().unwrap();
                    if let Some(c) = g.run_cancel.take() {
                        let _ = c.send(true);
                    }
                    g.header.destination_path = final_dir.to_string_lossy().into_owned();
                    g.header.post_process = pp.summary;
                    g.header.status = DownloadStatus::Completed;
                    g.header.completed_at = Some(now_ms());
                    let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
                    clear_speeds(&mut hdr);
                    if let DownloadStateHeader::Nzb(h) = hdr {
                        g.header = h;
                    }
                    g.seq += 1;
                }
                self.host.on_completed(&id, units_written, downloaded_files);
            }
            Err(e) => {
                self.fail_terminal(&format!("Could not save NZB folder: {e}"));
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
            let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Nzb(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            g.header.id.clone()
        };
        self.save_checkpoint();
        self.host.on_failed(&id, msg.to_string(), true);
    }
}

impl TransferController for NzbTransfer {
    fn snapshot(&self) -> DownloadUpdate {
        let g = self.inner.lock().unwrap();
        DownloadUpdate::Nzb {
            seq: g.seq,
            state: DownloadStateHeader::Nzb(g.header.clone()),
            blocks: g.blocks.clone(),
        }
    }

    fn header(&self) -> DownloadStateHeader {
        DownloadStateHeader::Nzb(self.inner.lock().unwrap().header.clone())
    }

    fn pause(&self) {
        let id = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            for slot in g.conn_slots.values() {
                let _ = slot.cancel_tx.send(true);
            }
            g.header.status = DownloadStatus::Paused;
            g.header.paused_at = Some(now_ms());
            for b in &mut g.blocks {
                if b.status == NzbSegmentStatus::Downloading {
                    b.status = NzbSegmentStatus::Pending;
                    retract_block(b, 0, None);
                }
            }
            let blocks_c = g.blocks.clone();
            let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
            recompute_nzb_aggregates(&mut hdr, &blocks_c);
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Nzb(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            g.header.id.clone()
        };
        self.save_checkpoint();
        self.host.schedule_update(&id);
    }

    fn cancel(&self) {
        let id = {
            let mut g = self.inner.lock().unwrap();
            if let Some(c) = g.run_cancel.take() {
                let _ = c.send(true);
            }
            for slot in g.conn_slots.values() {
                let _ = slot.cancel_tx.send(true);
            }
            g.header.status = DownloadStatus::Cancelled;
            let mut hdr = DownloadStateHeader::Nzb(g.header.clone());
            clear_speeds(&mut hdr);
            if let DownloadStateHeader::Nzb(h) = hdr {
                g.header = h;
            }
            g.seq += 1;
            g.header.id.clone()
        };
        self.writer.discard();
        let _ = std::fs::remove_file(&self.meta_path);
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

    fn system_resumed(&self) {
        let now = now_ms();
        let mut g = self.inner.lock().unwrap();
        for ts in g.alive_at.values_mut() {
            *ts = now;
        }
        g.backup_failing_since = None;
        for slot in g.conn_slots.values() {
            slot.nudge.notify_waiters();
        }
    }

    fn wake_networks(&self, ids: &[String]) {
        let g = self.inner.lock().unwrap();
        for s in g.header.streams.iter().chain(g.backup_streams.iter()) {
            if ids.contains(&s.interface_id)
                && let Some(slot) = g.conn_slots.get(&s.id)
            {
                slot.nudge.notify_waiters();
            }
        }
    }
}

pub fn share_connections(networks: &[DownloadNetwork], total: usize) -> HashMap<String, usize> {
    let mut shares = HashMap::new();
    let trying: Vec<&DownloadNetwork> = networks
        .iter()
        .filter(|n| n.enabled() && n.status() == NetworkStatus::Unreachable)
        .collect();
    let in_use: Vec<&DownloadNetwork> = networks
        .iter()
        .filter(|n| n.enabled() && n.status() == NetworkStatus::On)
        .collect();
    let mut left = total;
    for net in &trying {
        if left == 0 {
            break;
        }
        shares.insert(net.id().to_string(), 1);
        left -= 1;
    }
    if !in_use.is_empty() {
        let base = left / in_use.len();
        let rem = left % in_use.len();
        for (idx, net) in in_use.iter().enumerate() {
            let share = base + usize::from(idx < rem);
            shares.insert(net.id().to_string(), share);
        }
        if in_use.iter().all(|n| shares.get(n.id()).copied().unwrap_or(0) == 0)
            && total > 0
        {
            shares.insert(in_use[0].id().to_string(), 1);
            if let Some(first_trying) = trying.first() {
                shares.insert(first_trying.id().to_string(), 0);
            }
        }
    }
    shares
}
