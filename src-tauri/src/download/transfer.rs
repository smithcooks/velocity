use crate::types::{DownloadStateHeader, HttpBlockState, NzbSegmentState, TorrentPieceState};
use std::collections::{HashMap, VecDeque};

const SPEED_WINDOW_MS: i64 = 3000;
const TIME_LEFT_DOWN: f64 = 0.3;
const TIME_LEFT_UP: f64 = 0.1;

#[derive(Debug, Clone)]
struct Sample {
    bytes: u64,
    time_ms: i64,
}

#[derive(Debug, Default)]
pub struct Meter {
    total: u64,
    readings: VecDeque<Sample>,
}

impl Meter {
    pub fn add(&mut self, bytes: u64) {
        self.total = self.total.saturating_add(bytes);
    }

    pub fn read(&mut self, now_ms: i64) -> f64 {
        self.readings.push_back(Sample {
            bytes: self.total,
            time_ms: now_ms,
        });
        while self.readings.len() > 2 && self.readings[1].time_ms <= now_ms - SPEED_WINDOW_MS {
            self.readings.pop_front();
        }
        let Some(oldest) = self.readings.front() else {
            return 0.0;
        };
        let dt_secs = ((now_ms - oldest.time_ms) as f64 / 1000.0).max(1.0);
        (self.total.saturating_sub(oldest.bytes) as f64) / dt_secs
    }
}

#[derive(Debug, Default)]
pub struct Meters {
    pub connections: HashMap<u32, Meter>,
    pub networks: HashMap<String, Meter>,
}

impl Meters {
    pub fn add(&mut self, conn_id: u32, network_id: &str, bytes: u64) {
        self.connections.entry(conn_id).or_default().add(bytes);
        self.networks
            .entry(network_id.to_string())
            .or_default()
            .add(bytes);
    }

    pub fn clear(&mut self) {
        self.connections.clear();
        self.networks.clear();
    }
}

pub fn smooth_time_left(previous: Option<f64>, elapsed_seconds: f64, estimate: f64) -> f64 {
    let expected = match previous {
        Some(prev) => prev - elapsed_seconds,
        None => 0.0,
    };
    if expected <= 0.0 || estimate <= expected / 2.0 {
        return estimate;
    }
    let share = if estimate < expected {
        TIME_LEFT_DOWN
    } else {
        TIME_LEFT_UP
    };
    expected + (estimate - expected) * (1.0 - (1.0 - share).powf(elapsed_seconds))
}

pub fn update_time_left(header: &mut DownloadStateHeader, elapsed_seconds: f64) -> bool {
    let (total_bytes, unwanted, bytes_downloaded, speed, before) = match header {
        DownloadStateHeader::Http(h) => (
            h.total_bytes,
            0,
            h.bytes_downloaded,
            h.speed_bytes_per_sec,
            h.time_left_seconds,
        ),
        DownloadStateHeader::Telegram(h) => (
            h.total_bytes,
            0,
            h.bytes_downloaded,
            h.speed_bytes_per_sec,
            h.time_left_seconds,
        ),
        DownloadStateHeader::Torrent(h) => (
            h.total_bytes,
            h.skipped_bytes,
            h.bytes_downloaded,
            h.speed_bytes_per_sec,
            h.time_left_seconds,
        ),
        DownloadStateHeader::Nzb(h) => (
            h.total_bytes,
            h.missing_bytes,
            h.bytes_downloaded,
            h.speed_bytes_per_sec,
            h.time_left_seconds,
        ),
    };
    let wanted = total_bytes.saturating_sub(unwanted);
    let next = if total_bytes > 0 && speed > 0.0 {
        let rem = wanted.saturating_sub(bytes_downloaded) as f64;
        Some(smooth_time_left(before, elapsed_seconds, rem / speed))
    } else {
        None
    };

    match header {
        DownloadStateHeader::Http(h) => h.time_left_seconds = next,
        DownloadStateHeader::Telegram(h) => h.time_left_seconds = next,
        DownloadStateHeader::Torrent(h) => h.time_left_seconds = next,
        DownloadStateHeader::Nzb(h) => h.time_left_seconds = next,
    }
    next != before
}

pub fn clear_speeds(header: &mut DownloadStateHeader) {
    match header {
        DownloadStateHeader::Http(h) => {
            h.speed_bytes_per_sec = 0.0;
            h.time_left_seconds = None;
            h.disk_limited = None;
            for s in &mut h.streams {
                s.speed_bytes_per_sec = 0.0;
            }
            for n in &mut h.networks {
                n.set_speed(0.0);
            }
        }
        DownloadStateHeader::Nzb(h) => {
            h.speed_bytes_per_sec = 0.0;
            h.time_left_seconds = None;
            for s in &mut h.streams {
                s.speed_bytes_per_sec = 0.0;
            }
            for n in &mut h.networks {
                n.set_speed(0.0);
            }
        }
        DownloadStateHeader::Telegram(h) => {
            h.speed_bytes_per_sec = 0.0;
            h.time_left_seconds = None;
            for r in &mut h.readers {
                r.speed_bytes_per_sec = 0.0;
            }
            for n in &mut h.networks {
                n.set_speed(0.0);
            }
        }
        DownloadStateHeader::Torrent(h) => {
            h.speed_bytes_per_sec = 0.0;
            h.upload_speed_bytes_per_sec = 0.0;
            h.time_left_seconds = None;
            for p in &mut h.peers {
                p.speed_bytes_per_sec = 0.0;
                p.upload_speed_bytes_per_sec = 0.0;
            }
            for n in &mut h.networks {
                if let crate::types::DownloadNetwork::Torrent(tn) = n {
                    tn.speed_bytes_per_sec = 0.0;
                    tn.upload_speed_bytes_per_sec = 0.0;
                }
            }
        }
    }
}

pub fn recompute_http_aggregates(header: &mut DownloadStateHeader, blocks: &[HttpBlockState]) {
    let mut total = 0u64;
    let mut by_net: HashMap<&str, u64> = HashMap::new();
    for b in blocks {
        total += b.bytes_downloaded;
        for (id, &bytes) in &b.bytes_by_interface {
            *by_net.entry(id.as_str()).or_insert(0) += bytes;
        }
    }
    match header {
        DownloadStateHeader::Http(h) => {
            h.bytes_downloaded = total;
            for n in &mut h.networks {
                let v = *by_net.get(n.id()).unwrap_or(&0);
                n.set_bytes_downloaded(v);
            }
        }
        DownloadStateHeader::Telegram(h) => {
            h.bytes_downloaded = total;
            for n in &mut h.networks {
                let v = *by_net.get(n.id()).unwrap_or(&0);
                n.set_bytes_downloaded(v);
            }
        }
        _ => {}
    }
}

pub fn recompute_torrent_aggregates(header: &mut DownloadStateHeader, pieces: &[TorrentPieceState]) {
    let mut total = 0u64;
    let mut by_net: HashMap<&str, u64> = HashMap::new();
    for p in pieces {
        total += p.bytes_downloaded;
        for (id, &bytes) in &p.bytes_by_interface {
            *by_net.entry(id.as_str()).or_insert(0) += bytes;
        }
    }
    if let DownloadStateHeader::Torrent(h) = header {
        h.bytes_downloaded = total;
        for n in &mut h.networks {
            let v = *by_net.get(n.id()).unwrap_or(&0);
            n.set_bytes_downloaded(v);
        }
    }
}

pub fn recompute_nzb_aggregates(header: &mut DownloadStateHeader, segments: &[NzbSegmentState]) {
    let mut total = 0u64;
    let mut by_net: HashMap<&str, u64> = HashMap::new();
    for s in segments {
        total += s.bytes_downloaded;
        for (id, &bytes) in &s.bytes_by_interface {
            *by_net.entry(id.as_str()).or_insert(0) += bytes;
        }
    }
    if let DownloadStateHeader::Nzb(h) = header {
        h.bytes_downloaded = total;
        for n in &mut h.networks {
            let v = *by_net.get(n.id()).unwrap_or(&0);
            n.set_bytes_downloaded(v);
        }
    }
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn retry_delay_ms(failures: u32) -> u64 {
    let exp = failures.saturating_sub(1).min(5);
    let base = 1000u64.saturating_mul(1u64 << exp).min(30_000);
    let jitter = (now_ms() as u64) % 400;
    base + jitter
}

pub trait DownloadHost: Send + Sync {
    fn schedule_update(&self, download_id: &str);
    fn on_network_failed(&self, download_id: &str, network_id: &str, error: String);
    fn on_completed(&self, download_id: &str, units_written: usize, downloaded_files: Option<Vec<String>>);
    fn on_failed(&self, download_id: &str, message: String, terminal: bool);
    fn before_publish(&self, download_id: &str, final_path: &std::path::Path);
    fn interface_info(&self, id: &str) -> Option<crate::types::NetworkInterfaceInfo>;
    fn all_interfaces(&self) -> Vec<crate::types::NetworkInterfaceInfo>;
    fn proxy_for(&self, network_id: &str) -> Option<crate::types::ProxyConfig>;
    fn limits(&self) -> std::sync::Arc<crate::network::limits::Limits>;
    fn app_data_dir(&self) -> &std::path::Path;
    fn update_speed_sample(&self, _download_id: &str) {}
}

pub trait TransferController: Send + Sync {
    fn snapshot(&self) -> crate::types::DownloadUpdate;
    fn header(&self) -> crate::types::DownloadStateHeader;
    fn pause(&self);
    fn cancel(&self);
    fn resume(&self);
    fn set_queued_at(&self, queued_at: Option<i64>);
    fn set_networks(&self, networks: Vec<crate::types::DownloadNetwork>);
    fn system_resumed(&self);
    fn wake_networks(&self, ids: &[String]);
}
