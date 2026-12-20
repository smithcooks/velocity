use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkInterfaceKind {
    Wifi,
    Usb,
    Ethernet,
    Bridge,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpFamily {
    V4,
    V6,
}

impl Serialize for IpFamily {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u8(match self {
            IpFamily::V4 => 4,
            IpFamily::V6 => 6,
        })
    }
}

impl<'de> Deserialize<'de> for IpFamily {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let v = u8::deserialize(deserializer)?;
        match v {
            4 => Ok(IpFamily::V4),
            6 => Ok(IpFamily::V6),
            _ => Err(serde::de::Error::custom("ip family must be 4 or 6")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkAddress {
    pub address: String,
    pub family: IpFamily,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub netmask: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subnet: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThemeSource {
    Light,
    Dark,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkInterfaceInfo {
    pub id: String,
    pub device: String,
    pub display_name: String,
    pub addresses: Vec<NetworkAddress>,
    pub kind: NetworkInterfaceKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mac: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentFileInfo {
    pub path: String,
    pub length: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentInfo {
    pub info_hash: String,
    pub piece_length: u64,
    pub files: Vec<TorrentFileInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trackers: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_private: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentTrackersResult {
    pub default_trackers: Vec<String>,
    pub custom_trackers: Vec<String>,
    pub is_private: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NzbInfoFile {
    pub name: String,
    pub bytes: u64,
    pub segments: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NzbInfo {
    pub hash: String,
    pub files: Vec<NzbInfoFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ProbeResult {
    #[serde(rename_all = "camelCase")]
    Http {
        requested_url: String,
        final_url: String,
        supports_ranges: bool,
        total_bytes: Option<u64>,
        suggested_file_name: String,
        content_type: Option<String>,
        etag: Option<String>,
        last_modified: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Torrent {
        requested_url: String,
        final_url: String,
        supports_ranges: bool,
        total_bytes: Option<u64>,
        suggested_file_name: String,
        content_type: Option<String>,
        etag: Option<String>,
        last_modified: Option<String>,
        torrent: TorrentInfo,
    },
    #[serde(rename_all = "camelCase")]
    Nzb {
        requested_url: String,
        final_url: String,
        supports_ranges: bool,
        total_bytes: Option<u64>,
        suggested_file_name: String,
        content_type: Option<String>,
        etag: Option<String>,
        last_modified: Option<String>,
        nzb: NzbInfo,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MagnetCheckStatus {
    pub link: String,
    pub no_peers_yet: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentFileEntry {
    pub path: String,
    pub length: u64,
    pub chosen: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DownloadStatus {
    Queued,
    Downloading,
    Paused,
    Completed,
    Error,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HttpStreamStatus {
    Pending,
    Downloading,
    Retrying,
    Paused,
    Completed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpStreamState {
    pub id: u32,
    pub interface_id: String,
    pub range_start: u64,
    pub range_end: Option<u64>,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    pub status: HttpStreamStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_block_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hedge: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub split: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PeerStatus {
    Connected,
    Receiving,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentPeerState {
    pub id: u32,
    pub interface_id: String,
    pub status: PeerStatus,
    pub client: Option<String>,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    pub bytes_uploaded: u64,
    pub upload_speed_bytes_per_sec: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HttpBlockStatus {
    Pending,
    Downloading,
    Completed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TorrentPieceStatus {
    Pending,
    Downloading,
    Completed,
    Skipped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NzbSegmentStatus {
    Pending,
    Downloading,
    Completed,
    Missing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpBlockState {
    pub index: usize,
    pub range_start: u64,
    pub range_end: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interface_id: Option<String>,
    pub bytes_downloaded: u64,
    pub bytes_by_interface: HashMap<String, u64>,
    pub status: HttpBlockStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentPieceState {
    pub index: usize,
    pub range_start: u64,
    pub range_end: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interface_id: Option<String>,
    pub bytes_downloaded: u64,
    pub bytes_by_interface: HashMap<String, u64>,
    pub status: TorrentPieceStatus,
    pub provisional_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NzbSegmentState {
    pub index: usize,
    pub range_start: u64,
    pub range_end: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interface_id: Option<String>,
    pub bytes_downloaded: u64,
    pub bytes_by_interface: HashMap<String, u64>,
    pub status: NzbSegmentStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DownloadUnitState {
    Http(HttpBlockState),
    Torrent(TorrentPieceState),
    Nzb(NzbSegmentState),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TelegramMediaType {
    Photo,
    Video,
    Audio,
    Voice,
    Document,
    Animation,
    Sticker,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramMediaItem {
    pub message_id: i32,
    #[serde(rename = "type")]
    pub media_type: TelegramMediaType,
    pub file_name: String,
    pub mime_type: String,
    pub total_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    pub date: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thumbnail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramMediaPage {
    pub items: Vec<TelegramMediaItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_offset_id: Option<i32>,
    pub exhausted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramCredentials {
    pub api_id: i32,
    pub api_hash: String,
    pub phone: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramAuthState {
    pub signed_in: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bundled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_own_keys: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_id: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phone: Option<String>,
    pub awaiting_code: bool,
    pub awaiting_password: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub awaiting_qr: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qr_data_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramReaderState {
    pub id: u32,
    pub interface_id: String,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    pub status: HttpStreamStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_block_index: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkStatus {
    On,
    Off,
    Offline,
    Unreachable,
    Failed,
    Limit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpDownloadNetwork {
    pub id: String,
    pub label: String,
    pub kind: NetworkInterfaceKind,
    pub enabled: bool,
    pub status: NetworkStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    pub retries: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentDownloadNetwork {
    pub id: String,
    pub label: String,
    pub kind: NetworkInterfaceKind,
    pub enabled: bool,
    pub status: NetworkStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    pub retries: u32,
    pub bytes_uploaded: u64,
    pub upload_speed_bytes_per_sec: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "transfer", rename_all = "lowercase")]
pub enum DownloadNetwork {
    Http(HttpDownloadNetwork),
    Torrent(TorrentDownloadNetwork),
    Telegram(HttpDownloadNetwork),
}

impl DownloadNetwork {
    pub fn id(&self) -> &str {
        match self {
            Self::Http(n) | Self::Telegram(n) => &n.id,
            Self::Torrent(n) => &n.id,
        }
    }

    pub fn enabled(&self) -> bool {
        match self {
            Self::Http(n) | Self::Telegram(n) => n.enabled,
            Self::Torrent(n) => n.enabled,
        }
    }

    pub fn set_enabled(&mut self, enabled: bool) {
        match self {
            Self::Http(n) | Self::Telegram(n) => n.enabled = enabled,
            Self::Torrent(n) => n.enabled = enabled,
        }
    }

    pub fn status(&self) -> NetworkStatus {
        match self {
            Self::Http(n) | Self::Telegram(n) => n.status,
            Self::Torrent(n) => n.status,
        }
    }

    pub fn set_status(&mut self, status: NetworkStatus, error: Option<String>) {
        match self {
            Self::Http(n) | Self::Telegram(n) => {
                n.status = status;
                n.error = error;
            }
            Self::Torrent(n) => {
                n.status = status;
                n.error = error;
            }
        }
    }

    pub fn bytes_downloaded(&self) -> u64 {
        match self {
            Self::Http(n) | Self::Telegram(n) => n.bytes_downloaded,
            Self::Torrent(n) => n.bytes_downloaded,
        }
    }

    pub fn set_bytes_downloaded(&mut self, v: u64) {
        match self {
            Self::Http(n) | Self::Telegram(n) => n.bytes_downloaded = v,
            Self::Torrent(n) => n.bytes_downloaded = v,
        }
    }

    pub fn speed_bytes_per_sec(&self) -> f64 {
        match self {
            Self::Http(n) | Self::Telegram(n) => n.speed_bytes_per_sec,
            Self::Torrent(n) => n.speed_bytes_per_sec,
        }
    }

    pub fn set_speed(&mut self, v: f64) {
        match self {
            Self::Http(n) | Self::Telegram(n) => n.speed_bytes_per_sec = v,
            Self::Torrent(n) => n.speed_bytes_per_sec = v,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentFilesChoice {
    pub chosen: usize,
    pub total: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected: Option<Vec<usize>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NzbFileState {
    pub name: String,
    pub bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    pub segments: usize,
    pub missing: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PostProcessStage {
    Verifying,
    Repairing,
    Unpacking,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NzbPostProcess {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage: Option<PostProcessStage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percent: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repaired: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unpacked: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unpacked_names: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unpacked_files: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpDownloadHeader {
    pub id: String,
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_url: Option<String>,
    pub file_name: String,
    pub destination_path: String,
    pub total_bytes: u64,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_left_seconds: Option<f64>,
    pub status: DownloadStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumable: Option<bool>,
    pub started_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_paused_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_history: Option<HashMap<String, Vec<f64>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_speed_bytes_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    pub networks: Vec<DownloadNetwork>,
    pub streams: Vec<HttpStreamState>,
    pub peak_streams: usize,
    pub total_blocks: usize,
    pub block_size_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_limited: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_browser: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentDownloadHeader {
    pub id: String,
    pub url: String,
    pub file_name: String,
    pub destination_path: String,
    pub total_bytes: u64,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_left_seconds: Option<f64>,
    pub status: DownloadStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumable: Option<bool>,
    pub started_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_paused_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_history: Option<HashMap<String, Vec<f64>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_speed_bytes_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    pub networks: Vec<DownloadNetwork>,
    pub peers: Vec<TorrentPeerState>,
    pub peak_peers: usize,
    pub total_pieces: usize,
    pub piece_length: u64,
    pub files: TorrentFilesChoice,
    pub folder: bool,
    pub skipped_bytes: u64,
    pub bytes_uploaded: u64,
    pub upload_speed_bytes_per_sec: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramDownloadHeader {
    pub id: String,
    pub url: String,
    pub file_name: String,
    pub destination_path: String,
    pub total_bytes: u64,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_left_seconds: Option<f64>,
    pub status: DownloadStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumable: Option<bool>,
    pub started_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_paused_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_history: Option<HashMap<String, Vec<f64>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_speed_bytes_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    pub networks: Vec<DownloadNetwork>,
    pub readers: Vec<TelegramReaderState>,
    pub peak_readers: usize,
    pub total_blocks: usize,
    pub block_size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NzbDownloadHeader {
    pub id: String,
    pub url: String,
    pub file_name: String,
    pub destination_path: String,
    pub total_bytes: u64,
    pub bytes_downloaded: u64,
    pub speed_bytes_per_sec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_left_seconds: Option<f64>,
    pub status: DownloadStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumable: Option<bool>,
    pub started_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_paused_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_history: Option<HashMap<String, Vec<f64>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_speed_bytes_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    pub networks: Vec<DownloadNetwork>,
    pub streams: Vec<HttpStreamState>,
    pub peak_streams: usize,
    pub total_blocks: usize,
    pub nzb_files: Vec<NzbFileState>,
    pub missing_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_backup: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backup_error: Option<String>,
    pub server: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub post_process: Option<NzbPostProcess>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum DownloadStateHeader {
    Http(HttpDownloadHeader),
    Torrent(TorrentDownloadHeader),
    Telegram(TelegramDownloadHeader),
    Nzb(NzbDownloadHeader),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DownloadUpdate {
    Http {
        seq: u64,
        state: DownloadStateHeader,
        blocks: Vec<HttpBlockState>,
    },
    Torrent {
        seq: u64,
        state: DownloadStateHeader,
        pieces: Vec<TorrentPieceState>,
    },
    Telegram {
        seq: u64,
        state: DownloadStateHeader,
        blocks: Vec<HttpBlockState>,
    },
    Nzb {
        seq: u64,
        state: DownloadStateHeader,
        blocks: Vec<NzbSegmentState>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FinishedDownload {
    #[serde(flatten)]
    pub header: DownloadStateHeader,
    pub units_written: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downloaded_files: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyType {
    Http,
    Https,
    Socks4,
    Socks5,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyConfig {
    pub enabled: bool,
    #[serde(rename = "type")]
    pub proxy_type: ProxyType,
    pub host: String,
    pub port: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sealed_password: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_password: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DataLimitPeriod {
    Day,
    Week,
    Month,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkPreference {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub color_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy: Option<ProxyConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub off: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_limit_period: Option<DataLimitPeriod>,
}

pub type NetworkPreferences = HashMap<String, NetworkPreference>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UpdateStatus {
    Idle,
    Checking,
    Available,
    Downloading,
    Ready,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateState {
    pub status: UpdateStatus,
    pub auto_update: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percent: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadSchedule {
    pub enabled: bool,
    pub start_minute: u16,
    pub end_minute: u16,
    pub days: Vec<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_date: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SpeedUnit {
    Bytes,
    Bits,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub v1_error_reporting: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_schedule: Option<DownloadSchedule>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theme_source: Option<ThemeSource>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_update: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub destination_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_destination_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_preferences: Option<NetworkPreferences>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downloads_at_once: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slow_mode: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slow_mode_speed: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_unit: Option<SpeedUnit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub browser_extension_used: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_at_login: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_minimized: Option<bool>,
}

pub const DOWNLOADS_AT_ONCE_DEFAULT: usize = 2;
pub const DOWNLOADS_AT_ONCE_MIN: usize = 1;
pub const DOWNLOADS_AT_ONCE_MAX: usize = 4;
pub const SPEED_HISTORY_SECONDS: usize = 60;
pub const DEFAULT_SLOW_MODE_SPEED: u64 = 2 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitialState {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub v1_error_reporting: Option<bool>,
    pub reporting_availability: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_schedule: Option<DownloadSchedule>,
    pub home_dir: String,
    pub downloads_dir: String,
    pub theme_source: ThemeSource,
    pub network_preferences: NetworkPreferences,
    pub downloads_at_once: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_limit: Option<u64>,
    pub slow_mode: bool,
    pub slow_mode_speed: u64,
    pub speed_unit: SpeedUnit,
    pub language: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub destination_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_destination_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub no_keychain: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub open_at_login: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_minimized: Option<bool>,
}

fn default_cookie_path() -> String {
    "/".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserCookie {
    pub name: String,
    pub value: String,
    pub domain: String,
    #[serde(default)]
    pub host_only: bool,
    #[serde(default = "default_cookie_path")]
    pub path: String,
    #[serde(default)]
    pub secure: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserContext {
    #[serde(default)]
    pub cookies: Vec<BrowserCookie>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub referer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkResumeHint {
    pub id: String,
    pub file_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingLink {
    pub id: String,
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probe: Option<ProbeResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signed_in_to: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumes: Option<LinkResumeHint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum StartDownloadRequest {
    #[serde(rename_all = "camelCase")]
    Http {
        url: String,
        destination_dir: String,
        suggested_file_name: String,
        total_bytes: u64,
        supports_ranges: bool,
        interface_ids: Vec<String>,
        etag: Option<String>,
        last_modified: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        requested_url: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        streams_per_network: Option<usize>,
        #[serde(skip_serializing_if = "Option::is_none")]
        browser: Option<BrowserContext>,
    },
    #[serde(rename_all = "camelCase")]
    Torrent {
        url: String,
        destination_dir: String,
        suggested_file_name: String,
        total_bytes: u64,
        supports_ranges: bool,
        interface_ids: Vec<String>,
        etag: Option<String>,
        last_modified: Option<String>,
        info_hash: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        selected_files: Option<Vec<usize>>,
    },
    #[serde(rename_all = "camelCase")]
    Telegram {
        url: String,
        destination_dir: String,
        suggested_file_name: String,
        total_bytes: u64,
        supports_ranges: bool,
        interface_ids: Vec<String>,
        etag: Option<String>,
        last_modified: Option<String>,
        message_id: i32,
        media_type: TelegramMediaType,
    },
    #[serde(rename_all = "camelCase")]
    Nzb {
        url: String,
        destination_dir: String,
        suggested_file_name: String,
        total_bytes: u64,
        supports_ranges: bool,
        interface_ids: Vec<String>,
        etag: Option<String>,
        last_modified: Option<String>,
        nzb_hash: String,
    },
}

impl StartDownloadRequest {
    pub fn destination_dir(&self) -> &str {
        match self {
            Self::Http { destination_dir, .. }
            | Self::Torrent { destination_dir, .. }
            | Self::Telegram { destination_dir, .. }
            | Self::Nzb { destination_dir, .. } => destination_dir,
        }
    }

    pub fn interface_ids(&self) -> &[String] {
        match self {
            Self::Http { interface_ids, .. }
            | Self::Torrent { interface_ids, .. }
            | Self::Telegram { interface_ids, .. }
            | Self::Nzb { interface_ids, .. } => interface_ids,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsenetServerBackupView {
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: String,
    pub connections: usize,
    pub has_password: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password_in_memory: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password_unread: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsenetServer {
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: String,
    pub connections: usize,
    pub has_password: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password_in_memory: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password_unread: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backup: Option<UsenetServerBackupView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsenetServerInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: String,
    pub connections: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
}
