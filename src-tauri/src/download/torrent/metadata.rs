use crate::download::torrent::paths::safe_torrent_paths;
use crate::error::{VResult, VelocityError};
use crate::types::{ProbeResult, TorrentFileInfo, TorrentInfo};
use std::path::Path;
use std::sync::{Mutex, OnceLock};

pub const MAX_TORRENT_FILE_BYTES: u64 = 10 * 1024 * 1024;
const TOO_LARGE: &str = "Velocity supports .torrent files up to 10 MB.";
const RECENT_LIMIT: usize = 8;

#[derive(Debug, Clone)]
pub struct ParsedTorrentMeta {
    pub info_hash: String,
    pub name: String,
    pub piece_length: u64,
    pub files: Vec<TorrentFileInfo>,
    pub total_bytes: u64,
    pub trackers: Vec<String>,
    pub is_private: bool,
    pub single_file: bool,
}

pub fn parse_torrent_bytes(bytes: &[u8]) -> VResult<ParsedTorrentMeta> {
    if (bytes.len() as u64) > MAX_TORRENT_FILE_BYTES {
        return Err(VelocityError::Message(TOO_LARGE.into()));
    }
    let parsed = librqbit::torrent_from_bytes(bytes)
        .map_err(|e| VelocityError::Message(format!("Invalid torrent metadata: {e}")))?;

    let info_hash = parsed.info_hash.as_string();
    let is_private = parsed.info.data.private;
    let single_file = parsed.info.data.files.is_none();

    let mut trackers: Vec<String> = Vec::new();
    for tr in parsed.iter_announce() {
        let s = String::from_utf8_lossy(tr.as_ref()).trim().to_string();
        if !s.is_empty() && !trackers.contains(&s) {
            trackers.push(s);
        }
    }

    let validated = parsed
        .info
        .data
        .clone()
        .validate()
        .map_err(|e| VelocityError::Message(format!("Invalid torrent metadata: {e}")))?;

    let name = validated
        .name()
        .map(|s| s.into_owned())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "Torrent download".to_string());
    let piece_length = u64::from(parsed.info.data.piece_length);

    let raw_files: Vec<TorrentFileInfo> = validated
        .iter_file_details()
        .filter(|d| !d.attrs().padding)
        .map(|d| TorrentFileInfo {
            path: d.filename.to_vec().join("/"),
            length: d.len,
        })
        .collect();

    let files = safe_torrent_paths(&raw_files)?;
    let total_bytes = files.iter().map(|f| f.length).sum();

    Ok(ParsedTorrentMeta {
        info_hash,
        name,
        piece_length,
        files,
        total_bytes,
        trackers,
        is_private,
        single_file,
    })
}

type TorrentBytesCache = OnceLock<Mutex<Vec<(String, Vec<u8>)>>>;

fn recent_torrents() -> &'static Mutex<Vec<(String, Vec<u8>)>> {
    static CACHE: TorrentBytesCache = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(Vec::new()))
}

fn recent_magnets() -> &'static Mutex<Vec<(String, String)>> {
    static CACHE: OnceLock<Mutex<Vec<(String, String)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(Vec::new()))
}

pub fn cache_probed_torrent(info_hash: &str, bytes: &[u8]) {
    if let Ok(mut g) = recent_torrents().lock() {
        g.retain(|(h, _)| h != info_hash);
        g.push((info_hash.to_string(), bytes.to_vec()));
        if g.len() > RECENT_LIMIT {
            g.remove(0);
        }
    }
}

pub fn probed_torrent_bytes(info_hash: &str) -> Option<Vec<u8>> {
    recent_torrents()
        .lock()
        .ok()?
        .iter()
        .find(|(h, _)| h == info_hash)
        .map(|(_, b)| b.clone())
}

pub fn cache_probed_magnet(info_hash: &str, uri: &str) {
    if let Ok(mut g) = recent_magnets().lock() {
        g.retain(|(h, _)| h != info_hash);
        g.push((info_hash.to_string(), uri.to_string()));
        if g.len() > RECENT_LIMIT {
            g.remove(0);
        }
    }
}

pub fn probed_magnet_uri(info_hash: &str) -> Option<String> {
    recent_magnets()
        .lock()
        .ok()?
        .iter()
        .find(|(h, _)| h == info_hash)
        .map(|(_, u)| u.clone())
}

pub fn describe_torrent_bytes(
    bytes: &[u8],
    requested_url: &str,
    final_url: &str,
) -> VResult<ProbeResult> {
    let meta = parse_torrent_bytes(bytes)?;
    cache_probed_torrent(&meta.info_hash, bytes);
    Ok(ProbeResult::Torrent {
        requested_url: requested_url.to_string(),
        final_url: final_url.to_string(),
        supports_ranges: true,
        total_bytes: Some(meta.total_bytes),
        suggested_file_name: meta.name,
        content_type: Some("application/x-bittorrent".into()),
        etag: None,
        last_modified: None,
        torrent: TorrentInfo {
            info_hash: meta.info_hash,
            piece_length: meta.piece_length,
            files: meta.files,
            trackers: if meta.trackers.is_empty() {
                None
            } else {
                Some(meta.trackers)
            },
            is_private: Some(meta.is_private),
        },
    })
}

pub fn read_torrent_file(path: &Path) -> VResult<Vec<u8>> {
    let meta = std::fs::metadata(path)?;
    if meta.len() > MAX_TORRENT_FILE_BYTES {
        return Err(VelocityError::Message(TOO_LARGE.into()));
    }
    Ok(std::fs::read(path)?)
}

#[derive(Debug, Clone)]
pub struct MagnetSummary {
    pub info_hash: String,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    pub uri: String,
}

pub fn parse_magnet_link(uri: &str) -> VResult<MagnetSummary> {
    let magnet = librqbit::Magnet::parse(uri)
        .map_err(|e| VelocityError::Message(format!("Invalid magnet link: {e}")))?;
    let info_hash = magnet
        .as_id20()
        .map(|id| id.as_string())
        .or_else(|| magnet.as_id32().map(|id| id.as_string()))
        .ok_or_else(|| VelocityError::Message("Invalid magnet link: missing info hash".into()))?;
    cache_probed_magnet(&info_hash, uri);
    Ok(MagnetSummary {
        info_hash,
        name: magnet.name,
        trackers: magnet.trackers,
        uri: uri.to_string(),
    })
}

pub fn magnet_fallback_probe(summary: &MagnetSummary) -> ProbeResult {
    let name = summary
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Torrent download")
        .to_string();
    ProbeResult::Torrent {
        requested_url: summary.uri.clone(),
        final_url: summary.uri.clone(),
        supports_ranges: true,
        total_bytes: None,
        suggested_file_name: name,
        content_type: Some("application/x-bittorrent".into()),
        etag: None,
        last_modified: None,
        torrent: TorrentInfo {
            info_hash: summary.info_hash.clone(),
            piece_length: 0,
            files: Vec::new(),
            trackers: if summary.trackers.is_empty() {
                None
            } else {
                Some(summary.trackers.clone())
            },
            is_private: Some(false),
        },
    }
}
